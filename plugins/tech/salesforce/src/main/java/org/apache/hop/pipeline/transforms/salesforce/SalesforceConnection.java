/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.salesforce;

import com.sforce.soap.partner.DeleteResult;
import com.sforce.soap.partner.DeletedRecord;
import com.sforce.soap.partner.DescribeGlobalResult;
import com.sforce.soap.partner.DescribeGlobalSObjectResult;
import com.sforce.soap.partner.DescribeSObjectResult;
import com.sforce.soap.partner.Field;
import com.sforce.soap.partner.FieldType;
import com.sforce.soap.partner.GetDeletedResult;
import com.sforce.soap.partner.GetUpdatedResult;
import com.sforce.soap.partner.GetUserInfoResult;
import com.sforce.soap.partner.LoginResult;
import com.sforce.soap.partner.PartnerConnection;
import com.sforce.soap.partner.QueryResult;
import com.sforce.soap.partner.SaveResult;
import com.sforce.soap.partner.UpsertResult;
import com.sforce.soap.partner.fault.ExceptionCode;
import com.sforce.soap.partner.fault.LoginFault;
import com.sforce.soap.partner.fault.UnexpectedErrorFault;
import com.sforce.soap.partner.sobject.SObject;
import com.sforce.ws.ConnectionException;
import com.sforce.ws.ConnectorConfig;
import com.sforce.ws.bind.XmlObject;
import com.sforce.ws.wsdl.Constants;
import jakarta.xml.soap.SOAPException;
import java.io.IOException;
import java.io.StringWriter;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import javax.xml.namespace.QName;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;

@Getter
@Setter
public class SalesforceConnection {
  private static final FieldType ID_FIELD_TYPE = FieldType.id;
  private static final FieldType REFERENCE_FIELD_TYPE = FieldType.reference;

  private static final Class<?> PKG = SalesforceConnection.class;
  public static final String CONST_ARROW_LEFT = "<-----------------------------------------";
  public static final String CONST_ARROW_RIGHT = "----------------------------------------->";
  public static final String SERVICES_SOAP_U_64_0 = "/services/Soap/u/64.0";
  private static final String HTTPS_SCHEME = "https://";
  public static final String OAUTH_CLIENT_CREDENTIALS = "OAUTH_CLIENT_CREDENTIALS";
  private static final String TOKEN_ENDPOINT_PATH = "/services/oauth2/token";
  public static final String CONST_INVALID_SESSION_ID = "INVALID_SESSION_ID";
  public static final String CONST_INVALID_SESSION_ID_ALTERNATE = "Invalid Session ID";

  private String url;
  private String username;
  private String password;
  private String module;
  private int timeOut;
  private PartnerConnection binding;
  private LoginResult loginResult;
  private GetUserInfoResult userInfo;

  // OAuth fields
  private String authenticationType = "USERNAME_PASSWORD"; // Default for backward compatibility
  private String oauthClientId;
  private String oauthClientSecret;
  private String oauthAccessToken;
  private String oauthRefreshToken;
  private String oauthInstanceUrl;
  private String oauthJwtPrivateKey;
  private String apiVersion = "64.0";
  private String sql;
  private Date serverTimestamp;
  private QueryResult qr;
  private GregorianCalendar startDate;
  private GregorianCalendar endDate;
  private SObject[] sObjects;
  private int recordsFilter;
  private String fieldsList;
  private int queryResultSize;
  private int recordsCount;
  private boolean useCompression;
  private boolean rollbackAllChangesOnError;
  private boolean queryAll;
  private HashMap<String, Date> getDeletedList;

  private ILogChannel log;

  /** Construct a new Salesforce Connection with username/password authentication */
  public SalesforceConnection(
      ILogChannel logInterface, String url, String username, String password) throws HopException {
    if (logInterface == null) {
      this.log = HopLogStore.getLogChannelFactory().create(this);
    } else {
      this.log = logInterface;
    }
    this.url = url;
    setUsername(username);
    setPassword(password);
    setTimeOut(0);

    this.binding = null;
    this.loginResult = null;
    this.userInfo = null;
    this.sql = null;
    this.serverTimestamp = null;
    this.qr = null;
    this.startDate = null;
    this.endDate = null;
    this.sObjects = null;
    this.recordsFilter = SalesforceConnectionUtils.RECORDS_FILTER_ALL;
    this.fieldsList = null;
    this.queryResultSize = 0;
    this.recordsCount = 0;
    setUsingCompression(false);
    setRollbackAllChangesOnError(false);

    // check target URL
    if (Utils.isEmpty(getUrl())) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.TargetURLMissing.Error"));
    }

    // check username
    if (Utils.isEmpty(getUsername())) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.UsernameMissing.Error"));
    }

    if (log.isDetailed()) {
      logInterface.logDetailed(
          BaseMessages.getString(PKG, "SalesforceConnection.Log.NewConnection"));
    }
  }

  /**
   * Construct a new Salesforce Connection with OAuth authentication
   *
   * @deprecated Use createOAuthConnection factory method instead
   */
  @Deprecated(since = "2.16", forRemoval = false)
  public SalesforceConnection(
      ILogChannel logInterface,
      String oauthClientId,
      String oauthClientSecret,
      String oauthAccessToken,
      String oauthInstanceUrl)
      throws HopException {
    this(logInterface, oauthClientId, oauthClientSecret, oauthAccessToken, oauthInstanceUrl, false);
  }

  /** Private constructor for OAuth with JWT flag */
  private SalesforceConnection(
      ILogChannel logInterface,
      String param1,
      String param2,
      String param3,
      String param4,
      boolean isJwt)
      throws HopException {
    if (logInterface == null) {
      this.log = HopLogStore.getLogChannelFactory().create(this);
    } else {
      this.log = logInterface;
    }

    if (isJwt) {
      // JWT parameters: username, consumerKey, privateKey, tokenEndpoint
      this.authenticationType = "OAUTH_JWT";
      this.username = param1; // JWT username
      this.oauthClientId = param2; // Consumer key
      this.oauthJwtPrivateKey = param3; // Private key
      this.url = param4; // Token endpoint
    } else {
      // OAuth parameters: clientId, clientSecret, accessToken, instanceUrl
      this.authenticationType = "OAUTH";
      this.oauthClientId = param1;
      this.oauthClientSecret = param2;
      this.oauthAccessToken = param3;
      this.oauthInstanceUrl = param4;
    }
    setTimeOut(0);

    this.binding = null;
    this.loginResult = null;
    this.userInfo = null;
    this.sql = null;
    this.serverTimestamp = null;
    this.qr = null;
    this.startDate = null;
    this.endDate = null;
    this.sObjects = null;
    this.recordsFilter = SalesforceConnectionUtils.RECORDS_FILTER_ALL;
    this.fieldsList = null;
    this.queryResultSize = 0;
    this.recordsCount = 0;
    setUsingCompression(false);
    setRollbackAllChangesOnError(false);

    // Validate parameters based on authentication type
    if (isJwt) {
      // Validate JWT parameters
      if (Utils.isEmpty(param1)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.JwtUsernameMissing.Error"));
      }

      if (Utils.isEmpty(param2)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.JwtConsumerKeyMissing.Error"));
      }

      if (Utils.isEmpty(param3)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.JwtPrivateKeyMissing.Error"));
      }

      if (log.isDetailed()) {
        logInterface.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.NewOAuthJwtConnection"));
      }
    } else {
      // Validate OAuth parameters
      if (Utils.isEmpty(param1)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthClientIdMissing.Error"));
      }

      if (Utils.isEmpty(param3)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthAccessTokenMissing.Error"));
      }

      if (log.isDetailed()) {
        logInterface.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.NewOAuthConnection"));
      }
    }
  }

  /**
   * Factory method to create a new Salesforce Connection with OAuth JWT Bearer authentication
   *
   * @param logInterface Log channel for logging
   * @param jwtUsername Salesforce username
   * @param jwtConsumerKey Consumer key from Connected App
   * @param jwtPrivateKey RSA private key in PKCS8 format
   * @param jwtTokenEndpoint Token endpoint URL
   * @return A configured SalesforceConnection for JWT authentication
   * @throws HopException if connection creation fails
   */
  public static SalesforceConnection createJwtConnection(
      ILogChannel logInterface,
      String jwtUsername,
      String jwtConsumerKey,
      String jwtPrivateKey,
      String jwtTokenEndpoint)
      throws HopException {
    return new SalesforceConnection(
        logInterface, jwtUsername, jwtConsumerKey, jwtPrivateKey, jwtTokenEndpoint, true);
  }

  /** Base constructor for the factory methods, which fill in the authentication details. */
  private SalesforceConnection(ILogChannel logInterface) {
    this.log =
        logInterface == null ? HopLogStore.getLogChannelFactory().create(this) : logInterface;
    this.recordsFilter = SalesforceConnectionUtils.RECORDS_FILTER_ALL;
  }

  /**
   * Factory method to create a new Salesforce Connection with the OAuth 2.0 client credentials flow
   *
   * @param logInterface Log channel for logging
   * @param clientId Consumer key of the External Client App or Connected App
   * @param clientSecret Consumer secret of the External Client App or Connected App
   * @param myDomainUrl My Domain URL of the Salesforce org, which also serves the token endpoint
   * @return A configured SalesforceConnection for client credentials authentication
   * @throws HopException if a required setting is missing
   */
  public static SalesforceConnection createClientCredentialsConnection(
      ILogChannel logInterface, String clientId, String clientSecret, String myDomainUrl)
      throws HopException {
    if (Utils.isEmpty(clientId)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.OAuthClientIdMissing.Error"));
    }
    if (Utils.isEmpty(clientSecret)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.OAuthClientSecretMissing.Error"));
    }
    if (Utils.isEmpty(myDomainUrl)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.MyDomainUrlMissing.Error"));
    }

    SalesforceConnection connection = new SalesforceConnection(logInterface);
    connection.authenticationType = OAUTH_CLIENT_CREDENTIALS;
    connection.oauthClientId = clientId;
    connection.oauthClientSecret = clientSecret;
    connection.url = myDomainUrl;
    return connection;
  }

  public void setCalendar(int recordsFilter, GregorianCalendar startDate, GregorianCalendar endDate)
      throws HopException {
    this.startDate = startDate;
    this.endDate = endDate;
    this.recordsFilter = recordsFilter;
    if (this.startDate == null || this.endDate == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.EmptyStartDateOrEndDate"));
    }
    if (this.startDate.getTime().compareTo(this.endDate.getTime()) >= 0) {
      throw new HopException(BaseMessages.getString(PKG, "SalesforceConnection.Error.WrongDates"));
    }
    // Calculate difference in days
    long diffDays =
        (this.endDate.getTime().getTime() - this.startDate.getTime().getTime())
            / (24 * 60 * 60 * 1000);
    if (diffDays > 30) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.StartDateTooOlder"));
    }
  }

  public QueryResult getQueryResult() {
    return this.qr;
  }

  public PartnerConnection createBinding(ConnectorConfig config) throws ConnectionException {
    if (this.binding == null) {
      this.binding = new PartnerConnection(config);
    }
    return this.binding;
  }

  public boolean isUsingCompression() {
    return this.useCompression;
  }

  public void setUsingCompression(boolean useCompression) {
    this.useCompression = useCompression;
  }

  private String getSoapApiPath() {
    String v = Utils.isEmpty(apiVersion) ? "64.0" : apiVersion;
    return "/services/Soap/u/" + v;
  }

  public boolean isOAuthAuthentication() {
    return "OAUTH".equalsIgnoreCase(authenticationType);
  }

  public boolean isUsernamePasswordAuthentication() {
    return "USERNAME_PASSWORD".equalsIgnoreCase(authenticationType);
  }

  public boolean isOAuthJwtAuthentication() {
    return "OAUTH_JWT".equalsIgnoreCase(authenticationType);
  }

  /**
   * Check if OAuth client credentials authentication is selected
   *
   * @return true if OAuth client credentials authentication is selected
   */
  public boolean isOAuthClientCredentialsAuthentication() {
    return OAUTH_CLIENT_CREDENTIALS.equalsIgnoreCase(authenticationType);
  }

  public void connect() throws HopException {
    if (isOAuthAuthentication()) {
      connectWithOAuth();
    } else if (isOAuthJwtAuthentication()) {
      connectWithOAuthJwt();
    } else if (isOAuthClientCredentialsAuthentication()) {
      connectWithClientCredentials();
    } else {
      connectWithUsernamePassword();
    }
  }

  /**
   * Apply the JVM proxy configuration to a connector config.
   *
   * <p>The Salesforce web service connector never consults the JVM proxy settings itself: it calls
   * {@code URL.openConnection(config.getProxy())} and defaults that to {@link Proxy#NO_PROXY},
   * which bypasses the default {@link ProxySelector} altogether. Every config we hand to a {@link
   * PartnerConnection} therefore has to get its proxy set explicitly.
   *
   * @param config the connector config to configure
   * @param endpoint the endpoint this config will connect to
   */
  private void applyProxy(ConnectorConfig config, String endpoint) {
    Proxy proxy = selectProxy(endpoint);
    if (proxy == null) {
      return;
    }
    config.setProxy(proxy);

    String proxyUser = System.getProperty("http.proxyUser", null);
    if (StringUtils.isNotEmpty(proxyUser)) {
      config.setProxyUsername(proxyUser);
      config.setProxyPassword(
          Encr.decryptPasswordOptionallyEncrypted(System.getProperty("http.proxyPassword", null)));
    }

    if (log.isDebug()) {
      log.logDebug("Using proxy " + proxy + " to reach " + endpoint);
    }
  }

  /**
   * Determine the proxy to use for an endpoint.
   *
   * @param endpoint the endpoint that will be contacted
   * @return the proxy to use, or null when the endpoint has to be reached directly
   */
  private Proxy selectProxy(String endpoint) {
    Proxy proxy = selectProxyFor(endpoint);
    if (proxy != null) {
      return proxy;
    }

    // No https proxy configured: keep applying http.proxyHost to the (https) Salesforce endpoints,
    // which is what Hop has always done for username/password connections. Selecting again with
    // the scheme swapped to http lets the JVM apply http.proxyHost and http.nonProxyHosts for us.
    if (StringUtils.isEmpty(System.getProperty("https.proxyHost"))
        && endpoint != null
        && endpoint.startsWith(HTTPS_SCHEME)) {
      return selectProxyFor("http://" + endpoint.substring(HTTPS_SCHEME.length()));
    }
    return null;
  }

  /** Ask the JVM which proxy applies to an endpoint, honouring the proxy system properties. */
  private Proxy selectProxyFor(String endpoint) {
    try {
      for (Proxy proxy : ProxySelector.getDefault().select(new URI(endpoint))) {
        if (proxy.type() != Proxy.Type.DIRECT) {
          return proxy;
        }
      }
    } catch (Exception e) {
      // A bad endpoint is reported by the connection attempt itself, don't fail over it here.
      if (log.isDebug()) {
        log.logDebug("Unable to determine the proxy for " + endpoint + " : " + e.getMessage());
      }
    }
    return null;
  }

  /** Open an HTTP connection to an endpoint, through the proxy configured for it if any. */
  private java.net.HttpURLConnection openHttpConnection(String endpoint) throws IOException {
    java.net.URL endpointUrl = new java.net.URL(endpoint);
    Proxy proxy = selectProxy(endpoint);
    return (java.net.HttpURLConnection)
        (proxy == null ? endpointUrl.openConnection() : endpointUrl.openConnection(proxy));
  }

  private void connectWithUsernamePassword() throws HopException {
    ConnectorConfig config = new ConnectorConfig();
    config.setAuthEndpoint(getUrl());
    config.setServiceEndpoint(getUrl());
    config.setUsername(getUsername());
    config.setPassword(getPassword());
    config.setCompression(isUsingCompression());
    config.setManualLogin(true);

    applyProxy(config, getUrl());

    // Set timeout
    if (getTimeOut() > 0) {
      if (log.isDebug()) {
        log.logDebug(
            BaseMessages.getString(
                PKG, "SalesforceConnection.Log.SettingTimeout", "" + this.timeOut));
      }
      config.setConnectionTimeout(getTimeOut());
      config.setReadTimeout(getTimeOut());
    }

    try {
      PartnerConnection pConnection = createBinding(config);

      if (log.isDetailed()) {
        log.logDetailed(
            BaseMessages.getString(
                PKG, "SalesforceConnection.Log.LoginURL", config.getAuthEndpoint()));
      }

      if (isRollbackAllChangesOnError()) {
        // Set the SOAP header to rollback all changes
        // unless all records are processed successfully.
        pConnection.setAllOrNoneHeader(true);
      }

      // Attempt the login giving the user feedback
      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.LoginNow"));
        log.logDetailed(CONST_ARROW_RIGHT);
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.LoginURL", getUrl()));
        log.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.LoginUsername", getUsername()));
        if (getModule() != null) {
          log.logDetailed(
              BaseMessages.getString(PKG, "SalesforceConnection.Log.LoginModule", getModule()));
        }
        log.logDetailed(CONST_ARROW_LEFT);
      }

      // Login
      this.loginResult =
          pConnection.login(
              config.getUsername(), Encr.decryptPasswordOptionallyEncrypted(config.getPassword()));

      if (log.isDebug()) {
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.SessionId")
                + " : "
                + this.loginResult.getSessionId());
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.NewServerURL")
                + " : "
                + this.loginResult.getServerUrl());
      }

      // Create a new session header object and set the session id to that
      // returned by the login
      pConnection.setSessionHeader(loginResult.getSessionId());
      config.setServiceEndpoint(loginResult.getServerUrl());

      // Return the user Infos
      this.userInfo = pConnection.getUserInfo();
      if (log.isDebug()) {
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.UserInfos")
                + " : "
                + this.userInfo.getUserFullName());
        log.logDebug(CONST_ARROW_RIGHT);
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.UserName")
                + " : "
                + this.userInfo.getUserFullName());
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.UserEmail")
                + " : "
                + this.userInfo.getUserEmail());
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.UserLanguage")
                + " : "
                + this.userInfo.getUserLanguage());
        log.logDebug(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.UserOrganization")
                + " : "
                + this.userInfo.getOrganizationName());
        log.logDebug(CONST_ARROW_LEFT);
      }

      this.serverTimestamp = pConnection.getServerTimestamp().getTimestamp().getTime();
      if (log.isDebug()) {
        BaseMessages.getString(
            PKG, "SalesforceConnection.Log.ServerTimestamp", getServerTimestamp());
      }

      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.Connected"));
      }

    } catch (LoginFault ex) {
      // The LoginFault derives from AxisFault
      ExceptionCode exCode = ex.getExceptionCode();
      if (exCode == ExceptionCode.FUNCTIONALITY_NOT_ENABLED
          || exCode == ExceptionCode.INVALID_CLIENT
          || exCode == ExceptionCode.INVALID_LOGIN
          || exCode == ExceptionCode.LOGIN_DURING_RESTRICTED_DOMAIN
          || exCode == ExceptionCode.LOGIN_DURING_RESTRICTED_TIME
          || exCode == ExceptionCode.ORG_LOCKED
          || exCode == ExceptionCode.PASSWORD_LOCKOUT
          || exCode == ExceptionCode.SERVER_UNAVAILABLE
          || exCode == ExceptionCode.TRIAL_EXPIRED
          || exCode == ExceptionCode.UNSUPPORTED_CLIENT) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.Error.InvalidUsernameOrPassword"));
      }
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.Connection"), ex);
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.Connection"), e);
    }
  }

  private void connectWithOAuth() throws HopException {
    try {
      // For OAuth, we use the access token directly
      // The Salesforce SOAP API doesn't directly support OAuth tokens,
      // so we'll need to use the REST API or implement a custom approach

      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.OAuthLoginNow"));
        log.logDetailed(CONST_ARROW_RIGHT);
        log.logDetailed(
            BaseMessages.getString(
                PKG, "SalesforceConnection.Log.OAuthInstanceURL", getOauthInstanceUrl()));
        log.logDetailed(CONST_ARROW_LEFT);
      }

      // For OAuth, we need to use the REST API instead of SOAP
      // The access token is used for REST API calls
      // We'll set up the connection to use REST API endpoints

      // Validate OAuth parameters
      if (Utils.isEmpty(getOauthClientId())) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthClientIdMissing.Error"));
      }

      if (Utils.isEmpty(getOauthInstanceUrl())) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthInstanceUrlMissing.Error"));
      }

      // Check if we have a valid access token, if not try to refresh it
      String accessToken = getOauthAccessToken();
      if (Utils.isEmpty(accessToken) && !Utils.isEmpty(getOauthRefreshToken())) {
        // Try to refresh the access token using the refresh token
        accessToken = refreshAccessToken();
        if (accessToken != null) {
          setOauthAccessToken(accessToken);
        }
      }

      if (Utils.isEmpty(accessToken)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthAccessTokenMissing.Error"));
      }

      // For OAuth, we'll use the REST API
      // Set the instance URL as the base URL for REST calls
      this.url = getOauthInstanceUrl();

      // Mark as connected (OAuth tokens are pre-authorized)
      // For OAuth, we don't have a traditional LoginResult, so we'll set it to null
      // and handle OAuth authentication differently in the API calls
      this.loginResult = null;

      // For OAuth, we need to create a proper SOAP binding with OAuth authentication
      ConnectorConfig config = new ConnectorConfig();
      config.setAuthEndpoint(getOauthInstanceUrl() + getSoapApiPath());
      config.setServiceEndpoint(getOauthInstanceUrl() + getSoapApiPath());
      config.setManualLogin(true);

      // Set OAuth session ID (access token) for authentication
      config.setSessionId(getOauthAccessToken());

      applyProxy(config, config.getServiceEndpoint());

      this.binding = new PartnerConnection(config);

      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.OAuthConnected"));
      }

    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.OAuthConnection"), e);
    }
  }

  private void connectWithOAuthJwt() throws HopException {
    try {
      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.JwtLoginNow"));
        log.logDetailed(CONST_ARROW_RIGHT);
        log.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.JwtUsername", this.username));
        log.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.JwtTokenEndpoint", this.url));
        log.logDetailed(CONST_ARROW_LEFT);
      }

      // Generate JWT and exchange for access token
      // This will also update this.oauthInstanceUrl with the actual instance URL
      String accessToken = generateJwtAndGetAccessToken();

      if (Utils.isEmpty(accessToken)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.JwtTokenGenerationFailed.Error"));
      }

      // Use the instance URL from the token response (set in generateJwtAndGetAccessToken)
      String instanceUrl = this.oauthInstanceUrl;

      if (Utils.isEmpty(instanceUrl)) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.OAuthInstanceUrlMissing.Error"));
      }

      if (log.isDetailed()) {
        log.logDetailed("Using instance URL from token response: " + instanceUrl);
      }

      bindWithAccessToken(instanceUrl, accessToken);

      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.JwtConnected"));
      }

    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.JwtConnection"), e);
    }
  }

  private void connectWithClientCredentials() throws HopException {
    try {
      if (log.isDetailed()) {
        log.logDetailed(
            BaseMessages.getString(
                PKG, "SalesforceConnection.Log.ClientCredentialsLoginNow", this.url));
      }

      String accessToken = requestClientCredentialsToken();
      bindWithAccessToken(this.oauthInstanceUrl, accessToken);

      // The first SOAP call: it proves that Salesforce accepts the token for the API.
      this.serverTimestamp = this.binding.getServerTimestamp().getTimestamp().getTime();

      if (log.isDetailed()) {
        log.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.ClientCredentialsConnected"));
      }
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.ClientCredentialsConnection"), e);
    }
  }

  /**
   * Request an access token with the client ID and secret. This also sets the instance URL to the
   * one Salesforce returns.
   */
  private String requestClientCredentialsToken() throws HopException {
    String response =
        postTokenRequest(
            "Client credentials token request",
            "grant_type=client_credentials&client_id="
                + URLEncoder.encode(this.oauthClientId, StandardCharsets.UTF_8)
                + "&client_secret="
                + URLEncoder.encode(this.oauthClientSecret, StandardCharsets.UTF_8));
    String accessToken = extractJsonValue(response, "access_token");
    if (Utils.isEmpty(accessToken)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.OAuthAccessTokenMissing.Error"));
    }
    String instanceUrl = extractJsonValue(response, "instance_url");
    this.oauthInstanceUrl =
        Utils.isEmpty(instanceUrl)
            ? StringUtils.removeEnd(getTokenUrl(), TOKEN_ENDPOINT_PATH)
            : instanceUrl;
    return accessToken;
  }

  /** Create the SOAP binding for an instance, authenticated with an OAuth access token. */
  private void bindWithAccessToken(String instanceUrl, String accessToken)
      throws ConnectionException {
    ConnectorConfig config = new ConnectorConfig();
    config.setAuthEndpoint(instanceUrl + getSoapApiPath());
    config.setServiceEndpoint(instanceUrl + getSoapApiPath());
    config.setManualLogin(true);
    config.setSessionId(accessToken);
    config.setCompression(isUsingCompression());

    applyProxy(config, config.getServiceEndpoint());

    // Set timeout
    if (getTimeOut() > 0) {
      config.setConnectionTimeout(getTimeOut());
      config.setReadTimeout(getTimeOut());
    }

    this.binding = new PartnerConnection(config);
    this.oauthAccessToken = accessToken;

    if (isRollbackAllChangesOnError()) {
      this.binding.setAllOrNoneHeader(true);
    }
  }

  /** The token endpoint for the configured URL, which may already include the endpoint path. */
  private String getTokenUrl() {
    return this.url.endsWith(TOKEN_ENDPOINT_PATH)
        ? this.url
        : StringUtils.stripEnd(this.url, "/") + TOKEN_ENDPOINT_PATH;
  }

  /** Post a form to the token endpoint and return the JSON response. */
  private String postTokenRequest(String description, String requestBody) throws HopException {
    try {
      java.net.HttpURLConnection connection = openHttpConnection(getTokenUrl());
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      connection.setDoOutput(true);
      try (java.io.OutputStream os = connection.getOutputStream()) {
        os.write(requestBody.getBytes(StandardCharsets.UTF_8));
      }

      int responseCode = connection.getResponseCode();
      boolean success = responseCode >= 200 && responseCode < 300;
      String response = "";
      // There is no error stream when the server sends an error without a body
      try (java.io.InputStream is =
          success ? connection.getInputStream() : connection.getErrorStream()) {
        if (is != null) {
          response = new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
      }
      if (!success) {
        throw new HopException(
            description + " failed with response code " + responseCode + ": " + response);
      }
      return response;
    } catch (IOException e) {
      throw new HopException(description + " failed: " + e.getMessage(), e);
    }
  }

  private String generateJwtAndGetAccessToken() throws HopException {
    try {
      // Build JWT token
      String jwtToken = buildJwtAssertion();

      // Exchange JWT for access token
      String response =
          postTokenRequest(
              "JWT token exchange",
              "grant_type="
                  + URLEncoder.encode(
                      "urn:ietf:params:oauth:grant-type:jwt-bearer", StandardCharsets.UTF_8)
                  + "&assertion="
                  + URLEncoder.encode(jwtToken, StandardCharsets.UTF_8));
      String accessToken = extractJsonValue(response, "access_token");
      String instanceUrl = extractJsonValue(response, "instance_url");

      // Update instance URL if provided
      if (!Utils.isEmpty(instanceUrl)) {
        this.oauthInstanceUrl = instanceUrl;
      }

      if (log.isDetailed()) {
        log.logDetailed("Successfully obtained access token via JWT bearer flow");
      }

      return accessToken;
    } catch (Exception e) {
      throw new HopException(
          "Failed to generate JWT and obtain access token: " + e.getMessage(), e);
    }
  }

  private String buildJwtAssertion() throws Exception {
    // JWT Header
    String header = "{\"alg\":\"RS256\"}";
    String encodedHeader = base64UrlEncode(header.getBytes(StandardCharsets.UTF_8));

    // JWT Claims
    long now = System.currentTimeMillis() / 1000;
    long exp = now + 300; // Valid for 5 minutes

    // Extract base URL for audience claim (strip /services/oauth2/token if present)
    String audienceUrl = this.url;
    if (audienceUrl.contains("/services/oauth2")) {
      audienceUrl = audienceUrl.substring(0, audienceUrl.indexOf("/services/oauth2"));
    }
    // Ensure no trailing slash
    if (audienceUrl.endsWith("/")) {
      audienceUrl = audienceUrl.substring(0, audienceUrl.length() - 1);
    }

    String claims =
        "{"
            + "\"iss\":\""
            + this.oauthClientId
            + "\","
            + "\"sub\":\""
            + this.username
            + "\","
            + "\"aud\":\""
            + audienceUrl
            + "\","
            + "\"exp\":"
            + exp
            + "}";

    String encodedClaims = base64UrlEncode(claims.getBytes(StandardCharsets.UTF_8));

    // Create signature input
    String signatureInput = encodedHeader + "." + encodedClaims;

    // Sign with RSA private key
    String signature = signWithRSA(signatureInput, this.oauthJwtPrivateKey);

    // Return complete JWT
    return signatureInput + "." + signature;
  }

  private String signWithRSA(String data, String privateKeyPem) throws Exception {
    // Remove header/footer and whitespace from PEM
    String privateKeyContent =
        privateKeyPem
            .replaceAll("-----BEGIN.*?-----", "")
            .replaceAll("-----END.*?-----", "")
            .replaceAll("\\s", "");

    // Decode Base64 private key
    byte[] keyBytes = java.util.Base64.getDecoder().decode(privateKeyContent);

    // Create private key object
    java.security.spec.PKCS8EncodedKeySpec keySpec =
        new java.security.spec.PKCS8EncodedKeySpec(keyBytes);
    java.security.KeyFactory keyFactory = java.security.KeyFactory.getInstance("RSA");
    java.security.PrivateKey privateKey = keyFactory.generatePrivate(keySpec);

    // Sign the data
    java.security.Signature signature = java.security.Signature.getInstance("SHA256withRSA");
    signature.initSign(privateKey);
    signature.update(data.getBytes(StandardCharsets.UTF_8));
    byte[] signatureBytes = signature.sign();

    // Return Base64 URL-encoded signature
    return base64UrlEncode(signatureBytes);
  }

  private String base64UrlEncode(byte[] data) {
    return java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(data);
  }

  private boolean checkForInvalidSessionId(Exception e) {
    Throwable current = e;
    int depth = 0;
    while (current != null && depth < 10) {
      String message = current.getMessage();

      // Check for INVALID_SESSION_ID in message
      if (message != null
          && (message.contains(CONST_INVALID_SESSION_ID)
              || message.contains(CONST_INVALID_SESSION_ID_ALTERNATE))) {
        return true;
      }

      // Check for UnexpectedErrorFault with INVALID_SESSION_ID
      if (current instanceof UnexpectedErrorFault) {
        try {
          // Try multiple approaches to get the exception code
          String exceptionCode = null;

          // Method 1: Try to get exceptionCode field directly
          try {
            java.lang.reflect.Field exceptionCodeField =
                current.getClass().getDeclaredField("exceptionCode");
            exceptionCodeField.setAccessible(true);
            exceptionCode = (String) exceptionCodeField.get(current);
          } catch (Exception e1) {
            // Method 2: Try to get it from parent class or through getters
            try {
              java.lang.reflect.Method getExceptionCodeMethod =
                  current.getClass().getMethod("getExceptionCode");
              exceptionCode = (String) getExceptionCodeMethod.invoke(current);
            } catch (Exception e2) {
              // Method 3: Check toString() output for INVALID_SESSION_ID
              String toString = current.toString();
              if (toString.contains(CONST_INVALID_SESSION_ID)) {
                return true;
              }
            }
          }

          if (exceptionCode != null && CONST_INVALID_SESSION_ID.equals(exceptionCode)) {
            return true;
          }
        } catch (Exception reflectionException) {
          // Continue to next exception in chain
        }
      }

      current = current.getCause();
      depth++;
    }
    return false;
  }

  /** Whether a new access token can be obtained when Salesforce reports an expired session. */
  private boolean canRenewAccessToken() {
    return isOAuthJwtAuthentication()
        || isOAuthClientCredentialsAuthentication()
        || (isOAuthAuthentication() && !Utils.isEmpty(getOauthRefreshToken()));
  }

  /** Get a new access token, in the way that fits the authentication type. */
  private String renewAccessToken() throws HopException {
    String accessToken;
    if (isOAuthJwtAuthentication()) {
      accessToken = generateJwtAndGetAccessToken();
    } else if (isOAuthClientCredentialsAuthentication()) {
      accessToken = requestClientCredentialsToken();
    } else {
      accessToken = refreshAccessToken();
    }
    if (Utils.isEmpty(accessToken)) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.OAuthAccessTokenMissing.Error"));
    }
    this.oauthAccessToken = accessToken;
    return accessToken;
  }

  private String refreshAccessToken() throws HopException {
    try {
      if (Utils.isEmpty(getOauthRefreshToken())) {
        throw new HopException("No refresh token available for token refresh");
      }

      // Build token endpoint URL
      String tokenUrl = getOauthInstanceUrl();
      if (!tokenUrl.endsWith("/")) {
        tokenUrl += "/";
      }
      tokenUrl += "services/oauth2/token";

      // Prepare the request
      java.net.HttpURLConnection connection = openHttpConnection(tokenUrl);
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      connection.setDoOutput(true);

      // Build the request body
      StringBuilder requestBody = new StringBuilder();
      requestBody.append("grant_type=refresh_token&");
      requestBody
          .append("client_id=")
          .append(java.net.URLEncoder.encode(getOauthClientId(), StandardCharsets.UTF_8))
          .append("&");
      requestBody
          .append("client_secret=")
          .append(java.net.URLEncoder.encode(getOauthClientSecret(), StandardCharsets.UTF_8))
          .append("&");
      requestBody
          .append("refresh_token=")
          .append(java.net.URLEncoder.encode(getOauthRefreshToken(), StandardCharsets.UTF_8));

      // Send the request
      try (java.io.OutputStream os = connection.getOutputStream()) {
        byte[] input = requestBody.toString().getBytes(StandardCharsets.UTF_8);
        os.write(input, 0, input.length);
      }

      // Read the response
      int responseCode = connection.getResponseCode();
      java.io.BufferedReader reader;
      if (responseCode >= 200 && responseCode < 300) {
        reader =
            new java.io.BufferedReader(new java.io.InputStreamReader(connection.getInputStream()));
      } else {
        reader =
            new java.io.BufferedReader(new java.io.InputStreamReader(connection.getErrorStream()));
      }

      StringBuilder response = new StringBuilder();
      String line;
      while ((line = reader.readLine()) != null) {
        response.append(line);
      }
      reader.close();

      if (responseCode >= 200 && responseCode < 300) {
        // Parse the JSON response to extract the new access token
        String responseStr = response.toString();
        String newAccessToken = extractJsonValue(responseStr, "access_token");

        if (log.isDetailed()) {
          log.logDetailed("Successfully refreshed OAuth access token");
        }

        return newAccessToken;
      } else {
        String message =
            "Token refresh failed with response code " + responseCode + ": " + response.toString();
        if (response.indexOf("invalid_grant") >= 0) {
          message +=
              Const.CR
                  + BaseMessages.getString(PKG, "SalesforceConnection.RefreshTokenRejected.Error");
        }
        throw new HopException(message);
      }

    } catch (Exception e) {
      throw new HopException("Failed to refresh OAuth access token: " + e.getMessage(), e);
    }
  }

  private String extractJsonValue(String json, String key) {
    if (json == null || json.isEmpty()) {
      return null;
    }
    String pattern = "\"" + key + "\"\\s*:\\s*\"([^\"]+)\"";
    java.util.regex.Pattern p = java.util.regex.Pattern.compile(pattern);
    java.util.regex.Matcher m = p.matcher(json);
    if (m.find()) {
      return m.group(1);
    }
    return null;
  }

  @FunctionalInterface
  private interface QueryExecutor {
    com.sforce.soap.partner.QueryResult execute() throws Exception;
  }

  private com.sforce.soap.partner.QueryResult executeQueryWithTokenRefresh(
      QueryExecutor queryExecutor) throws Exception {
    try {
      return queryExecutor.execute();
    } catch (Exception e) {
      boolean isTokenExpired = checkForInvalidSessionId(e);

      // Check if this is an INVALID_SESSION_ID error and we can get a new token
      if (isTokenExpired && canRenewAccessToken()) {
        log.logDetailed("Access token expired during query, attempting to refresh...");
        try {
          String newAccessToken = renewAccessToken();
          // Update the access token in the binding
          getBinding().setSessionHeader(newAccessToken);
          log.logDetailed("Successfully refreshed access token, retrying query...");
          // Retry the query with the new token
          return queryExecutor.execute();
        } catch (Exception refreshException) {
          log.logError(
              "Failed to refresh access token during query: " + refreshException.getMessage());
          throw e; // Re-throw the original exception
        }
      } else {
        throw e; // Re-throw if not a token expiry issue or we can not get a new token
      }
    }
  }

  public void query(boolean specifyQuery) throws HopException {

    if (getBinding() == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Exception.CanNotGetBiding"));
    }

    try {
      if (!specifyQuery) {
        // check if we can query this Object
        DescribeSObjectResult describeSObjectResult = null;
        try {
          describeSObjectResult = getBinding().describeSObject(getModule());
        } catch (Exception e) {
          log.logDetailed("Exception caught in describeSObject: " + e.getMessage());
          log.logDetailed("isOAuthAuthentication: " + isOAuthAuthentication());
          log.logDetailed("hasRefreshToken: " + !Utils.isEmpty(getOauthRefreshToken()));

          // Check the exception chain for INVALID_SESSION_ID
          boolean isTokenExpired = false;
          Throwable current = e;
          int depth = 0;
          while (current != null && depth < 10) {
            String message = current.getMessage();
            log.logDetailed(
                "Exception chain depth "
                    + depth
                    + ": "
                    + current.getClass().getSimpleName()
                    + " - "
                    + message);
            if (message != null
                && (message.contains(CONST_INVALID_SESSION_ID)
                    || message.contains(CONST_INVALID_SESSION_ID_ALTERNATE))) {
              log.logDetailed("Found INVALID_SESSION_ID in exception chain at depth " + depth);
              isTokenExpired = true;
              break;
            }

            // Check for UnexpectedErrorFault with INVALID_SESSION_ID
            if (current instanceof UnexpectedErrorFault) {
              try {
                // Try multiple approaches to get the exception code
                String exceptionCode = null;

                // Method 1: Try to get exceptionCode field directly
                try {
                  java.lang.reflect.Field exceptionCodeField =
                      current.getClass().getDeclaredField("exceptionCode");
                  exceptionCodeField.setAccessible(true);
                  exceptionCode = (String) exceptionCodeField.get(current);
                } catch (Exception e1) {
                  // Method 2: Try to get it from parent class or through getters
                  try {
                    java.lang.reflect.Method getExceptionCodeMethod =
                        current.getClass().getMethod("getExceptionCode");
                    exceptionCode = (String) getExceptionCodeMethod.invoke(current);
                  } catch (Exception e2) {
                    // Method 3: Check toString() output for INVALID_SESSION_ID
                    String toString = current.toString();
                    log.logDetailed("UnexpectedErrorFault toString: " + toString);
                    if (toString.contains(CONST_INVALID_SESSION_ID)) {
                      log.logDetailed("Found INVALID_SESSION_ID in UnexpectedErrorFault toString");
                      isTokenExpired = true;
                      break;
                    }
                  }
                }

                if (exceptionCode != null) {
                  log.logDetailed("UnexpectedErrorFault exceptionCode: " + exceptionCode);
                  if (CONST_INVALID_SESSION_ID.equals(exceptionCode)) {
                    log.logDetailed(
                        "Found INVALID_SESSION_ID in UnexpectedErrorFault exceptionCode");
                    isTokenExpired = true;
                    break;
                  }
                }
              } catch (Exception reflectionException) {
                log.logDetailed(
                    "Could not access UnexpectedErrorFault fields: "
                        + reflectionException.getMessage());
              }
            }

            current = current.getCause();
            depth++;
          }
          log.logDetailed("Exception chain analysis complete. isTokenExpired: " + isTokenExpired);

          // Check if this is an INVALID_SESSION_ID error and we can get a new token
          if (isTokenExpired && canRenewAccessToken()) {
            log.logDetailed("Access token expired, attempting to refresh...");
            try {
              String newAccessToken = renewAccessToken();
              // Update the access token in the binding
              getBinding().setSessionHeader(newAccessToken);
              log.logDetailed("Successfully refreshed access token, retrying query...");
              // Retry the query with the new token
              describeSObjectResult = getBinding().describeSObject(getModule());
            } catch (Exception refreshException) {
              log.logError("Failed to refresh access token: " + refreshException.getMessage());
              throw e; // Re-throw the original exception
            }
          } else {
            throw e; // Re-throw if not a token expiry issue or we can not get a new token
          }
        }

        if (describeSObjectResult == null) {
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ErrorGettingObject"));
        }
        if (!describeSObjectResult.isQueryable()) {
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ObjectNotQueryable", module));
        }
        if ((this.recordsFilter == SalesforceConnectionUtils.RECORDS_FILTER_UPDATED
                || this.recordsFilter == SalesforceConnectionUtils.RECORDS_FILTER_DELETED)
            && !describeSObjectResult.isReplicateable()) {
          // The object must be replicateable
          throw new HopException(
              BaseMessages.getString(
                  PKG, "SalesforceConnection.Error.ObjectNotReplicable", getModule()));
        }
      }

      if (getSql() != null && log.isDetailed()) {
        log.logDetailed(
            BaseMessages.getString(PKG, "SalesforceConnection.Log.SQLString") + " : " + getSql());
      }

      switch (this.recordsFilter) {
        case SalesforceConnectionUtils.RECORDS_FILTER_UPDATED:
          // Updated records ...
          GetUpdatedResult updatedRecords =
              getBinding().getUpdated(getModule(), this.startDate, this.endDate);

          if (updatedRecords.getIds() != null) {
            int nr = updatedRecords.getIds().length;
            if (nr > 0) {
              String[] ids = updatedRecords.getIds();
              // We can pass a maximum of 2000 object IDs
              if (nr > SalesforceConnectionUtils.MAX_UPDATED_OBJECTS_IDS) {
                this.sObjects = new SObject[nr];
                List<String> list = new ArrayList<>();
                int desPos = 0;
                for (int i = 0; i < nr; i++) {
                  list.add(updatedRecords.getIds()[i]);

                  if (i % SalesforceConnectionUtils.MAX_UPDATED_OBJECTS_IDS == 0 || i == nr - 1) {
                    SObject[] s =
                        getBinding()
                            .retrieve(
                                this.fieldsList,
                                getModule(),
                                list.toArray(new String[list.size()]));
                    System.arraycopy(s, 0, this.sObjects, desPos, s.length);
                    desPos += s.length;
                    s = null;
                    list = new ArrayList<>();
                  }
                }
              } else {
                this.sObjects = getBinding().retrieve(this.fieldsList, getModule(), ids);
              }
              if (this.sObjects != null) {
                this.queryResultSize = this.sObjects.length;
              }
            }
          }
          break;
        case SalesforceConnectionUtils.RECORDS_FILTER_DELETED:
          // Deleted records ...
          GetDeletedResult deletedRecordsResult =
              getBinding().getDeleted(getModule(), this.startDate, this.endDate);

          DeletedRecord[] deletedRecords = deletedRecordsResult.getDeletedRecords();

          if (log.isDebug()) {
            log.logDebug(
                toString(),
                BaseMessages.getString(
                    PKG,
                    "SalesforceConnection.DeletedRecordsFound",
                    String.valueOf(deletedRecords == null ? 0 : deletedRecords.length)));
          }

          if (deletedRecords != null && deletedRecords.length > 0) {
            getDeletedList = new HashMap<>();

            for (DeletedRecord dr : deletedRecords) {
              getDeletedList.put(dr.getId(), dr.getDeletedDate().getTime());
            }
            this.qr = executeQueryWithTokenRefresh(() -> getBinding().queryAll(getSql()));
            this.sObjects = getQueryResult().getRecords();
            if (this.sObjects != null) {
              this.queryResultSize = this.sObjects.length;
            }
          }
          break;
        default:
          // return query result
          this.qr =
              isQueryAll()
                  ? executeQueryWithTokenRefresh(() -> getBinding().queryAll(getSql()))
                  : executeQueryWithTokenRefresh(() -> getBinding().query(getSql()));
          this.sObjects = getQueryResult().getRecords();
          this.queryResultSize = getQueryResult().getSize();
          break;
      }
      if (this.sObjects != null) {
        this.recordsCount = this.sObjects.length;
      }
    } catch (Exception e) {
      log.logError(Const.getStackTracker(e));
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Exception.Query"), e);
    }
  }

  public void close() throws HopException {
    try {
      if (!getQueryResult().isDone()) {
        this.qr.setDone(true);
        this.qr = null;
      }
      if (this.sObjects != null) {
        this.sObjects = null;
      }
      if (this.binding != null) {
        this.binding = null;
      }
      if (this.loginResult != null) {
        this.loginResult = null;
      }
      if (this.userInfo != null) {
        this.userInfo = null;
      }
      if (this.getDeletedList != null) {
        getDeletedList.clear();
        getDeletedList = null;
      }
      if (log.isDetailed()) {
        log.logDetailed(BaseMessages.getString(PKG, "SalesforceConnection.Log.ConnectionClosed"));
      }
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.ClosingConnection"), e);
    }
  }

  public int getQueryResultSize() {
    return this.queryResultSize;
  }

  public int getRecordsCount() {
    return this.recordsCount;
  }

  public SalesforceRecordValue getRecord(int recordIndex) {
    int index = recordIndex;

    SObject con = this.sObjects[index];
    SalesforceRecordValue retval = new SalesforceRecordValue(index);
    if (con == null) {
      return null;
    }
    if (this.recordsFilter == SalesforceConnectionUtils.RECORDS_FILTER_DELETED) {
      // Special case from deleted records
      // We need to compare each record with the deleted ids
      // in getDeletedList
      if (getDeletedList.containsKey(con.getId())) {
        // this record was deleted in the specified range datetime
        // We will return it
        retval.setRecordValue(con);
        retval.setDeletionDate(getDeletedList.get(con.getId()));
      } else if (index < getRecordsCount() - 1) {
        // this record was not deleted in the range datetime
        // let's move forward and see if we find records that might interest us

        while (con != null
            && index < getRecordsCount() - 1
            && !getDeletedList.containsKey(con.getId())) {
          // still not a record for us !!!
          // let's continue ...
          index++;
          con = this.sObjects[index];
        }
        // if we are here, it means that
        // we found a record to take
        // or we have fetched all available records
        retval.setRecordIndexChanges(true);
        retval.setRecordIndex(index);
        if (con != null
            && getChildren(con)[index] != null
            && getDeletedList.containsKey(con.getId())) {
          retval.setRecordValue(con);
          retval.setDeletionDate(getDeletedList.get(con.getId()));
        }
      }
      retval.setAllRecordsProcessed(index >= getRecordsCount() - 1);
    } else {
      // Case for retrieving record also for updated records
      retval.setRecordValue(con);
    }

    return retval;
  }

  public String getRecordValue(SObject con, String fieldname) throws HopException {
    String[] fieldHierarchy = fieldname.split("\\.");
    if (con == null) {
      return null;
    } else {
      XmlObject element = getMessageElementForHierarchy(con, fieldHierarchy);
      if (element != null) {
        Object object = element.getValue();
        if (object != null) {
          if (object instanceof QueryResult queryResult) {
            return buildJsonQueryResult(queryResult);
          }
          return String.valueOf(object);
        } else {
          return (String) element.getValue();
        }
      }
    }
    return null;
  }

  /**
   * Drill down the SObject hierarchy based on the given field hierarchy until either null or the
   * correct MessageElement is found
   */
  private XmlObject getMessageElementForHierarchy(SObject con, String[] fieldHierarchy) {
    final int lastIndex = fieldHierarchy.length - 1;
    SObject currentSObject = con;
    for (int index = 0; index <= lastIndex; index++) {
      for (XmlObject element : getChildren(currentSObject)) {
        if (element.getName().getLocalPart().equals(fieldHierarchy[index])) {
          if (index == lastIndex) {
            return element;
          } else {
            if (element instanceof SObject sObject) {
              // Found the next level, keep going
              currentSObject = sObject;
            }
            break;
          }
        }
      }
    }
    return null;
  }

  private String buildJsonQueryResult(QueryResult queryResult) throws HopException {
    JSONArray list = new JSONArray();
    for (SObject sobject : queryResult.getRecords()) {
      list.add(buildJSONSObject(sobject));
    }
    StringWriter sw = new StringWriter();
    try {
      list.writeJSONString(sw);
    } catch (IOException e) {
      throw new HopException(e);
    }
    return sw.toString();
  }

  @SuppressWarnings("javabugs:S2259") // getChildren() only returns null for a null object
  private JSONObject buildJSONSObject(SObject sobject) {
    JSONObject jsonObject = new JSONObject();
    for (XmlObject element : getChildren(sobject)) {
      Object object = element.getValue();
      if (object != null && object instanceof SObject sObject) {
        jsonObject.put(element.getName(), buildJSONSObject(sObject));
      } else {
        jsonObject.put(element.getName(), element.getValue());
      }
    }
    return jsonObject;
  }

  // Get SOQL meta data (not a Good way but i don't see any other way !)
  // TODO : Go back to this one
  // I am sure there is an easy way to return meta for a SOQL result
  public XmlObject[] getElements() throws Exception {
    XmlObject[] result = null;
    // Query first
    this.qr = getBinding().query(getSql());
    // and then return records
    if (this.qr.getSize() > 0) {
      SObject con = getQueryResult().getRecords()[0];
      if (con != null) {
        result = getChildren(con);
      }
    }
    return result;
  }

  public boolean queryMore() throws HopException {
    try {
      // check the done attribute on the QueryResult and call QueryMore
      // with the QueryLocator if there are more records to be retrieved
      if (!getQueryResult().isDone()) {
        this.qr =
            executeQueryWithTokenRefresh(
                () -> getBinding().queryMore(getQueryResult().getQueryLocator()));
        this.sObjects = getQueryResult().getRecords();
        if (this.sObjects != null) {
          this.recordsCount = this.sObjects.length;
        }
        this.queryResultSize = getQueryResult().getSize();
        return true;
      } else {
        // Query is done .. we finished !
        return false;
      }
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.QueringMore"), e);
    }
  }

  public String[] getAllAvailableObjects(boolean onlyQueryableObjects) throws HopException {
    DescribeGlobalResult dgr = null;
    List<String> objects = null;
    DescribeGlobalSObjectResult[] sobjectResults = null;
    try {
      // Get object
      dgr = getBinding().describeGlobal();
      // let's get all objects
      sobjectResults = dgr.getSobjects();
      int nrObjects = dgr.getSobjects().length;

      objects = new ArrayList<>();

      for (int i = 0; i < nrObjects; i++) {
        DescribeGlobalSObjectResult o = dgr.getSobjects()[i];
        if ((onlyQueryableObjects && o.isQueryable()) || !onlyQueryableObjects) {
          objects.add(o.getName());
        }
      }
      return objects.toArray(new String[objects.size()]);
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SalesforceConnection.Error.GettingModules"), e);
    } finally {
      if (dgr != null) {
        dgr = null;
      }
      if (objects != null) {
        objects.clear();
        objects = null;
      }
      if (sobjectResults != null) {
        sobjectResults = null;
      }
    }
  }

  public Field[] getObjectFields(String objectName) throws HopException {
    DescribeSObjectResult describeSObjectResult = null;
    try {
      // Get object
      describeSObjectResult = getBinding().describeSObject(objectName);
      if (describeSObjectResult == null) {
        // Nothing described: no fields, so callers can iterate without a null check
        return new Field[0];
      }

      if (!describeSObjectResult.isQueryable()) {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.ObjectNotQueryable", this.module));
      } else {
        // we can query this object
        return describeSObjectResult.getFields();
      }
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "SalesforceConnection.Error.GettingModuleFields", this.module),
          e);
    } finally {
      if (describeSObjectResult != null) {
        describeSObjectResult = null;
      }
    }
  }

  /**
   * Returns only updatable object fields and ID field if <b>excludeNonUpdatableFields</b> is true,
   * otherwise all object field
   *
   * @param objectName the name of Saleforce object
   * @param excludeNonUpdatableFields the flag that indicates if non-updatable fields should be
   *     excluded or not
   * @return the list of object fields depending on filter or not non-updatable fields.
   * @throws HopException if any exception occurs
   */
  public Field[] getObjectFields(String objectName, boolean excludeNonUpdatableFields)
      throws HopException {
    Field[] fieldList = getObjectFields(objectName);
    if (excludeNonUpdatableFields) {
      ArrayList<Field> finalFieldList = new ArrayList<>();
      for (Field f : fieldList) {
        // Leave out fields that can't be updated but
        if (isIdField(f) || !f.isCalculated() && f.isUpdateable()) {
          finalFieldList.add(f);
        }
      }
      fieldList = finalFieldList.toArray(new Field[finalFieldList.size()]);
    }
    return fieldList;
  }

  private boolean isIdField(Field field) {
    return field.getType() == ID_FIELD_TYPE;
  }

  private boolean isReferenceField(Field field) {
    return field.getType() == REFERENCE_FIELD_TYPE;
  }

  /**
   * Method returns specified object's fields' names, use #getObjectFields to get fields itself
   *
   * @param objectName object name
   * @return fields' names
   * @throws HopException in case of error
   * @see #getObjectFields(String)
   */
  public String[] getFields(String objectName) throws HopException {
    return getFields(getObjectFields(objectName));
  }

  /**
   * Method returns specified object's fields' names, use #getObjectFields to get fields itself
   *
   * @param objectName object name
   * @param excludeNonUpdatableFields the flag that indicates if non-updatable fields should be
   *     excluded or not
   * @return fields' names
   * @throws HopException in case of error
   */
  public String[] getFields(String objectName, boolean excludeNonUpdatableFields)
      throws HopException {
    return getFields(
        getObjectFields(objectName, excludeNonUpdatableFields), excludeNonUpdatableFields);
  }

  /**
   * Method returns names of the fields specified.
   *
   * @param fields fields
   * @return fields' names
   * @throws HopException in case of error
   * @see #getObjectFields(String)
   */
  public String[] getFields(Field[] fields) throws HopException {
    if (fields != null) {
      int nrFields = fields.length;
      String[] fieldsMapp = new String[nrFields];

      for (int i = 0; i < nrFields; i++) {
        Field field = fields[i];
        fieldsMapp[i] = field.getName();
      }
      return fieldsMapp;
    }
    return null;
  }

  /**
   * Method returns names of the fields specified.<br>
   * For the type='reference' it also returns name in the <code>
   * format: objectReferenceTo:externalIdField/lookupField</code>
   *
   * @param fields fields
   * @param excludeNonUpdatableFields the flag that indicates if non-updatable fields should be
   *     excluded or not
   * @return fields' names
   * @throws HopException
   */
  public String[] getFields(Field[] fields, boolean excludeNonUpdatableFields) throws HopException {
    if (fields != null) {
      ArrayList<String> fieldsList = new ArrayList<>(fields.length);
      for (Field field : fields) {
        // Add the name of the field - always
        fieldsList.add(field.getName());
        // Get the referenced to the field object and for this object get all its field to find
        // possible idLookup fields
        if (isReferenceField(field)) {
          String referenceTo = field.getReferenceTo()[0];
          Field[] referenceObjectFields =
              this.getObjectFields(referenceTo, excludeNonUpdatableFields);

          for (Field f : referenceObjectFields) {
            if (f.isIdLookup() && !isIdField(f)) {
              fieldsList.add(
                  String.format("%s:%s/%s", referenceTo, f.getName(), field.getRelationshipName()));
            }
          }
        }
      }
      return fieldsList.toArray(new String[fieldsList.size()]);
    }
    return null;
  }

  public UpsertResult[] upsert(String upsertField, SObject[] sfBuffer) throws HopException {
    try {
      return getBinding().upsert(upsertField, sfBuffer);
    } catch (Exception e) {
      // Check if this is an INVALID_SESSION_ID error and we can get a new token
      boolean isTokenExpired = checkForInvalidSessionId(e);

      if (isTokenExpired && canRenewAccessToken()) {
        log.logDetailed("Access token expired during upsert, attempting to refresh...");
        try {
          String newAccessToken = renewAccessToken();
          // Update the access token in the binding
          getBinding().setSessionHeader(newAccessToken);
          log.logDetailed("Successfully refreshed access token, retrying upsert...");
          // Retry the upsert with the new token
          return getBinding().upsert(upsertField, sfBuffer);
        } catch (Exception refreshException) {
          log.logError(
              "Failed to refresh access token during upsert: " + refreshException.getMessage());
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ErrorUpsert", e));
        }
      } else {
        throw new HopException(BaseMessages.getString(PKG, "SalesforceConnection.ErrorUpsert", e));
      }
    }
  }

  public SaveResult[] insert(SObject[] sfBuffer) throws HopException {
    // Normalize the buffer outside try block so it's available in catch for retry
    List<SObject> normalizedSfBuffer = new ArrayList<>();
    for (SObject part : sfBuffer) {
      if (part != null) {
        normalizedSfBuffer.add(part);
      }
    }
    SObject[] normalizedArray = normalizedSfBuffer.toArray(new SObject[normalizedSfBuffer.size()]);

    try {
      return getBinding().create(normalizedArray);
    } catch (Exception e) {
      // Check if this is an INVALID_SESSION_ID error and we can get a new token
      boolean isTokenExpired = checkForInvalidSessionId(e);

      if (isTokenExpired && canRenewAccessToken()) {
        log.logDetailed("Access token expired during insert, attempting to refresh...");
        try {
          String newAccessToken = renewAccessToken();
          // Update the access token in the binding
          getBinding().setSessionHeader(newAccessToken);
          log.logDetailed("Successfully refreshed access token, retrying insert...");
          // Retry the insert with the new token
          return getBinding().create(normalizedArray);
        } catch (Exception refreshException) {
          log.logError(
              "Failed to refresh access token during insert: " + refreshException.getMessage());
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ErrorInsert", e));
        }
      } else {
        throw new HopException(BaseMessages.getString(PKG, "SalesforceConnection.ErrorInsert", e));
      }
    }
  }

  public SaveResult[] update(SObject[] sfBuffer) throws HopException {
    try {
      return getBinding().update(sfBuffer);
    } catch (Exception e) {
      // Check if this is an INVALID_SESSION_ID error and we can get a new token
      boolean isTokenExpired = checkForInvalidSessionId(e);

      if (isTokenExpired && canRenewAccessToken()) {
        log.logDetailed("Access token expired during update, attempting to refresh...");
        try {
          String newAccessToken = renewAccessToken();
          // Update the access token in the binding
          getBinding().setSessionHeader(newAccessToken);
          log.logDetailed("Successfully refreshed access token, retrying update...");
          // Retry the update with the new token
          return getBinding().update(sfBuffer);
        } catch (Exception refreshException) {
          log.logError(
              "Failed to refresh access token during update: " + refreshException.getMessage());
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ErrorUpdate", e));
        }
      } else {
        throw new HopException(BaseMessages.getString(PKG, "SalesforceConnection.ErrorUpdate", e));
      }
    }
  }

  public DeleteResult[] delete(String[] id) throws HopException {
    try {
      return getBinding().delete(id);
    } catch (Exception e) {
      // Check if this is an INVALID_SESSION_ID error and we can get a new token
      boolean isTokenExpired = checkForInvalidSessionId(e);

      if (isTokenExpired && canRenewAccessToken()) {
        log.logDetailed("Access token expired during delete, attempting to refresh...");
        try {
          String newAccessToken = renewAccessToken();
          // Update the access token in the binding
          getBinding().setSessionHeader(newAccessToken);
          log.logDetailed("Successfully refreshed access token, retrying delete...");
          // Retry the delete with the new token
          return getBinding().delete(id);
        } catch (Exception refreshException) {
          log.logError(
              "Failed to refresh access token during delete: " + refreshException.getMessage());
          throw new HopException(
              BaseMessages.getString(PKG, "SalesforceConnection.ErrorDelete", e));
        }
      } else {
        throw new HopException(BaseMessages.getString(PKG, "SalesforceConnection.ErrorDelete", e));
      }
    }
  }

  public static XmlObject createMessageElement(String name, Object value, boolean useExternalKey)
      throws Exception {

    XmlObject me = null;

    if (useExternalKey) {
      // We use an external key
      // the structure should be like this :
      // object:externalId/lookupField
      // where
      // object is the type of the object
      // externalId is the name of the field in the object to resolve the value
      // lookupField is the name of the field in the current object to update (is the "__r" version)

      int indexOfType = name.indexOf(":");
      if (indexOfType > 0) {
        String type = name.substring(0, indexOfType);
        String extIdName = null;
        String lookupField = null;

        String rest = name.substring(indexOfType + 1);
        int indexOfExtId = rest.indexOf("/");
        if (indexOfExtId > 0) {
          extIdName = rest.substring(0, indexOfExtId);
          lookupField = rest.substring(indexOfExtId + 1);
        } else {
          extIdName = rest;
          lookupField = extIdName;
        }
        me = createForeignKeyElement(type, lookupField, extIdName, value);
      } else {
        throw new HopException(
            BaseMessages.getString(PKG, "SalesforceConnection.UnableToFindObjectType"));
      }
    } else {
      me = fromTemplateElement(name, value, true);
    }

    return me;
  }

  private static XmlObject createForeignKeyElement(
      String type, String lookupField, String extIdName, Object extIdValue) throws Exception {

    // Foreign key relationship to the object
    XmlObject me = fromTemplateElement(lookupField, null, false);
    me.addField("type", type);
    me.addField(extIdName, extIdValue);

    return me;
  }

  public static XmlObject fromTemplateElement(String name, Object value, boolean setValue)
      throws SOAPException {
    // Use the TEMPLATE org.w3c.dom.Element to create new Message Elements
    XmlObject me = new XmlObject();
    if (setValue) {
      me.setValue(value);
    }
    me.setName(new QName(name));
    return me;
  }

  public static XmlObject[] getChildren(SObject object) {
    List<String> reservedFieldNames = Arrays.asList("type", "fieldsToNull");
    if (object == null) {
      return null;
    }
    List<XmlObject> children = new ArrayList<>();
    Iterator<XmlObject> iterator = object.getChildren();
    while (iterator.hasNext()) {
      XmlObject child = iterator.next();
      if (child.getName().getNamespaceURI().equals(Constants.PARTNER_SOBJECT_NS)
          && reservedFieldNames.contains(child.getName().getLocalPart())) {
        continue;
      }
      children.add(child);
    }
    if (children.isEmpty()) {
      return null;
    }
    return children.toArray(new XmlObject[children.size()]);
  }
}
