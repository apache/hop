/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.metadata.salesforce;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;

@HopMetadata(
    key = "salesforce-connection",
    legacyKeys = {"salesforceconnection"},
    name = "i18n::SalesforceConnection.name",
    description = "i18n::SalesforceConnection.description",
    image = "salesforce.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/salesforce-connection.html",
    hopMetadataPropertyType = HopMetadataPropertyType.SALESFORCE_CONNECTION,
    supportsGlobalReplace = true)
@Getter
@Setter
public class SalesforceConnection extends HopMetadataBase implements IHopMetadata {

  @HopMetadataProperty(key = "authentication_type", injectionKey = "AUTHENTICATION_TYPE")
  private String authenticationType = "USERNAME_PASSWORD";

  @HopMetadataProperty(key = "username", injectionKey = "USERNAME")
  private String username;

  @HopMetadataProperty(key = "password", injectionKey = "PASSWORD", password = true)
  private String password;

  @HopMetadataProperty(key = "security_token", injectionKey = "SECURITY_TOKEN", password = true)
  private String securityToken;

  @HopMetadataProperty(key = "target_url", injectionKey = "TARGET_URL")
  private String targetUrl;

  @HopMetadataProperty(key = "oauth_client_id", injectionKey = "OAUTH_CLIENT_ID")
  private String oauthClientId;

  @HopMetadataProperty(
      key = "oauth_client_secret",
      injectionKey = "OAUTH_CLIENT_SECRET",
      password = true)
  private String oauthClientSecret;

  @HopMetadataProperty(key = "oauth_redirect_uri", injectionKey = "OAUTH_REDIRECT_URI")
  private String oauthRedirectUri = "http://localhost:8080/callback";

  @HopMetadataProperty(
      key = "oauth_access_token",
      injectionKey = "OAUTH_ACCESS_TOKEN",
      password = true)
  private String oauthAccessToken;

  @HopMetadataProperty(
      key = "oauth_refresh_token",
      injectionKey = "OAUTH_REFRESH_TOKEN",
      password = true)
  private String oauthRefreshToken;

  @HopMetadataProperty(key = "oauth_instance_url", injectionKey = "OAUTH_INSTANCE_URL")
  private String oauthInstanceUrl;

  @HopMetadataProperty(key = "oauth_jwt_username", injectionKey = "OAUTH_JWT_USERNAME")
  private String oauthJwtUsername;

  @HopMetadataProperty(key = "oauth_jwt_consumer_key", injectionKey = "OAUTH_JWT_CONSUMER_KEY")
  private String oauthJwtConsumerKey;

  @HopMetadataProperty(
      key = "oauth_jwt_private_key",
      injectionKey = "OAUTH_JWT_PRIVATE_KEY",
      password = true)
  private String oauthJwtPrivateKey;

  @HopMetadataProperty(key = "oauth_jwt_token_endpoint", injectionKey = "OAUTH_JWT_TOKEN_ENDPOINT")
  private String oauthJwtTokenEndpoint = "https://login.salesforce.com";

  @HopMetadataProperty(key = "oauth_api_version", injectionKey = "OAUTH_API_VERSION")
  private String oauthApiVersion = "64.0";

  public SalesforceConnection() {
    super();
  }

  public SalesforceConnection(String name) {
    super(name);
  }

  /**
   * Check if OAuth authentication is selected
   *
   * @return true if OAuth authentication is selected
   */
  public boolean isOAuthAuthentication() {
    return "OAUTH".equalsIgnoreCase(authenticationType);
  }

  /**
   * Check if username/password authentication is selected
   *
   * @return true if username/password authentication is selected
   */
  public boolean isUsernamePasswordAuthentication() {
    return "USERNAME_PASSWORD".equalsIgnoreCase(authenticationType);
  }

  /**
   * Check if OAuth JWT authentication is selected
   *
   * @return true if OAuth JWT authentication is selected
   */
  public boolean isOAuthJwtAuthentication() {
    return "OAUTH_JWT".equalsIgnoreCase(authenticationType);
  }

  /**
   * Check if OAuth client credentials authentication is selected
   *
   * @return true if OAuth client credentials authentication is selected
   */
  public boolean isOAuthClientCredentialsAuthentication() {
    return org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection
        .OAUTH_CLIENT_CREDENTIALS
        .equalsIgnoreCase(authenticationType);
  }

  /**
   * Create a Salesforce connection that can be used by transforms
   *
   * @param variables Variables for resolving values
   * @param log Log channel for logging
   * @return A configured SalesforceConnection ready to use
   * @throws HopException if connection creation fails
   */
  public org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection createConnection(
      IVariables variables, org.apache.hop.core.logging.ILogChannel log) throws HopException {
    if (isOAuthAuthentication()) {
      // Resolve OAuth variables
      String clientId = variables.resolve(this.oauthClientId);
      String clientSecret =
          org.apache.hop.core.util.Utils.resolvePassword(variables, this.oauthClientSecret);
      String accessToken =
          org.apache.hop.core.util.Utils.resolvePassword(variables, this.oauthAccessToken);
      String refreshToken =
          org.apache.hop.core.util.Utils.resolvePassword(variables, this.oauthRefreshToken);
      String instanceUrl = variables.resolve(this.oauthInstanceUrl);

      org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection connection =
          new org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection(
              log, clientId, clientSecret, accessToken, instanceUrl);

      // Set the refresh token for token refresh functionality
      if (!org.apache.hop.core.util.Utils.isEmpty(refreshToken)) {
        connection.setOauthRefreshToken(refreshToken);
      }

      connection.setApiVersion(variables.resolve(this.oauthApiVersion));

      return connection;
    } else if (isOAuthJwtAuthentication()) {
      // Resolve OAuth JWT variables
      String jwtUsername = variables.resolve(this.oauthJwtUsername);
      String jwtConsumerKey = variables.resolve(this.oauthJwtConsumerKey);
      String jwtPrivateKey =
          org.apache.hop.core.util.Utils.resolvePassword(variables, this.oauthJwtPrivateKey);
      String jwtTokenEndpoint = variables.resolve(this.oauthJwtTokenEndpoint);

      org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection jwtConnection =
          org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection.createJwtConnection(
              log, jwtUsername, jwtConsumerKey, jwtPrivateKey, jwtTokenEndpoint);
      jwtConnection.setApiVersion(variables.resolve(this.oauthApiVersion));
      return jwtConnection;
    } else if (isOAuthClientCredentialsAuthentication()) {
      // The instance URL holds the My Domain URL of the org
      org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection connection =
          org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection
              .createClientCredentialsConnection(
                  log,
                  variables.resolve(this.oauthClientId),
                  org.apache.hop.core.util.Utils.resolvePassword(variables, this.oauthClientSecret),
                  variables.resolve(this.oauthInstanceUrl));
      connection.setApiVersion(variables.resolve(this.oauthApiVersion));
      return connection;
    } else {
      // Resolve username/password variables
      String url = variables.resolve(this.targetUrl);
      String user = variables.resolve(this.username);
      String pass = org.apache.hop.core.util.Utils.resolvePassword(variables, this.password);

      // Combine password with security token if present
      String secToken =
          org.apache.hop.core.util.Utils.resolvePassword(variables, this.securityToken);
      if (!org.apache.hop.core.util.Utils.isEmpty(secToken)) {
        pass = pass + secToken;
      }

      return new org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection(
          log, url, user, pass);
    }
  }

  /**
   * Test the connection by attempting to connect to Salesforce
   *
   * @param variables Variables for resolving values
   * @param log Log channel for logging
   * @throws HopException if connection test fails
   */
  public void testConnection(IVariables variables, org.apache.hop.core.logging.ILogChannel log)
      throws HopException {
    org.apache.hop.pipeline.transforms.salesforce.SalesforceConnection sfConnection = null;
    try {
      // Create and connect
      sfConnection = createConnection(variables, log);
      sfConnection.connect();

      // Connection successful
      if (log.isDetailed()) {
        log.logDetailed("Salesforce connection test successful");
      }

    } finally {
      if (sfConnection != null) {
        try {
          sfConnection.close();
        } catch (Exception e) {
          // Ignore close errors
        }
      }
    }
  }

  public String getAuthenticationType() {
    return authenticationType;
  }

  public void setAuthenticationType(String authenticationType) {
    this.authenticationType = authenticationType;
  }

  public String getUsername() {
    return username;
  }

  public void setUsername(String username) {
    this.username = username;
  }

  public String getPassword() {
    return password;
  }

  public void setPassword(String password) {
    this.password = password;
  }

  public String getSecurityToken() {
    return securityToken;
  }

  public void setSecurityToken(String securityToken) {
    this.securityToken = securityToken;
  }

  public String getTargetUrl() {
    return targetUrl;
  }

  public void setTargetUrl(String targetUrl) {
    this.targetUrl = targetUrl;
  }

  public String getOauthClientId() {
    return oauthClientId;
  }

  public void setOauthClientId(String oauthClientId) {
    this.oauthClientId = oauthClientId;
  }

  public String getOauthClientSecret() {
    return oauthClientSecret;
  }

  public void setOauthClientSecret(String oauthClientSecret) {
    this.oauthClientSecret = oauthClientSecret;
  }

  public String getOauthRedirectUri() {
    return oauthRedirectUri;
  }

  public void setOauthRedirectUri(String oauthRedirectUri) {
    this.oauthRedirectUri = oauthRedirectUri;
  }

  public String getOauthAccessToken() {
    return oauthAccessToken;
  }

  public void setOauthAccessToken(String oauthAccessToken) {
    this.oauthAccessToken = oauthAccessToken;
  }

  public String getOauthRefreshToken() {
    return oauthRefreshToken;
  }

  public void setOauthRefreshToken(String oauthRefreshToken) {
    this.oauthRefreshToken = oauthRefreshToken;
  }

  public String getOauthInstanceUrl() {
    return oauthInstanceUrl;
  }

  public void setOauthInstanceUrl(String oauthInstanceUrl) {
    this.oauthInstanceUrl = oauthInstanceUrl;
  }

  public String getOauthJwtUsername() {
    return oauthJwtUsername;
  }

  public void setOauthJwtUsername(String oauthJwtUsername) {
    this.oauthJwtUsername = oauthJwtUsername;
  }

  public String getOauthJwtConsumerKey() {
    return oauthJwtConsumerKey;
  }

  public void setOauthJwtConsumerKey(String oauthJwtConsumerKey) {
    this.oauthJwtConsumerKey = oauthJwtConsumerKey;
  }

  public String getOauthJwtPrivateKey() {
    return oauthJwtPrivateKey;
  }

  public void setOauthJwtPrivateKey(String oauthJwtPrivateKey) {
    this.oauthJwtPrivateKey = oauthJwtPrivateKey;
  }

  public String getOauthJwtTokenEndpoint() {
    return oauthJwtTokenEndpoint;
  }

  public void setOauthJwtTokenEndpoint(String oauthJwtTokenEndpoint) {
    this.oauthJwtTokenEndpoint = oauthJwtTokenEndpoint;
  }

  public String getOauthApiVersion() {
    return oauthApiVersion;
  }

  public void setOauthApiVersion(String oauthApiVersion) {
    this.oauthApiVersion = oauthApiVersion;
  }

  /**
   * Validate that the private key is in an acceptable format for security
   *
   * @return true if the key appears to be encrypted, a variable, or valid PEM format
   */
  public boolean isPrivateKeySecure() {
    if (org.apache.hop.core.util.Utils.isEmpty(oauthJwtPrivateKey)) {
      return false;
    }

    // Check if it's a variable reference (recommended)
    if (oauthJwtPrivateKey.contains("${")) {
      return true;
    }

    // Check if it's encrypted by Hop (starts with "Encrypted")
    if (oauthJwtPrivateKey.startsWith("Encrypted ")) {
      return true;
    }

    // Check if it's a valid PEM format (at minimum)
    if (oauthJwtPrivateKey.contains("BEGIN PRIVATE KEY")
        && oauthJwtPrivateKey.contains("END PRIVATE KEY")) {
      return true;
    }

    return false;
  }
}
