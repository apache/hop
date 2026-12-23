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

package org.apache.hop.metadata.rest;

import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.rest.client.RestAuthType;
import org.apache.hop.metadata.rest.client.RestAuthenticator;
import org.apache.hop.metadata.rest.client.RestClientFactory;
import org.apache.hop.metadata.rest.client.RestClientSettings;
import org.apache.hop.metadata.rest.client.RestOAuth2Grant;

@Getter
@Setter
@HopMetadata(
    key = "rest-connection",
    legacyKeys = {"restconnection"},
    name = "i18n::RestConnection.name",
    description = "i18n::RestConnection.description",
    image = "rest.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/rest-connection.html",
    hopMetadataPropertyType = HopMetadataPropertyType.REST_CONNECTION,
    supportsGlobalReplace = true,
    classLoaderGroup = "rest")
// It is optional to disable SSL/TLS
@SuppressWarnings({"java:S5527", "java:S4830", "java:S4423"})
public class RestConnection extends HopMetadataBase implements IHopMetadata {

  private static final Class<?> PKG = RestConnection.class;
  public static final String BASIC = "Basic";
  public static final String API_KEY = "API Key";
  public static final String BEARER = "Bearer";
  public static final String OAUTH2 = "OAuth 2";

  private IVariables variables;

  private transient ILogChannel log;

  private ILogChannel getLog() {
    if (log == null) {
      log = new LogChannel("RestConnection");
    }
    return log;
  }

  @HopMetadataProperty(key = "base_url")
  private String baseUrl;

  @HopMetadataProperty(key = "test_url")
  private String testUrl;

  @HopMetadataProperty(key = "trustStoreFile")
  private String trustStoreFile;

  @HopMetadataProperty(key = "trustStorePassword", password = true)
  private String trustStorePassword;

  @HopMetadataProperty(key = "ignoreSsl")
  private boolean ignoreSsl;

  /** Connect timeout in milliseconds. Empty leaves it unlimited. */
  @HopMetadataProperty(key = "connect_timeout")
  private String connectTimeout;

  /** Read timeout in milliseconds. Empty leaves it unlimited. */
  @HopMetadataProperty(key = "read_timeout")
  private String readTimeout;

  /** Scheme used to reach the proxy itself, not the target. Empty means {@code http}. */
  @HopMetadataProperty(key = "proxy_scheme")
  private String proxyScheme;

  @HopMetadataProperty(key = "proxy_host")
  private String proxyHost;

  /** Proxy port. Empty defaults to 8080 for an http proxy and 443 for an https one. */
  @HopMetadataProperty(key = "proxy_port")
  private String proxyPort;

  @HopMetadataProperty(key = "proxy_username")
  private String proxyUsername;

  @HopMetadataProperty(key = "proxy_password", password = true)
  private String proxyPassword;

  /**
   * Hosts that bypass the proxy, in JDK {@code http.nonProxyHosts} syntax: entries separated by
   * {@code |} (commas and semicolons work too), each optionally using {@code *} as a wildcard, for
   * example {@code localhost|127.*|*.internal.example.com}.
   */
  @HopMetadataProperty(key = "non_proxy_hosts")
  private String nonProxyHosts;

  /**
   * Headers sent on every request made through this connection, the connection test included (issue
   * #9551). A header with the same name set on the request itself wins. Saved as JSON text: Hop
   * 2.20 and older garble a connection with a list they do not know, and skip a text value (issue
   * #10127).
   */
  @HopMetadataProperty(key = "headers", storeListAsJsonString = true)
  private List<RestConnectionHeader> headers = new ArrayList<>();

  @HopMetadataProperty(key = "auth_type")
  private String authType;

  // Basic auth
  @HopMetadataProperty(key = "username")
  private String username;

  @HopMetadataProperty(key = "password", password = true)
  private String password;

  /**
   * Wait for a 401 challenge before sending the Basic credentials, rather than sending them on the
   * first request.
   *
   * <p>Stored inverted on purpose. Deserialization sets an absent boolean key to false rather than
   * leaving a field initializer alone, so a connection saved before this option existed loads as
   * {@code false} — which has to mean preemptive, because that is what every REST call has always
   * done. Read it through {@link #isPreemptiveBasicAuth()}.
   */
  @HopMetadataProperty(key = "non_preemptive_basic_auth")
  private boolean nonPreemptiveBasicAuth;

  // Bearer auth
  @HopMetadataProperty(key = "bearer_token", password = true)
  private String bearerToken;

  // API auth
  @HopMetadataProperty(key = "auth_header_name")
  private String authorizationHeaderName;

  @HopMetadataProperty(key = "auth_header_prefix")
  private String authorizationPrefix;

  @HopMetadataProperty(key = "auth_header_value", password = true)
  private String authorizationHeaderValue;

  // Client certificate (KeyStore) fields
  // ---------------------------------------------------------------- OAuth 2 (issue #6595)

  @HopMetadataProperty(key = "oauth2_token_url")
  private String oauth2TokenUrl;

  @HopMetadataProperty(key = "oauth2_grant")
  private RestOAuth2Grant oauth2Grant = RestOAuth2Grant.CLIENT_CREDENTIALS;

  @HopMetadataProperty(key = "oauth2_client_id")
  private String oauth2ClientId;

  @HopMetadataProperty(key = "oauth2_client_secret", password = true)
  private String oauth2ClientSecret;

  @HopMetadataProperty(key = "oauth2_refresh_token", password = true)
  private String oauth2RefreshToken;

  @HopMetadataProperty(key = "oauth2_scope")
  private String oauth2Scope;

  @HopMetadataProperty(key = "oauth2_credentials_in_body")
  private boolean oauth2CredentialsInBody;

  @HopMetadataProperty(key = "oauth2_authorization_url")
  private String oauth2AuthorizationUrl;

  @HopMetadataProperty(key = "oauth2_redirect_uri")
  private String oauth2RedirectUri;

  @HopMetadataProperty(key = "keyStoreFile")
  private String keyStoreFile;

  @HopMetadataProperty(key = "keyStorePassword", password = true)
  private String keyStorePassword;

  @HopMetadataProperty(key = "keyStoreType")
  private String keyStoreType;

  @HopMetadataProperty(key = "keyPassword", password = true)
  private String keyPassword;

  @HopMetadataProperty(key = "certificateAlias")
  private String certificateAlias;

  /** Optional API pagination semantics (NONE by default). */
  @HopMetadataProperty(key = "pagination_type")
  private RestPaginationType paginationType = RestPaginationType.NONE;

  /**
   * Query parameter name used for cursor-based paging or page-number paging ({@link
   * #paginationType}).
   */
  @HopMetadataProperty(key = "page_param_name")
  private String pageParamName;

  @HopMetadataProperty(key = "offset_param_name")
  private String offsetParamName;

  @HopMetadataProperty(key = "limit_param_name")
  private String limitParamName;

  /** Default page size used with {@link RestPaginationType#OFFSET_LIMIT} when not overridden. */
  @HopMetadataProperty(key = "default_limit")
  private int defaultLimit;

  /** JsonPath against the JSON response body to read the next cursor token. */
  @HopMetadataProperty(key = "cursor_json_path")
  private String cursorJsonPath;

  /** XPath against the XML response body to read the next cursor token. */
  @HopMetadataProperty(key = "cursor_x_path")
  private String cursorXPath;

  /**
   * JsonPath against the JSON response body to read the next page URL ({@link
   * RestPaginationType#BODY_NEXT_URL}).
   */
  @HopMetadataProperty(key = "next_page_url_json_path")
  private String nextPageUrlJsonPath;

  /**
   * XPath against the XML response body to read the next page URL ({@link
   * RestPaginationType#BODY_NEXT_URL}).
   */
  @HopMetadataProperty(key = "next_page_url_x_path")
  private String nextPageUrlXPath;

  /**
   * Number of the first page requested with {@link RestPaginationType#PAGE_NUMBER}, for APIs that
   * count pages from zero. Empty means 1, which is what page-number paging has always started at. A
   * String so it can hold a variable.
   */
  @HopMetadataProperty(key = "first_page_number")
  private String firstPageNumber;

  /**
   * Query parameter that carries the page size with {@link RestPaginationType#PAGE_NUMBER}, sent
   * with {@link #defaultLimit} as its value. A key of its own rather than {@link #limitParamName}:
   * the editor keeps the fields of other paging types, so a page-number connection can still hold a
   * limit parameter from an earlier offset/limit setup, and reusing it would make such a connection
   * start sending a parameter it never sent before. Empty sends no page size.
   */
  @HopMetadataProperty(key = "page_size_param_name")
  private String pageSizeParamName;

  /**
   * JsonPath to the items in a page. When set, a page where it finds nothing ends {@link
   * RestPaginationType#PAGE_NUMBER}, {@link RestPaginationType#OFFSET_LIMIT} and {@link
   * RestPaginationType#CURSOR} paging, also when the response body itself is not empty (an envelope
   * such as {@code {"count":87,"list":[]}}). Empty keeps the old rule: the result split path, or
   * else an empty body.
   */
  @HopMetadataProperty(key = "items_json_path")
  private String itemsJsonPath;

  /** XPath to the items in a page, the XML counterpart of {@link #itemsJsonPath}. */
  @HopMetadataProperty(key = "items_x_path")
  private String itemsXPath;

  /**
   * JsonPath to the total number of items the API will return, for example {@code $.count}. Paging
   * stops once that many items were read, rather than after one more, empty, page.
   */
  @HopMetadataProperty(key = "total_count_json_path")
  private String totalCountJsonPath;

  /** XPath to the total number of items, the XML counterpart of {@link #totalCountJsonPath}. */
  @HopMetadataProperty(key = "total_count_x_path")
  private String totalCountXPath;

  public RestConnection(IVariables variables) {
    this.variables = variables;
  }

  /**
   * Translates this connection into the resolved settings needed to build an HTTP client. A
   * connection describes the whole client on its own: a transform that selects one contributes
   * nothing but the request.
   *
   * <p>The caller owns the resulting client: build one per transform copy with {@link
   * org.apache.hop.metadata.rest.client.RestClientFactory} and close it when the transform is
   * disposed, rather than one per request.
   */
  public RestClientSettings createClientSettings() throws HopException {
    normalizeAuthType();

    RestClientSettings settings = new RestClientSettings();

    // Only apply a timeout that is actually configured. An empty field resolves to -1, and Jersey
    // rejects a negative timeout; leaving the property unset keeps its default of 0 (infinite).
    int resolvedConnectTimeout = Const.toInt(resolve(connectTimeout), -1);
    if (resolvedConnectTimeout >= 0) {
      settings.setConnectTimeout(resolvedConnectTimeout);
    }
    int resolvedReadTimeout = Const.toInt(resolve(readTimeout), -1);
    if (resolvedReadTimeout >= 0) {
      settings.setReadTimeout(resolvedReadTimeout);
    }

    if (!Utils.isEmpty(proxyHost)) {
      settings.setProxyScheme(resolve(proxyScheme));
      settings.setProxyHost(resolve(proxyHost));
      int resolvedProxyPort = Const.toInt(resolve(proxyPort), -1);
      if (resolvedProxyPort > 0) {
        settings.setProxyPort(resolvedProxyPort);
      }
      settings.setProxyUsername(resolve(proxyUsername));
      settings.setProxyPassword(Encr.decryptPasswordOptionallyEncrypted(resolve(proxyPassword)));
      settings.setNonProxyHosts(resolve(nonProxyHosts));
    }

    settings.setStaticHeaders(resolveStaticHeaders());

    // Configure SSL if needed (client cert, trust store, or ignore SSL)
    if (needsSslConfiguration()) {
      try {
        settings.setSslContext(buildSslContext());
        getLog()
            .logDetailed(
                "SSL context built. ignoreSsl="
                    + ignoreSsl
                    + ", trustStoreFile="
                    + Const.NVL(trustStoreFile, "<empty>")
                    + ", keyStoreFile="
                    + Const.NVL(keyStoreFile, "<empty>"));

        // Set hostname verifier if ignoring SSL or using custom truststore
        if (ignoreSsl || !Utils.isEmpty(trustStoreFile)) {
          getLog().logDetailed("Enabling permissive hostname verifier.");
          settings.setPermissiveHostnameVerifier(true);
        }
      } catch (Exception e) {
        throw new HopException("Error configuring SSL for REST connection", e);
      }
    }

    // The credentials are bound to this connection's own base URL: a REST transform taking its URL
    // from an input field must not hand them to whatever host a row happens to name.
    settings.setAuthOrigin(resolve(baseUrl));
    if (isBasicAuthConfigured()) {
      settings.setAuthType(RestAuthType.BASIC);
      settings.setBasicUsername(resolve(username));
      settings.setBasicPassword(Encr.decryptPasswordOptionallyEncrypted(resolve(password)));
      settings.setBasicPreemptive(isPreemptiveBasicAuth());
    } else if (authTypeEquals(BEARER)) {
      settings.setAuthType(RestAuthType.BEARER);
      settings.setBearerToken(Encr.decryptPasswordOptionallyEncrypted(resolve(bearerToken)));
    } else if (authTypeEquals(OAUTH2)) {
      settings.setAuthType(RestAuthType.OAUTH2);
      settings.setOauth2TokenUrl(resolve(oauth2TokenUrl));
      settings.setOauth2Grant(
          oauth2Grant == null ? RestOAuth2Grant.CLIENT_CREDENTIALS : oauth2Grant);
      settings.setOauth2ClientId(resolve(oauth2ClientId));
      settings.setOauth2ClientSecret(
          Encr.decryptPasswordOptionallyEncrypted(resolve(oauth2ClientSecret)));
      settings.setOauth2RefreshToken(
          Encr.decryptPasswordOptionallyEncrypted(resolve(oauth2RefreshToken)));
      settings.setOauth2Scope(resolve(oauth2Scope));
      settings.setOauth2CredentialsInBody(oauth2CredentialsInBody);
      settings.setOauth2AuthorizationUrl(resolve(oauth2AuthorizationUrl));
      settings.setOauth2RedirectUri(resolve(oauth2RedirectUri));
    } else if (authTypeEquals(API_KEY)) {
      settings.setAuthType(RestAuthType.API_KEY);
      settings.setApiKeyHeaderName(resolve(authorizationHeaderName));
      settings.setApiKeyHeaderPrefix(resolve(authorizationPrefix));
      settings.setApiKeyHeaderValue(
          Encr.decryptPasswordOptionallyEncrypted(resolve(authorizationHeaderValue)));
    }
    return settings;
  }

  /** The static headers with their names and values resolved; nameless rows are skipped. */
  private Map<String, String> resolveStaticHeaders() {
    Map<String, String> resolved = new LinkedHashMap<>();
    if (headers == null) {
      return resolved;
    }
    for (RestConnectionHeader header : headers) {
      if (header == null) {
        continue;
      }
      String headerName = resolve(header.getName());
      if (Utils.isEmpty(headerName) || Utils.isEmpty(headerName.trim())) {
        continue;
      }
      resolved.put(
          headerName.trim(),
          Const.NVL(Encr.decryptPasswordOptionallyEncrypted(resolve(header.getValue())), ""));
    }
    return resolved;
  }

  /**
   * Applies this connection's authentication and static headers to the headers of one request.
   *
   * <p>The credentials are scoped to {@code url} rather than to the connection's base URL: this is
   * a one-shot call against an explicitly named URL, so asking for it is consent to authenticate
   * against it. Origin scoping exists for the transform's per-row path, where one client serves a
   * URL that changes underneath it.
   */
  public void applyAuthentication(Map<String, String> headers, String url) throws HopException {
    urlScopedAuthenticator(createClientSettings(), url).applyRequestHeaders(headers, url);
  }

  /** An authenticator for one request to an explicitly named URL: see applyAuthentication(). */
  private static RestAuthenticator urlScopedAuthenticator(RestClientSettings settings, String url) {
    return new RestAuthenticator(settings, url);
  }

  /** Backwards compatibility with early versions of this metadata type. */
  private void normalizeAuthType() {
    if (StringUtils.isEmpty(authType)) {
      if (!StringUtils.isEmpty(authorizationHeaderName)
          && !StringUtils.isEmpty(authorizationHeaderValue)) {
        authType = API_KEY;
      } else {
        authType = "No Auth";
      }
    }
  }

  private boolean isBasicAuthConfigured() {
    return authTypeEquals(BASIC)
        && !StringUtils.isEmpty(username)
        && !StringUtils.isEmpty(password);
  }

  /** Whether Basic credentials go out on the first request. See {@link #nonPreemptiveBasicAuth}. */
  public boolean isPreemptiveBasicAuth() {
    return !nonPreemptiveBasicAuth;
  }

  public void setPreemptiveBasicAuth(boolean preemptiveBasicAuth) {
    this.nonPreemptiveBasicAuth = !preemptiveBasicAuth;
  }

  private boolean authTypeEquals(String canonicalLabel) {
    return authType != null
        && canonicalLabel != null
        && authType.trim().equalsIgnoreCase(canonicalLabel.trim());
  }

  /**
   * Performs a GET against the URL with this connection's authentication and static headers,
   * returning the body. An OAuth 2 token the server rejects with a 401 is replaced and the request
   * sent once more (issue #9550).
   */
  public String getResponse(String url) throws HopException {
    RestClientSettings settings = createClientSettings();
    RestAuthenticator authenticator = urlScopedAuthenticator(settings, url);
    HttpUriRequestBase request = new HttpUriRequestBase("GET", URI.create(url));
    authenticator.applyTo(request, url);

    try (CloseableHttpClient httpClient =
        RestClientFactory.createClient(settings, authenticator, getLog())) {
      return httpClient.execute(
          request,
          response -> {
            if (response.getCode() != HttpStatus.SC_OK) {
              String hint =
                  response.getCode() == HttpStatus.SC_UNAUTHORIZED
                      ? authenticator.unauthorizedHint()
                      : null;
              String message =
                  BaseMessages.getString(
                      PKG, "RestConnection.Error.Status", url, String.valueOf(response.getCode()));
              throw new IOException(hint == null ? message : message + " " + hint);
            }
            HttpEntity entity = response.getEntity();
            return entity == null ? "" : EntityUtils.toString(entity);
          });
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "RestConnection.Error.Connecting", url), e);
    }
  }

  /**
   * Verifies connectivity using {@link #testUrl}. It goes through the same authenticator as a real
   * request, so a green test cannot mean anything other than that the credentials work.
   */
  public void testConnection() throws HopException {
    getResponse(resolve(testUrl));
  }

  /**
   * Resolves a URL against this connection's base URL: an absolute URL is taken as it stands, a
   * relative one is appended to the base with exactly one slash between the two.
   */
  public static String resolveAgainstBase(String base, String value) {
    String url = Const.NVL(value, "");
    if (Utils.isEmpty(base) || hasScheme(url)) {
      return url;
    }
    if (url.isEmpty()) {
      return base;
    }
    boolean baseEndsWithSlash = base.endsWith("/");
    boolean valueStartsWithSlash = url.startsWith("/");
    if (baseEndsWithSlash && valueStartsWithSlash) {
      return base + url.substring(1);
    }
    if (!baseEndsWithSlash && !valueStartsWithSlash) {
      return base + "/" + url;
    }
    return base + url;
  }

  /** True when the value is an absolute URL rather than a path to hang off the base URL. */
  private static boolean hasScheme(String url) {
    int separator = url.indexOf("://");
    if (separator <= 0) {
      return false;
    }
    // A scheme is ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ).
    if (!Character.isLetter(url.charAt(0))) {
      return false;
    }
    for (int i = 1; i < separator; i++) {
      char c = url.charAt(i);
      if (!Character.isLetterOrDigit(c) && c != '+' && c != '-' && c != '.') {
        return false;
      }
    }
    return true;
  }

  public RestConnection() {}

  public RestConnection(RestConnection connection) {
    super(connection);
    this.variables = connection.variables;
    this.baseUrl = connection.baseUrl;
    this.testUrl = connection.testUrl;
    this.trustStoreFile = connection.trustStoreFile;
    this.trustStorePassword = connection.trustStorePassword;
    this.ignoreSsl = connection.ignoreSsl;
    this.connectTimeout = connection.connectTimeout;
    this.readTimeout = connection.readTimeout;
    this.proxyScheme = connection.proxyScheme;
    this.proxyHost = connection.proxyHost;
    this.proxyPort = connection.proxyPort;
    this.proxyUsername = connection.proxyUsername;
    this.proxyPassword = connection.proxyPassword;
    this.nonProxyHosts = connection.nonProxyHosts;
    this.headers = new ArrayList<>();
    if (connection.headers != null) {
      connection.headers.forEach(header -> this.headers.add(new RestConnectionHeader(header)));
    }
    this.authType = connection.authType;
    this.username = connection.username;
    this.password = connection.password;
    this.nonPreemptiveBasicAuth = connection.nonPreemptiveBasicAuth;
    this.bearerToken = connection.bearerToken;
    this.authorizationHeaderName = connection.authorizationHeaderName;
    this.authorizationPrefix = connection.authorizationPrefix;
    this.authorizationHeaderValue = connection.authorizationHeaderValue;
    this.oauth2TokenUrl = connection.oauth2TokenUrl;
    this.oauth2Grant = connection.oauth2Grant;
    this.oauth2ClientId = connection.oauth2ClientId;
    this.oauth2ClientSecret = connection.oauth2ClientSecret;
    this.oauth2RefreshToken = connection.oauth2RefreshToken;
    this.oauth2Scope = connection.oauth2Scope;
    this.oauth2CredentialsInBody = connection.oauth2CredentialsInBody;
    this.oauth2AuthorizationUrl = connection.oauth2AuthorizationUrl;
    this.oauth2RedirectUri = connection.oauth2RedirectUri;
    this.keyStoreFile = connection.keyStoreFile;
    this.keyStorePassword = connection.keyStorePassword;
    this.keyStoreType = connection.keyStoreType;
    this.keyPassword = connection.keyPassword;
    this.certificateAlias = connection.certificateAlias;
    this.paginationType = connection.paginationType;
    this.pageParamName = connection.pageParamName;
    this.offsetParamName = connection.offsetParamName;
    this.limitParamName = connection.limitParamName;
    this.defaultLimit = connection.defaultLimit;
    this.cursorJsonPath = connection.cursorJsonPath;
    this.cursorXPath = connection.cursorXPath;
    this.nextPageUrlJsonPath = connection.nextPageUrlJsonPath;
    this.nextPageUrlXPath = connection.nextPageUrlXPath;
    this.firstPageNumber = connection.firstPageNumber;
    this.pageSizeParamName = connection.pageSizeParamName;
    this.itemsJsonPath = connection.itemsJsonPath;
    this.itemsXPath = connection.itemsXPath;
    this.totalCountJsonPath = connection.totalCountJsonPath;
    this.totalCountXPath = connection.totalCountXPath;
  }

  @Override
  public String toString() {
    return name == null ? super.toString() : name;
  }

  @Override
  public int hashCode() {
    return name == null ? super.hashCode() : name.hashCode();
  }

  @Override
  public boolean equals(Object object) {

    if (object == this) {
      return true;
    }
    if (!(object instanceof RestConnection)) {
      return false;
    }

    RestConnection connection = (RestConnection) object;

    return name != null && name.equalsIgnoreCase(connection.name);
  }

  /**
   * Gets name
   *
   * @return value of name
   */
  @Override
  public String getName() {
    return name;
  }

  /**
   * @param name The name to set
   */
  @Override
  public void setName(String name) {
    this.name = name;
  }

  /**
   * Determines if SSL configuration is needed
   *
   * @return true if SSL needs to be configured
   */
  private boolean needsSslConfiguration() {
    return ignoreSsl || !Utils.isEmpty(trustStoreFile) || !Utils.isEmpty(keyStoreFile);
  }

  /**
   * Builds SSL context with trust store and/or key store
   *
   * @return configured SSLContext
   * @throws Exception if SSL configuration fails
   */
  private javax.net.ssl.SSLContext buildSslContext() throws Exception {
    // "TLS" negotiates the best protocol the JVM and the server agree on. It used to ask for "SSL"
    // here, which on a modern JVM resolves to the same TLS implementation but reads as a request
    // for a protocol family that has been insecure for a decade.
    javax.net.ssl.SSLContext sslContext = javax.net.ssl.SSLContext.getInstance("TLS");

    // Load trust managers (for server certificate validation)
    // This will return trust-all managers if ignoreSsl=true
    TrustManager[] trustManagers = loadTrustManagers();

    // Load key managers (for client certificate authentication)
    // This will return null if no keystore is configured
    KeyManager[] keyManagers = loadKeyManagers();

    // Initialize SSL context with both managers
    sslContext.init(keyManagers, trustManagers, new java.security.SecureRandom());

    return sslContext;
  }

  /**
   * Loads trust managers for server certificate validation
   *
   * @return array of TrustManagers or null for default
   * @throws Exception if trust store loading fails
   */
  private TrustManager[] loadTrustManagers() throws Exception {
    // If ignoring SSL, create a trust-all manager
    if (ignoreSsl) {
      getLog().logDetailed("ignoreSsl=true -> using trust-all TrustManager.");
      return new TrustManager[] {
        new X509TrustManager() {
          @Override
          public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
          }

          @Override
          public void checkClientTrusted(X509Certificate[] certs, String authType) {
            // Trust all - do nothing
          }

          @Override
          public void checkServerTrusted(X509Certificate[] certs, String authType) {
            // Trust all - do nothing
          }
        }
      };
    }

    // If no trust store file specified, use system default
    if (Utils.isEmpty(trustStoreFile)) {
      getLog()
          .logDetailed("No trust store configured. Falling back to default system trust store.");
      // Use default system trust store
      return null;
    }

    // Load custom trust store
    String resolvedTrustStoreFile = resolve(trustStoreFile);
    getLog().logDetailed("Loading trust store from: " + resolvedTrustStoreFile);
    String resolvedTrustStorePassword =
        Encr.decryptPasswordOptionallyEncrypted(resolve(trustStorePassword));

    KeyStore trustStore = KeyStore.getInstance("JKS");
    try (FileInputStream fis = new FileInputStream(resolvedTrustStoreFile)) {
      trustStore.load(fis, resolvedTrustStorePassword.toCharArray());
      getLog().logDetailed("Trust store loaded successfully.");
    } catch (FileNotFoundException e) {
      throw new HopException("Trust store file not found: " + resolvedTrustStoreFile, e);
    } catch (Exception e) {
      throw new HopException(
          "Failed to load trust store from "
              + resolvedTrustStoreFile
              + ". Check file path and password.",
          e);
    }

    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(trustStore);

    return tmf.getTrustManagers();
  }

  /**
   * Loads key managers for client certificate authentication
   *
   * @return array of KeyManagers or null if no client certificate
   * @throws Exception if key store loading fails
   */
  private KeyManager[] loadKeyManagers() throws Exception {
    // If no key store file specified, no client certificate
    if (Utils.isEmpty(keyStoreFile)) {
      getLog().logDetailed("No key store configured. Skipping client certificate setup.");
      return null;
    }

    String resolvedKeyStoreFile = resolve(keyStoreFile);
    getLog()
        .logDetailed(
            "Loading key store from: "
                + resolvedKeyStoreFile
                + " (type="
                + Const.NVL(keyStoreType, "PKCS12")
                + ")");
    String resolvedKeyStorePassword =
        Encr.decryptPasswordOptionallyEncrypted(resolve(keyStorePassword));

    // Determine key store type (default to PKCS12 if not specified)
    String storeType = Utils.isEmpty(keyStoreType) ? "PKCS12" : resolve(keyStoreType);

    // Load key store
    KeyStore keyStore = KeyStore.getInstance(storeType);
    try (FileInputStream fis = new FileInputStream(resolvedKeyStoreFile)) {
      keyStore.load(fis, resolvedKeyStorePassword.toCharArray());
      getLog().logDetailed("Key store loaded successfully.");
    } catch (FileNotFoundException e) {
      throw new HopException("Key store file not found: " + resolvedKeyStoreFile, e);
    } catch (Exception e) {
      throw new HopException(
          "Failed to load key store from "
              + resolvedKeyStoreFile
              + ". Check file path, password, and key store type ("
              + storeType
              + ").",
          e);
    }

    // Initialize key manager factory
    KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());

    // Use separate key password if specified, otherwise use key store password
    char[] keyPass =
        Utils.isEmpty(keyPassword)
            ? resolvedKeyStorePassword.toCharArray()
            : Encr.decryptPasswordOptionallyEncrypted(resolve(keyPassword)).toCharArray();

    kmf.init(keyStore, keyPass);

    return kmf.getKeyManagers();
  }

  private String resolve(String value) {
    if (value == null) {
      return null;
    }
    if (variables != null) {
      return variables.resolve(value);
    }
    return value;
  }
}
