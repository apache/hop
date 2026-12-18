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

package org.apache.hop.core.http;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Locale;
import java.util.function.UnaryOperator;
import org.apache.commons.lang3.StringUtils;

/**
 * The credentials of one remote source (a marketplace repository, a template catalog, ...) and the
 * rules that decide which of them a request carries.
 *
 * <p>Credentials are looked up most specific first: the values on the source's own entry, then the
 * source-scoped environment variables {@code <PREFIX>_<ID>_USERNAME} / {@code _USER} / {@code
 * _PASSWORD} / {@code _TOKEN}, then, when the source takes them, the global {@code
 * <PREFIX>_USERNAME} / {@code _USER} / {@code _PASSWORD}. Username and password are resolved
 * separately, so the two halves can come from different levels, but the scoped variables of two
 * different ids are never combined.
 *
 * <p>Values on the entry may be variables or variable resolver expressions; they are resolved at
 * use through {@link HttpSecrets#resolve(String)}.
 *
 * <p>This is a value object built for each use: it is never serialized.
 */
public final class HttpCredentials implements IHttpAuthentication {

  /**
   * Pick the scheme from what is configured: Basic when both parts resolve, anonymous otherwise.
   */
  public static final String AUTH_AUTO = "auto";

  /** Never send credentials, even when the global variables are set. */
  public static final String AUTH_NONE = "none";

  /** HTTP Basic with username and password. */
  public static final String AUTH_BASIC = "basic";

  /** Bearer token; the password holds the token and the username is unused. */
  public static final String AUTH_TOKEN = "token";

  private static final List<String> SCOPED_SUFFIXES =
      List.of("USERNAME", "USER", "PASSWORD", "TOKEN");

  /** Environment lookup, replaceable in tests. */
  private static UnaryOperator<String> environment = System::getenv;

  private final String variablePrefix;
  private final String id;
  private final String username;
  private final String password;
  private final String authType;
  private final boolean globalEnvironmentCredentials;
  private final List<String> environmentCredentialIds;

  /**
   * @param variablePrefix the prefix of the environment variables, e.g. {@code HOP_MARKETPLACE}
   * @param id the source id, which names its scoped variables
   * @param username the username on the entry, may be a variable expression
   * @param password the password or token on the entry, may be a variable expression
   * @param authType {@link #AUTH_AUTO}, {@link #AUTH_NONE}, {@link #AUTH_BASIC} or {@link
   *     #AUTH_TOKEN}; blank means auto
   * @param globalEnvironmentCredentials whether the global {@code <PREFIX>_USERNAME} / {@code
   *     _PASSWORD} pair applies
   * @param environmentCredentialIds the ids whose scoped variables may supply the credentials, most
   *     specific first; {@code null} means the source's own id, an empty list means none
   */
  public HttpCredentials(
      String variablePrefix,
      String id,
      String username,
      String password,
      String authType,
      boolean globalEnvironmentCredentials,
      List<String> environmentCredentialIds) {
    this.variablePrefix = variablePrefix;
    this.id = id;
    this.username = username;
    this.password = password;
    this.authType = authType;
    this.globalEnvironmentCredentials = globalEnvironmentCredentials;
    this.environmentCredentialIds = environmentCredentialIds;
  }

  public static void setEnvironmentForTesting(UnaryOperator<String> lookup) {
    environment = lookup == null ? System::getenv : lookup;
  }

  /**
   * An environment variable through the same lookup as the credentials; null when unset or blank.
   */
  public static String environmentVariable(String name) {
    return name == null ? null : StringUtils.trimToNull(environment.apply(name));
  }

  /**
   * The variable prefix of an id, e.g. {@code LOCAL_NEXUS} for {@code local-nexus}; empty for
   * blank.
   */
  public static String environmentIdPrefix(String sourceId) {
    if (StringUtils.isBlank(sourceId)) {
      return "";
    }
    return sourceId.trim().toUpperCase(Locale.ROOT).replaceAll("[^A-Z0-9]", "_");
  }

  /** True when any {@code <PREFIX>_<ID>_*} credential variable is set for {@code sourceId}. */
  public static boolean hasScopedEnvironmentVariables(String variablePrefix, String sourceId) {
    String prefix = environmentIdPrefix(sourceId);
    if (StringUtils.isBlank(prefix)) {
      return false;
    }
    for (String suffix : SCOPED_SUFFIXES) {
      if (environmentVariable(variablePrefix + "_" + prefix + "_" + suffix) != null) {
        return true;
      }
    }
    return false;
  }

  /**
   * Scheme, host and port of a URL, lower-cased and with the default port of the scheme made
   * explicit: the identity a credential belongs to. {@code null} for a blank, relative or
   * unparseable URL. The path is left out: several sources on one server share one set of
   * credentials.
   */
  public static String originOf(String url) {
    if (StringUtils.isBlank(url)) {
      return null;
    }
    try {
      URI uri = new URI(url.trim());
      String scheme = uri.getScheme();
      String host = uri.getHost();
      if (StringUtils.isAnyBlank(scheme, host)) {
        return null;
      }
      scheme = scheme.toLowerCase(Locale.ROOT);
      int port = uri.getPort() < 0 ? defaultPort(scheme) : uri.getPort();
      return scheme + "://" + host.toLowerCase(Locale.ROOT) + (port < 0 ? "" : ":" + port);
    } catch (URISyntaxException e) {
      return null;
    }
  }

  /**
   * True when both URLs have the same scheme, host and port. An unparseable URL on either side is
   * never a match: no origin means no credentials rather than a guess.
   */
  public static boolean sameOrigin(String url, String otherUrl) {
    String mine = originOf(url);
    return mine != null && mine.equals(originOf(otherUrl));
  }

  private static int defaultPort(String scheme) {
    return switch (scheme) {
      case "https" -> 443;
      case "http" -> 80;
      default -> -1;
    };
  }

  private String globalEnv(String suffix) {
    return globalEnvironmentCredentials ? environmentVariable(variablePrefix + "_" + suffix) : null;
  }

  private String scopedEnv(String suffix) {
    String prefix = scopedEnvironmentPrefix();
    return prefix == null
        ? null
        : environmentVariable(variablePrefix + "_" + prefix + "_" + suffix);
  }

  /**
   * The id prefix whose scoped variables apply: the first of the credential ids with any of them
   * set, so the scoped variables of two different ids are never combined. {@code null} when none
   * applies.
   */
  private String scopedEnvironmentPrefix() {
    for (String candidate : environmentCredentialIdsOrOwn()) {
      if (hasScopedEnvironmentVariables(variablePrefix, candidate)) {
        return environmentIdPrefix(candidate);
      }
    }
    return null;
  }

  private List<String> environmentCredentialIdsOrOwn() {
    return environmentCredentialIds == null
        ? List.of(StringUtils.defaultString(id))
        : environmentCredentialIds;
  }

  /**
   * The id prefix an error message should tell the user to set scoped variables for: the most
   * specific id this source reads them for. {@code null} when it reads none.
   */
  public String credentialVariablePrefix() {
    for (String candidate : environmentCredentialIdsOrOwn()) {
      String prefix = environmentIdPrefix(candidate);
      if (StringUtils.isNotBlank(prefix)) {
        return prefix;
      }
    }
    return null;
  }

  /**
   * True when credentials are set anywhere for this source. Nothing is resolved, so this never
   * calls a variable resolver or secret manager, and a value that resolves to nothing still counts.
   */
  public boolean hasCredentialsConfigured() {
    if (AUTH_NONE.equalsIgnoreCase(StringUtils.trimToEmpty(authType))) {
      return false;
    }
    return StringUtils.isNotBlank(username)
        || StringUtils.isNotBlank(password)
        || scopedEnvironmentPrefix() != null
        || globalEnv("USERNAME") != null
        || globalEnv("USER") != null
        || globalEnv("PASSWORD") != null;
  }

  @Override
  public String effectiveUsername() {
    if (StringUtils.isNotBlank(username)) {
      return HttpSecrets.resolve(username);
    }
    return firstNonBlank(
        scopedEnv("USERNAME"), scopedEnv("USER"), globalEnv("USERNAME"), globalEnv("USER"));
  }

  @Override
  public String effectivePassword() {
    if (StringUtils.isNotBlank(password)) {
      return HttpSecrets.resolve(password);
    }
    return firstNonBlank(scopedEnv("PASSWORD"), scopedEnv("TOKEN"), globalEnv("PASSWORD"));
  }

  /**
   * The bearer token, which is the same secret as {@link #effectivePassword()}. There is no global
   * token variable: a token belongs to one source rather than to all of them.
   */
  @Override
  public String effectiveToken() {
    return effectivePassword();
  }

  /**
   * True when the credentials came from the environment rather than from the entry. Those are not
   * necessarily meant for this source, so a server that rejects them is retried anonymously.
   */
  @Override
  public boolean credentialsFromEnvironmentOnly() {
    return StringUtils.isAllBlank(username, password) && hasCredentials();
  }

  /**
   * The resolved scheme. An explicit auth type is returned as configured, even when the credentials
   * it needs are missing, so an error can say what was asked for. {@code auto} resolves to Basic
   * when a username and password both resolve, and to none otherwise; it never selects a token.
   */
  @Override
  public String effectiveAuthType() {
    if (StringUtils.isNotBlank(authType) && !AUTH_AUTO.equalsIgnoreCase(authType.trim())) {
      return authType.trim().toLowerCase(Locale.ROOT);
    }
    return StringUtils.isNotBlank(effectiveUsername())
            && StringUtils.isNotBlank(effectivePassword())
        ? AUTH_BASIC
        : AUTH_NONE;
  }

  /**
   * True when a request will carry an Authorization header: the scheme authenticates and everything
   * it needs resolves. An unrecognised auth type sends nothing.
   */
  @Override
  public boolean hasCredentials() {
    return switch (effectiveAuthType()) {
      case AUTH_BASIC ->
          StringUtils.isNotBlank(effectiveUsername())
              && StringUtils.isNotBlank(effectivePassword());
      case AUTH_TOKEN -> StringUtils.isNotBlank(effectiveToken());
      default -> false;
    };
  }

  private static String firstNonBlank(String... values) {
    for (String v : values) {
      if (StringUtils.isNotBlank(v)) {
        return v;
      }
    }
    return null;
  }
}
