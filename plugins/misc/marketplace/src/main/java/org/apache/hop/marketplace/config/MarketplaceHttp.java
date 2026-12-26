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

package org.apache.hop.marketplace.config;

import java.io.IOException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.http.HopHttp;

/**
 * Single HTTP path for every marketplace request: catalog fetches, repository browsing, definition
 * imports and artifact downloads. Keeping them together means credentials are applied — and
 * recovered from — identically everywhere. Sending is done by {@link HopHttp}, which template
 * catalogs share; the explanations of authentication failures are the marketplace's own.
 */
public final class MarketplaceHttp {

  private static final String HTTPS_PREFIX = "https://";

  private MarketplaceHttp() {}

  public static HttpClient newClient() {
    return HopHttp.newClient();
  }

  /**
   * GET with the repository's credentials, retrying once anonymously when the server rejects
   * credentials that came only from the environment.
   *
   * <p>{@code HOP_MARKETPLACE_USERNAME} / {@code HOP_MARKETPLACE_PASSWORD} are global, so they are
   * offered to every repository including public ones. Maven Central and the ASF repository reject
   * unknown credentials with 401 rather than ignoring them, which otherwise makes a working
   * anonymous repository look broken as soon as any private repository is configured. Credentials
   * set explicitly on the repository are never dropped this way — those are deliberate.
   */
  public static <T> HttpResponse<T> send(
      HttpClient client,
      String url,
      Duration timeout,
      MarketplaceRepository repository,
      HttpResponse.BodyHandler<T> handler)
      throws IOException, InterruptedException {
    return HopHttp.send(client, url, null, null, timeout, repository, handler);
  }

  /** Authenticated GET returning the body as text. */
  public static String getText(
      HttpClient client, String url, MarketplaceRepository repository, String label)
      throws HopException {
    return text(client, url, null, null, repository, label);
  }

  /**
   * Authenticated POST returning the body as text. JFrog's AQL search is the one marketplace call
   * that is a POST; its credential handling and anonymous retry have to be identical to the GET
   * path, which is why it lives here rather than in the browser.
   */
  public static String postText(
      HttpClient client,
      String url,
      String body,
      String contentType,
      MarketplaceRepository repository,
      String label)
      throws HopException {
    return text(client, url, body, contentType, repository, label);
  }

  private static String text(
      HttpClient client,
      String url,
      String body,
      String contentType,
      MarketplaceRepository repository,
      String label)
      throws HopException {
    try {
      HttpResponse<String> response =
          HopHttp.send(
              client,
              url,
              body,
              contentType,
              Duration.ofSeconds(60),
              repository,
              HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() < 200 || response.statusCode() >= 300) {
        throw new HopException(
            label
                + " failed HTTP "
                + response.statusCode()
                + " for "
                + url
                + failureHint(response.statusCode(), repository));
      }
      return response.body();
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      throw new HopException(label + " failed for " + url, e);
    }
  }

  /**
   * Apply the repository's {@link MarketplaceRepository#effectiveAuthType() authentication type}.
   * Nothing is sent when the type is {@code none}, when it is unrecognised, or when the credentials
   * it needs do not resolve — {@link #authHint} explains which of those happened if the server then
   * answers 401.
   *
   * <p>Basic suits Nexus and Forgejo, which both accept an access token as the password. Bearer
   * suits JFrog Artifactory access tokens, which carry no username.
   */
  public static void applyAuth(HttpRequest.Builder builder, MarketplaceRepository repository) {
    HopHttp.applyAuth(builder, repository);
  }

  public static boolean isAuthFailure(int status) {
    return HopHttp.isAuthFailure(status);
  }

  /** Whether the address is https; the scheme is compared without case. */
  public static boolean isHttps(String url) {
    return url != null && url.regionMatches(true, 0, HTTPS_PREFIX, 0, HTTPS_PREFIX.length());
  }

  /**
   * Explains a failed request to a repository: an authentication failure, or a 404 that may be one.
   */
  public static String failureHint(int status, MarketplaceRepository repository) {
    return status == 404 ? notFoundHint(repository) : authHint(status, repository);
  }

  /**
   * Several repository servers answer 404 instead of 401 or 403 for a private repository, so as not
   * to give away that it exists. For the public default repositories a 404 only means that the file
   * is not there.
   */
  private static String notFoundHint(MarketplaceRepository repository) {
    if (repository == null || MarketplaceRepositoryDefinition.isPublicDefault(repository)) {
      return "";
    }
    String hint = ". A private repository can also answer 404 when you have no access to it";
    if (!repository.hasCredentials()) {
      return hint + nothingSentHint(repository);
    }
    return hint
        + (MarketplaceRepository.AUTH_TOKEN.equals(repository.effectiveAuthType())
            ? ". Check that the token"
            : ". Check that user '" + repository.effectiveUsername() + "'")
        + " has read access to this repository.";
  }

  /** Explains an auth failure in terms of what was actually sent. */
  public static String authHint(int status, MarketplaceRepository repository) {
    if (!isAuthFailure(status)) {
      return "";
    }
    if (repository == null) {
      return ". No credentials were sent. Enable anonymous read on the repository, or set"
          + " HOP_MARKETPLACE_USERNAME / HOP_MARKETPLACE_PASSWORD if it is private.";
    }
    if (!repository.hasCredentials()) {
      return nothingSentHint(repository);
    }
    boolean token = MarketplaceRepository.AUTH_TOKEN.equals(repository.effectiveAuthType());
    if (repository.credentialsFromEnvironmentOnly()) {
      if (token) {
        return ". An environment token was rejected, and an anonymous retry also failed. Set "
            + scopedVariables(repository, "_TOKEN")
            + " to a token with read access to this repository.";
      }
      return ". Environment credentials for user '"
          + repository.effectiveUsername()
          + "' were rejected, and an anonymous retry also failed. Set repository-specific"
          + " credentials with "
          + scopedVariables(repository, "_USERNAME / _PASSWORD")
          + " if this repository needs different ones.";
    }
    // Token auth ignores the username, so an unresolved one there is somebody else's problem.
    if (token
        ? unresolved(repository.effectiveToken())
        : unresolved(repository.effectiveUsername())
            || unresolved(repository.effectivePassword())) {
      return ". The credentials configured for this repository use a variable that is not set, so"
          + " the expression itself was sent as the credential. Define the variable, or set "
          + scopedVariables(repository, token ? "_TOKEN" : "_USERNAME / _PASSWORD")
          + " instead.";
    }
    if (token) {
      return ". A bearer token from the repository configuration was rejected; check the token and"
          + " that it grants read access to this repository.";
    }
    return ". Basic auth was sent as user '"
        + repository.effectiveUsername()
        + "' from the repository configuration; check that password.";
  }

  /**
   * Why no Authorization header went out. Anonymous is a valid configuration, so the useful part is
   * distinguishing "nothing is configured" from "an authType was chosen but cannot be satisfied" —
   * the second looks identical from the outside and is otherwise diagnosed by guesswork.
   */
  private static String nothingSentHint(MarketplaceRepository repository) {
    switch (repository.effectiveAuthType()) {
      case MarketplaceRepository.AUTH_NONE:
        if (MarketplaceRepository.AUTH_NONE.equalsIgnoreCase(
            StringUtils.trimToEmpty(repository.getAuthType()))) {
          return ". No credentials were sent because authType is 'none' for this repository. Remove"
              + " it, or set it to basic or token, to authenticate.";
        }
        return ". No credentials were sent. Enable anonymous read on the repository, or set "
            + (repository.isGlobalEnvironmentCredentials()
                ? "HOP_MARKETPLACE_USERNAME / HOP_MARKETPLACE_PASSWORD"
                : scopedVariables(repository, "_USERNAME / _PASSWORD"))
            + " if it is private.";
      case MarketplaceRepository.AUTH_BASIC:
        return ". No credentials were sent: authType is 'basic' but no "
            + (StringUtils.isBlank(repository.effectiveUsername()) ? "username" : "password")
            + " resolves for this repository. Set "
            + scopedVariables(repository, "_USERNAME / _PASSWORD")
            + ", or configure them on the repository.";
      case MarketplaceRepository.AUTH_TOKEN:
        return ". No credentials were sent: authType is 'token' but no token resolves for this"
            + " repository. Set "
            + scopedVariables(repository, "_TOKEN")
            + ", or put the token in the repository password field.";
      default:
        return ". No credentials were sent: authType '"
            + repository.getAuthType()
            + "' is not recognised. Use auto, none, basic or token.";
    }
  }

  /**
   * The {@code HOP_MARKETPLACE_<ID>_...} variables this repository actually reads, for a hint that
   * says to set them. A repository from an install spec whose id is reserved for another host reads
   * none, so the hint says to put them on its entry instead.
   */
  private static String scopedVariables(MarketplaceRepository repository, String suffixes) {
    String prefix = repository.credentialVariablePrefix();
    if (prefix == null) {
      return "the credentials on the repository entry in the install spec (HOP_MARKETPLACE_"
          + repository.environmentIdPrefix()
          + "_* is not read for this host, and the log says why)";
    }
    return "HOP_MARKETPLACE_" + prefix + suffixes;
  }

  /** A credential that still carries variable syntax never made it through resolution. */
  private static boolean unresolved(String credential) {
    return credential != null && (credential.contains("${") || credential.contains("#{"));
  }

  public static String enc(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8);
  }

  public static String str(Object value) {
    if (value == null) {
      return null;
    }
    String s = String.valueOf(value).trim();
    return s.isEmpty() ? null : s;
  }
}
