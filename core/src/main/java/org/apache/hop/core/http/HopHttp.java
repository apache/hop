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

import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

/**
 * Sends requests to a remote source with its credentials, the same way for every caller: the
 * marketplace, template catalogs and anything else that downloads from a configured source.
 */
public final class HopHttp {

  private HopHttp() {}

  public static HttpClient newClient() {
    return HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(30))
        .followRedirects(HttpClient.Redirect.NORMAL)
        .build();
  }

  /**
   * Send a GET, or a POST when {@code body} is not null, with the source's credentials. When the
   * server rejects credentials that came only from the environment, the request is sent once more
   * without them: environment credentials may be meant for another source, and public repositories
   * such as Maven Central answer unknown credentials with 401 instead of ignoring them. Credentials
   * set on the source's own entry are deliberate and are never dropped.
   *
   * @param authentication the credentials, or {@code null} for an anonymous request
   */
  public static <T> HttpResponse<T> send(
      HttpClient client,
      String url,
      String body,
      String contentType,
      Duration timeout,
      IHttpAuthentication authentication,
      HttpResponse.BodyHandler<T> handler)
      throws IOException, InterruptedException {
    HttpResponse<T> response =
        send(client, url, body, contentType, timeout, authentication, handler, true);
    if (isAuthFailure(response.statusCode())
        && authentication != null
        && authentication.credentialsFromEnvironmentOnly()) {
      close(response.body());
      response = send(client, url, body, contentType, timeout, authentication, handler, false);
    }
    return response;
  }

  private static <T> HttpResponse<T> send(
      HttpClient client,
      String url,
      String body,
      String contentType,
      Duration timeout,
      IHttpAuthentication authentication,
      HttpResponse.BodyHandler<T> handler,
      boolean withCredentials)
      throws IOException, InterruptedException {
    HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url)).timeout(timeout);
    if (body == null) {
      builder.GET();
    } else {
      builder.POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
      if (contentType != null) {
        builder.header("Content-Type", contentType);
      }
    }
    if (withCredentials) {
      applyAuth(builder, authentication);
    }
    return client.send(builder.build(), handler);
  }

  /**
   * Add the Authorization header the credentials call for: Bearer for a token, Basic otherwise.
   * Nothing is added when no credentials resolve.
   */
  public static void applyAuth(HttpRequest.Builder builder, IHttpAuthentication authentication) {
    if (authentication == null || !authentication.hasCredentials()) {
      return;
    }
    if (HttpCredentials.AUTH_TOKEN.equals(authentication.effectiveAuthType())) {
      builder.header("Authorization", "Bearer " + authentication.effectiveToken());
      return;
    }
    String credentials =
        authentication.effectiveUsername() + ":" + authentication.effectivePassword();
    builder.header(
        "Authorization",
        "Basic "
            + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
  }

  public static boolean isAuthFailure(int status) {
    return status == 401 || status == 403;
  }

  private static void close(Object body) {
    if (body instanceof Closeable closeable) {
      try {
        closeable.close();
      } catch (IOException ignored) {
        // best effort: the response is being discarded anyway
      }
    }
  }
}
