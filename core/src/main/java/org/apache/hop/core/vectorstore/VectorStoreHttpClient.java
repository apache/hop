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

package org.apache.hop.core.vectorstore;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.exception.HopException;

/**
 * Sends JSON requests to the REST API of a vector store. HTTP/1.1 only: on a plain http:// URL the
 * JDK client otherwise asks to upgrade to HTTP/2, which some servers answer with an error.
 */
public class VectorStoreHttpClient implements AutoCloseable {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final HttpClient client;
  private final String baseUrl;
  private final Map<String, String> headers;
  private final Duration timeout;

  /** The status code and the JSON body of a response. The body is null when it is empty. */
  public record Response(int status, JsonNode body) {
    public boolean isSuccessful() {
      return status >= 200 && status < 300;
    }
  }

  /**
   * @param baseUrl The URL the paths of the requests are added to, for example {@code
   *     http://localhost:6333}
   * @param headers Headers to send with every request, for example an API key
   * @param timeout The connect and request timeout
   */
  public VectorStoreHttpClient(String baseUrl, Map<String, String> headers, Duration timeout) {
    this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
    this.headers = new LinkedHashMap<>();
    if (headers != null) {
      // An API key read from a file or a secret often ends with a newline.
      headers.forEach((name, value) -> this.headers.put(name, value == null ? "" : value.strip()));
    }
    this.timeout = timeout;
    this.client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(timeout)
            // Not to another host, which would get the API key.
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
  }

  public String getBaseUrl() {
    return baseUrl;
  }

  public static ObjectMapper getMapper() {
    return MAPPER;
  }

  /** A path segment, for example a collection name, encoded for a URL. */
  public static String encode(String segment) {
    return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /**
   * Send a request and return the response, whatever its status code.
   *
   * @param method GET, POST, PUT, PATCH or DELETE
   * @param path The path after the base URL, starting with /
   * @param body The body, serialized to JSON, or null for none
   * @throws HopException when the server can't be reached or doesn't answer with JSON
   */
  public Response send(String method, String path, Object body) throws HopException {
    String url = baseUrl + path;
    URI uri;
    try {
      uri = URI.create(url);
    } catch (IllegalArgumentException e) {
      throw new HopException("'" + baseUrl + "' is not a valid URL: " + e.getMessage(), e);
    }
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(uri).timeout(timeout).header("Accept", "application/json");
    for (Map.Entry<String, String> header : headers.entrySet()) {
      try {
        builder.header(header.getKey(), header.getValue());
      } catch (IllegalArgumentException e) {
        // Not chained: the message of the JDK holds the value, often an API key.
        throw new HopException(
            "The value of HTTP header '"
                + header.getKey()
                + "' has a character a header can't hold: check the API key");
      }
    }
    if (body == null) {
      builder.method(method, HttpRequest.BodyPublishers.noBody());
    } else {
      try {
        builder.header("Content-Type", "application/json");
        builder.method(
            method, HttpRequest.BodyPublishers.ofByteArray(MAPPER.writeValueAsBytes(body)));
      } catch (JsonProcessingException e) {
        throw new HopException("Unable to write the request to " + url + " as JSON", e);
      }
    }
    HttpResponse<byte[]> response;
    try {
      response = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    } catch (IOException e) {
      throw new HopException("Unable to reach " + url + ": " + e.getMessage(), e);
    } catch (IllegalArgumentException e) {
      throw new HopException("Unable to send a request to " + url + ": " + e.getMessage(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Interrupted while waiting for " + url, e);
    }
    byte[] bytes = response.body();
    JsonNode json = null;
    if (bytes != null && bytes.length > 0) {
      try {
        json = MAPPER.readTree(bytes);
      } catch (IOException e) {
        String text = new String(bytes, StandardCharsets.UTF_8);
        throw new HopException(
            method
                + " "
                + url
                + " answered "
                + response.statusCode()
                + " without JSON: "
                + (text.length() > 300 ? text.substring(0, 300) + "..." : text));
      }
    }
    return new Response(response.statusCode(), json);
  }

  /** Stops the threads of the underlying HTTP client. */
  @Override
  public void close() {
    client.close();
  }
}
