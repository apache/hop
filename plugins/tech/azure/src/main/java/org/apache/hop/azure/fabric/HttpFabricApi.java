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

package org.apache.hop.azure.fabric;

import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;

/**
 * {@link FabricApi} over HTTPS: the Livy API of a lakehouse ({@code
 * /v1/workspaces/{workspace}/lakehouses/{lakehouse}/livyapi/versions/2023-12-01/batches}), with a
 * Microsoft Entra token for the Fabric API.
 */
final class HttpFabricApi implements FabricApi {

  static final String API_BASE = "https://api.fabric.microsoft.com/v1";
  static final String LIVY_VERSION = "2023-12-01";

  private static final ObjectMapper JSON = new ObjectMapper();

  private final TokenCredential credential;
  private final String workspace;
  private final String lakehouse;
  private final String base;
  private final HttpClient http;

  HttpFabricApi(TokenCredential credential, String workspace, String lakehouse) {
    this(credential, workspace, lakehouse, API_BASE);
  }

  HttpFabricApi(TokenCredential credential, String workspace, String lakehouse, String base) {
    this.credential = credential;
    this.workspace = workspace;
    this.lakehouse = lakehouse;
    this.base = base;
    this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();
  }

  String batchesUrl() {
    return base
        + "/workspaces/"
        + workspace
        + "/lakehouses/"
        + lakehouse
        + "/livyapi/versions/"
        + LIVY_VERSION
        + "/batches";
  }

  @Override
  public String submitBatch(Map<String, Object> body) throws HopException {
    JsonNode answer;
    try {
      answer = send("POST", batchesUrl(), JSON.writeValueAsString(body));
    } catch (IOException e) {
      throw new HopException("Unable to write the Livy batch request", e);
    }
    JsonNode id = answer.get("id");
    if (id == null || id.isNull()) {
      throw new HopException("Fabric accepted the Livy batch without an id: " + answer);
    }
    return id.asText();
  }

  @Override
  public Batch getBatch(String id) throws HopException {
    return batch(send("GET", batchesUrl() + "/" + id, null));
  }

  static Batch batch(JsonNode node) {
    List<String> log = new ArrayList<>();
    JsonNode lines = node.get("log");
    if (lines != null && lines.isArray()) {
      lines.forEach(line -> log.add(line.asText()));
    }
    return new Batch(text(node, "id"), text(node, "state"), text(node, "appId"), log);
  }

  private static String text(JsonNode node, String field) {
    JsonNode value = node.get(field);
    return value == null || value.isNull() ? null : value.asText();
  }

  @Override
  public void deleteBatch(String id) throws HopException {
    send("DELETE", batchesUrl() + "/" + id, null);
  }

  @Override
  public List<String> workspaces() throws HopException {
    List<String> names = new ArrayList<>();
    JsonNode value = send("GET", base + "/workspaces", null).get("value");
    if (value != null && value.isArray()) {
      value.forEach(workspaceNode -> names.add(text(workspaceNode, "displayName")));
    }
    return names;
  }

  private JsonNode send(String method, String url, String body) throws HopException {
    String token;
    try {
      token =
          credential
              .getTokenSync(new TokenRequestContext().addScopes(FabricCredentials.API_SCOPE))
              .getToken();
    } catch (RuntimeException e) {
      throw new HopException("Unable to sign in to Microsoft Entra ID for Fabric", e);
    }
    HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofMinutes(2))
            .header("Authorization", "Bearer " + token)
            .header("Accept", "application/json");
    if (body == null) {
      request.method(method, HttpRequest.BodyPublishers.noBody());
    } else {
      request
          .header("Content-Type", "application/json")
          .method(method, HttpRequest.BodyPublishers.ofString(body));
    }
    HttpResponse<String> response;
    try {
      response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new HopException(method + " " + url + " failed: " + e.getMessage(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException(method + " " + url + " was interrupted", e);
    }
    if (response.statusCode() / 100 != 2) {
      throw new HopException(
          "Fabric answered "
              + method
              + " "
              + url
              + " with HTTP "
              + response.statusCode()
              + ": "
              + response.body());
    }
    String text = response.body();
    try {
      return text == null || text.isBlank() ? JSON.createObjectNode() : JSON.readTree(text);
    } catch (IOException e) {
      throw new HopException("Fabric answered with something other than JSON: " + text, e);
    }
  }

  @Override
  public void close() {
    http.close();
  }
}
