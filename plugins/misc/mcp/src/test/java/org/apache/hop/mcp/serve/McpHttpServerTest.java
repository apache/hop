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

package org.apache.hop.mcp.serve;

import static org.apache.hop.mcp.serve.McpTestAuthorizationServer.AUDIENCE;
import static org.apache.hop.mcp.serve.McpTestAuthorizationServer.ISSUER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpIds;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Talks to {@link McpHttpServer} as a remote MCP client does, with and without access tokens. */
class McpHttpServerTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String DUMMY_TYPE = McpIds.runtimeNode(McpIds.LABEL_TRANSFORM_TYPE, "Dummy");
  private static final String CHALLENGE =
      "Bearer resource_metadata=\"https://hop.example.com/.well-known/oauth-protected-resource/mcp\"";

  private static McpTestAuthorizationServer authorization;

  // Over plain http:// the JDK client asks to upgrade to HTTP/2 unless told not to.
  private final HttpClient client =
      HttpClient.newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(10))
          .build();

  @TempDir Path tempDir;

  private IMcpKnowledgeStoreConnection connection;
  private McpReadTools readTools;
  private McpHttpServer server;
  private int requestId;

  @BeforeAll
  static void beforeAll() throws Exception {
    McpTestEnvironment.init();
    authorization = new McpTestAuthorizationServer();
  }

  @AfterAll
  static void afterAll() {
    authorization.close();
  }

  @BeforeEach
  void setUp() throws HopException {
    SqliteMcpKnowledgeStore store = new SqliteMcpKnowledgeStore();
    store.setFilename(tempDir.resolve("store.db").toString());
    connection = store.connect(LogChannel.GENERAL, new Variables(), null);
    connection.initialize();
    connection.write(
        List.of(
            new HarvestSource(
                "runtime:dummy",
                List.of(
                    new HarvestNode(
                        DUMMY_TYPE,
                        null,
                        McpIds.LABEL_TRANSFORM_TYPE,
                        "Dummy (do nothing)",
                        "runtime:dummy",
                        Map.of("category", "Flow"),
                        "Does nothing")),
                List.of())),
        List.of());
    readTools =
        new McpReadTools(
            connection, null, new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS));
  }

  @AfterEach
  void tearDown() throws HopException {
    if (server != null) {
      server.close();
    }
    connection.close();
  }

  private void start(boolean read) throws Exception {
    server =
        new McpHttpServer(
            LogChannel.GENERAL,
            new McpHttpSettings(
                "127.0.0.1", 0, URI.create(AUDIENCE), ISSUER, AUDIENCE, authorization.jwksUrl()),
            new McpTokenVerifier(ISSUER, AUDIENCE, authorization.jwksUrl()));
    Map<McpScope, List<SyncToolSpecification>> tools =
        read ? Map.of(McpScope.READ, readTools.specifications(server.getJsonMapper())) : Map.of();
    server.start(
        tools,
        McpStdioServer.instructions(null, tools.values().stream().flatMap(List::stream).toList()));
  }

  private HttpResponse<String> post(String authorization, String method, ObjectNode params)
      throws Exception {
    return post(authorization, method, params, null);
  }

  private HttpResponse<String> post(
      String authorization, String method, ObjectNode params, String origin) throws Exception {
    ObjectNode message = JSON.createObjectNode();
    message.put("jsonrpc", "2.0");
    message.put("id", ++requestId);
    message.put("method", method);
    message.set("params", params == null ? JSON.createObjectNode() : params);
    HttpRequest.Builder request =
        HttpRequest.newBuilder(server.getLocalUrl())
            .timeout(Duration.ofSeconds(20))
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream")
            .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(message)));
    if (authorization != null) {
      request.header("Authorization", authorization);
    }
    if (origin != null) {
      request.header("Origin", origin);
    }
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  private static ObjectNode initializeParams() {
    ObjectNode params = JSON.createObjectNode();
    params.put("protocolVersion", "2025-06-18");
    params.set("capabilities", JSON.createObjectNode());
    params.set("clientInfo", JSON.createObjectNode().put("name", "test").put("version", "1"));
    return params;
  }

  private static JsonNode result(HttpResponse<String> response) throws Exception {
    assertEquals(200, response.statusCode(), response.body());
    JsonNode message = JSON.readTree(response.body());
    assertFalse(message.has("error"), response.body());
    return message.get("result");
  }

  private static String challenge(HttpResponse<String> response) {
    return response.headers().firstValue("WWW-Authenticate").orElse("");
  }

  @Test
  void withoutATokenTheClientIsToldWhereToGetOne() throws Exception {
    start(true);

    HttpResponse<String> response = post(null, "initialize", initializeParams());

    assertEquals(401, response.statusCode());
    assertEquals(CHALLENGE + ", scope=\"hop.read\"", challenge(response));
    // Another kind of credentials is no token either.
    HttpResponse<String> basic = post("Basic YWxpY2U6c2VjcmV0", "initialize", initializeParams());
    assertEquals(401, basic.statusCode());
    assertEquals(CHALLENGE + ", scope=\"hop.read\"", challenge(basic));
  }

  @Test
  void aTokenHopDoesntTrustIsRefused() throws Exception {
    start(true);
    String expired =
        authorization.token(c -> c.claim("scope", "hop.read").expirationTime(new Date(0)));

    for (String token : List.of("not-a-token", expired)) {
      HttpResponse<String> response = post("Bearer " + token, "initialize", initializeParams());

      assertEquals(401, response.statusCode());
      assertEquals(
          CHALLENGE + ", error=\"invalid_token\", scope=\"hop.read\"", challenge(response));
    }
  }

  @Test
  void aTokenWithoutAScopeHopOffersIsForbidden() throws Exception {
    start(true);

    HttpResponse<String> response =
        post("Bearer " + authorization.token("openid profile"), "initialize", initializeParams());

    assertEquals(403, response.statusCode());
    assertEquals(
        CHALLENGE + ", error=\"insufficient_scope\", scope=\"hop.read\"", challenge(response));
  }

  @Test
  void withoutScopesConfiguredNoTokenIsEnough() throws Exception {
    start(false);

    HttpResponse<String> response =
        post("Bearer " + authorization.token("hop.read"), "initialize", initializeParams());

    assertEquals(403, response.statusCode());
    assertEquals(CHALLENGE + ", error=\"insufficient_scope\"", challenge(response));
  }

  @Test
  void aReaderListsAndCallsTheReadTools() throws Exception {
    start(true);
    String bearer = "Bearer " + authorization.token("openid hop.read");

    JsonNode initialized = result(post(bearer, "initialize", initializeParams()));
    assertEquals(McpStdioServer.SERVER_NAME, initialized.path("serverInfo").path("name").asText());

    List<String> names = new ArrayList<>();
    result(post(bearer, "tools/list", null))
        .path("tools")
        .forEach(tool -> names.add(tool.path("name").asText()));
    assertEquals(
        List.of(McpReadTools.LIST_NODES, McpReadTools.GET_NODE, McpReadTools.SEARCH_NODES), names);

    ObjectNode params = JSON.createObjectNode();
    params.put("name", McpReadTools.GET_NODE);
    params.set("arguments", JSON.createObjectNode().put("id", DUMMY_TYPE));
    JsonNode called = result(post(bearer, "tools/call", params));
    assertFalse(called.path("isError").asBoolean(), called.toString());
    assertTrue(called.toString().contains("Dummy (do nothing)"), called.toString());
  }

  @Test
  void requestsFromWebPagesAreRefused() throws Exception {
    start(true);

    HttpResponse<String> response =
        post(
            "Bearer " + authorization.token("hop.read"),
            "initialize",
            initializeParams(),
            "https://evil.example.com");

    assertEquals(403, response.statusCode());
  }

  @Test
  void theMetadataNamesTheAuthorizationServer() throws Exception {
    start(true);
    URI local = server.getLocalUrl();

    for (String path :
        List.of(
            "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-protected-resource")) {
      HttpResponse<String> response =
          client.send(
              HttpRequest.newBuilder(local.resolve(path)).GET().build(),
              HttpResponse.BodyHandlers.ofString());

      assertEquals(200, response.statusCode(), path);
      JsonNode metadata = JSON.readTree(response.body());
      assertEquals(AUDIENCE, metadata.path("resource").asText());
      assertEquals(ISSUER, metadata.path("authorization_servers").path(0).asText());
      assertEquals(1, metadata.path("scopes_supported").size());
      assertEquals("hop.read", metadata.path("scopes_supported").path(0).asText());
      assertEquals("header", metadata.path("bearer_methods_supported").path(0).asText());
    }
  }

  @Test
  void aToolNeedsItsScopeAlsoWhenCalledByName() throws Exception {
    start(true);
    SyncToolSpecification getNode =
        readTools.specifications(server.getJsonMapper()).stream()
            .filter(tool -> tool.tool().name().equals(McpReadTools.GET_NODE))
            .findFirst()
            .orElseThrow();
    CallToolRequest request =
        CallToolRequest.builder()
            .name(McpReadTools.GET_NODE)
            .arguments(Map.of("id", DUMMY_TYPE))
            .build();

    for (McpTransportContext context :
        List.of(
            McpTransportContext.EMPTY,
            McpTransportContext.create(
                Map.of(McpHttpServer.CALLER, new McpCaller("mallory", Set.of()))))) {
      CallToolResult result = server.call(McpScope.READ, getNode, context, request);

      assertTrue(result.isError());
      assertEquals(
          "The tool get_node needs an access token with the scope 'hop.read'",
          ((TextContent) result.content().get(0)).text());
    }
    CallToolResult allowed =
        server.call(
            McpScope.READ,
            getNode,
            McpTransportContext.create(
                Map.of(McpHttpServer.CALLER, new McpCaller("alice", Set.of(McpScope.READ)))),
            request);
    assertFalse(Boolean.TRUE.equals(allowed.isError()));
  }
}
