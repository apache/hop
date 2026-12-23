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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpIds;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Talks to {@link McpStdioServer} as an MCP client does: JSON-RPC, one message per line. */
class McpStdioServerTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final long TIMEOUT_MS = 20_000;

  private static final String DUMMY_TYPE = McpIds.runtimeNode(McpIds.LABEL_TRANSFORM_TYPE, "Dummy");
  private static final String SALES_PIPELINE =
      McpIds.fileNode(McpIds.LABEL_PIPELINE, "sales", "load.hpl");
  private static final String SALES_TRANSFORM =
      McpIds.partNode(McpIds.LABEL_TRANSFORM, "sales", "load.hpl", "Read");
  private static final String SALES_PASSWORD = McpIds.variableNode("sales", "DB_PASSWORD");
  private static final String HR_PIPELINE =
      McpIds.fileNode(McpIds.LABEL_PIPELINE, "hr", "salaries.hpl");
  private static final String HR_TRANSFORM =
      McpIds.partNode(McpIds.LABEL_TRANSFORM, "hr", "salaries.hpl", "Read");

  @TempDir Path tempDir;

  private IMcpKnowledgeStoreConnection connection;
  private McpConfiguration configuration;
  private McpProposeTools proposeTools;
  private McpApplyTools applyTools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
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
                List.of()),
            new HarvestSource(
                "sales:load",
                "sales",
                List.of(
                    node(SALES_PIPELINE, "sales", McpIds.LABEL_PIPELINE, "load", "Loads sales"),
                    node(SALES_TRANSFORM, "sales", McpIds.LABEL_TRANSFORM, "Read", null)),
                List.of(
                    new HarvestEdge(SALES_PIPELINE, McpIds.EDGE_CONTAINS, SALES_TRANSFORM),
                    new HarvestEdge(SALES_TRANSFORM, McpIds.EDGE_IS_A, DUMMY_TYPE),
                    new HarvestEdge(SALES_PIPELINE, McpIds.EDGE_USES_VARIABLE, SALES_PASSWORD))),
            new HarvestSource(
                "sales:variables",
                "sales",
                List.of(
                    node(
                        SALES_PASSWORD,
                        "sales",
                        McpIds.LABEL_VARIABLE,
                        "DB_PASSWORD",
                        "Was hunter2 until May")),
                List.of()),
            new HarvestSource(
                "hr:salaries",
                "hr",
                List.of(
                    node(HR_PIPELINE, "hr", McpIds.LABEL_PIPELINE, "salaries", "Loads salaries"),
                    node(HR_TRANSFORM, "hr", McpIds.LABEL_TRANSFORM, "Read", null)),
                List.of(new HarvestEdge(HR_TRANSFORM, McpIds.EDGE_IS_A, DUMMY_TYPE)))),
        List.of());
    configuration = new McpConfiguration();
  }

  @AfterEach
  void tearDown() throws HopException {
    connection.close();
  }

  private static HarvestNode node(
      String id, String project, String label, String name, String description) {
    return new HarvestNode(id, project, label, name, id, Map.of(), description);
  }

  @Test
  void toolsListReturnsTheReadTools() throws Exception {
    try (Client client = new Client("sales")) {
      JsonNode tools = client.request("tools/list", JSON.createObjectNode()).path("tools");

      List<String> names = new ArrayList<>();
      tools.forEach(tool -> names.add(tool.path("name").asText()));
      assertEquals(
          List.of(
              McpReadTools.LIST_NODES,
              McpReadTools.GET_NODE,
              McpReadTools.SEARCH_NODES,
              McpComponentTools.GET_COMPONENT_SCHEMA),
          names);
      tools.forEach(
          tool ->
              assertTrue(
                  tool.path("annotations").path("readOnlyHint").asBoolean(), names::toString));
    }
  }

  @Test
  void noToolsOutsideTheConfiguredScopes() throws Exception {
    configuration.setReadScope(false);
    // Offered, but the configuration doesn't allow the propose scope
    proposeTools =
        new McpProposeTools(
            tempDir.toString(),
            null,
            new Variables(),
            new MemoryMetadataProvider(),
            new McpRedactor(configuration.getRedactPatterns()),
            new McpProposals(null));
    try (Client client = new Client("sales")) {
      assertEquals(0, client.request("tools/list", JSON.createObjectNode()).path("tools").size());
    }
  }

  @Test
  void theProposeScopeProposesAChange() throws Exception {
    Path home = tempDir.resolve("project");
    Files.createDirectories(home);
    IVariables variables = new Variables();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    pipelineMeta.addTransform(new TransformMeta("Dummy", "Read", new DummyMeta()));
    Files.writeString(home.resolve("load.hpl"), pipelineMeta.getXml(variables));
    configuration.setProposeScope(true);
    proposeTools =
        new McpProposeTools(
            home.toString(),
            null,
            variables,
            new MemoryMetadataProvider(),
            new McpRedactor(configuration.getRedactPatterns()),
            new McpProposals(null));

    try (Client client = new Client("sales")) {
      JsonNode tools = client.request("tools/list", JSON.createObjectNode()).path("tools");
      Map<String, Boolean> readOnly = new LinkedHashMap<>();
      tools.forEach(
          tool ->
              readOnly.put(
                  tool.path("name").asText(),
                  tool.path("annotations").path("readOnlyHint").asBoolean()));
      assertEquals(
          Map.ofEntries(
              Map.entry(McpReadTools.LIST_NODES, true),
              Map.entry(McpReadTools.GET_NODE, true),
              Map.entry(McpReadTools.SEARCH_NODES, true),
              Map.entry(McpComponentTools.GET_COMPONENT_SCHEMA, true),
              Map.entry(McpProposeTools.PROPOSE_PIPELINE_CHANGE, false),
              Map.entry(McpProposeTools.PROPOSE_WORKFLOW_CHANGE, false),
              Map.entry(McpMetadataTools.PROPOSE_METADATA_OBJECT, false),
              Map.entry(McpProposeTools.GET_PROPOSAL, true),
              Map.entry(McpProposeTools.LIST_PROPOSALS, true),
              Map.entry(McpFileTools.GET_TRANSFORM, true),
              Map.entry(McpFileTools.GET_ACTION, true)),
          readOnly);

      JsonNode proposal =
          client.callTool(
              McpProposeTools.PROPOSE_PIPELINE_CHANGE,
              Map.of(
                  "path",
                  "load.hpl",
                  "edits",
                  List.of(
                      Map.of(
                          "op",
                          "add_transform",
                          "name",
                          "Write",
                          "pluginId",
                          "Dummy",
                          "x",
                          300,
                          "y",
                          100,
                          "properties",
                          Map.of()),
                      Map.of("op", "add_hop", "from", "Read", "to", "Write", "enabled", true))));
      assertTrue(
          proposal.path("diff").asText().contains("+      <to>Write</to>"), proposal::toString);

      JsonNode got =
          client.callTool(McpProposeTools.GET_PROPOSAL, Map.of("id", proposal.path("id").asText()));
      assertTrue(got.path("file").asText().contains("<name>Write</name>"), got::toString);
      assertEquals(
          "Edit 1 (delete_transform): 'name' is required",
          McpProjectData.unwrap(
              client
                  .callToolError(
                      McpProposeTools.PROPOSE_PIPELINE_CHANGE,
                      Map.of(
                          "path", "load.hpl", "edits", List.of(Map.of("op", "delete_transform"))))
                  .path("content")
                  .path(0)
                  .path("text")
                  .asText()));
      assertFalse(Files.readString(home.resolve("load.hpl")).contains("Write"));
    }
  }

  @Test
  void theApplyScopeWritesAProposal() throws Exception {
    Path home = tempDir.resolve("project");
    Files.createDirectories(home);
    IVariables variables = new Variables();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    pipelineMeta.addTransform(new TransformMeta("Dummy", "Read", new DummyMeta()));
    Files.writeString(home.resolve("load.hpl"), pipelineMeta.getXml(variables));
    configuration.setProposeScope(true);
    configuration.setApplyScope(true);
    proposeTools =
        new McpProposeTools(
            home.toString(),
            null,
            variables,
            new MemoryMetadataProvider(),
            new McpRedactor(configuration.getRedactPatterns()),
            new McpProposals(null));
    applyTools = new McpApplyTools(proposeTools, LogChannel.GENERAL);

    try (Client client = new Client("sales")) {
      JsonNode tools = client.request("tools/list", JSON.createObjectNode()).path("tools");
      Map<String, Boolean> destructive = new LinkedHashMap<>();
      tools.forEach(
          tool ->
              destructive.put(
                  tool.path("name").asText(),
                  tool.path("annotations").path("destructiveHint").asBoolean()));
      assertEquals(true, destructive.get(McpApplyTools.APPLY_PROPOSAL), destructive::toString);
      assertEquals(false, destructive.get(McpApplyTools.REJECT_PROPOSAL), destructive::toString);
      assertEquals(false, destructive.get(McpProposeTools.PROPOSE_PIPELINE_CHANGE));

      JsonNode proposal =
          client.callTool(
              McpProposeTools.PROPOSE_PIPELINE_CHANGE,
              Map.of(
                  "path",
                  "load.hpl",
                  "edits",
                  List.of(
                      Map.of(
                          "op",
                          "add_transform",
                          "name",
                          "Write",
                          "pluginId",
                          "Dummy",
                          "x",
                          300,
                          "y",
                          100))));
      JsonNode applied =
          client.callTool(McpApplyTools.APPLY_PROPOSAL, Map.of("id", proposal.path("id").asText()));
      assertTrue(applied.path("applied").asBoolean(), applied::toString);
      assertTrue(Files.readString(home.resolve("load.hpl")).contains("<name>Write</name>"));
    }
  }

  @Test
  void noApplyToolsWithoutTheApplyScope() throws Exception {
    configuration.setProposeScope(true);
    proposeTools =
        new McpProposeTools(
            tempDir.toString(),
            null,
            new Variables(),
            new MemoryMetadataProvider(),
            new McpRedactor(configuration.getRedactPatterns()),
            new McpProposals(null));
    // Offered, but the configuration doesn't allow the apply scope
    applyTools = new McpApplyTools(proposeTools, LogChannel.GENERAL);
    try (Client client = new Client("sales")) {
      assertEquals(11, client.request("tools/list", JSON.createObjectNode()).path("tools").size());
    }
  }

  @Test
  void noProposeToolsWithoutAProject() throws Exception {
    configuration.setProposeScope(true);
    try (Client client = new Client(null)) {
      assertEquals(4, client.request("tools/list", JSON.createObjectNode()).path("tools").size());
    }
  }

  @Test
  void aPasswordVariableIsRedacted() throws Exception {
    try (Client client = new Client("sales")) {
      JsonNode variable = client.callTool(McpReadTools.GET_NODE, Map.of("id", SALES_PASSWORD));
      assertEquals("DB_PASSWORD", variable.path("name").asText());
      assertEquals(McpRedactor.REDACTED, variable.path("description").asText());

      JsonNode variables =
          client.callTool(McpReadTools.LIST_NODES, Map.of("label", McpIds.LABEL_VARIABLE));
      assertEquals(
          McpRedactor.REDACTED, variables.path("nodes").path(0).path("description").asText());

      // Nor does a search tell what the redacted description contains
      JsonNode found = client.callTool(McpReadTools.SEARCH_NODES, Map.of("text", "until May"));
      assertEquals(0, found.path("nodes").size());
      assertFalse(client.transcript().contains("hunter2"), client.transcript());
    }
  }

  @Test
  void otherProjectsInTheStoreAreNotServed() throws Exception {
    try (Client client = new Client("sales")) {
      JsonNode pipelines =
          client.callTool(McpReadTools.LIST_NODES, Map.of("label", McpIds.LABEL_PIPELINE));
      assertEquals(1, pipelines.path("total").asInt());
      assertEquals(SALES_PIPELINE, pipelines.path("nodes").path(0).path("id").asText());

      JsonNode error = client.callToolError(McpReadTools.GET_NODE, Map.of("id", HR_PIPELINE));
      assertTrue(error.path("content").path(0).path("text").asText().contains(HR_PIPELINE));

      // The transforms of hr are of the same type, and still not served
      JsonNode type = client.callTool(McpReadTools.GET_NODE, Map.of("id", DUMMY_TYPE));
      assertEquals("Does nothing", type.path("description").asText());
      assertEquals(1, type.path("edges").size());
      assertEquals(SALES_TRANSFORM, type.path("edges").path(0).path("from").asText());

      JsonNode found = client.callTool(McpReadTools.SEARCH_NODES, Map.of("text", "Loads"));
      assertEquals(1, found.path("nodes").size());
      assertEquals(SALES_PIPELINE, found.path("nodes").path(0).path("id").asText());
    }
  }

  @Test
  void withoutAProjectOnlyTheInstallationIsServed() throws Exception {
    try (Client client = new Client(null)) {
      JsonNode pipelines =
          client.callTool(McpReadTools.LIST_NODES, Map.of("label", McpIds.LABEL_PIPELINE));
      assertEquals(0, pipelines.path("total").asInt());
      JsonNode types =
          client.callTool(McpReadTools.LIST_NODES, Map.of("label", McpIds.LABEL_TRANSFORM_TYPE));
      assertEquals(DUMMY_TYPE, types.path("nodes").path(0).path("id").asText());
      client.callToolError(McpReadTools.GET_NODE, Map.of("id", SALES_PIPELINE));
      JsonNode type = client.callTool(McpReadTools.GET_NODE, Map.of("id", DUMMY_TYPE));
      assertEquals(0, type.path("edges").size());
    }
  }

  @Test
  void getNodeFollowsTheEdges() throws Exception {
    try (Client client = new Client("sales")) {
      JsonNode pipeline = client.callTool(McpReadTools.GET_NODE, Map.of("id", SALES_PIPELINE));
      assertEquals("pipeline", pipeline.path("label").asText());
      assertEquals("sales", pipeline.path("project").asText());
      assertEquals(2, pipeline.path("edges").size());

      JsonNode page =
          client.callTool(
              McpReadTools.LIST_NODES,
              Map.of("label", McpIds.LABEL_TRANSFORM, "offset", 1, "limit", 5));
      assertEquals(1, page.path("total").asInt());
      assertEquals(0, page.path("nodes").size());
      JsonNode far =
          client.callTool(
              McpReadTools.LIST_NODES,
              Map.of("label", McpIds.LABEL_TRANSFORM, "offset", Integer.MAX_VALUE, "limit", 5));
      assertEquals(0, far.path("nodes").size());

      client.callToolError(McpReadTools.LIST_NODES, Map.of("label", "nonsense"));
    }
  }

  @Test
  void serveEndsAfterALineItCantRead() throws Exception {
    Client client = new Client("sales");
    client.send("this is not JSON");
    client.awaitEnd();
  }

  /** An MCP client on piped streams, with the server in a thread of its own. */
  private final class Client implements AutoCloseable {
    private final PipedOutputStream toServer = new PipedOutputStream();
    private final PipedInputStream fromServer = new PipedInputStream(1 << 20);
    private final BufferedReader reader;
    private final Thread serverThread;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final StringBuilder transcript = new StringBuilder();
    private int nextId = 1;

    Client(String project) throws Exception {
      PipedInputStream serverInput = new PipedInputStream(toServer, 1 << 20);
      OutputStream serverOutput = new PipedOutputStream(fromServer);
      reader = new BufferedReader(new InputStreamReader(fromServer, StandardCharsets.UTF_8));
      McpStdioServer server = new McpStdioServer();
      List<SyncToolSpecification> tools =
          server.tools(
              configuration,
              new McpReadTools(
                  connection, project, new McpRedactor(configuration.getRedactPatterns())),
              proposeTools,
              applyTools);
      serverThread =
          new Thread(
              () -> {
                try {
                  server.serve(
                      serverInput,
                      serverOutput,
                      tools,
                      McpStdioServer.instructions(project, tools));
                } catch (Throwable e) {
                  failure.set(e);
                }
              },
              "mcp-test-server");
      serverThread.setDaemon(true);
      serverThread.start();

      ObjectNode initialize = JSON.createObjectNode();
      initialize.put("protocolVersion", "2025-06-18");
      initialize.putObject("capabilities");
      initialize.putObject("clientInfo").put("name", "test").put("version", "1");
      JsonNode result = request("initialize", initialize);
      assertEquals(McpStdioServer.SERVER_NAME, result.path("serverInfo").path("name").asText());
      ObjectNode initialized = JSON.createObjectNode();
      initialized.put("jsonrpc", "2.0");
      initialized.put("method", "notifications/initialized");
      send(JSON.writeValueAsString(initialized));
    }

    void send(String line) throws IOException {
      toServer.write((line + "\n").getBytes(StandardCharsets.UTF_8));
      toServer.flush();
    }

    JsonNode request(String method, JsonNode params) throws Exception {
      int id = nextId++;
      ObjectNode request = JSON.createObjectNode();
      request.put("jsonrpc", "2.0");
      request.put("id", id);
      request.put("method", method);
      request.set("params", params);
      send(JSON.writeValueAsString(request));
      long deadline = System.currentTimeMillis() + TIMEOUT_MS;
      while (System.currentTimeMillis() < deadline) {
        String line = reader.readLine();
        if (line == null) {
          break;
        }
        transcript.append(line).append('\n');
        JsonNode message = JSON.readTree(line);
        if (message.path("id").asInt(-1) == id) {
          assertFalse(message.has("error"), line);
          return message.path("result");
        }
      }
      throw new AssertionError("No answer to " + method + ": " + transcript);
    }

    private JsonNode call(String tool, Map<String, Object> arguments) throws Exception {
      ObjectNode params = JSON.createObjectNode();
      params.put("name", tool);
      params.set("arguments", JSON.valueToTree(arguments));
      return request("tools/call", params);
    }

    JsonNode callTool(String tool, Map<String, Object> arguments) throws Exception {
      JsonNode result = call(tool, arguments);
      assertFalse(result.path("isError").asBoolean(), result::toString);
      String text = result.path("content").path(0).path("text").asText();
      JsonNode structured = result.path("structuredContent");
      if (structured.isMissingNode()) {
        // A tool of Hop text
        return JSON.readTree(text);
      }
      // The model reads the same result as programs, wrapped as project data
      assertEquals(structured, JSON.readTree(McpProjectData.unwrap(text)));
      return structured;
    }

    JsonNode callToolError(String tool, Map<String, Object> arguments) throws Exception {
      JsonNode result = call(tool, arguments);
      assertTrue(result.path("isError").asBoolean(), result::toString);
      return result;
    }

    String transcript() {
      return transcript.toString();
    }

    void awaitEnd() throws Exception {
      serverThread.join(TIMEOUT_MS);
      assertFalse(serverThread.isAlive(), "serve() didn't end");
      if (failure.get() != null) {
        throw new AssertionError(failure.get());
      }
    }

    @Override
    public void close() throws Exception {
      toServer.close();
      awaitEnd();
    }
  }
}
