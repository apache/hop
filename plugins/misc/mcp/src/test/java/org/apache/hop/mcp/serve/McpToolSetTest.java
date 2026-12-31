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
package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The tools of each scope that {@link McpToolSet} builds. The names, input schemas and annotations
 * are pinned: a server that embeds them, such as one that serves several projects, relies on those.
 * Run with {@code -Dmcp.tools.write=true} to write the file again after a change that is meant.
 */
class McpToolSetTest {
  private static final String PINNED = "mcp-tools.json";
  private static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
  private static final Set<McpScope> ALL = EnumSet.allOf(McpScope.class);

  @TempDir Path tempDir;

  private IMcpKnowledgeStoreConnection connection;
  private Path home;
  private IVariables variables;
  private MemoryMetadataProvider metadataProvider;
  private final McpStdioServer server = new McpStdioServer();

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    SqliteMcpKnowledgeStore store = new SqliteMcpKnowledgeStore();
    store.setFilename(tempDir.resolve("store.db").toString());
    connection = store.connect(LogChannel.GENERAL, new Variables(), null);
    connection.initialize();
    home = Files.createDirectories(tempDir.resolve("project"));
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    metadataProvider = new MemoryMetadataProvider();
  }

  @AfterEach
  void tearDown() throws HopException {
    connection.close();
  }

  /** The tools of a project, as hop mcp serve builds them. */
  private McpToolSet.McpToolSetBuilder project(Set<McpScope> scopes) {
    return McpToolSet.builder()
        .scopes(scopes)
        .projectName("sales")
        .projectHome(home.toString())
        .variables(variables)
        .metadataProvider(metadataProvider)
        .redactor(new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS))
        .proposals(new McpProposals(Duration.ofMinutes(60)))
        .knowledgeStore(connection)
        .log(LogChannel.GENERAL);
  }

  private List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(tool -> tool.tool().name()).toList();
  }

  /** The tools as JSON: per scope, each tool without its description. */
  private String json(Map<McpScope, McpCallerTools> tools) throws Exception {
    ObjectNode root = JSON.createObjectNode();
    for (Map.Entry<McpScope, McpCallerTools> scope : tools.entrySet()) {
      ArrayNode list = root.putArray(scope.getKey().tokenScope());
      for (SyncToolSpecification tool : scope.getValue().definitions()) {
        ObjectNode node = JSON.valueToTree(tool.tool());
        node.remove("description");
        list.add(node);
      }
    }
    return JSON.writeValueAsString(root) + "\n";
  }

  @Test
  void theToolsOfEachScopeAreThePinnedOnes() throws Exception {
    String served = json(project(ALL).build().forCallers(server.getJsonMapper()));
    Path pinned =
        Path.of("src/test/resources/org/apache/hop/mcp/serve").resolve(PINNED).toAbsolutePath();
    if (Boolean.getBoolean("mcp.tools.write")) {
      Files.writeString(pinned, served, StandardCharsets.UTF_8);
    }
    assertEquals(Files.readString(pinned, StandardCharsets.UTF_8), served);
  }

  @Test
  void oneClientGetsTheToolsOfEveryScopeInTurn() {
    McpToolSet toolSet = project(ALL).build();
    assertEquals(ALL, toolSet.getScopes());
    List<String> perScope = new ArrayList<>();
    toolSet
        .forCallers(server.getJsonMapper())
        .values()
        .forEach(scope -> perScope.addAll(names(scope.definitions())));
    assertEquals(perScope, names(toolSet.tools(server.getJsonMapper())));
  }

  @Test
  void noToolsOutsideTheScopesAskedFor() {
    McpToolSet toolSet = project(Set.of()).build();
    assertTrue(toolSet.getScopes().isEmpty());
    assertTrue(toolSet.tools(server.getJsonMapper()).isEmpty());
    assertTrue(toolSet.forCallers(server.getJsonMapper()).isEmpty());

    McpToolSet read = project(Set.of(McpScope.READ)).build();
    assertEquals(Set.of(McpScope.READ), read.forCallers(server.getJsonMapper()).keySet());
  }

  @Test
  void theProposeApplyAndRunScopesNeedAProject() {
    for (McpToolSet toolSet :
        List.of(
            project(ALL).projectName(null).build(),
            project(ALL).projectHome(null).build(),
            project(ALL).projectHome(" ").build())) {
      assertEquals(Set.of(McpScope.READ), toolSet.getScopes());
      List<String> names = names(toolSet.tools(server.getJsonMapper()));
      assertFalse(names.contains(McpProposeTools.PROPOSE_PIPELINE_CHANGE), names::toString);
      assertFalse(names.contains(McpValidateTools.VALIDATE_FILE), names::toString);
      assertFalse(names.contains(McpExecutionTools.LIST_EXECUTIONS), names::toString);
      assertFalse(names.contains(McpRunTools.START_EXECUTION), names::toString);
    }
  }

  @Test
  void theApplyScopeNeedsTheProposeScope() {
    McpToolSet toolSet = project(Set.of(McpScope.READ, McpScope.APPLY)).build();
    assertEquals(Set.of(McpScope.READ), toolSet.getScopes());
    assertFalse(
        names(toolSet.tools(server.getJsonMapper())).contains(McpApplyTools.APPLY_PROPOSAL));
  }

  @Test
  void withoutAKnowledgeStoreTheReadScopeLeavesTheHarvestOut() {
    McpToolSet toolSet = project(Set.of(McpScope.READ)).knowledgeStore(null).build();
    List<SyncToolSpecification> tools = toolSet.tools(server.getJsonMapper());
    assertEquals(
        List.of(
            McpComponentTools.GET_COMPONENT_SCHEMA,
            McpGetDocumentationTool.ID,
            McpMetadataTools.GET_METADATA_SCHEMA,
            McpValidateTools.VALIDATE_FILE,
            McpExecutionTools.LIST_EXECUTIONS,
            McpExecutionTools.GET_EXECUTION),
        names(tools));
    String instructions = toolSet.instructions(server.getJsonMapper());
    assertFalse(instructions.contains(McpReadTools.LIST_NODES), instructions);
    assertTrue(instructions.contains("project 'sales'"), instructions);
    assertTrue(instructions.contains(McpValidateTools.VALIDATE_FILE), instructions);

    assertTrue(
        project(ALL)
            .knowledgeStore(null)
            .build()
            .instructions(server.getJsonMapper())
            .contains(McpProposeTools.PROPOSE_PIPELINE_CHANGE));
  }

  @Test
  void withAKnowledgeStoreTheInstructionsStartWithTheHarvest() {
    String instructions = project(ALL).build().instructions(server.getJsonMapper());
    assertTrue(instructions.startsWith("Knowledge about Apache Hop"), instructions);
    assertTrue(instructions.contains(McpApplyTools.APPLY_PROPOSAL), instructions);
    assertTrue(instructions.contains(McpRunTools.START_EXECUTION), instructions);
  }

  @Test
  void nothingIsStartedOnceTheToolSetIsClosed() throws Exception {
    McpToolSet toolSet = project(Set.of(McpScope.RUN)).build();
    assertEquals(Set.of(McpScope.RUN), toolSet.getScopes());
    assertEquals(
        List.of(McpRunTools.START_EXECUTION, McpRunTools.STOP_EXECUTION),
        names(toolSet.tools(server.getJsonMapper())));
    toolSet.close();
    // Without anything to stop too
    project(Set.of(McpScope.READ)).build().close();
  }

  @Test
  void variablesAndMetadataAreNeeded() {
    assertThrows(NullPointerException.class, () -> project(ALL).variables(null).build());
    assertThrows(NullPointerException.class, () -> project(ALL).metadataProvider(null).build());
  }

  @Test
  void theDefaultsServeAProject() {
    McpToolSet toolSet =
        McpToolSet.builder()
            .scopes(ALL)
            .projectName("sales")
            .projectHome(home.toString())
            .variables(variables)
            .metadataProvider(metadataProvider)
            .build();
    assertEquals(ALL, toolSet.getScopes());
    assertFalse(names(toolSet.tools(server.getJsonMapper())).contains(McpReadTools.LIST_NODES));
  }
}
