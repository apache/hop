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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.mcp.harvest.McpIds;
import org.apache.hop.mcp.harvest.ProjectHarvester;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.Dummy;
import org.apache.hop.pipeline.transforms.dummy.DummyData;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * What the read tools tell about the harvest: when it wrote a node, and whether its file changed.
 */
class McpReadToolsTest {
  private static final String PROJECT = "sales";
  private static final String PIPELINE =
      McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "load.hpl");
  private static final String TRANSFORM =
      McpIds.partNode(McpIds.LABEL_TRANSFORM, PROJECT, "load.hpl", "read");
  private static final String WORKFLOW =
      McpIds.fileNode(McpIds.LABEL_WORKFLOW, PROJECT, "main.hwf");
  private static final String ACTION =
      McpIds.partNode(McpIds.LABEL_ACTION, PROJECT, "main.hwf", "Start");
  private static final String DUMMY_TYPE = McpIds.runtimeNode(McpIds.LABEL_TRANSFORM_TYPE, "Dummy");

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private JsonMetadataProvider metadataProvider;
  private McpConfiguration configuration;
  private McpRedactor redactor;
  private IMcpKnowledgeStoreConnection connection;
  private McpReadTools tools;
  private Instant beforeHarvest;
  private Instant afterHarvest;

  /** Names a table, as a transform that checks whether it exists. */
  @Transform(id = "McpTestTable", name = "MCP test table")
  @Getter
  @Setter
  public static class TableMeta extends BaseTransformMeta<Dummy, DummyData> {
    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    private String connection;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
    private String table;
  }

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
    TransformPluginType.getInstance().registerClassPathPlugin(TableMeta.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    home = tempDir.resolve("project");
    Files.createDirectories(home);
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);

    SqliteMcpKnowledgeStore sqlite = new SqliteMcpKnowledgeStore();
    sqlite.setPluginId(SqliteMcpKnowledgeStore.PLUGIN_ID);
    sqlite.setFilename(tempDir.resolve("store/knowledge.db").toString());
    metadataProvider
        .getSerializer(McpKnowledgeStoreMeta.class)
        .save(new McpKnowledgeStoreMeta("knowledge", sqlite));
    configuration = new McpConfiguration();
    configuration.setName("default");
    configuration.setKnowledgeStore("knowledge");
    metadataProvider.getSerializer(McpConfiguration.class).save(configuration);

    writePipeline("Loads the orders");
    writeWorkflow();
    beforeHarvest = Instant.now();
    harvest();
    afterHarvest = Instant.now();

    redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    connection =
        McpKnowledgeStoreMeta.load(metadataProvider, "knowledge")
            .connect(LogChannel.GENERAL, variables, metadataProvider);
    tools = readTools(null);
  }

  @AfterEach
  void tearDown() throws HopException {
    if (connection != null) {
      connection.close();
    }
  }

  private McpReadTools readTools(Pattern excludedFiles) {
    McpValidateTools validateTools =
        new McpValidateTools(home.toString(), excludedFiles, variables, metadataProvider, redactor);
    return new McpReadTools(connection, PROJECT, redactor, null, validateTools);
  }

  private void harvest() throws HopException {
    new McpHarvester(LogChannel.GENERAL, variables, metadataProvider)
        .withRegisteredProjects(() -> null)
        .harvest(configuration);
  }

  private void writePipeline(String description) throws Exception {
    writePipeline("load", description);
  }

  private void writePipeline(String name, String description) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setDescription(description);
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    TransformMeta out = new TransformMeta("Dummy", "out", new DummyMeta());
    pipelineMeta.addTransform(read);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, out));
    Files.writeString(
        home.resolve(name + ".hpl"), pipelineMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private void writeWorkflow() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    workflowMeta.addAction(new ActionMeta(new ActionStart("Start")));
    Files.writeString(
        home.resolve("main.hwf"), workflowMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private Map<String, Object> getNode(String id) throws HopException {
    return tools.getNode(Map.of("id", id));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> file(Map<String, Object> node) {
    return (Map<String, Object>) node.get(McpReadTools.FILE);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> nodes(Map<String, Object> result) {
    return (List<Map<String, Object>>) result.get("nodes");
  }

  private static List<Object> ids(Map<String, Object> result) {
    return nodes(result).stream().map(node -> node.get("id")).toList();
  }

  private void assertHarvestedAt(Map<String, Object> node) {
    Object harvestedAt = node.get(McpReadTools.HARVESTED_AT);
    assertNotNull(harvestedAt, node.toString());
    Instant time = Instant.parse(harvestedAt.toString());
    assertFalse(time.isBefore(beforeHarvest), time + " is before the harvest");
    assertFalse(time.isAfter(afterHarvest), time + " is after the harvest");
  }

  @Test
  void everyNodeSaysWhenTheHarvestWroteIt() throws Exception {
    assertHarvestedAt(getNode(PIPELINE));
    assertHarvestedAt(getNode(TRANSFORM));
    assertHarvestedAt(getNode(DUMMY_TYPE));
    for (Map<String, Object> node :
        nodes(tools.listNodes(Map.of("label", McpIds.LABEL_TRANSFORM)))) {
      assertHarvestedAt(node);
    }
    List<Map<String, Object>> found = nodes(tools.searchNodes(Map.of("text", "orders")));
    assertFalse(found.isEmpty());
    for (Map<String, Object> node : found) {
      assertHarvestedAt(node);
    }
  }

  @Test
  void aSearchThatFindsNothingSaysWhichOtherLabelsMatch() throws Exception {
    Map<String, Object> result =
        tools.searchNodes(Map.of("text", "ORDERS", "label", McpIds.LABEL_WORKFLOW));
    assertTrue(nodes(result).isEmpty(), result.toString());
    assertEquals(Map.of(McpIds.LABEL_PIPELINE, 1), result.get(McpReadTools.OTHER_LABELS));
    String message = String.valueOf(result.get("message"));
    assertTrue(message.contains("'workflow'") && message.contains("get_node"), message);
  }

  private static TransformMeta table(String name, String table) {
    TableMeta meta = new TableMeta();
    meta.setConnection("warehouse");
    meta.setTable(table);
    return new TransformMeta("McpTestTable", name, meta);
  }

  @Test
  void aTableLeadsToWhatUsesItAndToWhatMay() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("stock");
    pipelineMeta.addTransform(table("is it there", "public.orders"));
    pipelineMeta.addTransform(table("a field says", null));
    Files.writeString(
        home.resolve("stock.hpl"), pipelineMeta.getXml(variables), StandardCharsets.UTF_8);
    harvest();
    String orders = McpIds.tableNode(PROJECT, "warehouse", "public.orders");
    String unknown = McpIds.tableNode(PROJECT, "warehouse", "?");

    assertEquals(
        List.of(orders),
        ids(tools.searchNodes(Map.of("text", "ORDERS", "label", McpIds.LABEL_TABLE))));
    Map<String, Object> node = getNode(orders);
    assertEquals(Map.of("connection", "warehouse"), node.get("properties"));
    assertEquals(
        List.of(
            Map.of(
                "from",
                McpIds.partNode(McpIds.LABEL_TRANSFORM, PROJECT, "stock.hpl", "is it there"),
                "type",
                McpIds.EDGE_USES_TABLE,
                "to",
                orders)),
        node.get("edges"));
    List<Map<String, Object>> others = List.of(Map.of("id", unknown, "uses", 1));
    assertEquals(others, ((Map<?, ?>) node.get(McpReadTools.UNKNOWN_TABLES)).get("nodes"));

    // Nothing with this name, which doesn't mean that nothing uses it
    Map<String, Object> nothing =
        tools.searchNodes(Map.of("text", "invoices", "label", McpIds.LABEL_TABLE));
    assertTrue(nodes(nothing).isEmpty(), nothing.toString());
    assertEquals(others, ((Map<?, ?>) nothing.get(McpReadTools.UNKNOWN_TABLES)).get("nodes"));
    assertFalse(getNode(unknown).containsKey(McpReadTools.UNKNOWN_TABLES));
  }

  @Test
  void theOtherLabelsCoverTheHopInstallation() throws Exception {
    Map<String, Object> result =
        tools.searchNodes(Map.of("text", "Dummy", "label", McpIds.LABEL_PIPELINE));
    assertTrue(nodes(result).isEmpty(), result.toString());
    Map<?, ?> others = (Map<?, ?>) result.get(McpReadTools.OTHER_LABELS);
    assertTrue(others.containsKey(McpIds.LABEL_TRANSFORM_TYPE), others.toString());
  }

  @Test
  void aSearchHasNoHintWhenThereIsNothingToAdd() throws Exception {
    for (Map<String, Object> arguments :
        List.<Map<String, Object>>of(
            Map.of("text", "orders", "label", McpIds.LABEL_PIPELINE),
            Map.of("text", "no node has this", "label", McpIds.LABEL_PIPELINE),
            Map.of("text", "no node has this"))) {
      Map<String, Object> result = tools.searchNodes(arguments);
      assertEquals(Set.of("text", "nodes"), result.keySet(), arguments.toString());
    }
  }

  @Test
  void theOtherLabelsDontTellWhatRedactedTextContains() throws Exception {
    writePipeline("Encrypted 2be98afc86aa7f2e4cb79ce10df90acde");
    harvest();
    String secret = "2be98afc86aa7f2e4";
    assertFalse(
        connection.searchNodes(PROJECT, secret, null, 10).isEmpty(), "the store has the text");
    Map<String, Object> result =
        tools.searchNodes(Map.of("text", secret, "label", McpIds.LABEL_WORKFLOW));
    assertEquals(Set.of("text", "nodes"), result.keySet(), result.toString());
  }

  @Test
  void aRedactedMatchDoesntTakeThePlaceOfAnother() throws Exception {
    String text = "2be98";
    writePipeline("a", "Encrypted 2be98afc86aa7f2e4cb79ce10df90acde");
    writePipeline("b", "Loads batch 2be98");
    writePipeline("c", "Checks batch 2be98");
    harvest();
    String first = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "a.hpl");
    String second = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "b.hpl");
    String third = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "c.hpl");
    assertEquals(
        List.of(first),
        connection.searchNodes(PROJECT, text, McpIds.LABEL_PIPELINE, 1).stream()
            .map(HarvestNode::id)
            .toList(),
        "the store finds the redacted one first");

    for (Map<String, Object> arguments :
        List.<Map<String, Object>>of(
            Map.of("text", text, "label", McpIds.LABEL_PIPELINE, "limit", 1),
            Map.of("text", text, "limit", 1))) {
      Map<String, Object> result = tools.searchNodes(arguments);
      assertEquals(List.of(second), ids(result), arguments.toString());
      assertEquals(Set.of("text", "nodes"), result.keySet(), arguments.toString());
    }
    assertEquals(
        List.of(second, third),
        ids(tools.searchNodes(Map.of("text", text, "label", McpIds.LABEL_PIPELINE, "limit", 2))));
  }

  @Test
  void aFileAsItWasHarvestedIsUnchanged() throws Exception {
    for (String id : List.of(PIPELINE, TRANSFORM)) {
      Map<String, Object> file = file(getNode(id));
      assertEquals("load.hpl", file.get("path"), id);
      assertEquals(McpReadTools.STATUS_UNCHANGED, file.get(McpReadTools.STATUS), id);
      assertNull(file.get("message"), id);
    }
    for (String id : List.of(WORKFLOW, ACTION)) {
      Map<String, Object> file = file(getNode(id));
      assertEquals("main.hwf", file.get("path"), id);
      assertEquals(McpReadTools.STATUS_UNCHANGED, file.get(McpReadTools.STATUS), id);
    }
  }

  @Test
  void theHashOfTheFileIsNotAProperty() throws Exception {
    assertNotNull(
        connection.getNode(PIPELINE).properties().get(ProjectHarvester.PROPERTY_FILE_HASH));
    assertEquals(
        Map.of(ProjectHarvester.PROPERTY_PATH, "load.hpl"), getNode(PIPELINE).get("properties"));
  }

  @Test
  void aFileThatChangedSaysSoUntilTheNextHarvest() throws Exception {
    writePipeline("Loads the orders, every hour");
    for (String id : List.of(PIPELINE, TRANSFORM)) {
      Map<String, Object> file = file(getNode(id));
      assertEquals(McpReadTools.STATUS_CHANGED, file.get(McpReadTools.STATUS), id);
      assertTrue(file.get("message").toString().contains("hop mcp harvest"), id);
    }
    // What the store has is still served: the agent decides
    assertEquals("Loads the orders", getNode(PIPELINE).get("description"));
    // The workflow is left alone
    assertEquals(McpReadTools.STATUS_UNCHANGED, file(getNode(WORKFLOW)).get(McpReadTools.STATUS));

    harvest();
    Map<String, Object> node = getNode(PIPELINE);
    assertEquals(McpReadTools.STATUS_UNCHANGED, file(node).get(McpReadTools.STATUS));
    assertEquals("Loads the orders, every hour", node.get("description"));
    assertTrue(
        Instant.parse(node.get(McpReadTools.HARVESTED_AT).toString()).isAfter(beforeHarvest));
  }

  @Test
  void aChangeOfOnlyTheBytesIsAChange() throws Exception {
    Files.writeString(
        home.resolve("load.hpl"), "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
    assertEquals(McpReadTools.STATUS_CHANGED, file(getNode(PIPELINE)).get(McpReadTools.STATUS));
  }

  @Test
  void aFileThatIsGoneSaysSo() throws Exception {
    Files.delete(home.resolve("main.hwf"));
    for (String id : List.of(WORKFLOW, ACTION)) {
      Map<String, Object> file = file(getNode(id));
      assertEquals(McpReadTools.STATUS_GONE, file.get(McpReadTools.STATUS), id);
      assertTrue(file.get("message").toString().contains("hop mcp harvest"), id);
    }
  }

  @Test
  void noFileForANodeOfNoFile() throws Exception {
    assertNull(getNode(DUMMY_TYPE).get(McpReadTools.FILE));
    assertNull(getNode(McpIds.projectNode(PROJECT)).get(McpReadTools.FILE));
  }

  @Test
  void noFileWithoutTheFilesOfTheProject() throws Exception {
    McpReadTools withoutFiles = new McpReadTools(connection, PROJECT, redactor);
    Map<String, Object> node = withoutFiles.getNode(Map.of("id", PIPELINE));
    assertNull(node.get(McpReadTools.FILE));
    assertHarvestedAt(node);
  }

  @Test
  void noFileWhenItIsExcludedSinceTheHarvest() throws Exception {
    tools = readTools(Pattern.compile("load\\.hpl"));
    assertNull(getNode(PIPELINE).get(McpReadTools.FILE));
    assertNotNull(getNode(WORKFLOW).get(McpReadTools.FILE));
  }

  @Test
  void noFileWhenTheHarvestKeptNoHash() throws Exception {
    // As a store harvested by an older Hop has it
    String sourceId = McpIds.fileSource(PROJECT, "old.hpl");
    String id = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "old.hpl");
    connection.replaceSource(
        new HarvestSource(
            sourceId,
            PROJECT,
            List.of(
                new HarvestNode(
                    id,
                    PROJECT,
                    McpIds.LABEL_PIPELINE,
                    "old",
                    sourceId,
                    Map.of(ProjectHarvester.PROPERTY_PATH, "old.hpl"),
                    null)),
            List.of()));
    Map<String, Object> node = getNode(id);
    assertNull(node.get(McpReadTools.FILE));
    assertNotNull(node.get(McpReadTools.HARVESTED_AT));
  }
}
