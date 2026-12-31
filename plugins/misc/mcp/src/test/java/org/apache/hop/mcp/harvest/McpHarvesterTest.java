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

package org.apache.hop.mcp.harvest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.memory.SharedMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.apache.hop.www.service.WebService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class McpHarvesterTest {
  private static final String PROJECT = "sales";
  private static final String DB_PASSWORD = "Sup3rS3cretPw";
  private static final String VARIABLE_VALUE = "Var1ableS3cretValue";

  @TempDir Path tempDir;

  private Path home;
  private Path storeFile;
  private IVariables variables;
  private JsonMetadataProvider metadataProvider;
  private McpConfiguration configuration;
  private Map<String, String> registered;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = tempDir.resolve("project");
    Files.createDirectories(home.resolve("sub"));
    storeFile = tempDir.resolve("store/knowledge.db");

    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    variables.setVariable(McpHarvester.VARIABLE_PARENT_PROJECT_NAME, "base");
    variables.setVariable(McpHarvester.VARIABLE_ENVIRONMENT_NAME, "dev");
    variables.setVariable("DB_PASSWORD", VARIABLE_VALUE);

    Files.writeString(
        home.resolve("project-config.json"),
        "{ \"config\" : { \"variables\" : [ "
            + "{ \"name\" : \"DB_PASSWORD\", \"value\" : \""
            + VARIABLE_VALUE
            + "\", \"description\" : \"The warehouse password\" } ] } }");

    metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);

    DatabaseMeta warehouse =
        new DatabaseMeta("warehouse", "SQLITE", "Native", null, "warehouse.db", null, "sa", null);
    warehouse.setPassword(DB_PASSWORD);
    metadataProvider.getSerializer(DatabaseMeta.class).save(warehouse);

    SqliteMcpKnowledgeStore sqlite = new SqliteMcpKnowledgeStore();
    sqlite.setPluginId(SqliteMcpKnowledgeStore.PLUGIN_ID);
    sqlite.setFilename(storeFile.toString());
    metadataProvider
        .getSerializer(McpKnowledgeStoreMeta.class)
        .save(new McpKnowledgeStoreMeta("knowledge", sqlite));

    WebService webService = new WebService();
    webService.setName("orders-service");
    webService.setFilename("${PROJECT_HOME}/load.hpl");
    metadataProvider.getSerializer(WebService.class).save(webService);

    configuration = new McpConfiguration();
    configuration.setName("default");
    configuration.setKnowledgeStore("knowledge");
    configuration.setExcludedFiles("archive/.*");
    metadataProvider.getSerializer(McpConfiguration.class).save(configuration);

    writePipeline(home.resolve("load.hpl"), "Load the orders");
    writePipeline(home.resolve("archive/old.hpl"), "Excluded");
    writePipeline(home.resolve(".git/hidden.hpl"), "Hidden");
    writeWorkflow(home.resolve("sub/child.hwf"));
  }

  private void writePipeline(Path path, String description) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    pipelineMeta.setDescription(description);
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setConnection("warehouse");
    read.setFilename("${PROJECT_HOME}/sub/child.hwf");
    read.setSql("SELECT * FROM t WHERE pw = '${DB_PASSWORD}' AND x = '" + VARIABLE_VALUE + "'");
    TransformMeta readMeta = new TransformMeta("McpTestTransform", "read", read);
    readMeta.setDescription("Reads the orders");
    TransformMeta outMeta = new TransformMeta("Dummy", "out", new DummyMeta());
    pipelineMeta.addTransform(readMeta);
    pipelineMeta.addTransform(outMeta);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(readMeta, outMeta));
    Files.createDirectories(path.getParent());
    Files.writeString(path, pipelineMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private void writeWorkflow(Path path) throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("child");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    Files.writeString(path, workflowMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private McpHarvester harvester() {
    // Not the registered projects of whoever runs the test
    return new McpHarvester(LogChannel.GENERAL, variables, metadataProvider)
        .withRegisteredProjects(() -> registered);
  }

  private IMcpKnowledgeStoreConnection openStore() throws HopException {
    return McpKnowledgeStoreMeta.load(metadataProvider, "knowledge")
        .connect(LogChannel.GENERAL, variables, metadataProvider);
  }

  @Test
  void harvestsTheProjectAndTheInstallation() throws Exception {
    McpHarvester.Result result = harvester().harvest(configuration);
    assertTrue(result.added() > 0);
    assertEquals(0, result.updated());
    assertEquals(0, result.removed());

    String pipeline = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "load.hpl");
    String read = McpIds.partNode(McpIds.LABEL_TRANSFORM, PROJECT, "load.hpl", "read");
    String out = McpIds.partNode(McpIds.LABEL_TRANSFORM, PROJECT, "load.hpl", "out");
    String workflow = McpIds.fileNode(McpIds.LABEL_WORKFLOW, PROJECT, "sub/child.hwf");
    String warehouse = McpIds.metadataNode(PROJECT, "rdbms", "warehouse");
    String password = McpIds.variableNode(PROJECT, "DB_PASSWORD");

    try (IMcpKnowledgeStoreConnection store = openStore()) {
      HarvestNode pipelineNode = store.getNode(pipeline);
      assertNotNull(pipelineNode);
      assertEquals("load", pipelineNode.name());
      assertEquals("Load the orders", pipelineNode.textContent());
      assertEquals("load.hpl", pipelineNode.properties().get("path"));

      HarvestNode readNode = store.getNode(read);
      assertEquals("McpTestTransform", readNode.properties().get("pluginId"));
      assertEquals("Reads the orders", readNode.textContent());

      List<HarvestEdge> readEdges = store.getEdges(read);
      assertTrue(readEdges.contains(new HarvestEdge(pipeline, McpIds.EDGE_CONTAINS, read)));
      assertTrue(readEdges.contains(new HarvestEdge(read, McpIds.EDGE_HOP_TO, out)));
      assertTrue(readEdges.contains(new HarvestEdge(read, McpIds.EDGE_USES, warehouse)));
      assertTrue(readEdges.contains(new HarvestEdge(read, McpIds.EDGE_REFERENCES, workflow)));
      assertTrue(
          readEdges.contains(
              new HarvestEdge(read, McpIds.EDGE_IS_A, "transform-type:McpTestTransform")));
      assertTrue(
          store
              .getEdges(pipeline)
              .contains(new HarvestEdge(pipeline, McpIds.EDGE_USES_VARIABLE, password)));

      // It has a connection, but doesn't tell which table
      String table = McpIds.tableNode(PROJECT, "warehouse", "?");
      assertTrue(readEdges.contains(new HarvestEdge(read, McpIds.EDGE_USES_TABLE, table)));
      assertEquals("warehouse", store.getNode(table).properties().get("connection"));

      // The workflow, its actions and its hop
      assertNotNull(store.getNode(workflow));
      assertEquals(2, store.findNodes(PROJECT, McpIds.LABEL_ACTION).size());

      // Metadata: the connection, and a web service that points to the pipeline
      assertNotNull(store.getNode(warehouse));
      String webService = McpIds.metadataNode(PROJECT, "web-service", "orders-service");
      assertTrue(
          store
              .getEdges(webService)
              .contains(new HarvestEdge(webService, McpIds.EDGE_REFERENCES, pipeline)));

      // The project, its parent and the description of its variable, never its value
      HarvestNode project = store.getNode(McpIds.projectNode(PROJECT));
      assertEquals("base", project.properties().get("parentProject"));
      assertEquals("dev", project.properties().get("environment"));
      assertEquals("The warehouse password", store.getNode(password).textContent());

      // The installation: the test transform type, among the others
      HarvestNode transformType = store.getNode("transform-type:McpTestTransform");
      assertNotNull(transformType);
      assertNull(transformType.project());
      assertFalse(store.findNodes(null, McpIds.LABEL_METADATA_TYPE).isEmpty());

      // Hidden folders and excluded files are left out
      assertNull(store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "archive/old.hpl")));
      assertNull(store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, ".git/hidden.hpl")));
    }
  }

  @Test
  void aSecondHarvestWritesNothing() throws Exception {
    harvester().harvest(configuration);
    McpHarvester.Result second = harvester().harvest(configuration);
    assertEquals(0, second.written(), second.toString());
    assertTrue(second.unchanged() > 0);
  }

  @Test
  void aChangedFileUpdatesOnlyItsSource() throws Exception {
    harvester().harvest(configuration);
    writePipeline(home.resolve("load.hpl"), "Load the orders, every hour");

    McpHarvester.Result result = harvester().harvest(configuration);
    assertEquals(new McpHarvester.Result(0, 1, result.unchanged(), 0, 0), result);
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertEquals(
          "Load the orders, every hour",
          store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "load.hpl")).textContent());
    }
  }

  @Test
  void theHarvestKeepsTheHashOfEachFile() throws Exception {
    harvester().harvest(configuration);
    String pipeline = McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "load.hpl");
    String workflow = McpIds.fileNode(McpIds.LABEL_WORKFLOW, PROJECT, "sub/child.hwf");
    String loadHash;
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      loadHash = store.getNode(pipeline).properties().get(ProjectHarvester.PROPERTY_FILE_HASH);
      assertEquals(sha256(home.resolve("load.hpl")), loadHash);
      assertEquals(
          sha256(home.resolve("sub/child.hwf")),
          store.getNode(workflow).properties().get(ProjectHarvester.PROPERTY_FILE_HASH));
      assertEquals(
          loadHash,
          ProjectHarvester.fileHash(HopVfs.getFileObject(home.resolve("load.hpl").toString())));
    }

    // A change of the bytes alone, which the nodes don't show, is harvested too
    Files.writeString(
        home.resolve("load.hpl"), "\n", StandardCharsets.UTF_8, StandardOpenOption.APPEND);
    McpHarvester.Result result = harvester().harvest(configuration);
    assertEquals(1, result.updated(), result.toString());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      String newHash =
          store.getNode(pipeline).properties().get(ProjectHarvester.PROPERTY_FILE_HASH);
      assertEquals(sha256(home.resolve("load.hpl")), newHash);
      assertNotEquals(loadHash, newHash);
    }
  }

  private static String sha256(Path file) throws Exception {
    return HexFormat.of()
        .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }

  @Test
  void aDeletedFileIsRemoved() throws Exception {
    harvester().harvest(configuration);
    Files.delete(home.resolve("sub/child.hwf"));

    McpHarvester.Result result = harvester().harvest(configuration);
    assertEquals(1, result.removed());
    assertEquals(0, result.added());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertNull(store.getNode(McpIds.fileNode(McpIds.LABEL_WORKFLOW, PROJECT, "sub/child.hwf")));
      assertTrue(store.findNodes(PROJECT, McpIds.LABEL_ACTION).isEmpty());
    }
  }

  @Test
  void anotherProjectInTheSameStoreIsLeftAlone() throws Exception {
    harvester().harvest(configuration);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, "other");
    configuration.setHarvestingRuntime(false);
    harvester().harvest(configuration);
    // Back to the first project: it is all still there
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT);
    configuration.setHarvestingRuntime(true);

    assertEquals(0, harvester().harvest(configuration).written());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertNotNull(store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, "other", "load.hpl")));
    }
  }

  @Test
  void projectsWhoseNamesShareABeginningStayApart() throws Exception {
    harvester().harvest(configuration);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT + ":eu");
    configuration.setHarvestingRuntime(false);
    harvester().harvest(configuration);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT);
    configuration.setHarvestingRuntime(true);

    // Harvesting sales again doesn't touch sales:eu
    assertEquals(0, harvester().harvest(configuration).written());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertEquals(Set.of(PROJECT, PROJECT + ":eu"), store.getProjects());
      assertNotNull(
          store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT + ":eu", "load.hpl")));
    }
  }

  @Test
  void anUnregisteredProjectIsRemoved() throws Exception {
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, "gone");
    harvester().harvest(configuration);
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, PROJECT);

    // The registered projects are unknown: nothing is removed
    assertEquals(0, harvester().harvest(configuration).removedProjects());

    registered = Map.of(PROJECT, home.toString());
    McpHarvester.Result result = harvester().harvest(configuration);
    assertEquals(1, result.removedProjects());
    assertTrue(result.removed() > 0, result.toString());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertEquals(Set.of(PROJECT), store.getProjects());
      assertNull(store.getNode(McpIds.projectNode("gone")));
      // The installation stays
      assertNotNull(store.getNode("transform-type:McpTestTransform"));
    }
  }

  @Test
  void theHarvestedProjectStaysWhenItIsNotRegistered() throws Exception {
    registered = Map.of("elsewhere", tempDir.resolve("elsewhere").toString());
    harvester().harvest(configuration);
    McpHarvester.Result second = harvester().harvest(configuration);
    assertEquals(0, second.written(), second.toString());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertEquals(Set.of(PROJECT), store.getProjects());
    }
  }

  @Test
  void aMetadataTypeThatCantBeListedKeepsWhatTheStoreHas() throws Exception {
    harvester().harvest(configuration);
    metadataProvider.getSerializer(DatabaseMeta.class).delete("warehouse");

    JsonMetadataProvider failing =
        new JsonMetadataProvider(
            Encr.getEncoder(), home.resolve("metadata").toString(), variables) {
          @Override
          public <T extends IHopMetadata> IHopMetadataSerializer<T> getSerializer(
              Class<T> managedClass) throws HopException {
            IHopMetadataSerializer<T> serializer = super.getSerializer(managedClass);
            if (managedClass != WebService.class) {
              return serializer;
            }
            IHopMetadataSerializer<T> unlistable = spy(serializer);
            doThrow(new HopException("unreadable folder")).when(unlistable).listObjectNames();
            return unlistable;
          }
        };
    McpHarvester.Result result =
        new McpHarvester(LogChannel.GENERAL, variables, failing)
            .withRegisteredProjects(() -> registered)
            .harvest(configuration);

    // The deleted connection goes, the web service that couldn't be listed stays
    assertEquals(1, result.removed(), result.toString());
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertNull(store.getNode(McpIds.metadataNode(PROJECT, "rdbms", "warehouse")));
      assertNotNull(store.getNode(McpIds.metadataNode(PROJECT, "web-service", "orders-service")));
    }
  }

  @Test
  void inheritedMetadataSaysWhereItIsDefined() throws Exception {
    Path baseHome = tempDir.resolve("base");
    JsonMetadataProvider parent =
        new JsonMetadataProvider(
            Encr.getEncoder(), baseHome.resolve("metadata").toString(), variables);
    parent.getSerializer(DatabaseMeta.class).save(database("crm"));
    // The project's own warehouse overrides the parent's
    parent.getSerializer(DatabaseMeta.class).save(database("warehouse"));
    JsonMetadataProvider hopConfig =
        new JsonMetadataProvider(
            Encr.getEncoder(), tempDir.resolve("config/metadata").toString(), variables);
    hopConfig.getSerializer(DatabaseMeta.class).save(database("audit"));
    Path sharedFolder = tempDir.resolve("shared");
    new JsonMetadataProvider(Encr.getEncoder(), sharedFolder.toString(), variables)
        .getSerializer(DatabaseMeta.class)
        .save(database("finance"));
    SharedMetadataProvider shared =
        new SharedMetadataProvider(variables, sharedFolder.toString(), sharedFolder.toString());
    MultiMetadataProvider multi =
        new MultiMetadataProvider(variables, shared, hopConfig, parent, metadataProvider);
    // The harvested project needn't be registered for its own folder to count as its own
    registered = Map.of("base", baseHome.toString());

    new McpHarvester(LogChannel.GENERAL, variables, multi)
        .withRegisteredProjects(() -> registered)
        .harvest(configuration);

    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertDefinedIn(store, "warehouse", PROJECT, false);
      assertDefinedIn(store, "crm", "base", true);
      assertDefinedIn(store, "audit", ProjectHarvester.DEFINED_IN_METADATA_FOLDER, true);
      assertDefinedIn(store, "finance", ProjectHarvester.DEFINED_IN_SHARED, true);
      // Where, never a path
      String content = new String(Files.readAllBytes(storeFile), StandardCharsets.ISO_8859_1);
      assertFalse(content.contains(baseHome.toString()), "a folder is in the store");
    }
  }

  private static DatabaseMeta database(String name) {
    return new DatabaseMeta(name, "SQLITE", "Native", null, name + ".db", null, "sa", null);
  }

  private static void assertDefinedIn(
      IMcpKnowledgeStoreConnection store, String name, String definedIn, boolean inherited)
      throws HopException {
    HarvestNode node = store.getNode(McpIds.metadataNode(PROJECT, "rdbms", name));
    assertNotNull(node, name);
    assertEquals(definedIn, node.properties().get(ProjectHarvester.PROPERTY_DEFINED_IN), name);
    assertEquals(
        Boolean.toString(inherited), node.properties().get(ProjectHarvester.PROPERTY_INHERITED));
  }

  @Test
  void noSecretEndsUpInTheStore() throws Exception {
    harvester().harvest(configuration);

    String content = new String(Files.readAllBytes(storeFile), StandardCharsets.ISO_8859_1);
    String encrypted = Encr.encryptPasswordIfNotUsingVariables(DB_PASSWORD);
    assertFalse(content.contains(DB_PASSWORD), "the connection password is in the store");
    assertFalse(
        content.contains(encrypted.substring(Encr.PASSWORD_ENCRYPTED_PREFIX.length())),
        "the encrypted connection password is in the store");
    assertFalse(content.contains(VARIABLE_VALUE), "a variable value is in the store");
    // What should be there is
    assertTrue(content.contains("DB_PASSWORD"));
  }

  @Test
  void aProjectHarvestNeedsAProject() {
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, "");
    HopException e = assertThrows(HopException.class, () -> harvester().harvest(configuration));
    assertTrue(e.getMessage().contains("-j or -e"), e.getMessage());
  }

  @Test
  void anInvalidExclusionIsReported() {
    configuration.setExcludedFiles("archive/(");
    assertThrows(HopException.class, () -> harvester().harvest(configuration));
  }

  @Test
  void theRuntimeLayerAloneNeedsNoProject() throws Exception {
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_NAME, "");
    configuration.setHarvestingProject(false);
    McpHarvester.Result result = harvester().harvest(configuration);
    assertTrue(result.added() > 0);
    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertTrue(store.getSourceHashes(PROJECT).isEmpty());
      assertEquals(Set.of(), store.getProjects());
    }
  }

  @Test
  void theStoreAndConfigurationSurviveAJsonRoundTrip() throws Exception {
    McpKnowledgeStoreMeta loaded = McpKnowledgeStoreMeta.load(metadataProvider, "knowledge");
    assertTrue(loaded.getStore() instanceof SqliteMcpKnowledgeStore);
    assertEquals(storeFile.toString(), ((SqliteMcpKnowledgeStore) loaded.getStore()).getFilename());
    McpConfiguration loadedConfiguration =
        metadataProvider.getSerializer(McpConfiguration.class).load("default");
    assertEquals("knowledge", loadedConfiguration.getKnowledgeStore());
    assertEquals("archive/.*", loadedConfiguration.getExcludedFiles());
    assertTrue(loadedConfiguration.isHarvestingProject());
    assertTrue(Const.NVL(loadedConfiguration.getDescription(), "").isEmpty());
  }

  @Test
  void excludedFilesAreLeftOutWhateverTheCaseOfTheirPath() throws Exception {
    writePipeline(home.resolve("ARCHIVE/upper.hpl"), "Excluded as well");

    harvester().harvest(configuration);

    try (IMcpKnowledgeStoreConnection store = openStore()) {
      assertNull(
          store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "ARCHIVE/upper.hpl")));
      assertNotNull(store.getNode(McpIds.fileNode(McpIds.LABEL_PIPELINE, PROJECT, "load.hpl")));
    }
  }
}
