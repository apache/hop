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

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpFileToolsTest {
  private static final String SECRET = "ItSup3rS3cretPassword";
  private static final String SQL = "SELECT id, amount FROM orders";

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private IHopMetadataProvider metadataProvider;
  private McpFileTools tools;
  private IMcpKnowledgeStoreConnection connection;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = tempDir.resolve("project");
    Files.createDirectories(home);
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);

    write("load.hpl", pipelineXml(SQL));
    write("archive/old.hpl", pipelineXml(SQL));
    write("main.hwf", workflowXml());

    tools =
        new McpFileTools(
            home.toString(),
            Pattern.compile("archive/.*"),
            variables,
            metadataProvider,
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS));
  }

  @AfterEach
  void tearDown() throws HopException {
    if (connection != null) {
      connection.close();
    }
  }

  /** read (a test transform with SQL), secret (one with a password) and out (Dummy). */
  private String pipelineXml(String sql) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setConnection("warehouse");
    read.setSql(sql);
    TransformMeta readMeta = new TransformMeta("McpTestTransform", "read", read);
    readMeta.setLocation(100, 100);
    McpTestTransformMeta secret = new McpTestTransformMeta();
    secret.setPassword(SECRET);
    TransformMeta secretMeta = new TransformMeta("McpTestTransform", "secret", secret);
    secretMeta.setLocation(100, 200);
    TransformMeta outMeta = new TransformMeta("Dummy", "out", new DummyMeta());
    outMeta.setLocation(300, 100);
    pipelineMeta.addTransform(readMeta);
    pipelineMeta.addTransform(secretMeta);
    pipelineMeta.addTransform(outMeta);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(readMeta, outMeta));
    return pipelineMeta.getXml(variables);
  }

  private String workflowXml() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    // With a description: replace_action reads an empty one as null and leaves it out
    dummy.setDescription("Does nothing");
    dummy.setLocation(200, 100);
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    return workflowMeta.getXml(variables);
  }

  private void write(String path, String xml) throws Exception {
    Path file = home.resolve(path);
    Files.createDirectories(file.getParent());
    Files.writeString(file, xml, StandardCharsets.UTF_8);
  }

  private Map<String, Object> transform(String path, String name) throws HopException {
    return tools.getTransform(Map.of("path", path, "name", name));
  }

  private Map<String, Object> action(String path, String name) throws HopException {
    return tools.getAction(Map.of("path", path, "name", name));
  }

  private PipelineMeta load() throws Exception {
    return new PipelineMeta(home.resolve("load.hpl").toString(), metadataProvider, variables);
  }

  @Test
  void aTransformIsReturnedAsTheXmlOfItsTransformElement() throws Exception {
    Map<String, Object> result = transform("load.hpl", "read");

    assertEquals("load.hpl", result.get("path"));
    assertEquals("read", result.get("name"));
    assertEquals("McpTestTransform", result.get("pluginId"));
    String xml = (String) result.get("xml");
    assertTrue(xml.startsWith("<transform>"), xml);
    assertTrue(xml.endsWith("</transform>"), xml);
    assertEquals(SQL, XmlHandler.getTagValue(XmlHandler.loadXmlString(xml, "transform"), "sql"));
    assertEquals(
        "warehouse",
        XmlHandler.getTagValue(XmlHandler.loadXmlString(xml, "transform"), "connection"));
  }

  @Test
  void theXmlIsWhatReplaceTransformTakesAndChangesNothing() throws Exception {
    String xml = (String) transform("load.hpl", "read").get("xml");
    PipelineMeta pipelineMeta = load();
    List<PipelineEdit> edits = List.of(new PipelineEdit.ReplaceTransform("read", xml));

    assertFalse(PipelineEditor.check(pipelineMeta, edits, metadataProvider).get(0).blocked());
    assertEquals(
        PipelineEditor.dryRun(pipelineMeta, List.of(), metadataProvider),
        PipelineEditor.dryRun(pipelineMeta, edits, metadataProvider));
  }

  @Test
  void aNameIsFoundIgnoringCaseAndSpacesAndReturnedAsTheFileHasIt() throws Exception {
    assertEquals("read", transform("load.hpl", "  READ ").get("name"));
    assertEquals("Nothing", action("main.hwf", "nothing").get("name"));
  }

  @Test
  void aSecretIsRedacted() throws Exception {
    String xml = (String) transform("load.hpl", "secret").get("xml");

    assertTrue(xml.contains("<password>" + McpRedactor.REDACTED + "</password>"), xml);
    assertFalse(xml.contains(SECRET), xml);
    assertFalse(xml.contains(Encr.encryptPasswordIfNotUsingVariables(SECRET)), xml);
    assertFalse(Files.readString(home.resolve("load.hpl")).contains(McpRedactor.REDACTED));
  }

  @Test
  void theFileIsReadAsItIsNow() throws Exception {
    write("load.hpl", pipelineXml("SELECT 1"));

    String xml = (String) transform("load.hpl", "read").get("xml");
    assertEquals(
        "SELECT 1", XmlHandler.getTagValue(XmlHandler.loadXmlString(xml, "transform"), "sql"));
  }

  @Test
  void anActionIsReturnedAsTheXmlOfItsActionElementThatReplaceActionTakes() throws Exception {
    Map<String, Object> result = action("main.hwf", "Nothing");

    assertEquals("main.hwf", result.get("path"));
    assertEquals("DUMMY", result.get("pluginId"));
    String xml = (String) result.get("xml");
    assertTrue(xml.startsWith("<action>"), xml);
    assertTrue(xml.endsWith("</action>"), xml);

    WorkflowMeta workflowMeta =
        new WorkflowMeta(variables, home.resolve("main.hwf").toString(), metadataProvider);
    List<WorkflowEdit> edits = List.of(new WorkflowEdit.ReplaceAction("Nothing", xml));
    assertFalse(WorkflowEditor.check(workflowMeta, edits, metadataProvider).get(0).blocked());
    assertEquals(
        WorkflowEditor.dryRun(workflowMeta, List.of(), metadataProvider, variables),
        WorkflowEditor.dryRun(workflowMeta, edits, metadataProvider, variables));
  }

  @Test
  void aNameThatIsntThereIsRefusedWithTheNamesThatAre() {
    IllegalArgumentException transform =
        assertThrows(IllegalArgumentException.class, () -> transform("load.hpl", "write"));
    assertTrue(transform.getMessage().contains("read, secret, out"), transform.getMessage());

    IllegalArgumentException action =
        assertThrows(IllegalArgumentException.class, () -> action("main.hwf", "Something"));
    assertTrue(action.getMessage().contains("Start, Nothing"), action.getMessage());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "archive/old.hpl",
        "Archive/Old.hpl",
        "../outside.hpl",
        "/etc/load.hpl",
        ".hidden/load.hpl",
        "${PROJECT_HOME}/load.hpl",
        "missing.hpl",
        "main.hwf"
      })
  void aFileThatCantBeReadIsRefused(String path) throws Exception {
    write("../outside.hpl", pipelineXml(SQL));
    write(".hidden/load.hpl", pipelineXml(SQL));

    assertThrows(IllegalArgumentException.class, () -> transform(path, "read"));
  }

  @Test
  void aPipelineIsNotReadAsAWorkflow() {
    assertThrows(IllegalArgumentException.class, () -> action("load.hpl", "read"));
  }

  @Test
  void aPathAndANameAreRequired() {
    assertThrows(IllegalArgumentException.class, () -> tools.getTransform(Map.of("name", "read")));
    assertThrows(IllegalArgumentException.class, () -> tools.getAction(Map.of("path", "main.hwf")));
  }

  @Test
  void aFileHopCantReadIsAnError() throws Exception {
    write("broken.hpl", "<pipeline><info>");

    HopException e = assertThrows(HopException.class, () -> transform("broken.hpl", "read"));
    assertTrue(e.getMessage().contains("Unable to read pipeline 'broken.hpl'"), e.getMessage());
  }

  @Test
  void theToolsAreProposeToolsThatChangeNothing() throws Exception {
    SqliteMcpKnowledgeStore store = new SqliteMcpKnowledgeStore();
    store.setFilename(tempDir.resolve("store.db").toString());
    connection = store.connect(LogChannel.GENERAL, new Variables(), null);
    connection.initialize();
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    McpStdioServer server = new McpStdioServer();
    McpValidateTools validateTools =
        new McpValidateTools(home.toString(), null, variables, metadataProvider, redactor);
    // They serve settings, such as SQL, which the read tools never do
    List<SyncToolSpecification> read =
        new McpReadTools(connection, "sales", redactor, metadataProvider, validateTools)
            .specifications(server.getJsonMapper());
    assertFalse(names(read).contains(McpFileTools.GET_TRANSFORM));
    assertFalse(names(read).contains(McpFileTools.GET_ACTION));
    assertFalse(McpStdioServer.instructions("sales", read).contains(McpFileTools.GET_TRANSFORM));

    List<SyncToolSpecification> propose =
        new McpProposeTools(
                home.toString(),
                null,
                variables,
                metadataProvider,
                redactor,
                new McpProposals(Duration.ofMinutes(60)))
            .forOwner("alice")
            .specifications(server.getJsonMapper());
    for (String name :
        List.of(McpFileTools.COMPARE_FILES, McpFileTools.GET_TRANSFORM, McpFileTools.GET_ACTION)) {
      SyncToolSpecification tool =
          propose.stream().filter(t -> name.equals(t.tool().name())).findFirst().orElseThrow();
      assertTrue(tool.tool().annotations().readOnlyHint());
    }
    assertTrue(McpStdioServer.instructions("sales", propose).contains(McpFileTools.GET_TRANSFORM));
  }

  private static List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(t -> t.tool().name()).toList();
  }
}
