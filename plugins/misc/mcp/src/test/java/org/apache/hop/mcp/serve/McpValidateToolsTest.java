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
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpValidateToolsTest {
  private static final String DISTRIBUTE = "<distribute>Y</distribute>";
  private static final String SECRET = "ItSup3rS3cretPassword";

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private String loadXml;
  private McpValidateTools tools;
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
    variables.setVariable("WAREHOUSE_PASSWORD", SECRET);
    variables.setVariable("OTHER_CONNECTION", "elsewhere");
    JsonMetadataProvider metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
    metadataProvider
        .getSerializer(DatabaseMeta.class)
        .save(new DatabaseMeta("warehouse", "SQLITE", "Native", null, "w.db", null, null, null));

    loadXml = pipelineXml("warehouse");
    write("load.hpl", loadXml);
    write("archive/old.hpl", loadXml);
    write("main.hwf", workflowXml());

    tools =
        new McpValidateTools(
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

  /** read (a test transform naming a connection) to out (Dummy), as Hop writes it. */
  private String pipelineXml(String connection) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setConnection(connection);
    TransformMeta readMeta = new TransformMeta("McpTestTransform", "read", read);
    readMeta.setLocation(100, 100);
    TransformMeta outMeta = new TransformMeta("Dummy", "out", new DummyMeta());
    outMeta.setLocation(300, 100);
    pipelineMeta.addTransform(readMeta);
    pipelineMeta.addTransform(outMeta);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(readMeta, outMeta));
    return pipelineMeta.getXml(variables);
  }

  private String workflowXml() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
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

  private Map<String, Object> validate(String path) throws HopException {
    return tools.validateFile(Map.of("path", path));
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> findings(Map<String, Object> result) {
    return (List<Map<String, Object>>) result.get("findings");
  }

  /** The line of the first occurrence of a text, from 1. */
  private static int lineOf(String xml, String text) {
    return xml.substring(0, xml.indexOf(text)).split("\n", -1).length;
  }

  @Test
  void whatHopWritesHasNoFindings() throws Exception {
    Map<String, Object> pipeline = validate("load.hpl");
    assertEquals("load.hpl", pipeline.get("path"));
    assertEquals(0, pipeline.get("errors"));
    assertEquals(0, pipeline.get("warnings"));
    assertEquals(List.of(), findings(pipeline));

    Map<String, Object> workflow = validate("main.hwf");
    assertEquals(0, workflow.get("errors"));
    assertEquals(List.of(), findings(workflow));
  }

  @Test
  void aSettingGivenTwiceIsARoundTripError() throws Exception {
    // The Dummy transform comes second: its distribute is the second one in the file
    int second = loadXml.indexOf(DISTRIBUTE, loadXml.indexOf(DISTRIBUTE) + 1);
    String twice =
        loadXml.substring(0, second)
            + DISTRIBUTE
            + "\n<distribute>N</distribute>"
            + loadXml.substring(second + DISTRIBUTE.length());
    write("twice.hpl", twice);

    Map<String, Object> result = validate("twice.hpl");
    assertEquals(1, result.get("errors"), result.toString());
    assertEquals(0, result.get("warnings"));
    Map<String, Object> finding = findings(result).get(0);
    assertEquals("error", finding.get("severity"));
    assertEquals("round_trip", finding.get("check"));
    assertEquals(lineOf(twice, "<distribute>N</distribute>"), finding.get("line"));
    assertFalse(finding.containsKey("column"));
    assertEquals("transform 'out' (Dummy)", finding.get("part"));
    assertTrue(finding.get("message").toString().contains("more than once"), finding.toString());
  }

  @Test
  void aMissingConnectionIsAReferencesWarning() throws Exception {
    String xml = pipelineXml("gone");
    write("gone.hpl", xml);

    Map<String, Object> result = validate("gone.hpl");
    assertEquals(0, result.get("errors"));
    assertEquals(1, result.get("warnings"), result.toString());
    Map<String, Object> finding = findings(result).get(0);
    assertEquals("warning", finding.get("severity"));
    assertEquals("references", finding.get("check"));
    assertEquals("transform 'read' (McpTestTransform)", finding.get("part"));
    assertTrue(finding.get("message").toString().contains("gone"), finding.toString());
  }

  @Test
  void aSchemaErrorHasALineAndAColumn() throws Exception {
    String misspelt = loadXml.replaceFirst("<distribute>", "<distribut>");
    misspelt = misspelt.replaceFirst("</distribute>", "</distribut>");
    write("misspelt.hpl", misspelt);

    Map<String, Object> result = validate("misspelt.hpl");
    Map<String, Object> finding = findings(result).get(0);
    assertEquals("error", finding.get("severity"));
    assertEquals("schema", finding.get("check"));
    assertEquals(lineOf(misspelt, "<distribut>"), finding.get("line"));
    assertTrue(finding.containsKey("column"));
  }

  @Test
  void anEncodedPasswordInAMessageIsRedacted() throws Exception {
    String secret = Encr.encryptPasswordIfNotUsingVariables("ItS3cretValue");
    write(
        "secret.hpl", loadXml.replaceFirst(DISTRIBUTE, "<distribute>" + secret + "</distribute>"));

    Map<String, Object> result = validate("secret.hpl");
    String served = result.toString();
    assertTrue((Integer) result.get("errors") > 0, served);
    assertFalse(served.contains(secret), served);
    assertTrue(served.contains(McpRedactor.REDACTED), served);
  }

  @Test
  void aNameThatUsesASecretVariableIsNotResolved() throws Exception {
    write("secret.hpl", pipelineXml("${WAREHOUSE_PASSWORD}"));
    Map<String, Object> secret = validate("secret.hpl");
    assertFalse(secret.toString().contains(SECRET), secret.toString());
    assertEquals(List.of(), findings(secret));

    // Other variables are resolved
    write("other.hpl", pipelineXml("${OTHER_CONNECTION}"));
    Map<String, Object> other = validate("other.hpl");
    assertEquals(1, other.get("warnings"), other.toString());
    assertTrue(findings(other).get(0).get("message").toString().contains("'elsewhere'"));
  }

  @Test
  void theFileIsReadAsItIsNow() throws Exception {
    assertEquals(0, validate("load.hpl").get("warnings"));
    write("load.hpl", pipelineXml("gone"));
    assertEquals(1, validate("load.hpl").get("warnings"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "../outside.hpl",
        "/etc/load.hpl",
        "sub/../../outside.hpl",
        ".hidden/load.hpl",
        "${PROJECT_HOME}/load.hpl",
        "file:///load.hpl",
        "archive/old.hpl",
        "Archive/old.hpl",
        "ARCHIVE/OLD.HPL",
        "load.hpl/"
      })
  void aPathOutsideTheProjectOrExcludedIsRefused(String path) {
    assertThrows(IllegalArgumentException.class, () -> validate(path));
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing.hpl", "load.json", "load.hpl.bak"})
  void aFileThatIsntThereOrIsntAPipelineOrWorkflowIsRefused(String path) {
    assertThrows(IllegalArgumentException.class, () -> validate(path));
  }

  @Test
  void aPathIsRequired() {
    assertThrows(IllegalArgumentException.class, () -> tools.validateFile(Map.of()));
  }

  @Test
  void theToolIsAReadToolOnlyWithAProject() throws Exception {
    SqliteMcpKnowledgeStore store = new SqliteMcpKnowledgeStore();
    store.setFilename(tempDir.resolve("store.db").toString());
    connection = store.connect(LogChannel.GENERAL, new Variables(), null);
    connection.initialize();
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    McpStdioServer server = new McpStdioServer();
    List<SyncToolSpecification> without =
        new McpReadTools(connection, null, redactor, null, null)
            .specifications(server.getJsonMapper());
    assertFalse(names(without).contains(McpValidateTools.VALIDATE_FILE));
    assertFalse(
        McpStdioServer.instructions(null, without).contains(McpValidateTools.VALIDATE_FILE));

    List<SyncToolSpecification> with =
        new McpReadTools(connection, "sales", redactor, null, tools)
            .specifications(server.getJsonMapper());
    SyncToolSpecification tool =
        with.stream()
            .filter(t -> McpValidateTools.VALIDATE_FILE.equals(t.tool().name()))
            .findFirst()
            .orElseThrow();
    assertTrue(tool.tool().annotations().readOnlyHint());
    assertTrue(McpStdioServer.instructions("sales", with).contains(McpValidateTools.VALIDATE_FILE));
  }

  private static List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(t -> t.tool().name()).toList();
  }
}
