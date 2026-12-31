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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class McpFileComparisonTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SECRET = "ItSup3rS3cretPassword";

  @TempDir Path home;

  private final IVariables variables = new Variables();
  private McpFileTools tools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    tools =
        new McpFileTools(
            home.toString(),
            Pattern.compile("archive/.*"),
            variables,
            new MemoryMetadataProvider(),
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS));
  }

  /** read, a test transform with SQL and a password, to out, a Dummy. */
  private static PipelineMeta pipeline(String name) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setNameSynchronizedWithFilename(true);
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setSql("SELECT *\nFROM orders");
    read.setPassword(SECRET);
    pipelineMeta.addTransform(new TransformMeta("McpTestTransform", "read", read));
    pipelineMeta.addTransform(dummy("out"));
    pipelineMeta.addPipelineHop(hop(pipelineMeta, "read", "out"));
    return pipelineMeta;
  }

  private static TransformMeta dummy(String name) {
    return new TransformMeta("Dummy", name, new DummyMeta());
  }

  private static PipelineHopMeta hop(PipelineMeta pipelineMeta, String from, String to) {
    return new PipelineHopMeta(pipelineMeta.findTransform(from), pipelineMeta.findTransform(to));
  }

  private static McpTestTransformMeta read(PipelineMeta pipelineMeta) {
    return (McpTestTransformMeta) pipelineMeta.findTransform("read").getTransform();
  }

  private void write(String path, String xml) throws Exception {
    Files.createDirectories(home.resolve(path).getParent());
    Files.writeString(home.resolve(path), xml, StandardCharsets.UTF_8);
  }

  private JsonNode compare(PipelineMeta pipeline, PipelineMeta other) throws Exception {
    write("a.hpl", pipeline.getXml(variables));
    write("b.hpl", other.getXml(variables));
    return JSON.valueToTree(tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl")));
  }

  @Test
  void whereThingsAreAndWhoSavedThemDoesntCount() throws Exception {
    PipelineMeta moved = pipeline("b");
    moved.setModifiedDate(new Date(0));
    moved.setModifiedUser("someone");
    moved.setCreatedHopVersion("2.0");
    moved.findTransform("read").setLocation(500, 300);
    // Empty is the same as left out
    moved.findTransform("read").setDescription("");
    moved.setDescription("");
    PipelineMeta pipeline = pipeline("a");
    pipeline.addNote(new NotePadMeta("a note", 1, 2, 3, 4));
    moved.addNote(new NotePadMeta("a note", 5, 6, 7, 8));

    assertEquals(
        JSON.readTree("{\"path\": \"a.hpl\", \"otherPath\": \"b.hpl\", \"same\": true}"),
        compare(pipeline, moved));
  }

  @Test
  void whatOnlyOneOfThemHasIsGiven() throws Exception {
    PipelineMeta pipeline = pipeline("a");
    pipeline.addTransform(dummy("only here"));
    pipeline.addPipelineHop(hop(pipeline, "out", "only here"));
    PipelineMeta other = pipeline("b");
    McpTestTransformMeta audit = new McpTestTransformMeta();
    audit.setSql("SELECT 1");
    other.addTransform(new TransformMeta("McpTestTransform", "audit", audit));
    // The same hop, but disabled
    other.getPipelineHop(0).setEnabled(false);

    JsonNode result = compare(pipeline, other);

    assertFalse(result.path("same").asBoolean());
    assertEquals(
        JSON.readTree(
            """
            {"transforms": [{"name": "only here", "pluginId": "Dummy"}],
             "hops": [{"from": "read", "to": "out", "enabled": true},
                      {"from": "out", "to": "only here", "enabled": true}]}
            """),
        result.path("onlyInPath"));
    assertEquals(
        JSON.readTree(
            """
            {"transforms": [{"name": "audit", "pluginId": "McpTestTransform"}],
             "hops": [{"from": "read", "to": "out", "enabled": false}]}
            """),
        result.path("onlyInOtherPath"));
    assertFalse(result.has("changed"), result::toString);
    assertFalse(result.has("settings"), result::toString);
  }

  @Test
  void aNewNameIsNoOtherTransform() throws Exception {
    PipelineMeta other = pipeline("b");
    other.findTransform("read").setName("read the orders");

    JsonNode result = compare(pipeline("a"), other);

    assertEquals(
        JSON.readTree("[{\"name\": \"read\", \"otherName\": \"read the orders\"}]"),
        result.path("renamed"));
    // The hop from it is the same one
    assertEquals(4, result.size(), result::toString);
  }

  @Test
  void aTransformThatDiffersGivesADiff() throws Exception {
    PipelineMeta other = pipeline("b");
    read(other).setSql("SELECT *\nFROM invoices");
    TransformErrorMeta errors =
        new TransformErrorMeta(other.findTransform("read"), other.findTransform("out"));
    errors.setEnabled(true);
    other.findTransform("read").setTransformErrorMeta(errors);
    other.addParameterDefinition("REGION", "north", "Which orders");

    JsonNode result = compare(pipeline("a"), other);

    assertEquals(1, result.path("changed").size(), result::toString);
    JsonNode changed = result.path("changed").get(0);
    assertEquals("read", changed.path("name").asText());
    String diff = changed.path("diff").asText();
    assertTrue(diff.startsWith("@@ "), diff);
    assertTrue(diff.contains("\n-FROM orders</sql>\n+FROM invoices</sql>\n"), diff);
    assertTrue(diff.contains("+  <target_transform>out</target_transform>"), diff);
    assertFalse(diff.contains("source_transform"), diff);
    String settings = result.path("settings").asText();
    assertTrue(settings.contains("<name>REGION</name>"), settings);
    assertFalse(settings.contains("invoices"), settings);
    assertFalse(result.toString().contains(SECRET), result::toString);
    assertEquals(5, result.size(), result::toString);
  }

  @Test
  void aSecretThatDiffersOnlySaysSo() throws Exception {
    PipelineMeta other = pipeline("b");
    read(other).setPassword("another secret");

    JsonNode result = compare(pipeline("a"), other);

    String diff = result.path("changed").get(0).path("diff").asText();
    assertTrue(diff.contains("-  <password>[redacted]</password>"), diff);
    assertTrue(diff.contains("+  <password>[redacted, changed]</password>"), diff);
    for (String secret : List.of(SECRET, "another secret")) {
      assertFalse(diff.contains(secret), diff);
      assertFalse(diff.contains(Encr.encryptPasswordIfNotUsingVariables(secret)), diff);
    }
  }

  /** A pipeline with one transform, given what is in its element after the name and type. */
  private void write(String path, String description, String settings) throws Exception {
    write(
        path,
        """
        <pipeline>
          <info>
            <name>load</name>
            <description>%s</description>
          </info>
          <transform>
            <name>read</name>
            <type>DataGrid</type>
            %s
          </transform>
        </pipeline>
        """
            .formatted(description, settings));
  }

  private boolean isSame(String settings, String otherSettings) throws Exception {
    write("a.hpl", "", settings);
    write("b.hpl", "", otherSettings);
    return Boolean.TRUE.equals(
        tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl")).get("same"));
  }

  @Test
  void anEmptySettingInAListDoesntCount() throws Exception {
    String file = "<files><file><path>orders.yaml</path>%s</file></files>";
    assertTrue(isSame(file.formatted("<filemask/>"), file.formatted("")));
    assertTrue(isSame(file.formatted("<fields/><filemask></filemask>"), file.formatted("")));
    assertFalse(isSame(file.formatted("<filemask>*</filemask>"), file.formatted("")));
    // One of spaces, such as a separator, is not empty
    assertFalse(isSame(file.formatted("<filemask> </filemask>"), file.formatted("")));
  }

  @Test
  void anEmptyValueInAListCounts() throws Exception {
    String data = "<data><line>%s</line></data>";
    assertFalse(
        isSame(data.formatted("<item>a</item><item/>"), data.formatted("<item/><item>a</item>")));
    assertFalse(isSame(data.formatted("<item>a</item><item/>"), data.formatted("<item>a</item>")));
    assertFalse(isSame(data.formatted("<item/>"), data.formatted("")));
    assertTrue(isSame(data.formatted("<item></item>"), data.formatted("<item/>")));
  }

  @Test
  void everyDiffThatFitsIsGiven() throws Exception {
    PipelineMeta pipeline = pipeline("load");
    PipelineMeta other = pipeline("load");
    read(other).setSql("SELECT 1 -- " + "x".repeat(McpFileComparison.MAX_DIFFS));
    for (PipelineMeta file : List.of(pipeline, other)) {
      McpTestTransformMeta small = new McpTestTransformMeta();
      small.setSql(file == other ? "SELECT 2" : "SELECT 1");
      file.addTransform(new TransformMeta("McpTestTransform", "small", small));
    }

    JsonNode result = compare(pipeline, other);

    assertFalse(result.at("/changed/0").has("diff"), result::toString);
    assertEquals("small", result.at("/changed/1/name").asText());
    assertTrue(result.at("/changed/1/diff").asText().contains("+  <sql>SELECT 2</sql>"));
    assertTrue(result.path("note").asText().contains("give 'name'"), result::toString);
  }

  @Test
  void theDiffOfTheOtherSettingsIsLimitedToo() throws Exception {
    write("a.hpl", "", "<rows>1</rows>");
    write("b.hpl", "x".repeat(McpFileComparison.MAX_DIFFS), "<rows>2</rows>");

    JsonNode result =
        JSON.valueToTree(tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl")));

    String settings = result.path("settings").asText();
    assertTrue(settings.startsWith("@@ "), settings);
    assertTrue(settings.endsWith("x [cut off]"), settings);
    assertEquals(McpFileComparison.MAX_DIFFS + " [cut off]".length(), settings.length());
    // There is no room left for the transform
    assertFalse(result.at("/changed/0").has("diff"), result::toString);
    assertTrue(result.has("note"), result::toString);
  }

  @Test
  void oneTransformIsComparedByItself() throws Exception {
    PipelineMeta other = pipeline("b");
    read(other).setSql("SELECT 1 -- " + "x".repeat(McpFileComparison.MAX_DIFFS));
    other.addTransform(dummy("more"));

    // Too long to give with all the rest
    JsonNode result = compare(pipeline("a"), other);
    JsonNode read = result.path("changed").get(0);
    assertEquals("read", read.path("name").asText());
    assertFalse(read.has("diff"));
    assertTrue(result.path("note").asText().contains("give 'name'"), result::toString);

    Map<String, Object> one =
        tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl", "name", " READ "));
    assertEquals(List.of("path", "otherPath", "same", "changed"), List.copyOf(one.keySet()));
    assertTrue(JSON.valueToTree(one).at("/changed/0/diff").asText().contains("+  <sql>SELECT 1"));
    one = tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl", "name", "out"));
    assertEquals(true, one.get("same"));
    assertNull(one.get("changed"));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tools.compareFiles(Map.of("path", "a.hpl", "otherPath", "b.hpl", "name", "more")));
    assertTrue(e.getMessage().contains("'path' has: read, out"), e.getMessage());
    assertTrue(e.getMessage().contains("'otherPath' has: read, out, more"), e.getMessage());
  }

  @Test
  void workflowsAreComparedTheSameWay() throws Exception {
    WorkflowMeta workflow = workflow("nothing");
    WorkflowMeta other = workflow("nothing at all");
    other.findAction("Wait").setLocation(9, 9);
    other.getWorkflowHop(0).setConditional();
    write("a.hwf", workflow.getXml(variables));
    write("b.hwf", other.getXml(variables));

    JsonNode result =
        JSON.valueToTree(tools.compareFiles(Map.of("path", "a.hwf", "otherPath", "b.hwf")));

    assertEquals(1, result.path("changed").size(), result::toString);
    assertEquals("Wait", result.at("/changed/0/name").asText());
    assertTrue(result.at("/changed/0/diff").asText().contains("nothing at all"), result::toString);
    assertEquals(
        JSON.readTree(
            """
            {"hops": [{"from": "Start", "to": "Wait", "enabled": true, "evaluation": true,
                       "unconditional": true}]}
            """),
        result.path("onlyInPath"));
    assertFalse(result.at("/onlyInOtherPath/hops/0/unconditional").asBoolean());
    assertEquals(6, result.size(), result::toString);
  }

  private static WorkflowMeta workflow(String description) {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("w");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta wait = new ActionMeta(new ActionDummy("Wait"));
    wait.setDescription(description);
    workflowMeta.addAction(start);
    workflowMeta.addAction(wait);
    WorkflowHopMeta hop = new WorkflowHopMeta(start, wait);
    hop.setUnconditional();
    workflowMeta.addWorkflowHop(hop);
    return workflowMeta;
  }

  @ParameterizedTest
  @CsvSource({
    "a.hpl, b.hwf",
    "b.hwf, a.hpl",
    "a.hpl, archive/a.hpl",
    "archive/a.hpl, a.hpl",
    "a.hpl, ../a.hpl",
    "a.hpl, missing.hpl",
    "a.txt, a.txt"
  })
  void filesThatCantBeComparedAreRefused(String path, String otherPath) throws Exception {
    for (String file : List.of("a.hpl", "archive/a.hpl", "a.txt")) {
      write(file, pipeline("a").getXml(variables));
    }
    write("b.hwf", workflow("").getXml(variables));

    assertThrows(
        IllegalArgumentException.class,
        () -> tools.compareFiles(Map.of("path", path, "otherPath", otherPath)));
  }
}
