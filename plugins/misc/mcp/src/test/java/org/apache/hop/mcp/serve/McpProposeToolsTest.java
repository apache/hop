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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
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
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpProposeToolsTest {
  private static final String SECRET = "ItSup3rS3cretPassword";

  @TempDir Path tempDir;

  private Path home;
  private McpProposals proposals;
  private McpProposeTools tools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = tempDir.resolve("project");
    Files.createDirectories(home);
    IVariables variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    variables.setVariable("WAREHOUSE_PASSWORD", SECRET);
    variables.setVariable("OTHER_CONNECTION", "elsewhere");
    JsonMetadataProvider metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
    metadataProvider
        .getSerializer(DatabaseMeta.class)
        .save(new DatabaseMeta("warehouse", "SQLITE", "Native", null, "w.db", null, null, null));

    writePipeline(home.resolve("load.hpl"), variables);
    writePipeline(home.resolve("archive/old.hpl"), variables);
    writeWorkflow(home.resolve("main.hwf"), variables);

    proposals = new McpProposals(Duration.ofMinutes(60));
    tools =
        new McpProposeTools(
            home.toString(),
            Pattern.compile("archive/.*"),
            variables,
            metadataProvider,
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
            proposals);
  }

  /** read (a test transform naming a connection that doesn't exist) to out (Dummy). */
  private static void writePipeline(Path path, IVariables variables) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setConnection("gone");
    TransformMeta readMeta = new TransformMeta("McpTestTransform", "read", read);
    readMeta.setLocation(100, 100);
    TransformMeta outMeta = new TransformMeta("Dummy", "out", new DummyMeta());
    outMeta.setLocation(300, 100);
    pipelineMeta.addTransform(readMeta);
    pipelineMeta.addTransform(outMeta);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(readMeta, outMeta));
    Files.createDirectories(path.getParent());
    Files.writeString(path, pipelineMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private static void writeWorkflow(Path path, IVariables variables) throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    dummy.setLocation(200, 100);
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    Files.writeString(path, workflowMeta.getXml(variables), StandardCharsets.UTF_8);
  }

  private static Map<String, Object> arguments(String path, Map<?, ?>... edits) {
    Map<String, Object> arguments = new LinkedHashMap<>();
    arguments.put("path", path);
    arguments.put("edits", new ArrayList<>(List.of(edits)));
    return arguments;
  }

  private static Map<String, Object> addDummy(String name) {
    return Map.of("op", "add_transform", "name", name, "pluginId", "Dummy", "x", 500, "y", 100);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> findings(Map<String, Object> result) {
    return (List<Map<String, Object>>) result.get("findings");
  }

  @Test
  void aChangeBecomesAProposalAndTheFileStaysAsItWas() throws Exception {
    byte[] before = Files.readAllBytes(home.resolve("load.hpl"));

    Map<String, Object> result =
        tools.proposePipelineChange(
            arguments(
                "load.hpl",
                addDummy("copy"),
                Map.of("op", "add_hop", "from", "out", "to", "copy")));

    String diff = (String) result.get("diff");
    assertTrue(diff.startsWith("--- a/load.hpl\n+++ b/load.hpl\n@@"), diff);
    assertTrue(diff.contains("\n+    <name>copy</name>"), diff);
    assertTrue(diff.contains("\n+      <to>copy</to>"), diff);
    assertFalse(diff.contains("\n-"), "nothing is removed: " + diff);
    assertEquals("pipeline", result.get("type"));
    assertEquals(false, result.get("create"));
    assertNull(result.get("file"), "the file comes with get_proposal");

    String id = (String) result.get("id");
    McpProposal proposal = proposals.get(id);
    assertEquals(DigestUtils.sha256Hex(before), proposal.baseHash());
    assertTrue(proposal.content().contains("<name>copy</name>"));
    Map<String, Object> got = tools.getProposal(Map.of("id", id));
    assertTrue(((String) got.get("file")).contains("<name>copy</name>"));
    assertEquals(diff, got.get("diff"));

    assertArrayEquals(
        before, Files.readAllBytes(home.resolve("load.hpl")), "the project file was changed");
  }

  @Test
  void aBlockedEditMakesNoProposal() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tools.proposePipelineChange(
                    arguments(
                        "load.hpl",
                        addDummy("copy"),
                        Map.of("op", "add_hop", "from", "out", "to", "nowhere"),
                        Map.of("op", "delete_transform", "name", "nope"))));
    assertTrue(e.getMessage().contains("Edit 2 (add_hop): "), e.getMessage());
    assertTrue(e.getMessage().contains("Edit 3 (delete_transform): "), e.getMessage());
    assertFalse(e.getMessage().contains("Edit 1"), e.getMessage());
    assertTrue(proposals.list().isEmpty());
  }

  @Test
  void editsThatChangeNothingAreRefused() {
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                tools.proposePipelineChange(
                    arguments(
                        "load.hpl",
                        Map.of("op", "move_transform", "name", "out", "x", 300, "y", 100))));
    assertTrue(e.getMessage().contains("don't change pipeline 'load.hpl'"), e.getMessage());
    assertTrue(proposals.list().isEmpty());
  }

  @Test
  void aNewPipelineIsProposedWithoutWritingIt() throws Exception {
    Map<String, Object> arguments = arguments("new/fresh.hpl", addDummy("start"));
    arguments.put("create", true);

    Map<String, Object> result = tools.proposePipelineChange(arguments);

    String diff = (String) result.get("diff");
    assertTrue(diff.startsWith("--- /dev/null\n+++ b/new/fresh.hpl\n@@ -0,0 +1,"), diff);
    assertTrue(diff.contains("\n+    <name>fresh</name>"), diff);
    assertTrue(diff.contains("\n+    <name>start</name>"), diff);
    assertEquals(true, result.get("create"));
    assertNull(proposals.get((String) result.get("id")).baseHash());
    assertFalse(Files.exists(home.resolve("new")));
  }

  @Test
  void aNewPipelineCanBeArrangedInsteadOfPlacingEveryTransform() throws Exception {
    Map<String, Object> arguments =
        arguments(
            "new/fresh.hpl",
            addDummy("last"),
            addDummy("first"),
            Map.of("op", "add_hop", "from", "first", "to", "last"),
            Map.of("op", "arrange_transforms"));
    arguments.put("create", true);

    String diff = (String) tools.proposePipelineChange(arguments).get("diff");

    List<Integer> places = new ArrayList<>();
    Matcher xloc = Pattern.compile("<xloc>(\\d+)</xloc>").matcher(diff);
    while (xloc.find()) {
      places.add(Integer.valueOf(xloc.group(1)));
    }
    assertEquals(2, places.size(), diff);
    assertTrue(places.get(1) < places.get(0), diff);
  }

  @Test
  void createOnlyForAFileThatDoesntExist() {
    Map<String, Object> existing = arguments("load.hpl", addDummy("copy"));
    existing.put("create", true);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> tools.proposePipelineChange(existing));
    assertTrue(e.getMessage().contains("already exists"), e.getMessage());

    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> tools.proposePipelineChange(arguments("missing.hpl", addDummy("copy"))));
    assertTrue(e.getMessage().contains("pass 'create' true"), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "../load.hpl",
        "sub/../../load.hpl",
        "/tmp/load.hpl",
        "C:/load.hpl",
        "file:///tmp/load.hpl",
        "${PROJECT_HOME}/load.hpl",
        ".git/load.hpl",
        "sub//load.hpl",
        "archive/old.hpl",
        "Archive/old.hpl",
        "main.hwf",
        "load"
      })
  void onlyPipelinesInTheProjectCanBeProposed(String path) {
    Map<String, Object> arguments = arguments(path, addDummy("copy"));
    arguments.put("create", true);
    assertThrows(IllegalArgumentException.class, () -> tools.proposePipelineChange(arguments));
    arguments.put("create", false);
    assertThrows(IllegalArgumentException.class, () -> tools.proposePipelineChange(arguments));
    assertTrue(proposals.list().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "[redacted]",
        "[redacted, changed]",
        "[REDACTED]",
        "was [Redacted]",
        "https://example.com?token=********"
      })
  void editsThatHoldWhatTheServerShowsForASecretAreRefused(String value) {
    List<Object> edits =
        List.of(
            Map.of("op", "add_note", "text", "redacted, but not a placeholder"),
            Map.of(
                "op",
                "configure_transform",
                "name",
                "read",
                "properties",
                Map.of("options", List.of(Map.of("value", value)))));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> McpProposeTools.refusePlaceholders(edits));

    assertTrue(
        e.getMessage().startsWith("No proposal was made: Edit 2 (configure_transform) holds"),
        e.getMessage());
  }

  @Test
  void passwordsAreRedacted() throws Exception {
    Map<String, Object> result =
        tools.proposePipelineChange(
            arguments(
                "load.hpl",
                Map.of(
                    "op",
                    "configure_transform",
                    "name",
                    "read",
                    "properties",
                    Map.of("password", "hunter2"))));

    String id = (String) result.get("id");
    String served = result.get("diff") + "\n" + tools.getProposal(Map.of("id", id)).get("file");
    assertFalse(served.contains("hunter2"), served);
    assertFalse(served.contains(Encr.PASSWORD_ENCRYPTED_PREFIX), served);
    assertTrue(served.contains("+    <password>" + McpRedactor.REDACTED + "</password>"), served);
    // What is kept is what will be written
    assertTrue(proposals.get(id).content().contains(Encr.PASSWORD_ENCRYPTED_PREFIX));
  }

  @Test
  void findingsTellWhatIsNew() throws Exception {
    Map<String, Object> result =
        tools.proposePipelineChange(
            arguments(
                "load.hpl",
                Map.of(
                    "op",
                    "add_transform",
                    "name",
                    "lookup",
                    "pluginId",
                    "McpTestTransform",
                    "x",
                    500,
                    "y",
                    100,
                    "properties",
                    Map.of("connection", "missing"))));

    List<Map<String, Object>> findings = findings(result);
    Map<String, Object> gone = finding(findings, "read");
    Map<String, Object> missing = finding(findings, "lookup");
    assertEquals(false, gone.get("isNew"), findings::toString);
    assertEquals(true, missing.get("isNew"), findings::toString);
    assertTrue(((String) missing.get("message")).contains("missing"), findings::toString);
    assertEquals("warning", missing.get("severity"));
  }

  @Test
  void aConnectionNameThatUsesASecretVariableIsNotResolvedInFindings() throws Exception {
    Map<String, Object> result =
        tools.proposePipelineChange(
            arguments(
                "load.hpl",
                testTransform("secret", "${WAREHOUSE_PASSWORD}", 500),
                testTransform("other", "${OTHER_CONNECTION}", 700)));

    List<Map<String, Object>> findings = findings(result);
    assertFalse(findings.toString().contains(SECRET), findings::toString);
    assertTrue(
        findings.stream().noneMatch(f -> "secret".equals(f.get("source"))), findings::toString);
    assertTrue(
        ((String) finding(findings, "other").get("message")).contains("'elsewhere'"),
        findings::toString);
  }

  private static Map<String, Object> testTransform(String name, String connection, int x) {
    return Map.of(
        "op",
        "add_transform",
        "name",
        name,
        "pluginId",
        "McpTestTransform",
        "x",
        x,
        "y",
        100,
        "properties",
        Map.of("connection", connection));
  }

  private static Map<String, Object> finding(List<Map<String, Object>> findings, String source) {
    for (Map<String, Object> finding : findings) {
      if (source.equals(finding.get("source"))) {
        return finding;
      }
    }
    throw new AssertionError("No finding about '" + source + "' in " + findings);
  }

  @Test
  void aWorkflowChange() throws Exception {
    Map<String, Object> result =
        tools.proposeWorkflowChange(
            arguments(
                "main.hwf",
                Map.of("op", "add_action", "name", "Wait", "pluginId", "DUMMY", "x", 400, "y", 100),
                Map.of("op", "add_hop", "from", "Nothing", "to", "Wait")));

    String diff = (String) result.get("diff");
    assertTrue(diff.startsWith("--- a/main.hwf\n+++ b/main.hwf\n"), diff);
    assertTrue(diff.contains("\n+      <name>Wait</name>"), diff);
    assertTrue(diff.contains("\n+      <to>Wait</to>"), diff);
    assertEquals("workflow", result.get("type"));
    assertTrue(findings(result).isEmpty(), findings(result)::toString);

    assertThrows(
        IllegalArgumentException.class,
        () -> tools.proposeWorkflowChange(arguments("load.hpl", addDummy("x"))));
  }

  @Test
  void listAndGetProposals() throws Exception {
    String first =
        (String) tools.proposePipelineChange(arguments("load.hpl", addDummy("a"))).get("id");
    String second =
        (String) tools.proposePipelineChange(arguments("load.hpl", addDummy("b"))).get("id");

    @SuppressWarnings("unchecked")
    List<Map<String, Object>> listed =
        (List<Map<String, Object>>) tools.listProposals().get("proposals");
    assertEquals(List.of(first, second), listed.stream().map(p -> p.get("id")).toList());
    assertEquals("load.hpl", listed.get(0).get("path"));
    assertEquals(0L, listed.get(0).get("errors"));

    HopException e =
        assertThrows(HopException.class, () -> tools.getProposal(Map.of("id", "unknown")));
    assertTrue(e.getMessage().contains("no proposal with id 'unknown'"), e.getMessage());
    assertNotNull(tools.getProposal(Map.of("id", first)));
  }

  @Test
  void eachOwnerHasItsOwnProposals() throws Exception {
    McpProposeTools alice = tools.forOwner("alice");
    McpProposeTools bob = tools.forOwner("bob");
    String id =
        (String) alice.proposePipelineChange(arguments("load.hpl", addDummy("a"))).get("id");

    assertEquals(1, ((List<?>) alice.listProposals().get("proposals")).size());
    assertEquals(List.of(), bob.listProposals().get("proposals"));
    assertEquals(List.of(), tools.listProposals().get("proposals"));
    assertNotNull(alice.getProposal(Map.of("id", id)));
    HopException e = assertThrows(HopException.class, () -> bob.getProposal(Map.of("id", id)));
    assertTrue(e.getMessage().contains("no proposal with id '" + id + "'"), e.getMessage());
  }

  @Test
  void aBlockedHopEditSaysWhenTheHopDeletesWentFirst() {
    // The delete goes before the rename, so the hop has no transform named source yet
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tools.proposePipelineChange(
                    arguments(
                        "load.hpl",
                        Map.of("op", "rename_transform", "name", "read", "newName", "source"),
                        Map.of("op", "delete_hop", "from", "source", "to", "out"))));
    assertTrue(
        e.getMessage()
            .contains(
                "Edit 2 (delete_hop): Hop endpoints not found (delete_hop edits are applied"
                    + " before the other edits of a batch)"),
        e.getMessage());

    // The delete goes before the change, so the hop is gone by then
    e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tools.proposePipelineChange(
                    arguments(
                        "load.hpl",
                        Map.of("op", "change_hop", "from", "read", "to", "out", "enabled", false),
                        Map.of("op", "delete_hop", "from", "read", "to", "out"))));
    assertTrue(
        e.getMessage()
            .contains(
                "Edit 1 (change_hop): Hop not found (delete_hop edits are applied before the"
                    + " other edits of a batch)"),
        e.getMessage());
    assertTrue(proposals.list().isEmpty());
  }

  @Test
  void aBlockedHopEditInTheOrderAppliedGetsNoNote() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                tools.proposePipelineChange(
                    arguments(
                        "load.hpl",
                        Map.of("op", "delete_hop", "from", "out", "to", "read"),
                        addDummy("copy"))));
    assertTrue(e.getMessage().contains("Edit 1 (delete_hop): Hop not found"), e.getMessage());
    assertFalse(e.getMessage().contains("applied before"), e.getMessage());
  }

  @Test
  void theDescriptionSaysTheHopDeletesGoFirst() {
    for (SyncToolSpecification specification :
        tools.specifications(new McpStdioServer().getJsonMapper())) {
      String name = specification.tool().name();
      if (name.startsWith("propose_") && name.endsWith("_change")) {
        assertTrue(
            specification.tool().description().contains("every delete_hop is applied first"), name);
      }
    }
  }
}
