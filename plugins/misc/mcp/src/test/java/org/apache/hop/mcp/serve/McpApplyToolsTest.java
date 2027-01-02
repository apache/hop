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

import static java.nio.file.StandardOpenOption.APPEND;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestSaltedPasswordEncoder;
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

class McpApplyToolsTest {
  private static final String HEADER = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>";

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private JsonMetadataProvider metadataProvider;
  private McpProposals proposals;
  private McpProposeTools proposeTools;
  private ILogChannel log;
  private McpApplyTools applyTools;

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
    writePipeline(home.resolve("load.hpl"));
    writePipeline(home.resolve("archive/old.hpl"));
    writeWorkflow(home.resolve("main.hwf"));

    proposals = new McpProposals(Duration.ofMinutes(60));
    proposeTools = proposeTools(variables);
    log = mock(ILogChannel.class);
    applyTools = new McpApplyTools(proposeTools, log);
  }

  private McpProposeTools proposeTools(IVariables variables) {
    return new McpProposeTools(
        home.toString(),
        Pattern.compile("archive/.*"),
        variables,
        metadataProvider,
        new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
        proposals);
  }

  /** read (Dummy) to out (Dummy), written as Hop GUI saves it. */
  private static void writePipeline(Path path) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    pipelineMeta.setModifiedDate(new Date(0));
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    read.setLocation(100, 100);
    TransformMeta out = new TransformMeta("Dummy", "out", new DummyMeta());
    out.setLocation(300, 100);
    pipelineMeta.addTransform(read);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, out));
    Files.createDirectories(path.getParent());
    Files.writeString(
        path, HEADER + Const.CR + pipelineMeta.getXml(new Variables()), StandardCharsets.UTF_8);
  }

  private static void writeWorkflow(Path path) throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    ActionMeta dummy = new ActionMeta(new ActionDummy("Nothing"));
    dummy.setLocation(200, 100);
    workflowMeta.addAction(start);
    workflowMeta.addAction(dummy);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy));
    Files.writeString(path, workflowMeta.getXml(new Variables()), StandardCharsets.UTF_8);
  }

  private static Map<String, Object> arguments(String path, boolean create, Map<?, ?>... edits) {
    Map<String, Object> arguments = new LinkedHashMap<>();
    arguments.put("path", path);
    arguments.put("create", create);
    arguments.put("edits", new ArrayList<>(List.of(edits)));
    return arguments;
  }

  private static Map<String, Object> addDummy(String name) {
    return Map.of("op", "add_transform", "name", name, "pluginId", "Dummy", "x", 500, "y", 100);
  }

  private String proposeAudit(McpProposeTools tools) throws HopException {
    return (String)
        tools.proposePipelineChange(arguments("load.hpl", false, addDummy("audit"))).get("id");
  }

  private static Map<String, Object> id(String id) {
    return Map.of("id", id);
  }

  private PipelineMeta readPipeline(String path) throws Exception {
    return new PipelineMeta(home.resolve(path).toString(), metadataProvider, variables);
  }

  @Test
  void applyingWritesTheProposalAndForgetsIt() throws Exception {
    String id = proposeAudit(proposeTools);

    Map<String, Object> applied = applyTools.applyProposal(id(id));

    assertEquals(true, applied.get("applied"));
    assertEquals("load.hpl", applied.get("path"));
    String written = Files.readString(home.resolve("load.hpl"));
    assertTrue(written.startsWith(HEADER), written);
    PipelineMeta pipelineMeta = readPipeline("load.hpl");
    assertNotNull(pipelineMeta.findTransform("audit"));
    assertNotNull(pipelineMeta.findTransform("read"));
    assertNull(proposals.get(id));
    HopException again = assertThrows(HopException.class, () -> applyTools.applyProposal(id(id)));
    assertTrue(again.getMessage().contains("no proposal with id '" + id + "'"), again.getMessage());
    verify(log).logBasic(argThat(m -> m.contains(id) && m.contains("'load.hpl'")));
  }

  @Test
  void theChangeIsRecordedAsASaveInHopGuiRecordsIt() throws Exception {
    Path license = tempDir.resolve("license.txt");
    Files.writeString(license, "Licensed to whom it may concern");
    variables.setVariable(Const.HOP_LICENSE_HEADER_FILE, license.toString());
    String id = proposeAudit(proposeTools);
    assertEquals(new Date(0), readPipeline("load.hpl").getModifiedDate());
    Instant before = Instant.now().minusSeconds(1);

    applyTools.applyProposal(id(id));

    String written = Files.readString(home.resolve("load.hpl"));
    assertTrue(written.startsWith(HEADER), written);
    assertTrue(
        written
            .substring(HEADER.length())
            .strip()
            .startsWith("<!--" + Const.CR + "Licensed to whom it may concern"),
        written);
    PipelineMeta pipelineMeta = readPipeline("load.hpl");
    assertFalse(pipelineMeta.getModifiedDate().toInstant().isBefore(before));
  }

  @Test
  void aFileThatChangedSinceTheProposalIsLeftAlone() throws Exception {
    String id = proposeAudit(proposeTools);
    Path file = home.resolve("load.hpl");
    String changed = Files.readString(file) + "<!-- someone else -->";
    Files.writeString(file, changed);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> applyTools.applyProposal(id(id)));

    assertTrue(e.getMessage().contains("'load.hpl' changed since the proposal"), e.getMessage());
    assertEquals(changed, Files.readString(file));
    // Kept: the person can still look at it, or reject it
    assertNotNull(proposals.get(id));
    verify(log, never()).logBasic(argThat(m -> m.startsWith("Applied")));
  }

  /** Gives transform read of load.hpl a secret, as Hop stores an encoded password. */
  private String giveReadASecret(String secret) throws Exception {
    PipelineMeta pipelineMeta = readPipeline("load.hpl");
    String encoded = Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword(secret);
    pipelineMeta.findTransform("read").setDescription(encoded);
    Files.writeString(
        home.resolve("load.hpl"),
        HEADER + Const.CR + pipelineMeta.getXml(variables),
        StandardCharsets.UTF_8);
    return encoded;
  }

  private Map<String, Object> replaceRead(String transformXml) {
    return Map.of("op", "replace_transform", "name", "read", "transformXml", transformXml);
  }

  @Test
  void aRedactedSecretIsNeverProposedOverTheRealOne() throws Exception {
    String encoded = giveReadASecret("hunter2");
    String before = Files.readString(home.resolve("load.hpl"));
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    // The transform as the assistant sees it: its secret redacted
    String served = redactor.redactXml(readPipeline("load.hpl").findTransform("read").getXml());
    assertTrue(served.contains(McpRedactor.REDACTED), served);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                proposeTools.proposePipelineChange(
                    arguments("load.hpl", false, replaceRead(served))));

    assertTrue(e.getMessage().contains("No proposal was made"), e.getMessage());
    assertTrue(e.getMessage().contains(McpRedactor.REDACTED), e.getMessage());
    assertFalse(e.getMessage().contains(encoded), e.getMessage());
    assertTrue(proposals.list(null).isEmpty());
    assertEquals(before, Files.readString(home.resolve("load.hpl")));
  }

  @Test
  void aProposalWithARedactedSecretIsNotApplied() throws Exception {
    giveReadASecret("hunter2");
    String before = Files.readString(home.resolve("load.hpl"));
    String id = proposeAudit(proposeTools);
    McpProposal proposed = proposals.get(id);
    proposals.remove(null, id);
    // As if a proposal had slipped through with the placeholder in place of the secret
    McpProposal slipped =
        proposals.add(
            null,
            stamp ->
                new McpProposal(
                    stamp.id(),
                    proposed.type(),
                    proposed.path(),
                    false,
                    proposed.baseHash(),
                    proposed
                        .content()
                        .replaceFirst(
                            "<description>[^<]*</description>",
                            "<description>" + McpRedactor.REDACTED + "</description>"),
                    proposed.diff(),
                    List.of(),
                    List.of(),
                    stamp.created(),
                    stamp.expires()));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> applyTools.applyProposal(id(slipped.id())));

    assertTrue(e.getMessage().contains("was not applied"), e.getMessage());
    assertEquals(before, Files.readString(home.resolve("load.hpl")));
  }

  @Test
  void aChangedSecretShowsAsChangedAndIsWritten() throws Exception {
    String old = giveReadASecret("hunter2");
    String encoded = Encr.PASSWORD_ENCRYPTED_PREFIX + Encr.encryptPassword("correct horse");
    String transformXml =
        readPipeline("load.hpl").findTransform("read").getXml().replace(old, encoded);

    Map<String, Object> proposed =
        proposeTools.proposePipelineChange(arguments("load.hpl", false, replaceRead(transformXml)));
    String diff = (String) proposed.get("diff");

    assertTrue(diff.contains("-    <description>" + McpRedactor.REDACTED + "</description>"), diff);
    assertTrue(
        diff.contains("+    <description>" + McpRedactor.REDACTED_CHANGED + "</description>"),
        diff);
    assertFalse(diff.contains(old) || diff.contains(encoded), diff);
    applyTools.applyProposal(id((String) proposed.get("id")));
    assertEquals(encoded, readPipeline("load.hpl").findTransform("read").getDescription());
  }

  /**
   * Makes transform read of load.hpl a test transform with SQL and a password property, written as
   * Hop writes it: the password encoded by the encoder in use.
   */
  private void giveReadAPassword(String password) throws Exception {
    giveReadAPassword(password, "select 1");
  }

  private void giveReadAPassword(String password, String sql) throws Exception {
    PipelineMeta pipelineMeta = readPipeline("load.hpl");
    McpTestTransformMeta meta = new McpTestTransformMeta();
    meta.setSql(sql);
    meta.setPassword(password);
    TransformMeta read = pipelineMeta.findTransform("read");
    read.setTransformPluginId("McpTestTransform");
    read.setTransform(meta);
    Files.writeString(
        home.resolve("load.hpl"),
        HEADER + Const.CR + pipelineMeta.getXml(variables),
        StandardCharsets.UTF_8);
  }

  private String readPassword() throws Exception {
    return ((McpTestTransformMeta) readPipeline("load.hpl").findTransform("read").getTransform())
        .getPassword();
  }

  private static Map<String, Object> configureRead(Map<String, Object> properties) {
    return Map.of("op", "configure_transform", "name", "read", "properties", properties);
  }

  private void assertNotProposed(Map<String, Object> arguments) throws Exception {
    String before = Files.readString(home.resolve("load.hpl"));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> proposeTools.proposePipelineChange(arguments));
    assertTrue(e.getMessage().startsWith("No proposal was made"), e.getMessage());
    assertTrue(proposals.list(null).isEmpty());
    assertEquals(before, Files.readString(home.resolve("load.hpl")));
  }

  @Test
  void aServedPasswordIsNeverProposedOverTheRealOne() throws Exception {
    giveReadAPassword("hunter2");
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    // The transform as the assistant sees it, with another query
    String served =
        redactor
            .redactXml(readPipeline("load.hpl").findTransform("read").getXml())
            .replace("select 1", "select 2");
    assertTrue(served.contains("<password>" + McpRedactor.REDACTED + "</password>"), served);

    assertNotProposed(arguments("load.hpl", false, replaceRead(served)));
    // Spelled with character references, the placeholder only shows once the XML is read
    assertNotProposed(
        arguments(
            "load.hpl",
            false,
            replaceRead(served.replace(McpRedactor.REDACTED, "&#91;redacted&#93;"))));
    assertEquals("hunter2", readPassword());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        McpRedactor.REDACTED,
        McpRedactor.REDACTED_CHANGED,
        "[REDACTED]",
        "was [redacted]"
      })
  void aPasswordSetToWhatTheServerShowsIsNotProposed(String value) throws Exception {
    giveReadAPassword("hunter2");

    assertNotProposed(
        arguments("load.hpl", false, configureRead(Map.of("sql", "select 2", "password", value))));
    assertEquals("hunter2", readPassword());
  }

  @Test
  void aPlaceholderTheFileHoldsLetsNoOtherIn() throws Exception {
    // The file says [redacted] once, and so would the changed one: only the edits show the swap
    giveReadAPassword("hunter2", "-- " + McpRedactor.REDACTED);

    assertNotProposed(
        arguments(
            "load.hpl",
            false,
            configureRead(Map.of("sql", "select 2", "password", McpRedactor.REDACTED))));
    assertEquals("hunter2", readPassword());
  }

  @Test
  void editsWithWhatTheServerShowsAreRefusedBeforeTheFileIsRead() {
    Map<String, Object> configure =
        Map.of(
            "op",
            "configure_action",
            "name",
            "Nothing",
            "properties",
            Map.of("password", McpRedactor.REDACTED_CHANGED));
    Map<String, Object> configureTransform = configureRead(Map.of("password", "[REDACTED]"));

    // Neither file exists: the edits are refused first
    IllegalArgumentException workflow =
        assertThrows(
            IllegalArgumentException.class,
            () -> proposeTools.proposeWorkflowChange(arguments("gone.hwf", false, configure)));
    IllegalArgumentException pipeline =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                proposeTools.proposePipelineChange(
                    arguments("gone.hpl", false, configureTransform)));

    assertTrue(
        workflow.getMessage().startsWith("No proposal was made: Edit 1 (configure_action) holds"),
        workflow.getMessage());
    assertTrue(
        pipeline
            .getMessage()
            .startsWith("No proposal was made: Edit 1 (configure_transform) holds"),
        pipeline.getMessage());
    assertTrue(proposals.list(null).isEmpty());
  }

  @Test
  void aProposalThatWritesAServedPasswordIsNotApplied() throws Exception {
    giveReadAPassword("hunter2");
    String before = Files.readString(home.resolve("load.hpl"));
    String id =
        (String)
            proposeTools
                .proposePipelineChange(
                    arguments("load.hpl", false, configureRead(Map.of("sql", "select 2"))))
                .get("id");
    McpProposal proposed = proposals.get(id);
    proposals.remove(null, id);
    // As if the placeholder had got past the propose tools, encoded as Hop writes a password
    String xml =
        proposed
            .content()
            .replaceFirst(
                "<password>[^<]*</password>",
                Matcher.quoteReplacement(
                    "<password>"
                        + Encr.encryptPasswordIfNotUsingVariables(McpRedactor.REDACTED)
                        + "</password>"));
    assertNotEquals(proposed.content(), xml);
    McpProposal slipped =
        proposals.add(
            null,
            stamp ->
                new McpProposal(
                    stamp.id(),
                    proposed.type(),
                    proposed.path(),
                    false,
                    proposed.baseHash(),
                    xml,
                    proposed.diff(),
                    List.of(),
                    List.of(),
                    stamp.created(),
                    stamp.expires()));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> applyTools.applyProposal(id(slipped.id())));

    assertTrue(e.getMessage().contains("was not applied"), e.getMessage());
    assertEquals(before, Files.readString(home.resolve("load.hpl")));
  }

  @Test
  void aChangedPasswordShowsAsChangedAndIsWritten() throws Exception {
    giveReadAPassword("hunter2");

    Map<String, Object> proposed =
        proposeTools.proposePipelineChange(
            arguments(
                "load.hpl",
                false,
                configureRead(Map.of("sql", "select 2", "password", "correct horse"))));
    String diff = (String) proposed.get("diff");

    assertTrue(diff.contains("-    <password>" + McpRedactor.REDACTED + "</password>"), diff);
    assertTrue(
        diff.contains("+    <password>" + McpRedactor.REDACTED_CHANGED + "</password>"), diff);
    assertFalse(
        diff.contains("hunter2")
            || diff.contains("correct horse")
            || diff.contains(Encr.PASSWORD_ENCRYPTED_PREFIX),
        diff);
    applyTools.applyProposal(id((String) proposed.get("id")));
    assertEquals("correct horse", readPassword());
  }

  @Test
  void aPasswordEncodedAnewOnEachSaveOnlyShowsWhenItChanges() throws Exception {
    Encr.init(McpTestSaltedPasswordEncoder.ID);
    try {
      // Made after the switch: the redactor knows the prefix of the encoder in use
      McpProposeTools tools = proposeTools(variables);
      giveReadAPassword("hunter2");
      assertTrue(
          Files.readString(home.resolve("load.hpl")).contains(McpTestSaltedPasswordEncoder.PREFIX));

      Map<String, Object> proposed =
          tools.proposePipelineChange(
              arguments("load.hpl", false, configureRead(Map.of("sql", "select 2"))));
      String diff = (String) proposed.get("diff");

      assertTrue(diff.contains("+    <sql>select 2</sql>"), diff);
      assertTrue(diff.contains("\n     <password>" + McpRedactor.REDACTED + "</password>"), diff);
      assertFalse(diff.contains("-    <password>") || diff.contains("+    <password>"), diff);
      HopException e =
          assertThrows(
              HopException.class,
              () ->
                  tools.proposePipelineChange(
                      arguments("load.hpl", false, configureRead(Map.of("sql", "select 1")))));
      assertTrue(e.getMessage().contains("don't change"), e.getMessage());

      Map<String, Object> changed =
          tools.proposePipelineChange(
              arguments("load.hpl", false, configureRead(Map.of("password", "correct horse"))));
      assertTrue(
          ((String) changed.get("diff"))
              .contains("+    <password>" + McpRedactor.REDACTED_CHANGED + "</password>"),
          (String) changed.get("diff"));

      new McpApplyTools(tools, log).applyProposal(id((String) proposed.get("id")));
      assertEquals("hunter2", readPassword());
    } finally {
      Encr.init("Hop");
    }
  }

  @Test
  void aNewFileIsCreatedUnlessItExistsByNow() throws Exception {
    String created =
        (String)
            proposeTools
                .proposePipelineChange(arguments("sub/new.hpl", true, addDummy("start")))
                .get("id");
    String taken =
        (String)
            proposeTools
                .proposePipelineChange(arguments("taken.hpl", true, addDummy("start")))
                .get("id");
    Files.writeString(home.resolve("taken.hpl"), "mine");

    applyTools.applyProposal(id(created));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> applyTools.applyProposal(id(taken)));

    PipelineMeta pipelineMeta = readPipeline("sub/new.hpl");
    assertEquals("new", pipelineMeta.getName());
    assertNotNull(pipelineMeta.findTransform("start"));
    assertTrue(e.getMessage().contains("'taken.hpl' already exists"), e.getMessage());
    assertEquals("mine", Files.readString(home.resolve("taken.hpl")));
  }

  @Test
  void aWorkflowIsApplied() throws Exception {
    String id =
        (String)
            proposeTools
                .proposeWorkflowChange(
                    arguments(
                        "main.hwf",
                        false,
                        Map.of(
                            "op",
                            "add_action",
                            "name",
                            "Done",
                            "pluginId",
                            "DUMMY",
                            "x",
                            400,
                            "y",
                            100)))
                .get("id");

    applyTools.applyProposal(id(id));

    WorkflowMeta workflowMeta =
        new WorkflowMeta(variables, home.resolve("main.hwf").toString(), metadataProvider);
    assertNotNull(workflowMeta.findAction("Done"));
    assertNotNull(workflowMeta.findAction("Nothing"));
  }

  @Test
  void rejectingForgetsTheProposalAndWritesNothing() throws Exception {
    String before = Files.readString(home.resolve("load.hpl"));
    String id = proposeAudit(proposeTools);

    Map<String, Object> rejected = applyTools.rejectProposal(id(id));

    assertEquals(true, rejected.get("rejected"));
    assertNull(proposals.get(id));
    assertEquals(before, Files.readString(home.resolve("load.hpl")));
    assertThrows(HopException.class, () -> applyTools.rejectProposal(id(id)));
    assertThrows(HopException.class, () -> applyTools.applyProposal(id(id)));
    verify(log).logBasic(argThat(m -> m.startsWith("Rejected proposal " + id)));
  }

  @Test
  void undoingPutsTheFileBackAsItWas() throws Exception {
    // Not as Hop would save it: that is what has to come back
    Files.writeString(home.resolve("load.hpl"), "\r\n<!-- by hand: \u00f1 -->\r\n", APPEND);
    byte[] before = Files.readAllBytes(home.resolve("load.hpl"));
    String id = proposeAudit(proposeTools);
    Instant soon = Instant.now().plus(Duration.ofMinutes(59));
    Map<String, Object> applied = applyTools.applyProposal(id(id));
    assertTrue(Instant.parse((String) applied.get("undoUntil")).isAfter(soon), applied::toString);
    assertNotNull(readPipeline("load.hpl").findTransform("audit"));

    Map<String, Object> undone = applyTools.undoProposal(id(id));

    assertEquals(true, undone.get("undone"));
    assertEquals("load.hpl", undone.get("path"));
    assertEquals(false, undone.get("create"));
    assertArrayEquals(before, Files.readAllBytes(home.resolve("load.hpl")));
    verify(log).logBasic("Undid proposal " + id + ": put back pipeline 'load.hpl'");
    HopException again = assertThrows(HopException.class, () -> applyTools.undoProposal(id(id)));
    assertTrue(again.getMessage().contains("no applied proposal with id '" + id), again::toString);
    // Undone is not proposed again
    assertThrows(HopException.class, () -> applyTools.applyProposal(id(id)));
  }

  @Test
  void undoingANewFileRemovesIt() throws Exception {
    String id =
        (String)
            proposeTools
                .proposePipelineChange(arguments("sub/new.hpl", true, addDummy("start")))
                .get("id");
    applyTools.applyProposal(id(id));
    assertTrue(Files.exists(home.resolve("sub/new.hpl")));

    assertEquals(true, applyTools.undoProposal(id(id)).get("create"));

    assertFalse(Files.exists(home.resolve("sub/new.hpl")));
    verify(log).logBasic("Undid proposal " + id + ": removed pipeline 'sub/new.hpl'");
    assertThrows(HopException.class, () -> applyTools.undoProposal(id(id)));
  }

  @Test
  void aFileThatChangedSinceItWasAppliedIsNotUndone() throws Exception {
    byte[] before = Files.readAllBytes(home.resolve("load.hpl"));
    String first = proposeAudit(proposeTools);
    applyTools.applyProposal(id(first));
    byte[] between = Files.readAllBytes(home.resolve("load.hpl"));
    String second =
        (String)
            proposeTools
                .proposePipelineChange(arguments("load.hpl", false, addDummy("later")))
                .get("id");
    applyTools.applyProposal(id(second));

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> applyTools.undoProposal(id(first)));
    assertTrue(e.getMessage().contains("'load.hpl' changed since it was applied"), e.getMessage());
    assertNotNull(readPipeline("load.hpl").findTransform("later"));

    // The last one first
    applyTools.undoProposal(id(second));
    assertArrayEquals(between, Files.readAllBytes(home.resolve("load.hpl")));
    applyTools.undoProposal(id(first));
    assertArrayEquals(before, Files.readAllBytes(home.resolve("load.hpl")));
  }

  @Test
  void aFileThatIsGoneIsNotPutBack() throws Exception {
    String id = proposeAudit(proposeTools);
    applyTools.applyProposal(id(id));
    Files.delete(home.resolve("load.hpl"));

    assertThrows(IllegalArgumentException.class, () -> applyTools.undoProposal(id(id)));
    assertFalse(Files.exists(home.resolve("load.hpl")));
  }

  @Test
  void aCallerUndoesOnlyItsOwnProposals() throws Exception {
    McpApplyTools alice = applyTools.forOwner("alice");
    String id = proposeAudit(proposeTools.forOwner("alice"));
    alice.applyProposal(id(id));

    assertThrows(HopException.class, () -> applyTools.forOwner("bob").undoProposal(id(id)));
    assertThrows(HopException.class, () -> applyTools.undoProposal(id(id)));
    assertNotNull(readPipeline("load.hpl").findTransform("audit"));

    alice.undoProposal(id(id));
    assertNull(readPipeline("load.hpl").findTransform("audit"));
  }

  @Test
  void aCallerAppliesAndRejectsOnlyItsOwnProposals() throws Exception {
    String before = Files.readString(home.resolve("load.hpl"));
    String id = proposeAudit(proposeTools.forOwner("alice"));
    McpApplyTools bob = applyTools.forOwner("bob");

    assertThrows(HopException.class, () -> bob.applyProposal(id(id)));
    assertThrows(HopException.class, () -> bob.rejectProposal(id(id)));
    assertThrows(HopException.class, () -> applyTools.applyProposal(id(id)));

    assertEquals(before, Files.readString(home.resolve("load.hpl")));
    assertNotNull(proposals.get("alice", id));
    applyTools.forOwner("alice").applyProposal(id(id));
    assertNotNull(readPipeline("load.hpl").findTransform("audit"));
    verify(log).logBasic(argThat(m -> m.contains(id) && m.contains(" of alice")));
  }
}
