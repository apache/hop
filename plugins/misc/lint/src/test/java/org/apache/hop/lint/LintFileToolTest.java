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

package org.apache.hop.lint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.AgentTools;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.agent.plugin.AgentTool;
import org.apache.hop.agent.plugin.AgentToolPluginType;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.selectvalues.SelectValuesMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

/**
 * {@code lint_file}, the tool {@code hop mcp serve} offers when the Lint plugin is installed.
 *
 * @see <a href="https://github.com/apache/hop/issues/10184">#10184</a>
 */
class LintFileToolTest {

  private static final String PIPELINE = "pipelines/load.hpl";
  private static final String ORPHANED_TRANSFORM = "TRANS-002";

  @TempDir private Path dir;

  private Path project;
  private Context context;
  private final LintFileTool tool = new LintFileTool();

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void createProject() throws Exception {
    project = dir.resolve("project");
    Files.createDirectories(project.resolve("pipelines"));
    Files.writeString(project.resolve("project-config.json"), "{}");
    Files.writeString(project.resolve(PIPELINE), pipelineXml(false, false));
    context = new Context(project);
  }

  @AfterEach
  void clearIndex() {
    CustomRuleExecutor.setProjectIndex(null);
  }

  /**
   * Select and Rename, with a hop between them, and Audit: without a hop it is orphaned, with one
   * from Rename it isn't.
   */
  private static String pipelineXml(boolean audit, boolean auditHop) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    TransformMeta select = new TransformMeta("Select", new SelectValuesMeta());
    TransformMeta rename = new TransformMeta("Rename", new SelectValuesMeta());
    pipelineMeta.addTransform(select);
    pipelineMeta.addTransform(rename);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(select, rename));
    if (audit) {
      TransformMeta auditTransform = new TransformMeta("Audit", new SelectValuesMeta());
      pipelineMeta.addTransform(auditTransform);
      if (auditHop) {
        pipelineMeta.addPipelineHop(new PipelineHopMeta(rename, auditTransform));
      }
    }
    return pipelineMeta.getXml(Variables.getADefaultVariableSpace());
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> findings(Object result) {
    return (List<Map<String, Object>>) ((Map<String, Object>) result).get("findings");
  }

  /** Whether a finding of the rule is about the transform. */
  @SuppressWarnings("unchecked")
  private static boolean hasFinding(Object result, String ruleId, String transform) {
    return findings(result).stream()
        .anyMatch(
            finding ->
                ruleId.equals(finding.get("ruleId"))
                    && finding.get("source") instanceof Map<?, ?> source
                    && transform.equals(((Map<String, Object>) source).get("name")));
  }

  private AgentToolProposal propose(String path, String content) {
    AgentToolChange change =
        new AgentToolChange(
            "pipeline",
            null,
            path,
            !Files.exists(project.resolve(path)),
            null,
            AgentToolChange.Format.XML,
            content,
            "",
            null,
            null);
    AgentToolProposal proposal =
        new AgentToolProposal(
            "p" + (context.proposals.size() + 1),
            "propose_pipeline_change",
            change,
            Instant.now(),
            Instant.now().plusSeconds(600));
    context.proposals.put(proposal.id(), proposal);
    return proposal;
  }

  // ------------------------------------------------------------------ the tool

  /**
   * hop mcp serve loads the tools of the plugin registry this way, and leaves out what it can't.
   */
  @Test
  void theToolCanBeServed() throws Exception {
    PluginRegistry registry = PluginRegistry.getInstance();
    IPlugin registered = registry.findPluginWithId(AgentToolPluginType.class, LintFileTool.ID);
    if (registered == null) {
      registry.registerPluginClass(
          LintFileTool.class.getName(), AgentToolPluginType.class, AgentTool.class);
    }
    try {
      assertEquals(
          List.of(LintFileTool.ID),
          AgentTools.load(registry, LogChannel.GENERAL).stream()
              .map(AgentTools.Loaded::name)
              .filter(LintFileTool.ID::equals)
              .toList());
    } finally {
      if (registered == null) {
        registry.removePlugin(
            AgentToolPluginType.class,
            registry.findPluginWithId(AgentToolPluginType.class, LintFileTool.ID));
      }
    }
    assertEquals(AgentToolScope.PROPOSE, tool.getScope());
    assertTrue(tool.needsProject());
    assertTrue(tool.returnsProjectData());
  }

  // ------------------------------------------------------------------ a file

  /** The findings are those of hop lint -f json on the file, with paths from the project home. */
  @Test
  void aFileGetsTheFindingsOfHopLint() throws Exception {
    Files.writeString(project.resolve(PIPELINE), pipelineXml(true, false));

    Map<?, ?> result = (Map<?, ?>) tool.call(Map.of("path", PIPELINE), context);

    assertEquals(PIPELINE, result.get("path"));
    assertFalse(result.containsKey("proposal"));
    assertTrue(hasFinding(result, ORPHANED_TRANSFORM, "Audit"), result.toString());
    assertFalse(hasFinding(result, ORPHANED_TRANSFORM, "Rename"), result.toString());
    for (Map<String, Object> finding : findings(result)) {
      assertEquals(PIPELINE, finding.get("file"), finding.toString());
    }

    Path report = dir.resolve("report.json");
    hopLint("-f", "JSON", "-o", report.toString(), project.resolve(PIPELINE).toString());
    Map<String, Object> cli =
        HopJson.newMapper()
            .readValue(
                Files.readString(report), new TypeReference<LinkedHashMap<String, Object>>() {});
    assertEquals(cli.get("summary"), result.get("summary"));
    List<Map<String, Object>> cliFindings = findings(cli);
    List<Map<String, Object>> toolFindings = findings(result);
    assertEquals(cliFindings.size(), toolFindings.size());
    for (int i = 0; i < cliFindings.size(); i++) {
      // hop lint reports a file relative to the folder it lints, the tool to the project home
      Map<String, Object> expected = new LinkedHashMap<>(cliFindings.get(i));
      expected.put("file", PIPELINE);
      assertEquals(expected, toolFindings.get(i));
    }
  }

  /** The project's hop-lint.yml decides which rules run. */
  @Test
  void theProjectsRulesApply() throws Exception {
    Files.writeString(project.resolve(PIPELINE), pipelineXml(true, false));
    Files.writeString(
        project.resolve("hop-lint.yml"),
        "rules:\n  " + ORPHANED_TRANSFORM + ":\n    enabled: false\n");

    assertFalse(
        hasFinding(tool.call(Map.of("path", PIPELINE), context), ORPHANED_TRANSFORM, "Audit"));
  }

  // ------------------------------------------------------------------ a proposal

  /** The file as the proposal would leave it, while the file itself stays as it is. */
  @Test
  void aProposalIsLintedAsItWouldLeaveTheFile() throws Exception {
    String onDisk = Files.readString(project.resolve(PIPELINE));
    AgentToolProposal orphaned = propose(PIPELINE, pipelineXml(true, false));
    AgentToolProposal connected = propose(PIPELINE, pipelineXml(true, true));

    Map<?, ?> withFinding = (Map<?, ?>) tool.call(Map.of("proposal", orphaned.id()), context);
    Map<?, ?> without = (Map<?, ?>) tool.call(Map.of("proposal", connected.id()), context);

    assertEquals(PIPELINE, withFinding.get("path"));
    assertEquals(orphaned.id(), withFinding.get("proposal"));
    assertTrue(hasFinding(withFinding, ORPHANED_TRANSFORM, "Audit"), withFinding.toString());
    for (Map<String, Object> finding : findings(withFinding)) {
      assertEquals(PIPELINE, finding.get("file"), finding.toString());
    }
    assertFalse(hasFinding(without, ORPHANED_TRANSFORM, "Audit"), without.toString());
    assertFalse(
        hasFinding(tool.call(Map.of("path", PIPELINE), context), ORPHANED_TRANSFORM, "Audit"));
    assertEquals(onDisk, Files.readString(project.resolve(PIPELINE)));
  }

  /** A proposal of a new file is linted as the file it would create, which isn't written. */
  @Test
  void aProposalOfANewFileIsLinted() throws Exception {
    String path = "pipelines/new/audit.hpl";
    AgentToolProposal proposal = propose(path, pipelineXml(true, false));

    Map<?, ?> result = (Map<?, ?>) tool.call(Map.of("proposal", proposal.id()), context);

    assertEquals(path, result.get("path"));
    assertTrue(hasFinding(result, ORPHANED_TRANSFORM, "Audit"), result.toString());
    assertFalse(Files.exists(project.resolve(path)));
    assertFalse(Files.exists(project.resolve("pipelines/new")));
  }

  // ------------------------------------------------------------------ refusals

  @Test
  void whatTheToolRefuses() throws Exception {
    AgentToolProposal proposal = propose(PIPELINE, pipelineXml(true, false));
    AgentToolProposal noFile =
        new AgentToolProposal(
            "empty",
            "propose_pipeline_change",
            new AgentToolChange(
                "pipeline", null, PIPELINE, false, null, null, null, null, null, null),
            Instant.now(),
            Instant.now());
    context.proposals.put(noFile.id(), noFile);
    Files.writeString(project.resolve("notes.txt"), "notes");

    Map<String, Object> both = new HashMap<>();
    both.put("path", PIPELINE);
    both.put("proposal", proposal.id());
    assertRefused("Give either path or proposal", Map.of());
    assertRefused("Give either path or proposal", both);
    assertRefused("path must be a text", Map.of("path", 12));
    assertRefused("path must be a text", Map.of("path", " "));
    assertRefused("You have no proposal nope", Map.of("proposal", "nope"));
    assertRefused("holds no file to lint", Map.of("proposal", "empty"));
    assertRefused("not notes.txt", Map.of("path", "notes.txt"));
    assertRefused(
        "The project has no file pipelines/gone.hpl", Map.of("path", "pipelines/gone.hpl"));
    assertRefused("leaves the project", Map.of("path", "../outside.hpl"));
  }

  private void assertRefused(String message, Map<String, Object> arguments) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> tool.call(arguments, context));
    assertTrue(e.getMessage().contains(message), e.getMessage());
  }

  /** LintRun reads the content of a file in place of it, never in place of a folder. */
  @Test
  void contentIsLintedAsAFile() throws Exception {
    Path content = dir.resolve("content.hpl");
    Files.writeString(content, pipelineXml(true, false));
    LintRun folder = new LintRun();
    folder.setTarget(project.toFile());
    folder.setContent(content.toFile());
    LintRun missing = new LintRun();
    missing.setTarget(project.resolve(PIPELINE).toFile());
    missing.setContent(dir.resolve("missing.hpl").toFile());

    for (LintRun run : List.of(folder, missing)) {
      IllegalArgumentException e =
          assertThrows(
              IllegalArgumentException.class,
              () -> run.execute(context.getMetadataProvider(), context.getVariables()));
      assertTrue(e.getMessage().contains("linted as a file"), e.getMessage());
    }
  }

  @Test
  void whatIsLintable() {
    assertTrue(LintFileTool.isLintable("load.hpl"));
    assertTrue(LintFileTool.isLintable("a/run.HWF"));
    assertTrue(LintFileTool.isLintable("metadata/rdbms/warehouse.json"));
    assertFalse(LintFileTool.isLintable("datasets/orders.json"));
    assertFalse(LintFileTool.isLintable("hop-lint.yml"));
  }

  /** A hop-lint.yml that can't be read fails the call, rather than lint without its rules. */
  @Test
  void anUnreadableConfigurationIsAnError() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), "rules: [this is: not: yaml");

    HopException e =
        assertThrows(HopException.class, () -> tool.call(Map.of("path", PIPELINE), context));
    assertTrue(e.getMessage().contains("The project's lint rules can't be read"), e.getMessage());
  }

  // ------------------------------------------------------------------ helpers

  private static void hopLint(String... args) {
    PrintStream systemOut = System.out;
    PrintStream systemErr = System.err;
    try {
      System.setOut(new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8));
      System.setErr(new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8));
      new CommandLine(new LintCommand()).execute(args);
    } finally {
      System.setOut(systemOut);
      System.setErr(systemErr);
    }
  }

  /** The project and the caller's proposals, as hop mcp serve gives them to a tool. */
  private static class Context implements IAgentToolContext {
    private final Path home;
    private final IVariables variables = new Variables();
    private final IHopMetadataProvider metadataProvider = new MemoryMetadataProvider();
    private final Map<String, AgentToolProposal> proposals = new LinkedHashMap<>();

    Context(Path home) {
      this.home = home;
      variables.setVariable("PROJECT_HOME", home.toString());
    }

    @Override
    public String getProjectName() {
      return "test";
    }

    @Override
    public String getProjectHome() {
      return home.toString();
    }

    @Override
    public IVariables getVariables() {
      return variables;
    }

    @Override
    public IHopMetadataProvider getMetadataProvider() {
      return metadataProvider;
    }

    @Override
    public String getCaller() {
      return null;
    }

    @Override
    public ILogChannel getLog() {
      return LogChannel.GENERAL;
    }

    @Override
    public FileObject getProjectFile(String path) throws HopException {
      Path file = home.resolve(path).normalize();
      if (!file.startsWith(home)) {
        throw new IllegalArgumentException(path + " leaves the project");
      }
      return HopVfs.getFileObject(file.toString());
    }

    @Override
    public boolean isExcluded(String path) {
      return false;
    }

    @Override
    public Object propose(AgentToolChange change) {
      throw new UnsupportedOperationException();
    }

    @Override
    public AgentToolProposal getProposal(String id) {
      return proposals.get(id);
    }
  }
}
