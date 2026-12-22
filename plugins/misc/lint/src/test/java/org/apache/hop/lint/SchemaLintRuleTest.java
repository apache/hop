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

package org.apache.hop.lint;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.schema.HopXmlSchemaValidator.Check;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

/** SCHEMA-001: what hop schema --validate finds, reported by hop lint when a project asks. */
class SchemaLintRuleTest {
  private static final String DISTRIBUTE = "<distribute>Y</distribute>";
  private static final String ENABLED = "rules:\n  SCHEMA-001:\n    enabled: true\n";

  @TempDir Path dir;

  private Path project;
  private String clean;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void createProject() throws Exception {
    project = dir.resolve("project");
    Files.createDirectories(project);
    clean = pipelineXml();
    Files.writeString(project.resolve("clean.hpl"), clean);
  }

  /** read (Dummy) to write (Dummy), as Hop writes it. */
  private static String pipelineXml() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("load");
    TransformMeta read = new TransformMeta("Dummy", "read", new DummyMeta());
    read.setLocation(100, 100);
    TransformMeta write = new TransformMeta("Dummy", "write", new DummyMeta());
    write.setLocation(300, 100);
    pipelineMeta.addTransform(read);
    pipelineMeta.addTransform(write);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(read, write));
    return pipelineMeta.getXml(Variables.getADefaultVariableSpace());
  }

  /** The pipeline with the second transform's distribute given twice. */
  private String twice() {
    int second = clean.indexOf(DISTRIBUTE, clean.indexOf(DISTRIBUTE) + 1);
    return clean.substring(0, second)
        + DISTRIBUTE
        + "\n<distribute>N</distribute>"
        + clean.substring(second + DISTRIBUTE.length());
  }

  private static int lineOf(String xml, String text) {
    return xml.substring(0, xml.indexOf(text)).split("\n", -1).length;
  }

  /** Runs hop lint with a JSON report; returns the exit code. */
  private int hopLint(StringBuilder output, String... args) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    PrintStream capture = new PrintStream(bytes, true, StandardCharsets.UTF_8);
    PrintStream systemOut = System.out;
    PrintStream systemErr = System.err;
    int exitCode;
    try {
      System.setOut(capture);
      System.setErr(capture);
      List<String> all = new ArrayList<>(List.of("-f", "JSON", "-o", report().toString()));
      all.addAll(List.of(args));
      exitCode = new CommandLine(new LintCommand()).execute(all.toArray(new String[0]));
    } finally {
      System.setOut(systemOut);
      System.setErr(systemErr);
    }
    output.append(bytes.toString(StandardCharsets.UTF_8));
    return exitCode;
  }

  private Path report() {
    return dir.resolve("lint.json");
  }

  /** The SCHEMA-001 findings of the last run. */
  private List<JsonNode> schemaFindings() throws Exception {
    List<JsonNode> findings = new ArrayList<>();
    for (JsonNode finding :
        new ObjectMapper().readTree(Files.readString(report())).get("findings")) {
      if (HopSchemaCheckRunner.RULE_ID.equals(finding.get("ruleId").asText())) {
        findings.add(finding);
      }
    }
    return findings;
  }

  @Test
  void theRuleIsOffByDefault() throws Exception {
    Files.writeString(project.resolve("twice.hpl"), twice());

    StringBuilder output = new StringBuilder();
    assertEquals(0, hopLint(output, project.toString()), output.toString());
    assertEquals(List.of(), schemaFindings());
  }

  @Test
  void aSettingGivenTwiceIsAnErrorOnItsTransform() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    String twice = twice();
    Files.writeString(project.resolve("twice.hpl"), twice);

    StringBuilder output = new StringBuilder();
    assertEquals(1, hopLint(output, project.toString()), output.toString());

    List<JsonNode> findings = schemaFindings();
    assertEquals(1, findings.size(), findings.toString());
    JsonNode finding = findings.get(0);
    assertEquals("ERROR", finding.get("severity").asText());
    assertEquals("Hop XML Validation", finding.get("ruleName").asText());
    assertTrue(finding.get("file").asText().endsWith("twice.hpl"), finding.toString());
    String message = finding.get("message").asText();
    assertTrue(
        message.startsWith("Line " + lineOf(twice, "<distribute>N</distribute>") + ": "), message);
    assertTrue(message.contains("more than once"), message);
    assertEquals("TRANSFORM", finding.get("source").get("kind").asText());
    assertEquals("write", finding.get("source").get("name").asText());
  }

  @Test
  void aMisspeltSettingIsAnErrorWithItsColumn() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    String misspelt =
        clean
            .replaceFirst("<distribute>", "<distribut>")
            .replaceFirst("</distribute>", "</distribut>");
    Files.writeString(project.resolve("misspelt.hpl"), misspelt);

    StringBuilder output = new StringBuilder();
    assertEquals(1, hopLint(output, project.resolve("misspelt.hpl").toString()), output.toString());

    List<JsonNode> findings = schemaFindings();
    assertEquals(1, findings.size(), findings.toString());
    String message = findings.get(0).get("message").asText();
    assertTrue(
        message.startsWith("Line " + lineOf(misspelt, "<distribut>") + ", column "), message);
    assertTrue(message.contains("'distribut'"), message);
    assertEquals("read", findings.get(0).get("source").get("name").asText());
  }

  @Test
  void whatHopWritesHasNoFindings() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);

    StringBuilder output = new StringBuilder();
    assertEquals(0, hopLint(output, project.toString()), output.toString());
    assertEquals(List.of(), schemaFindings());
  }

  @Test
  void aProjectCanLowerTheSeverity() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED + "    severity: WARNING\n");
    Files.writeString(project.resolve("twice.hpl"), twice());

    StringBuilder output = new StringBuilder();
    assertEquals(0, hopLint(output, project.toString()), output.toString());
    List<JsonNode> findings = schemaFindings();
    assertEquals(1, findings.size(), findings.toString());
    assertEquals("WARNING", findings.get(0).get("severity").asText());
  }

  @Test
  void aSuppressionCoversTheRule() throws Exception {
    Files.writeString(
        project.resolve("hop-lint.yml"),
        ENABLED
            + "suppress:\n  - rule: SCHEMA-001\n    path: \"twice.hpl\"\n"
            + "    reason: \"Kept as it is\"\n");
    Files.writeString(project.resolve("twice.hpl"), twice());

    StringBuilder output = new StringBuilder();
    assertEquals(0, hopLint(output, project.toString()), output.toString());
    assertEquals(List.of(), schemaFindings());
  }

  /** Hop GUI lints a saved pipeline as Verify does, not through processFile. */
  @Test
  void hopGuiReportsItForASavedPipeline() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    Files.writeString(project.resolve("twice.hpl"), twice());
    String file = project.resolve("twice.hpl").toString();

    List<LintResult> findings =
        BackgroundLintService.getInstance()
            .lintFileForGui(
                file,
                new HopLinter(),
                new MemoryMetadataProvider(),
                Variables.getADefaultVariableSpace())
            .stream()
            .filter(result -> HopSchemaCheckRunner.RULE_ID.equals(result.getRuleId()))
            .toList();
    assertEquals(1, findings.size(), findings.toString());
    assertEquals(LintSourceRef.Kind.TRANSFORM, findings.get(0).getSource().getKind());
    assertEquals("write", findings.get(0).getSource().getName());
  }

  /**
   * The editor lint runs last after a file opens and replaces what the file lint found. While the
   * editor has no unsaved changes, it reports the saved file's findings as well.
   */
  @Test
  void anOpenPipelineKeepsItsFindingsUntilItIsChanged() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    Files.writeString(project.resolve("twice.hpl"), twice());
    String file = project.resolve("twice.hpl").toString();

    // The editor's XML is what Hop writes: the setting given twice is gone from it.
    List<LintResult> unchanged = editorFindings(file, clean, true, false);
    assertEquals(1, unchanged.size(), unchanged.toString());
    assertEquals(LintSourceRef.Kind.TRANSFORM, unchanged.get(0).getSource().getKind());
    assertEquals("write", unchanged.get(0).getSource().getName());

    assertEquals(List.of(), editorFindings(file, clean, true, true));
  }

  @Test
  void anOpenWorkflowKeepsItsFindingsUntilItIsChanged() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionMeta start = new ActionMeta(new ActionStart("start"));
    start.setLocation(100, 100);
    workflowMeta.addAction(start);
    String written = workflowMeta.getXml(Variables.getADefaultVariableSpace());
    String parallel = "<parallel>N</parallel>";
    int at = written.indexOf(parallel) + parallel.length();
    Files.writeString(
        project.resolve("twice.hwf"),
        written.substring(0, at) + "\n<parallel>Y</parallel>" + written.substring(at));
    String file = project.resolve("twice.hwf").toString();

    List<LintResult> unchanged = editorFindings(file, written, false, false);
    assertEquals(1, unchanged.size(), unchanged.toString());
    assertEquals(LintSourceRef.Kind.ACTION, unchanged.get(0).getSource().getKind());
    assertEquals("start", unchanged.get(0).getSource().getName());

    assertEquals(List.of(), editorFindings(file, written, false, true));
  }

  /** The SCHEMA-001 findings of the editor lint of {@code file}, showing {@code xml}. */
  private static List<LintResult> editorFindings(
      String file, String xml, boolean pipeline, boolean changed) throws Exception {
    return BackgroundLintService.getInstance()
        .lintSnapshot(
            new BackgroundLintService.EditorSnapshot(xml, pipeline, null, file, changed),
            file,
            LintPathUtils.normalizePath(file),
            new MemoryMetadataProvider(),
            Variables.getADefaultVariableSpace())
        .stream()
        .filter(result -> HopSchemaCheckRunner.RULE_ID.equals(result.getRuleId()))
        .toList();
  }

  /** A file that loaded but can't be validated is reported, and the other findings still count. */
  @Test
  void aFileThatCantBeValidatedIsReported() throws Exception {
    Files.writeString(project.resolve("hop-lint.yml"), ENABLED);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("gone");

    List<LintResult> findings =
        new HopLinter()
            .lintSavedFileSchema(
                project.resolve("gone.hpl").toFile(),
                pipelineMeta,
                new MemoryMetadataProvider(),
                Variables.getADefaultVariableSpace());
    assertEquals(1, findings.size(), findings.toString());
    assertEquals(HopSchemaCheckRunner.RULE_ID, findings.get(0).getRuleId());
    assertEquals("ERROR", findings.get(0).getSeverity());
    assertTrue(
        findings.get(0).getMessage().startsWith("The file could not be validated: "),
        findings.get(0).getMessage());
    assertEquals(LintSourceRef.Kind.PIPELINE, findings.get(0).getSource().getKind());
  }

  @Test
  void aWarningStaysAWarning() {
    CustomLintRule rule = new CustomLintRule();
    rule.setSeverity("ERROR");
    Finding warning = new Finding(Severity.WARNING, Check.SCHEMA, 3, -1, null, "not checked");
    Finding error = new Finding(Severity.ERROR, Check.ROUND_TRIP, 3, -1, null, "dropped");

    assertEquals("WARNING", HopSchemaCheckRunner.severity(warning, rule));
    assertEquals("ERROR", HopSchemaCheckRunner.severity(error, rule));
    rule.setSeverity("INFO");
    assertEquals("INFO", HopSchemaCheckRunner.severity(warning, rule));
    assertEquals("INFO", HopSchemaCheckRunner.severity(error, rule));
  }

  @Test
  void theFindingIsOnItsTransformOrAction() {
    assertSource(
        LintSourceRef.Kind.TRANSFORM,
        "it's 'quoted' (x)",
        "transform 'it's 'quoted' (x)' (Dummy)",
        true);
    assertSource(LintSourceRef.Kind.TRANSFORM, "read", "transform 'read'", true);
    assertSource(LintSourceRef.Kind.ACTION, "Load the orders", "action 'Load the orders'", false);
    assertSource(LintSourceRef.Kind.PIPELINE, "load", null, true);
    assertSource(LintSourceRef.Kind.WORKFLOW, "main", null, false);
  }

  private static void assertSource(
      LintSourceRef.Kind kind, String name, String part, boolean pipeline) {
    Finding finding = new Finding(Severity.ERROR, Check.SCHEMA, 1, 1, part, "message");
    LintSourceRef source =
        HopSchemaCheckRunner.source(finding, pipeline ? "load" : "main", pipeline);
    assertEquals(kind, source.getKind(), String.valueOf(part));
    assertEquals(name, source.getName(), String.valueOf(part));
  }

  @Test
  void theMessageCarriesTheLineAndColumn() {
    assertEquals(
        "Line 7, column 3: bad",
        HopSchemaCheckRunner.message(new Finding(Severity.ERROR, Check.SCHEMA, 7, 3, null, "bad")));
    assertEquals(
        "Line 7: bad",
        HopSchemaCheckRunner.message(
            new Finding(Severity.ERROR, Check.ROUND_TRIP, 7, -1, null, "bad")));
    assertEquals(
        "bad",
        HopSchemaCheckRunner.message(
            new Finding(Severity.ERROR, Check.SCHEMA, -1, -1, null, "bad")));
    assertFalse(
        HopSchemaCheckRunner.message(new Finding(Severity.ERROR, Check.SCHEMA, 0, 0, null, "x"))
            .startsWith("Line"));
  }
}
