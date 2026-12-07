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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Copying the lint results window: the findings it shows, as {@code hop lint} reports them.
 *
 * @see <a href="https://github.com/apache/hop/issues/8775">#8775</a>
 */
class LintResultsPanelCopyTest {

  private static final Path PROJECT_HOME = Paths.get("/project").toAbsolutePath().normalize();

  private static LintResult finding(String severity, String ruleId, String file) {
    return new LintResult(
        ruleId,
        "rule " + ruleId,
        severity,
        "message " + ruleId,
        file,
        LintSourceRef.pipeline("p"),
        LintResult.Origin.LINT);
  }

  private static final List<LintResult> RESULTS =
      List.of(
          finding("WARNING", "STRUCT-003", PROJECT_HOME.resolve("load/b.hpl").toString()),
          finding("ERROR", "DOC-002", PROJECT_HOME.resolve("main.hwf").toString()),
          finding("WARNING", "NAMING-004", PROJECT_HOME.resolve("load/a.hpl").toString()),
          finding("WARNING", "DOC-001", "connection: prod"));

  @Test
  void theTextReportHasTheTotalsAndEveryFindingInTheOrderShown() throws Exception {
    String report =
        LintResultsPanel.buildReport(
            RESULTS, LintReportFormat.TEXT, LintResultGrouping.SortKey.RULE, true, null);

    assertTrue(report.contains("Total Issues: 4"), report);
    assertTrue(report.contains("Errors: 1"), report);
    assertTrue(report.contains("Warnings: 3"), report);
    assertEquals(
        List.of("DOC-002", "DOC-001", "NAMING-004", "STRUCT-003"),
        ruleIdsInOrder(report),
        "errors first, then the warnings sorted on the rule as in the panel");
    assertTrue(report.contains("message STRUCT-003"), report);
    assertTrue(report.contains(PROJECT_HOME.resolve("load/b.hpl").toString()), report);
  }

  @Test
  void turningTheSortRoundTurnsTheCopyRound() throws Exception {
    String report =
        LintResultsPanel.buildReport(
            RESULTS, LintReportFormat.TEXT, LintResultGrouping.SortKey.RULE, false, null);

    assertEquals(List.of("DOC-002", "STRUCT-003", "NAMING-004", "DOC-001"), ruleIdsInOrder(report));
  }

  @Test
  void theJsonReportHasPathsRelativeToTheProjectHome() throws Exception {
    String report =
        LintResultsPanel.buildReport(
            RESULTS, LintReportFormat.JSON, LintResultGrouping.SortKey.FILE, true, PROJECT_HOME);

    JsonNode root = new ObjectMapper().readTree(report);
    assertEquals(4, root.path("summary").path("total").asInt());
    List<String> files = new ArrayList<>();
    root.path("findings").forEach(finding -> files.add(finding.path("file").asText()));
    assertTrue(files.contains("load/a.hpl"), files.toString());
    assertTrue(files.contains("load/b.hpl"), files.toString());
    assertTrue(files.contains("main.hwf"), files.toString());
    assertTrue(files.contains("connection: prod"), "a metadata label is not a path: " + files);
  }

  /** A pipeline opened through the VFS file dialog is named by a file: URI. */
  @Test
  void theJsonReportMakesAFileUriRelativeToo() throws Exception {
    List<LintResult> results =
        List.of(
            finding(
                "WARNING", "STRUCT-003", PROJECT_HOME.resolve("load/a.hpl").toUri().toString()));

    String report =
        LintResultsPanel.buildReport(
            results, LintReportFormat.JSON, LintResultGrouping.SortKey.FILE, true, PROJECT_HOME);

    JsonNode root = new ObjectMapper().readTree(report);
    assertEquals("load/a.hpl", root.path("findings").path(0).path("file").asText(), report);
  }

  /** A rule configured with "severity": "warning" keeps it as written. */
  @Test
  void theTextReportListsASeverityInAnyCase() throws Exception {
    List<LintResult> results =
        List.of(
            finding("warning", "STRUCT-003", PROJECT_HOME.resolve("load/a.hpl").toString()),
            finding("CRITICAL", "DOC-001", PROJECT_HOME.resolve("main.hwf").toString()));

    String report =
        LintResultsPanel.buildReport(
            results, LintReportFormat.TEXT, LintResultGrouping.SortKey.RULE, true, null);

    assertTrue(report.contains("Warnings: 1"), report);
    assertEquals(List.of("STRUCT-003", "DOC-001"), ruleIdsInOrder(report), report);
    assertTrue(report.contains("[CRITICAL]\n"), report);
  }

  @Test
  void withoutAProjectTheJsonReportKeepsThePathsAsTheyAre() throws Exception {
    String report =
        LintResultsPanel.buildReport(
            RESULTS, LintReportFormat.JSON, LintResultGrouping.SortKey.FILE, true, null);

    assertTrue(
        report.contains(new ObjectMapper().writeValueAsString(RESULTS.get(1).getFileName())),
        report);
  }

  @Test
  void nothingShownCopiesThatThereIsNothing() throws Exception {
    assertEquals(
        "No lint issues found.\n",
        LintResultsPanel.buildReport(
            List.of(), LintReportFormat.TEXT, LintResultGrouping.SortKey.FILE, true, null));
  }

  /** The rule ids in the order the report lists the findings, skipping the totals. */
  private static List<String> ruleIdsInOrder(String report) {
    List<String> ids = new ArrayList<>();
    for (String line : report.split("\n")) {
      String trimmed = line.trim();
      if (trimmed.startsWith("[") && trimmed.contains("] ") && !trimmed.endsWith("]")) {
        ids.add(trimmed.substring(trimmed.indexOf("] ") + 2, trimmed.indexOf(" - ")));
      }
    }
    return ids;
  }
}
