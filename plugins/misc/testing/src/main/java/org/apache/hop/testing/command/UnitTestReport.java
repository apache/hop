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

package org.apache.hop.testing.command;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.text.StringEscapeUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.testing.UnitTestResult;
import org.apache.hop.testing.command.UnitTestRunner.Outcome;
import org.apache.hop.testing.command.UnitTestRunner.Status;
import org.apache.hop.testing.util.UnitTestRealWrites.RealWrite;

/** The results of {@code hop test}: a summary for the console, a JSON file and a JUnit XML file. */
public final class UnitTestReport {

  /** The version of the JSON layout; raised when a field changes meaning or goes away. */
  public static final int SCHEMA_VERSION = 1;

  private final List<Outcome> outcomes;

  public UnitTestReport(List<Outcome> outcomes) {
    this.outcomes = List.copyOf(outcomes);
  }

  public long count(Status status) {
    return outcomes.stream().filter(o -> o.status() == status).count();
  }

  /** Whether every test passed. */
  public boolean isSuccess() {
    return count(Status.PASSED) == outcomes.size();
  }

  public long durationMs() {
    return outcomes.stream().mapToLong(Outcome::durationMs).sum();
  }

  /** One line per test, the transforms that wrote for real under it, and a summary line. */
  public String toText() {
    StringBuilder text = new StringBuilder();
    for (Outcome outcome : outcomes) {
      text.append(
          String.format(
              Locale.ROOT,
              "%-6s %s (%s)",
              outcome.status(),
              outcome.name(),
              seconds(outcome.durationMs())));
      if (outcome.message() != null) {
        text.append(": ").append(outcome.message());
      }
      text.append(System.lineSeparator());
      for (RealWrite realWrite : outcome.realWrites()) {
        text.append("       wrote for real: ")
            .append(realWrite.describe())
            .append(System.lineSeparator());
      }
    }
    text.append(
        String.format(
            Locale.ROOT,
            "%d unit test(s): %d passed, %d failed, %d could not run (%s)",
            outcomes.size(),
            count(Status.PASSED),
            count(Status.FAILED),
            count(Status.ERROR),
            seconds(durationMs())));
    return text.toString();
  }

  /** The results as JSON, for scripts. */
  public String toJson() throws HopException {
    Map<String, Object> root = new LinkedHashMap<>();
    root.put("schemaVersion", SCHEMA_VERSION);
    root.put("success", isSuccess());
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("tests", outcomes.size());
    summary.put("passed", count(Status.PASSED));
    summary.put("failed", count(Status.FAILED));
    summary.put("errors", count(Status.ERROR));
    summary.put("durationMs", durationMs());
    root.put("summary", summary);
    List<Map<String, Object>> tests = new ArrayList<>();
    for (Outcome outcome : outcomes) {
      Map<String, Object> test = new LinkedHashMap<>();
      test.put("name", outcome.name());
      test.put("pipeline", outcome.pipeline());
      test.put("status", outcome.status().name());
      test.put("durationMs", outcome.durationMs());
      test.put("message", outcome.message());
      List<Map<String, Object>> comparisons = new ArrayList<>();
      for (UnitTestResult comparison : outcome.comparisons()) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("transform", comparison.getTransformName());
        entry.put("dataSet", comparison.getDataSetName());
        entry.put("error", comparison.isError());
        entry.put("comment", comparison.getComment());
        comparisons.add(entry);
      }
      test.put("comparisons", comparisons);
      List<Map<String, Object>> realWrites = new ArrayList<>();
      for (RealWrite realWrite : outcome.realWrites()) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("transform", realWrite.transformName());
        entry.put("plugin", realWrite.pluginId());
        entry.put("datasets", realWrite.datasets());
        realWrites.add(entry);
      }
      test.put("realWrites", realWrites);
      tests.add(test);
    }
    root.put("tests", tests);
    try {
      ObjectMapper mapper = HopJson.newMapper();
      return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root);
    } catch (Exception e) {
      throw new HopException("Unable to write the unit test results as JSON", e);
    }
  }

  /**
   * The results as JUnit XML, which CI servers show as test results: a test case per unit test, a
   * failure when its rows don't match, an error when it could not run, and the transforms that
   * wrote for real as its output.
   */
  public String toJUnitXml() {
    StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    String counts =
        String.format(
            Locale.ROOT,
            " tests=\"%d\" failures=\"%d\" errors=\"%d\" skipped=\"0\" time=\"%s\"",
            outcomes.size(),
            count(Status.FAILED),
            count(Status.ERROR),
            seconds(durationMs()).replace("s", ""));
    xml.append("<testsuites name=\"hop test\"").append(counts).append(">\n");
    xml.append("  <testsuite name=\"Hop unit tests\"").append(counts).append(">\n");
    for (Outcome outcome : outcomes) {
      xml.append("    <testcase name=\"")
          .append(escape(outcome.name()))
          .append("\" classname=\"")
          .append(escape(outcome.pipeline() == null ? "unit-test" : outcome.pipeline()))
          .append("\" time=\"")
          .append(seconds(outcome.durationMs()).replace("s", ""))
          .append("\">\n");
      if (outcome.status() != Status.PASSED) {
        String element = outcome.status() == Status.FAILED ? "failure" : "error";
        xml.append("      <")
            .append(element)
            .append(" message=\"")
            .append(escape(outcome.message()))
            .append("\">")
            .append(escape(outcome.message()))
            .append("</")
            .append(element)
            .append(">\n");
      }
      if (!outcome.realWrites().isEmpty()) {
        xml.append("      <system-out>");
        for (RealWrite realWrite : outcome.realWrites()) {
          xml.append(escape("wrote for real: " + realWrite.describe())).append('\n');
        }
        xml.append("</system-out>\n");
      }
      xml.append("    </testcase>\n");
    }
    xml.append("  </testsuite>\n</testsuites>\n");
    return xml.toString();
  }

  /** Writes text to a file, with Apache VFS. */
  public static void write(String filename, String content) throws HopException {
    try (OutputStream out = HopVfs.getOutputStream(filename, false)) {
      out.write(content.getBytes(StandardCharsets.UTF_8));
    } catch (Exception e) {
      throw new HopException("Unable to write '" + filename + "'", e);
    }
  }

  private static String escape(String value) {
    return value == null ? "" : StringEscapeUtils.escapeXml10(value);
  }

  private static String seconds(long durationMs) {
    return String.format(Locale.ROOT, "%.3fs", durationMs / 1000.0);
  }
}
