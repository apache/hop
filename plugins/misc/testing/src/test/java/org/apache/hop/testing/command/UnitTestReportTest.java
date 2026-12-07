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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.testing.UnitTestResult;
import org.apache.hop.testing.command.UnitTestRunner.Outcome;
import org.apache.hop.testing.command.UnitTestRunner.Status;
import org.apache.hop.testing.util.UnitTestRealWrites.RealWrite;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

/** The summary, JSON and JUnit XML that {@code hop test} writes. */
class UnitTestReportTest {

  private static final RealWrite WRITER =
      new RealWrite("Write <customers>", "TextFileOutput", List.of("file /data/out.csv"));

  private static UnitTestReport report() {
    return new UnitTestReport(
        List.of(
            new Outcome(
                "passes",
                "/project/passes.hpl",
                Status.PASSED,
                1200,
                null,
                List.of(
                    new UnitTestResult(
                        "passes", "passes", "golden", "Output", false, "Test passed")),
                List.of(WRITER)),
            new Outcome(
                "fails",
                "/project/fails.hpl",
                Status.FAILED,
                300,
                "Row 1: 'a' <> \"b\"",
                List.of(
                    new UnitTestResult(
                        "fails", "fails", "golden", "Output", true, "Row 1: 'a' <> \"b\"")),
                List.of()),
            new Outcome(
                "broken",
                null,
                Status.ERROR,
                5,
                "Unit test 'broken' is strict",
                List.of(),
                List.of())));
  }

  @Test
  void theSummaryHasALinePerTestAndTheTransformsThatWroteForReal() {
    String text = report().toText();

    assertTrue(text.contains("PASSED passes (1.200s)"), text);
    assertTrue(
        text.contains(
            "wrote for real: 'Write <customers>' (TextFileOutput) writes file /data/out.csv"),
        text);
    assertTrue(text.contains("FAILED fails (0.300s): Row 1"), text);
    assertTrue(text.contains("ERROR  broken (0.005s): Unit test 'broken' is strict"), text);
    assertTrue(text.endsWith("3 unit test(s): 1 passed, 1 failed, 1 could not run (1.505s)"), text);
    assertFalse(report().isSuccess());
  }

  @Test
  void theJsonHasTheSummaryTheComparisonsAndTheRealWrites() throws Exception {
    JsonNode json = HopJson.newMapper().readTree(report().toJson());

    assertEquals(UnitTestReport.SCHEMA_VERSION, json.get("schemaVersion").asInt());
    assertFalse(json.get("success").asBoolean());
    assertEquals(3, json.get("summary").get("tests").asInt());
    assertEquals(1, json.get("summary").get("failed").asInt());
    assertEquals(1, json.get("summary").get("errors").asInt());
    JsonNode passes = json.get("tests").get(0);
    assertEquals("PASSED", passes.get("status").asText());
    assertTrue(passes.get("message").isNull());
    assertEquals("Write <customers>", passes.get("realWrites").get(0).get("transform").asText());
    assertEquals(
        "file /data/out.csv", passes.get("realWrites").get(0).get("datasets").get(0).asText());
    JsonNode fails = json.get("tests").get(1);
    assertTrue(fails.get("comparisons").get(0).get("error").asBoolean());
    assertEquals("golden", fails.get("comparisons").get(0).get("dataSet").asText());
  }

  @Test
  void theJUnitXmlHasAFailureAnErrorAndTheRealWritesAsOutput() throws Exception {
    Document xml =
        DocumentBuilderFactory.newInstance()
            .newDocumentBuilder()
            .parse(
                new ByteArrayInputStream(report().toJUnitXml().getBytes(StandardCharsets.UTF_8)));

    Element suite = (Element) xml.getElementsByTagName("testsuite").item(0);
    assertEquals("3", suite.getAttribute("tests"));
    assertEquals("1", suite.getAttribute("failures"));
    assertEquals("1", suite.getAttribute("errors"));
    assertEquals("1.505", suite.getAttribute("time"));
    Element passes = (Element) xml.getElementsByTagName("testcase").item(0);
    assertEquals("passes", passes.getAttribute("name"));
    assertEquals("/project/passes.hpl", passes.getAttribute("classname"));
    assertTrue(
        passes
            .getElementsByTagName("system-out")
            .item(0)
            .getTextContent()
            .contains("Write <customers>"));
    Element failure = (Element) xml.getElementsByTagName("failure").item(0);
    assertEquals("Row 1: 'a' <> \"b\"", failure.getAttribute("message"));
    Element error = (Element) xml.getElementsByTagName("error").item(0);
    assertEquals("unit-test", ((Element) error.getParentNode()).getAttribute("classname"));
  }

  @Test
  void aReportWithOnlyPassedTestsIsASuccess() {
    UnitTestReport report =
        new UnitTestReport(
            List.of(new Outcome("passes", null, Status.PASSED, 1, null, List.of(), List.of())));

    assertTrue(report.isSuccess());
  }
}
