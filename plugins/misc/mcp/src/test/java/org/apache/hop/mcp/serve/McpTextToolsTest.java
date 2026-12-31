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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestTransformMeta;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpTextToolsTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SECRET = "ItSup3rS3cretPassword";
  private static final String SQL =
      "SELECT id, customer_id\nFROM   sales.orders\nWHERE  customer_id < 10 AND note = 'a/b & ñ'";

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private McpTextTools tools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = Files.createDirectories(tempDir.resolve("project"));
    variables = new Variables();
    variables.setVariable("WAREHOUSE_PASSWORD", "wareh0use");
    write("load/orders.hpl", pipelineXml());
    write("main.hwf", workflowXml());
    write(
        "sql/report.sql",
        "-- Orders per customer\nselect Customer_ID, count(*)\nfrom sales.orders");
    write("archive/old.hpl", pipelineXml());
    write(".git/orders.sql", SQL);
    write(".orders.sql", SQL);
    write("data/orders.csv", "id,customer_id");
    write("metadata/rdbms/sales.json", "{\"name\": \"customer_id\"}");
    write("project-config.json", "{\"description\": \"customer_id\"}");
    tools =
        new McpTextTools(
            home.toString(),
            Pattern.compile("archive/.*"),
            variables,
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS));
  }

  private void write(String path, String text) throws Exception {
    Path file = home.resolve(path);
    Files.createDirectories(file.getParent());
    Files.writeString(file, text, StandardCharsets.UTF_8);
  }

  private String pipelineXml() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("orders");
    McpTestTransformMeta read = new McpTestTransformMeta();
    read.setConnection("warehouse");
    read.setSql(SQL);
    read.setPassword(SECRET);
    pipelineMeta.addTransform(new TransformMeta("McpTestTransform", "Read orders", read));
    return pipelineMeta.getXml(variables);
  }

  private String workflowXml() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.setName("main");
    ActionDummy nothing = new ActionDummy();
    nothing.setName("Nothing");
    nothing.setDescription("Waits for customer_id");
    workflowMeta.addAction(new ActionMeta(nothing));
    return workflowMeta.getXml(variables);
  }

  private JsonNode search(Map<String, Object> arguments) throws HopException {
    return JSON.valueToTree(tools.searchFiles(arguments));
  }

  private JsonNode file(Map<String, Object> arguments) throws HopException {
    return JSON.valueToTree(tools.getFile(arguments));
  }

  private static String refused(Executable call) {
    return assertThrows(IllegalArgumentException.class, call).getMessage();
  }

  @Test
  void aTextIsFoundWithThePlaceItIsUsedIn() throws Exception {
    // Not what is hidden or excluded, nor data, metadata and configuration
    assertEquals(
        JSON.readTree(
            """
            {"matches": [
              {"path": "load/orders.hpl", "part": "transform 'Read orders' (McpTestTransform)",
               "property": "sql", "text": "SELECT id, customer_id"},
              {"path": "load/orders.hpl", "part": "transform 'Read orders' (McpTestTransform)",
               "property": "sql", "text": "WHERE  customer_id < 10 AND note = 'a/b & ñ'"},
              {"path": "main.hwf", "part": "action 'Nothing' (DUMMY)",
               "property": "description", "text": "Waits for customer_id"},
              {"path": "sql/report.sql", "line": 2, "text": "select Customer_ID, count(*)"}]}
            """),
        search(Map.of("text", "CUSTOMER_id")));
  }

  /** Hop writes these in XML in other ways. */
  @ParameterizedTest
  @ValueSource(strings = {"< 10", "a/b", "b & ñ", "= 'a"})
  void specialCharactersAreFoundAsTheyAreMeant(String text) throws Exception {
    JsonNode matches = search(Map.of("text", text)).path("matches");
    assertEquals(1, matches.size(), matches.toString());
    assertEquals("sql", matches.at("/0/property").asText());
  }

  @Test
  void theSearchCanBeNarrowed() throws Exception {
    for (String path : List.of("sql", "sql/", "sql/report.sql")) {
      JsonNode matches = search(Map.of("text", "orders", "path", path)).path("matches");
      assertEquals(List.of("1", "3"), matches.findValuesAsText("line"), path);
    }
    JsonNode some = search(Map.of("text", "customer_id", "limit", 2));
    assertEquals(2, some.path("matches").size());
    assertTrue(some.path("more").asBoolean());
    assertFalse(search(Map.of("text", "customer_id", "limit", 4)).has("more"));

    assertEquals(
        "the project has no file or folder 'none'",
        refused(() -> search(Map.of("text", "x", "path", "none"))));
    for (String path : List.of("../project", "/etc", ".git", "archive/old.hpl")) {
      refused(() -> search(Map.of("text", "x", "path", path)));
    }
    assertTrue(
        refused(() -> search(Map.of("text", "x", "path", "data/orders.csv")))
            .startsWith("'data/orders.csv' isn't served"));
  }

  /** Neither shown, nor given away by finding it. */
  @Test
  void aSecretIsNeverFound() throws Exception {
    write(
        "bin/load.sh",
        "export API_TOKEN=t0ken-0f-the-api\ncurl https://etl:l0gin@example.com/x\npsql -p wareh0use");
    for (String secret : List.of(SECRET, "t0ken-0f-the-api", "l0gin", "wareh0use")) {
      assertEquals(0, search(Map.of("text", secret)).path("matches").size(), secret);
    }
    JsonNode found = search(Map.of("text", "p", "path", "bin"));
    assertEquals(3, found.path("matches").size(), found.toString());
    String script = file(Map.of("path", "bin/load.sh")).path("text").asText();
    for (String served : List.of(found.toString(), script)) {
      assertFalse(served.matches("(?s).*(t0ken|l0gin|wareh0use).*"), served);
    }
  }

  @Test
  void aPipelineThatCantBeReadIsSearchedAsText() throws Exception {
    write("load/broken.hpl", "<pipeline>\n<sql>select customer_id");
    assertEquals(
        JSON.readTree(
            """
            {"matches": [{"path": "load/broken.hpl", "line": 2, "text": "<sql>select customer_id"}]}
            """),
        search(Map.of("text", "customer_id", "path", "load/broken.hpl")));
  }

  @Test
  void whatIsTooLargeIsLeftOut() throws Exception {
    write("sql/dump.sql", "x".repeat(McpTextTools.MAX_FILE_BYTES + 1));
    JsonNode result = search(Map.of("text", "x", "path", "sql"));
    assertEquals(JSON.readTree("[\"sql/dump.sql\"]"), result.path("notSearched"));
    assertEquals(0, result.path("matches").size());
    HopException e = assertThrows(HopException.class, () -> file(Map.of("path", "sql/dump.sql")));
    assertTrue(e.getMessage().contains("is larger than 4194304 bytes"), e.getMessage());
  }

  @Test
  void aLongLineIsCutAroundTheMatch() throws Exception {
    write("sql/wide.sql", " ".repeat(200) + "a".repeat(5_000) + "needle" + "b".repeat(5_000));
    String text = search(Map.of("text", "NEEDLE", "path", "sql")).at("/matches/0/text").asText();
    assertTrue(text.matches("…a+needleb+…"), text);
    assertEquals(300, text.length());
  }

  @Test
  void aFileIsServedByItsLines() throws Exception {
    assertEquals(
        JSON.readTree(
            """
            {"path": "sql/report.sql", "total": 3, "offset": 1, "lines": 1,
             "text": "select Customer_ID, count(*)"}
            """),
        file(Map.of("path", "sql/report.sql", "offset", 1, "limit", 1)));
    assertEquals(0, file(Map.of("path", "sql/report.sql", "offset", 9)).path("lines").asInt());

    // As get_transform serves a part of it, with what a change can't write back
    String xml = file(Map.of("path", "load/orders.hpl")).path("text").asText();
    assertTrue(xml.contains("<name>Read orders</name>"), xml);
    assertTrue(xml.contains("<password>[redacted]</password>"), xml);
    assertFalse(xml.contains(SECRET), xml);
  }

  @Test
  void onlyTheTextOfTheProjectIsServed() {
    for (String path :
        List.of("metadata/rdbms/sales.json", "project-config.json", "data/orders.csv", "sql")) {
      assertTrue(refused(() -> file(Map.of("path", path))).contains("' isn't served: only"), path);
    }
    for (String path :
        List.of("archive/old.hpl", "../project/main.hwf", ".git/orders.sql", ".orders.sql")) {
      refused(() -> file(Map.of("path", path)));
    }
    assertEquals(
        "the project has no file 'none.sql'", refused(() -> file(Map.of("path", "none.sql"))));
  }
}
