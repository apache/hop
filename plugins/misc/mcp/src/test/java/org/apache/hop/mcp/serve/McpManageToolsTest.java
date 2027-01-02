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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.AvailablePlugin;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class McpManageToolsTest {
  private static final String CONFIGURATION = "metadata/mcp-configuration/ai.json";
  private static final String STORE = "metadata/mcp-knowledge-store/knowledge.json";

  @TempDir Path tempDir;

  private final Variables variables = new Variables();
  private Path folder;
  private McpTestHopServices hop;
  private McpManageTools tools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    folder = tempDir.resolve("projects");
    hop = new McpTestHopServices(folder);
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    McpConfiguration configuration = new McpConfiguration();
    configuration.setName("ai");
    configuration.setKnowledgeStore("knowledge");
    configuration.setProposeScope(true);
    metadataProvider.getSerializer(McpConfiguration.class).save(configuration);
    metadataProvider
        .getSerializer(McpKnowledgeStoreMeta.class)
        .save(new McpKnowledgeStoreMeta("knowledge", new SqliteMcpKnowledgeStore()));
    tools =
        new McpManageTools(
            hop,
            variables,
            metadataProvider,
            "ai",
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
            LogChannel.GENERAL);
  }

  @AfterEach
  void tearDown() {
    HopConfig.setInMemoryMode(false);
  }

  private static DescribedVariable variable(String name, String value, String description) {
    return new DescribedVariable(name, value, description);
  }

  private static Map<String, Object> given(String name, String value) {
    return Map.of("name", name, "value", value);
  }

  private static String message(Class<? extends Exception> type, McpTools.ToolCall call) {
    Exception e = assertThrows(type, () -> call.call(Map.of()));
    return e.getMessage();
  }

  private List<String> files() throws Exception {
    if (!Files.exists(folder)) {
      return List.of();
    }
    try (Stream<Path> files = Files.walk(folder)) {
      return files
          .filter(file -> !file.equals(folder))
          .map(file -> folder.relativize(file).toString().replace('\\', '/'))
          .sorted()
          .toList();
    }
  }

  // Projects

  @Test
  void aNewProjectIsReadyToBeServed() throws Exception {
    Map<String, Object> result =
        tools.createProject(
            Map.of(
                "name",
                "sales",
                "variables",
                List.of(Map.of("name", "REGION", "value", "EMEA", "description", "The region"))));

    assertEquals("sales", result.get("project"));
    assertEquals(List.of("REGION"), result.get("variables"));
    assertFalse(result.containsKey("toFillIn"), result::toString);
    assertEquals("hop mcp serve -n ai -j sales", result.get("serve"));
    assertEquals(McpManageTools.RESTART_GUI, result.get("note"));
    assertFalse(result.toString().contains("EMEA"), result::toString);
    assertTrue(result.get("configFile").toString().endsWith("project-config.json"));
    assertFalse(result.get("configFile").toString().startsWith("file:"), result::toString);

    assertEquals(List.of("sales"), hop.listProjectNames());
    assertEquals(
        List.of(variable("REGION", "EMEA", "The region")),
        McpTestHopServices.read(folder.resolve("sales/project-config.json")));
    // With the MCP configuration of this server, and the store it names
    assertTrue(Files.exists(folder.resolve("sales").resolve(CONFIGURATION)), files().toString());
    assertTrue(Files.exists(folder.resolve("sales").resolve(STORE)), files().toString());
    assertTrue(
        Files.readString(folder.resolve("sales").resolve(CONFIGURATION))
            .replace(" ", "")
            .contains("\"proposeScope\":true"));
  }

  @Test
  void aProjectThatInheritsTheConfigurationGetsNoCopy() throws Exception {
    Path parent = hop.project("default");
    for (String file : List.of(CONFIGURATION, STORE)) {
      Files.createDirectories(parent.resolve(file).getParent());
      Files.writeString(parent.resolve(file), "{\"name\":\"any\"}");
    }

    Map<String, Object> result = tools.createProject(Map.of("name", "sales"));

    assertEquals("hop mcp serve -n ai -j sales", result.get("serve"));
    assertFalse(Files.exists(folder.resolve("sales").resolve(CONFIGURATION)));
    assertFalse(Files.exists(folder.resolve("sales").resolve(STORE)));
    assertTrue(Files.isDirectory(folder.resolve("sales/metadata")));
  }

  @Test
  void aNameWithSpacesIsQuotedInTheCommand() throws Exception {
    assertEquals(
        "hop mcp serve -n ai -j \"Ventas Per\u00fa (2026)\"",
        tools.createProject(Map.of("name", " Ventas Per\u00fa (2026) ")).get("serve"));
    assertTrue(Files.isDirectory(folder.resolve("Ventas Per\u00fa (2026)")));
  }

  @Test
  void aNameThatIsNoFolderNameIsRefused() throws Exception {
    Files.createDirectories(folder);
    for (String name :
        List.of(
            "../sales",
            "..",
            "a/b",
            "a\\b",
            "/tmp/sales",
            "C:sales",
            ".hidden",
            "sales.",
            "${HOME}",
            "zip:sales",
            "-rf",
            "a\nb",
            "x".repeat(101))) {
      Map<String, Object> arguments = Map.of("name", name, "project", "sales");
      String message = message(IllegalArgumentException.class, a -> tools.createProject(arguments));
      assertTrue(message.contains("can't be the name of a project"), message);
      message = message(IllegalArgumentException.class, a -> tools.createEnvironment(arguments));
      assertTrue(message.contains("can't be the name of an environment"), message);
    }
    message(IllegalArgumentException.class, a -> tools.createProject(Map.of("name", " ")));
    assertEquals(List.of(), files());
    assertEquals(List.of(), hop.listProjectNames());
  }

  @Test
  void aProjectOfThatNameIsLeftAlone() throws Exception {
    hop.project("Sales", variable("REGION", "EMEA", ""));
    List<String> before = files();

    String message =
        message(IllegalArgumentException.class, a -> tools.createProject(Map.of("name", "sales")));

    assertEquals("There is a project 'sales' already", message);
    assertEquals(before, files());
    assertEquals(List.of("Sales"), hop.listProjectNames());
  }

  @Test
  void aFolderWithFilesIsLeftAlone() throws Exception {
    Files.createDirectories(folder.resolve("sales"));
    Files.writeString(folder.resolve("sales/load.hpl"), "<pipeline/>");

    String message =
        message(IllegalArgumentException.class, a -> tools.createProject(Map.of("name", "sales")));

    assertTrue(message.contains("has files already"), message);
    assertEquals(List.of("sales", "sales/load.hpl"), files());
    assertEquals(List.of(), hop.listProjectNames());
  }

  @Test
  void withoutAFolderForProjectsAPersonHasToSetIt() {
    hop.projectsFolder = null;
    String message = message(HopException.class, a -> tools.createProject(Map.of("name", "sales")));
    assertTrue(message.contains("hop conf --standard-projects-folder"), message);
  }

  @Test
  void aProjectThatCantBeFinishedLeavesNothingBehind() throws Exception {
    Files.createDirectories(folder);
    hop.failing = "variables";
    Map<String, Object> arguments =
        Map.of("name", "sales", "variables", List.of(given("REGION", "EMEA")));

    String message = message(HopException.class, a -> tools.createProject(arguments));

    assertTrue(message.contains("Unable to create project 'sales'"), message);
    assertTrue(message.contains("The disk is full"), message);
    assertEquals(List.of(), files());
    assertEquals(List.of(), hop.listProjectNames());

    // An empty folder that was there stays
    Files.createDirectories(folder.resolve("sales"));
    message(HopException.class, a -> tools.createProject(arguments));
    assertEquals(List.of("sales"), files());

    hop.failing = null;
    assertEquals("sales", tools.createProject(arguments).get("project"));
  }

  @Test
  void aProjectThatHopDoesntSaveIsAnError() throws Exception {
    Files.createDirectories(folder);
    hop.saves = false;
    String message = message(HopException.class, a -> tools.createProject(Map.of("name", "sales")));
    assertTrue(message.contains("hop-config.json"), message);
    assertEquals(List.of(), files());
  }

  @Test
  void nothingIsCreatedWhenTheConfigurationIsOnlyInMemory() throws Exception {
    hop.project("sales");
    List<String> before = files();
    HopConfig.setInMemoryMode(true);
    for (McpTools.ToolCall call :
        List.<McpTools.ToolCall>of(
            a -> tools.createProject(Map.of("name", "new")),
            a -> tools.createEnvironment(Map.of("name", "new", "project", "sales")))) {
      String message = message(HopException.class, call);
      assertTrue(message.contains("--in-memory"), message);
    }
    assertEquals(before, files());
  }

  @Test
  void projectsAreListedWithTheNamesOfTheirVariables() throws Exception {
    hop.project("default");
    hop.project("sales", variable("REGION", "EMEA", ""), variable("DB_PASSWORD", "s3cr3t", ""));
    hop.parents.put("sales", "default");
    hop.environment("sales-dev", "sales", variable("DB_HOST", "10.0.0.7", ""));
    hop.homes.put("gone", tempDir.resolve("unplugged"));

    Map<String, Object> result = tools.listProjects();

    assertEquals(folder.toString(), result.get("newProjects"));
    List<?> projects = (List<?>) result.get("projects");
    assertEquals(3, projects.size());
    assertEquals(
        Map.of("name", "default", "home", folder.resolve("default").toString()), projects.get(0));
    assertEquals(
        Map.of(
            "name",
            "sales",
            "home",
            folder.resolve("sales").toString(),
            "parent",
            "default",
            "variables",
            List.of("REGION", "DB_PASSWORD"),
            "environments",
            List.of(
                Map.of(
                    "name",
                    "sales-dev",
                    "configFiles",
                    List.of(folder.resolve("sales-dev.json").toString())))),
        projects.get(1));
    assertTrue(((Map<?, ?>) projects.get(2)).get("error").toString().contains("Unable to read"));
    for (String value : List.of("EMEA", "s3cr3t", "10.0.0.7")) {
      assertFalse(result.toString().contains(value), result::toString);
    }
    assertEquals(1, hop.reloads);
  }

  // Environments

  @Test
  void aNewEnvironmentSaysWhatAPersonHasToFillIn() throws Exception {
    hop.project("sales");

    Map<String, Object> result =
        tools.createEnvironment(
            Map.of(
                "project",
                "sales",
                "name",
                "sales-dev",
                "purpose",
                "Development",
                "variables",
                List.of(
                    given("DB_HOST", "10.0.0.7"),
                    Map.of("name", "DB_PASSWORD", "description", "Of the user etl"))));

    Path file = folder.resolve("sales-dev.json");
    assertEquals("sales-dev", result.get("environment"));
    assertEquals(file.toString(), result.get("configFile"));
    assertEquals(List.of("DB_HOST", "DB_PASSWORD"), result.get("variables"));
    assertEquals(List.of("DB_PASSWORD"), result.get("toFillIn"));
    assertEquals("hop mcp serve -n ai -e sales-dev", result.get("serve"));
    assertFalse(result.toString().contains("10.0.0.7"), result::toString);
    assertEquals(
        List.of(
            variable("DB_HOST", "10.0.0.7", ""), variable("DB_PASSWORD", "", "Of the user etl")),
        McpTestHopServices.read(file));
    assertEquals("Development", hop.purposes.get("sales-dev"));
    assertEquals(List.of("sales-dev"), hop.listEnvironments("sales"));
  }

  @Test
  void anEnvironmentOrAFileThatIsThereIsLeftAlone() throws Exception {
    hop.project("sales");
    hop.project("stock");
    hop.environment("dev", "stock", variable("DB_HOST", "10.0.0.7", ""));

    String message =
        message(
            IllegalArgumentException.class,
            a -> tools.createEnvironment(Map.of("project", "sales", "name", "DEV")));
    assertEquals("There is an environment 'DEV' already", message);

    McpTestHopServices.write(folder.resolve("test.json"), variable("DB_PASSWORD", "s3cr3t", ""));
    message =
        message(
            IllegalArgumentException.class,
            a -> tools.createEnvironment(Map.of("project", "sales", "name", "test")));
    assertTrue(message.contains("there already"), message);
    assertEquals(
        List.of(variable("DB_PASSWORD", "s3cr3t", "")),
        McpTestHopServices.read(folder.resolve("test.json")));

    message =
        message(
            IllegalArgumentException.class,
            a -> tools.createEnvironment(Map.of("project", "nope", "name", "nope-dev")));
    assertTrue(message.contains(McpManageTools.LIST_PROJECTS), message);
  }

  @Test
  void anEnvironmentThatCantBeFinishedLeavesNothingBehind() throws Exception {
    hop.project("sales");
    List<String> before = files();
    hop.failing = "environment";
    String message =
        message(
            HopException.class,
            a -> tools.createEnvironment(Map.of("project", "sales", "name", "sales-dev")));
    assertTrue(message.contains("The disk is full"), message);
    assertEquals(before, files());
    assertEquals(List.of(), hop.listEnvironments("sales"));
  }

  // Variables

  @Test
  void aSecretIsRefusedAndNotRepeated() throws Exception {
    hop.project("sales");
    hop.environment("sales-dev", "sales");
    for (Map<String, Object> variable :
        List.of(
            given("DB_PASSWORD", "s3cr3t"),
            given("api_token", "s3cr3t"),
            given("DB_URL", "jdbc:x://h/db?password=s3cr3t"),
            given("DB_PASSWORD", "${DB_PASSWORD} s3cr3t"))) {
      List<Map<String, Object>> variables = List.of(variable);
      for (McpTools.ToolCall call :
          List.<McpTools.ToolCall>of(
              a -> tools.createProject(Map.of("name", "new", "variables", variables)),
              a ->
                  tools.createEnvironment(
                      Map.of("name", "new", "project", "sales", "variables", variables)),
              a -> tools.setVariables(Map.of("project", "sales", "variables", variables)),
              a ->
                  tools.setVariables(Map.of("environment", "sales-dev", "variables", variables)))) {
        String message = message(IllegalArgumentException.class, call);
        assertTrue(message.contains("looks like a secret"), message);
        assertFalse(message.contains("s3cr3t"), message);
      }
    }
    assertEquals(List.of("sales"), hop.listProjectNames());
    assertEquals(List.of(), McpTestHopServices.read(folder.resolve("sales-dev.json")));

    // One that another variable holds, such as one of the operating system, is no secret
    Map<String, Object> result =
        tools.setVariables(
            Map.of(
                "environment", "sales-dev", "variables", List.of(given("DB_PASSWORD", "${PW}"))));
    assertEquals(List.of("DB_PASSWORD"), result.get("variables"));
    assertFalse(result.containsKey("toFillIn"), result::toString);
  }

  /** Such as the file Hop puts at the top of what it saves, which a client could then read. */
  @Test
  void aSettingOfHopItselfIsLeftToAPerson() throws Exception {
    hop.project("sales", variable("HOP_LICENSE_HEADER_FILE", "header.txt", ""));
    hop.environment("sales-dev", "sales");
    for (String name : List.of("HOP_LICENSE_HEADER_FILE", "hop_metadata_folder", "PROJECT_HOME")) {
      List<Map<String, Object>> variables = List.of(given(name, "/etc/passwd"));
      for (McpTools.ToolCall call :
          List.<McpTools.ToolCall>of(
              a -> tools.createProject(Map.of("name", "new", "variables", variables)),
              a ->
                  tools.createEnvironment(
                      Map.of("name", "new", "project", "sales", "variables", variables)),
              a -> tools.setVariables(Map.of("environment", "sales-dev", "variables", variables)),
              a -> tools.setVariables(Map.of("project", "sales", "remove", List.of(name))))) {
        String message = message(IllegalArgumentException.class, call);
        assertTrue(message.contains("setting of Hop itself"), message);
      }
    }
    assertEquals(List.of("sales"), hop.listProjectNames());
    assertEquals(
        List.of(variable("HOP_LICENSE_HEADER_FILE", "header.txt", "")),
        hop.getProjectVariables("sales", null));
  }

  @Test
  void whatIsShownForASecretIsNoValue() throws Exception {
    hop.project("sales", variable("REGION", "EMEA", ""));
    for (Map<String, Object> variable :
        List.<Map<String, Object>>of(
            given("REGION", McpRedactor.REDACTED),
            Map.of("name", "REGION", "description", McpRedactor.REDACTED_CHANGED))) {
      String message =
          message(
              IllegalArgumentException.class,
              a -> tools.setVariables(Map.of("project", "sales", "variables", List.of(variable))));
      assertTrue(message.contains("Leave the value out to keep it"), message);
    }
    assertEquals("EMEA", hop.getProjectVariables("sales", null).get(0).getValue());
  }

  @Test
  void variablesOfAProjectAreSetDescribedAndRemoved() throws Exception {
    hop.project(
        "sales",
        variable("REGION", "EMEA", "The region"),
        variable("DB_PASSWORD", "s3cr3t", ""),
        variable("OLD", "1", ""));

    Map<String, Object> result =
        tools.setVariables(
            Map.of(
                "project",
                "sales",
                "variables",
                List.of(
                    given("REGION", "LATAM"),
                    Map.of("name", "DB_PASSWORD", "description", "Of the user etl"),
                    given("NEW", "")),
                "remove",
                List.of("OLD")));

    assertEquals(
        List.of(
            variable("REGION", "LATAM", "The region"),
            variable("DB_PASSWORD", "s3cr3t", "Of the user etl"),
            variable("NEW", "", "")),
        hop.getProjectVariables("sales", null));
    assertEquals(List.of("REGION", "DB_PASSWORD", "NEW"), result.get("variables"));
    assertEquals(List.of("NEW"), result.get("toFillIn"));
    assertEquals(List.of("OLD"), result.get("removed"));
    assertFalse(result.toString().contains("s3cr3t"), result::toString);
    assertFalse(result.toString().contains("LATAM"), result::toString);
  }

  @Test
  void variablesOfAnEnvironmentAreSetInTheFileThatWins() throws Exception {
    hop.project("sales");
    Path last = hop.environment("sales-dev", "sales", variable("DB_HOST", "10.0.0.7", ""));
    Path first = folder.resolve("shared.json");
    McpTestHopServices.write(first, variable("DB_HOST", "10.0.0.1", ""));
    hop.environmentFiles.put(
        "sales-dev",
        List.of(first.toString(), last.toString(), folder.resolve("missing.json").toString()));

    Map<String, Object> result =
        tools.setVariables(
            Map.of("environment", "sales-dev", "variables", List.of(given("DB_HOST", "10.0.0.8"))));

    assertEquals(last.toString(), result.get("configFile"));
    assertEquals("10.0.0.8", McpTestHopServices.read(last).get(0).getValue());
    assertEquals("10.0.0.1", McpTestHopServices.read(first).get(0).getValue());
  }

  @Test
  void theFileOfAnEnvironmentIsThatOfItsOwnProject() throws Exception {
    // As when hop mcp serve serves alpha
    variables.setVariable("PROJECT_HOME", hop.project("alpha").toString());
    Path beta = hop.project("beta");
    for (String project : List.of("alpha", "beta")) {
      hop.environment(project + "-dev", project);
      hop.environmentFiles.put(project + "-dev", List.of("${PROJECT_HOME}/env.json"));
    }
    McpTestHopServices.write(folder.resolve("alpha/env.json"), variable("DB_HOST", "a", ""));
    McpTestHopServices.write(beta.resolve("env.json"), variable("DB_HOST", "b", ""));

    Map<String, Object> result =
        tools.setVariables(
            Map.of("environment", "beta-dev", "variables", List.of(given("DB_HOST", "new"))));

    assertEquals(beta.resolve("env.json").toString(), result.get("configFile"));
    assertEquals("new", McpTestHopServices.read(beta.resolve("env.json")).get(0).getValue());
    assertEquals("a", McpTestHopServices.read(folder.resolve("alpha/env.json")).get(0).getValue());
  }

  @Test
  void aVariableThatTheProjectHasTooHasNoEffect() throws Exception {
    hop.project("sales", variable("DB_HOST", "localhost", ""));
    Map<String, Object> result =
        tools.createEnvironment(
            Map.of(
                "project",
                "sales",
                "name",
                "dev",
                "variables",
                List.of(given("DB_HOST", "10.0.0.7"), given("DB_PORT", "5432"))));
    assertEquals(List.of("DB_HOST"), result.get("hiddenByProject"));

    result =
        tools.setVariables(
            Map.of("environment", "dev", "variables", List.of(given("DB_HOST", "10.0.0.8"))));
    assertEquals(List.of("DB_HOST"), result.get("hiddenByProject"));
    result =
        tools.setVariables(
            Map.of("environment", "dev", "variables", List.of(given("DB_PORT", "5433"))));
    assertFalse(result.containsKey("hiddenByProject"), result::toString);
  }

  @Test
  void aValueSomewhereElseIsNotHiddenByAnEmptyOne() throws Exception {
    hop.project("default", variable("DB_PASSWORD", "s3cr3t", ""));
    hop.project("sales", variable("REGION", "EMEA", ""));
    hop.parents.put("sales", "default");
    Path last = hop.environment("sales-dev", "sales", variable("DB_HOST", "10.0.0.7", ""));
    Path shared = folder.resolve("shared.json");
    McpTestHopServices.write(shared, variable("DB_PASSWORD", "s3cr3t", ""));
    hop.environmentFiles.put("sales-dev", List.of(shared.toString(), last.toString()));
    Path only = hop.environment("sales-test", "sales");
    List<?> described = List.of(Map.of("name", "DB_PASSWORD", "description", "Of the user etl"));

    Map<Map<String, Object>, String> places =
        Map.of(
            Map.of("project", "sales", "variables", described),
            "project 'default'",
            Map.of("environment", "sales-dev", "variables", described),
            shared.toString(),
            Map.of("environment", "sales-test", "variables", described),
            "project 'default'");
    places.forEach(
        (arguments, where) -> {
          String message =
              message(IllegalArgumentException.class, a -> tools.setVariables(arguments));
          assertTrue(message.contains("'DB_PASSWORD' has its value in " + where), message);
          assertFalse(message.contains("s3cr3t"), message);
        });
    // Nor is one removed from a file that other environments can have too
    String refused =
        message(
            IllegalArgumentException.class,
            a ->
                tools.setVariables(
                    Map.of("environment", "sales-dev", "remove", List.of("DB_PASSWORD"))));
    assertTrue(refused.contains("'DB_PASSWORD' is in " + shared), refused);
    assertEquals(List.of(variable("REGION", "EMEA", "")), hop.getProjectVariables("sales", null));
    assertEquals(List.of(variable("DB_HOST", "10.0.0.7", "")), McpTestHopServices.read(last));
    assertEquals(List.of(), McpTestHopServices.read(only));

    // One that is new is for a person to fill in
    Map<String, Object> result =
        tools.setVariables(
            Map.of(
                "environment",
                "sales-dev",
                "variables",
                List.of(
                    Map.of("name", "API_TOKEN", "description", "Of the shop"),
                    given("AÑO", "2026"))));
    assertEquals(List.of("API_TOKEN"), result.get("toFillIn"));
    assertEquals(List.of("API_TOKEN", "AÑO"), result.get("variables"));
  }

  @Test
  void aProjectWhoseParentIsGoneCanBeDescribed() throws Exception {
    hop.project("sales");
    hop.parents.put("sales", "gone");
    tools.setVariables(
        Map.of(
            "project", "sales", "variables", List.of(Map.of("name", "A", "description", "First"))));
    assertEquals(List.of(variable("A", "", "First")), hop.getProjectVariables("sales", null));
  }

  @Test
  void aReadOnlyProjectIsLeftAlone() throws Exception {
    hop.project("sales", variable("REGION", "EMEA", ""));
    hop.readOnly.add("sales");
    String message =
        message(
            IllegalArgumentException.class,
            a ->
                tools.setVariables(
                    Map.of("project", "sales", "variables", List.of(given("REGION", "LATAM")))));
    assertTrue(message.contains("'sales' is read-only"), message);
    assertEquals(List.of(variable("REGION", "EMEA", "")), hop.getProjectVariables("sales", null));
  }

  @Test
  void aCallThatIsntClearChangesNothing() throws Exception {
    hop.project("sales", variable("REGION", "EMEA", ""));
    hop.environment("sales-dev", "sales");
    List<Map<String, Object>> region = List.of(given("REGION", "LATAM"));
    for (Map<String, Object> arguments :
        List.<Map<String, Object>>of(
            Map.of("variables", region),
            Map.of("variables", region, "project", "sales", "environment", "sales-dev"),
            Map.of("project", "sales"),
            Map.of("project", "Sales", "variables", region),
            Map.of("environment", "nope", "variables", region),
            Map.of("project", "sales", "variables", region, "remove", List.of("NOPE")),
            Map.of("project", "sales", "variables", "REGION=LATAM"),
            Map.of("project", "sales", "variables", List.of("REGION")),
            Map.of("project", "sales", "variables", List.of(region.get(0), region.get(0))),
            Map.of("project", "sales", "variables", List.of(given("A B", "1"))),
            Map.of("project", "sales", "variables", List.of(given("${X}", "1"))))) {
      assertThrows(
          IllegalArgumentException.class, () -> tools.setVariables(arguments), arguments::toString);
    }
    assertEquals(List.of(variable("REGION", "EMEA", "")), hop.getProjectVariables("sales", null));
  }

  // Plugins

  @Test
  void onlyAPluginOfTheMarketplaceIsInstalled() throws Exception {
    hop.offered.add(McpTestHopServices.plugin("org.apache.hop", "hop-tech-parquet", false));
    hop.offered.add(McpTestHopServices.plugin("org.apache.hop", "hop-tech-avro", true));

    Map<String, Object> result = tools.installPlugin(Map.of("plugin", "hop-tech-parquet"));
    assertEquals(List.of("org.apache.hop:hop-tech-parquet:2.21.0"), hop.installed);
    assertEquals(true, result.get("installed"));
    assertEquals(McpManageTools.RESTART_HOP, result.get("note"));

    result = tools.installPlugin(Map.of("plugin", "hop-tech-avro"));
    assertTrue(result.get("note").toString().contains("nothing was changed"), result::toString);

    for (String id :
        List.of(
            "evil",
            "com.evil:hop-tech-parquet",
            "org.apache.hop:hop-tech-parquet:9.9.9",
            "https://evil.example.com/hop-tech-parquet.zip")) {
      String message =
          message(IllegalArgumentException.class, a -> tools.installPlugin(Map.of("plugin", id)));
      assertTrue(message.contains(McpManageTools.LIST_PLUGINS), message);
    }
    assertEquals(1, hop.installed.size());
  }

  @Test
  void aPluginOfTwoSourcesHasToBeChosen() throws Exception {
    hop.offered.add(McpTestHopServices.plugin("org.apache.hop", "hop-tech-parquet", false));
    hop.offered.add(McpTestHopServices.plugin("com.example", "hop-tech-parquet", false));

    String message =
        message(
            IllegalArgumentException.class,
            a -> tools.installPlugin(Map.of("plugin", "hop-tech-parquet")));
    assertTrue(message.contains("com.example:hop-tech-parquet"), message);
    assertEquals(List.of(), hop.installed);

    tools.installPlugin(Map.of("plugin", "com.example:hop-tech-parquet"));
    assertEquals(List.of("com.example:hop-tech-parquet:2.21.0"), hop.installed);
  }

  @Test
  void aPluginThatAMirrorHasTooIsOffered() throws Exception {
    AvailablePlugin parquet =
        McpTestHopServices.plugin("org.apache.hop", "hop-tech-parquet", false);
    hop.offered.add(parquet);
    hop.offered.add(
        new AvailablePlugin(
            parquet.groupId(), parquet.artifactId(), "2.20.0", "", "", "", "mirror", false));

    List<?> listed = (List<?>) tools.listPlugins(Map.of()).get("plugins");
    assertEquals(1, listed.size());
    assertEquals("apache", ((Map<?, ?>) listed.get(0)).get("source"));

    tools.installPlugin(Map.of("plugin", "hop-tech-parquet"));
    assertEquals(List.of("org.apache.hop:hop-tech-parquet:2.21.0"), hop.installed);
  }

  @Test
  void pluginsAreListedWithWhetherTheyAreInstalled() throws Exception {
    hop.offered.add(McpTestHopServices.plugin("org.apache.hop", "hop-tech-parquet", false));
    hop.offered.add(McpTestHopServices.plugin("org.apache.hop", "hop-tech-avro", true));

    assertEquals(
        Map.of(
            "plugins",
            List.of(
                Map.of(
                    "plugin",
                    "hop-tech-avro",
                    "name",
                    "The plugin",
                    "category",
                    "Input",
                    "version",
                    "2.21.0",
                    "groupId",
                    "org.apache.hop",
                    "source",
                    "apache",
                    "installed",
                    true))),
        tools.listPlugins(Map.of("search", "avro")));
    assertEquals(2, ((List<?>) tools.listPlugins(Map.of()).get("plugins")).size());
  }

  @Test
  void aPluginOfHopThatIsMissingIsToldByName() {
    McpManageTools without =
        new McpManageTools(
            new McpManageTools.Services() {
              @Override
              public IProjectsService projects() {
                return null;
              }

              @Override
              public IPluginInstallService plugins() {
                return null;
              }
            },
            new Variables(),
            new MemoryMetadataProvider(),
            null,
            new McpRedactor(""),
            LogChannel.GENERAL);
    assertTrue(
        message(HopException.class, a -> without.listProjects()).contains("The Projects plugin"));
    assertTrue(
        message(HopException.class, without::listPlugins).contains("The Marketplace plugin"));
  }
}
