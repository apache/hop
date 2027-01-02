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

package org.apache.hop.projects.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.projects.config.ProjectsConfig;
import org.apache.hop.projects.config.ProjectsConfigSingleton;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ProjectsServiceTest {

  private static final String PROJECT = "projects-service-test";
  private static final String PARENT = "projects-service-test-parent";
  private static final String ENVIRONMENT = "projects-service-test-dev";

  private final ProjectsService service = new ProjectsService();
  private final IVariables variables = Variables.getADefaultVariableSpace();
  private Path tempRoot;
  private String previousDefaultProjectConfigFile;

  @BeforeAll
  static void beforeAll() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    tempRoot = Files.createTempDirectory("hop-projects-service");
    HopConfig.setInMemoryMode(true);
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    previousDefaultProjectConfigFile = config.getDefaultProjectConfigFile();
    config.setDefaultProjectConfigFile(ProjectsConfig.DEFAULT_PROJECT_CONFIG_FILENAME);
  }

  @AfterEach
  void tearDown() throws Exception {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    config.removeEnvironment(ENVIRONMENT);
    config.removeProjectConfig(PROJECT);
    config.setDefaultProjectConfigFile(previousDefaultProjectConfigFile);
    HopConfig.setInMemoryMode(false);
    try (Stream<Path> walk = Files.walk(tempRoot)) {
      walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
    }
  }

  @Test
  void addProjectCreatesTheConfigurationFile() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));

    String created = service.addProject(PROJECT, home.toString(), variables);

    assertTrue(service.listProjectNames().contains(PROJECT));
    Path configFile = home.resolve(ProjectsConfig.DEFAULT_PROJECT_CONFIG_FILENAME);
    assertTrue(Files.exists(configFile));
    assertEquals(configFile.toUri(), URI.create(created));
    assertEquals(home.toString(), service.getProjectHome(PROJECT, variables));
  }

  @Test
  void addProjectKeepsAnExistingConfigurationFile() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    Path configFile = home.resolve(ProjectsConfig.DEFAULT_PROJECT_CONFIG_FILENAME);
    String existing =
        "{\"description\":\"from the template\",\"config\":{\"variables\":"
            + "[{\"name\":\"COUNTRY_CODE\",\"value\":\"BE\",\"description\":\"\"}]}}";
    Files.writeString(configFile, existing, StandardCharsets.UTF_8);

    assertNull(service.addProject(PROJECT, home.toString(), variables));

    assertEquals(existing, Files.readString(configFile, StandardCharsets.UTF_8));
    List<DescribedVariable> projectVariables = service.getProjectVariables(PROJECT, variables);
    assertEquals(1, projectVariables.size());
    assertEquals("BE", projectVariables.get(0).getValue());
  }

  @Test
  void addProjectRefusesAnExistingName() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);

    assertThrows(HopException.class, () -> service.addProject(PROJECT, home.toString(), variables));
  }

  @Test
  void setProjectVariablesKeepsTheOtherVariables() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);
    service.setProjectVariables(
        PROJECT, List.of(new DescribedVariable("A", "1", "first")), variables);

    service.setProjectVariables(
        PROJECT,
        List.of(new DescribedVariable("B", "2", ""), new DescribedVariable("A", "3", "")),
        variables);

    List<DescribedVariable> projectVariables = service.getProjectVariables(PROJECT, variables);
    assertEquals(2, projectVariables.size());
    assertEquals("3", find(projectVariables, "A").getValue());
    assertEquals("2", find(projectVariables, "B").getValue());
  }

  @Test
  void aProjectSaysWhetherItIsReadOnly() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);

    assertFalse(service.isReadOnly(PROJECT));
    ProjectsConfigSingleton.getConfig().findProjectConfig(PROJECT).setReadOnly(true);
    assertTrue(service.isReadOnly(PROJECT));
    assertFalse(service.isReadOnly("not-registered"));
  }

  @Test
  void theFilesOfAnEnvironmentAreFoundWithTheVariablesOfItsProject() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);
    service.setProjectVariables(
        PROJECT, List.of(new DescribedVariable("CONF", "${PROJECT_HOME}/conf", "")), variables);
    DescribedVariablesConfigFile shared =
        new DescribedVariablesConfigFile(home.resolve("shared.json").toString());
    shared.setDescribedVariables(List.of(new DescribedVariable("STAGE", "dev", "")));
    shared.saveToFile();
    service.addEnvironment(
        ENVIRONMENT,
        PROJECT,
        "",
        List.of(
            "${PROJECT_HOME}/shared.json",
            "${CONF}/${STAGE}-${HOP_ENVIRONMENT_NAME}.json",
            "${OTHER}/more.json"));

    assertEquals(
        List.of(
            home + "/shared.json",
            home + "/conf/dev-" + ENVIRONMENT + ".json",
            "${OTHER}/more.json"),
        service.resolveEnvironmentConfigFiles(ENVIRONMENT));
    assertEquals(List.of(), service.resolveEnvironmentConfigFiles("not-registered"));
  }

  @Test
  void aNewProjectInheritsFromTheStandardParentProject() throws Exception {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    String previous = config.getStandardParentProject();
    config.setStandardParentProject(null);
    try {
      Path parent = Files.createDirectories(tempRoot.resolve("parent"));
      service.addProject(PARENT, parent.toString(), variables);
      assertNull(service.getParentProject(PARENT, variables));

      config.setStandardParentProject(PARENT);
      Path home = Files.createDirectories(tempRoot.resolve("project"));
      service.addProject(PROJECT, home.toString(), variables);
      assertEquals(PARENT, service.getParentProject(PROJECT, variables));
    } finally {
      config.setStandardParentProject(previous);
      config.removeProjectConfig(PARENT);
    }
  }

  @Test
  void reloadReadsWhatAnotherProcessSaved() throws Exception {
    HopConfig hopConfig = HopConfig.getInstance();
    String previous = hopConfig.getConfigFilename();
    Path file = tempRoot.resolve("hop-config.json");
    Files.writeString(file, projectsConfig(PROJECT), StandardCharsets.UTF_8);
    try {
      hopConfig.setConfigFilename(file.toString());
      HopConfig.setInMemoryMode(false);
      service.reload();
      assertEquals(List.of(PROJECT), service.listProjectNames());

      Files.writeString(file, projectsConfig(PARENT), StandardCharsets.UTF_8);
      assertEquals(List.of(PROJECT), service.listProjectNames());
      service.reload();
      assertEquals(List.of(PARENT), service.listProjectNames());

      // A change after that keeps what the other process saved
      Path home = Files.createDirectories(tempRoot.resolve("project"));
      service.addProject(PROJECT, home.toString(), variables);
      service.reload();
      assertEquals(Set.of(PARENT, PROJECT), Set.copyOf(service.listProjectNames()));
    } finally {
      hopConfig.setConfigFilename(previous);
      service.reload();
      HopConfig.setInMemoryMode(true);
    }
  }

  @Test
  void reloadKeepsWhatIsOnlyInMemory() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);
    service.reload();
    assertTrue(service.listProjectNames().contains(PROJECT));
  }

  private static String projectsConfig(String projectName) {
    return "{\"projectsConfig\":{\"enabled\":true,\"projectConfigurations\":[{\"projectName\":\""
        + projectName
        + "\",\"projectHome\":\"/none\",\"configFilename\":\"project-config.json\"}],"
        + "\"lifecycleEnvironments\":[],\"projectLifecycles\":[]}}";
  }

  @Test
  void removeProjectVariablesRemovesOnlyThoseNamed() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);
    service.setProjectVariables(
        PROJECT,
        List.of(new DescribedVariable("A", "1", ""), new DescribedVariable("B", "2", "")),
        variables);

    service.removeProjectVariables(PROJECT, List.of("A", "UNKNOWN"), variables);

    List<DescribedVariable> projectVariables = service.getProjectVariables(PROJECT, variables);
    assertEquals(1, projectVariables.size());
    assertEquals("2", find(projectVariables, "B").getValue());
  }

  @Test
  void theMetadataFolderIsInTheProject() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);

    String folder = service.getMetadataFolder(PROJECT, variables);

    assertEquals(home.resolve("metadata").toString(), folder);
  }

  @Test
  void environmentsAreAddedAndRemoved() throws Exception {
    Path home = Files.createDirectories(tempRoot.resolve("project"));
    service.addProject(PROJECT, home.toString(), variables);
    String configFile = service.suggestEnvironmentConfigFile(PROJECT, ENVIRONMENT, variables);

    service.addEnvironment(ENVIRONMENT, PROJECT, "Development", List.of(configFile));

    assertEquals(List.of(ENVIRONMENT), service.listEnvironments(PROJECT));
    assertEquals(List.of(configFile), service.getEnvironmentConfigFiles(ENVIRONMENT));
    assertTrue(configFile.endsWith("/" + ENVIRONMENT + "-config.json"));
    assertFalse(configFile.contains("/project/"));
    assertThrows(
        HopException.class, () -> service.addEnvironment(ENVIRONMENT, PROJECT, "", List.of()));

    service.removeEnvironment(ENVIRONMENT);
    service.removeProject(PROJECT);

    assertTrue(service.listEnvironments(PROJECT).isEmpty());
    assertNull(service.getProjectHome(PROJECT, variables));
  }

  @Test
  void suggestsAHomeInTheStandardProjectsFolder() {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    String previous = config.getStandardProjectsFolder();
    try {
      IVariables withFolder = new Variables();
      withFolder.setVariable("PROJECTS_ROOT", tempRoot.toString());
      config.setStandardProjectsFolder("${PROJECTS_ROOT}/");
      assertEquals(tempRoot + "/sales", service.suggestProjectHome("sales", withFolder));
      assertNull(service.suggestProjectHome(" ", withFolder));

      config.setStandardProjectsFolder(null);
      assertNull(service.suggestProjectHome("sales", withFolder));
    } finally {
      config.setStandardProjectsFolder(previous);
    }
  }

  private static DescribedVariable find(List<DescribedVariable> list, String name) {
    return list.stream().filter(v -> name.equals(v.getName())).findFirst().orElseThrow();
  }
}
