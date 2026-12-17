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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.templates.FakeProjectsService;
import org.apache.hop.templates.TemplateFixtures;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProjectFolderTargetTest {

  @TempDir Path temp;
  private final FakeProjectsService projects = new FakeProjectsService();
  private final IVariables variables = Variables.getADefaultVariableSpace();
  private ILogChannel log;
  private Path home;
  private Path environmentFile;
  private Path templateFolder;

  @BeforeAll
  static void beforeAll() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    log = new LogChannel("test");
    templateFolder =
        TemplateFixtures.writeItemsTemplate(temp.resolve("template"), "load-files", "1.0.0");
    Files.writeString(
        templateFolder.resolve("template.yaml"),
        Files.readString(templateFolder.resolve("template.yaml"))
            + "requires:\n  plugins:\n    - artifactId: hop-tech-mqtt\n");
    home = Files.createDirectories(temp.resolve("project"));
    projects.addProject("p", home.toString(), variables);
    projects.setProjectVariables(
        "p", List.of(new DescribedVariable("SOURCE_FOLDER", "/mine", "")), variables);
    environmentFile = temp.resolve("p-dev-config.json");
    projects.addEnvironment("p-dev", "p", "Development", List.of(environmentFile.toString()));
  }

  private TemplatePlan plan(ITemplateTarget target, TemplateApplyOptions options)
      throws HopException {
    return new TemplatePlanner("2.21.0", null)
        .plan(TemplateFixtures.read(templateFolder), target, options);
  }

  private static TemplateApplyOptions overwriting() {
    TemplateApplyOptions options = new TemplateApplyOptions();
    options.setOverwriteVariables(true);
    options.setValues(Map.of("SOURCE_FOLDER", "/theirs", "DB_PASSWORD", "pw"));
    return options;
  }

  @Test
  void addsToARegisteredProject() throws Exception {
    ProjectFolderTarget target = ProjectFolderTarget.forProject(log, projects, "p", variables);
    TemplatePlan plan = plan(target, overwriting());
    assertTrue(plan.isApplicable(), plan.getErrors().toString());
    new TemplateApplier().apply(plan, target);

    assertTrue(Files.exists(home.resolve("load-files/load.hpl")));
    assertTrue(Files.exists(home.resolve("metadata/rdbms/warehouse.json")));
    assertTrue(Files.exists(home.resolve("metadata/applied-template/load-files.json")));
    assertEquals("/theirs", projects.projectVariables.get("p").get(0).getValue());
    String environment = Files.readString(environmentFile);
    assertTrue(environment.contains("DB_PASSWORD"), environment);
    assertTrue(Files.readString(home.resolve("hop-env.yaml")).contains("hop-tech-mqtt"));

    List<TemplateStatus> statuses = TemplateStatus.of(target);
    assertEquals(1, statuses.size());
    assertTrue(statuses.get(0).getChangedFiles().isEmpty());
  }

  @Test
  void undoesEverythingWhenAStepFails() throws Exception {
    Files.writeString(
        environmentFile,
        "{\"variables\":[{\"name\":\"OTHER\",\"value\":\"keep\",\"description\":\"\"}]}");
    String environmentBefore = Files.readString(environmentFile);
    ProjectFolderTarget real = ProjectFolderTarget.forProject(log, projects, "p", variables);
    ITemplateTarget failing = new FailingRequirements(real);
    TemplatePlan plan = plan(failing, overwriting());
    assertTrue(plan.isApplicable(), plan.getErrors().toString());

    assertThrows(HopException.class, () -> new TemplateApplier().apply(plan, failing));

    assertFalse(Files.exists(home.resolve("load-files")));
    assertFalse(Files.exists(home.resolve("metadata")));
    assertFalse(Files.exists(home.resolve("hop-env.yaml")));
    assertEquals("/mine", projects.projectVariables.get("p").get(0).getValue());
    assertEquals(1, projects.projectVariables.get("p").size());
    assertEquals(environmentBefore, Files.readString(environmentFile));
  }

  @Test
  void createsANewProject() throws Exception {
    Path newHome = temp.resolve("new/project");
    ProjectFolderTarget target =
        ProjectFolderTarget.forNewProject(
            log, projects, "fresh", newHome.toString(), "fresh-dev", variables);
    TemplatePlan plan = plan(target, overwriting());
    assertTrue(plan.isApplicable(), plan.getErrors().toString());
    assertEquals("fresh-dev", plan.getEnvironment());
    new TemplateApplier().apply(plan, target);

    assertEquals(newHome.toString(), projects.homes.get("fresh"));
    assertEquals("fresh", projects.environmentProject.get("fresh-dev"));
    assertTrue(Files.exists(newHome.resolve("load-files/load.hpl")));
    assertTrue(Files.exists(newHome.resolve("metadata/applied-template/load-files.json")));
    assertTrue(Files.readString(temp.resolve("new/fresh-dev-config.json")).contains("DB_PASSWORD"));
  }

  @Test
  void aNewProjectFailsWithoutLeavingARegistration() throws Exception {
    Path newHome = temp.resolve("new/project");
    ProjectFolderTarget real =
        ProjectFolderTarget.forNewProject(
            log, projects, "fresh", newHome.toString(), "fresh-dev", variables);
    ITemplateTarget failing = new FailingRequirements(real);
    TemplatePlan plan = plan(failing, overwriting());
    assertThrows(HopException.class, () -> new TemplateApplier().apply(plan, failing));
    assertFalse(projects.homes.containsKey("fresh"));
    assertFalse(projects.environmentProject.containsKey("fresh-dev"));
    assertFalse(Files.exists(temp.resolve("new/fresh-dev-config.json")));
    assertFalse(Files.exists(newHome.resolve("load-files")));
    assertFalse(Files.exists(newHome.resolve(FakeProjectsService.CONFIG_FILENAME)));
    assertFalse(Files.exists(newHome));

    // the same command runs again
    ProjectFolderTarget again =
        ProjectFolderTarget.forNewProject(
            log, projects, "fresh", newHome.toString(), "fresh-dev", variables);
    new TemplateApplier().apply(plan(again, overwriting()), again);
    assertEquals(newHome.toString(), projects.homes.get("fresh"));
  }

  @Test
  void aFailedNewProjectKeepsTheFolderItFound() throws Exception {
    Path newHome = Files.createDirectories(temp.resolve("existing-empty"));
    ProjectFolderTarget real =
        ProjectFolderTarget.forNewProject(
            log, projects, "fresh", newHome.toString(), null, variables);
    ITemplateTarget failing = new FailingRequirements(real);
    TemplatePlan plan = plan(failing, overwriting());
    assertThrows(HopException.class, () -> new TemplateApplier().apply(plan, failing));
    assertTrue(Files.isDirectory(newHome));
    try (Stream<Path> children = Files.list(newHome)) {
      assertEquals(0, children.count());
    }
  }

  @Test
  void aNewProjectNeedsAnEmptyFolderAndAFreeName() throws Exception {
    Files.writeString(home.resolve("something.txt"), "x");
    assertThrows(
        HopException.class,
        () ->
            ProjectFolderTarget.forNewProject(
                log, projects, "other", home.toString(), null, variables));
    assertThrows(
        HopException.class,
        () ->
            ProjectFolderTarget.forNewProject(
                log, projects, "p", temp.resolve("empty").toString(), null, variables));
  }

  /** Delegates to a real target and fails at the last step, the requirements. */
  private record FailingRequirements(ITemplateTarget target) implements ITemplateTarget {
    @Override
    public String getDescription() {
      return target.getDescription();
    }

    @Override
    public String getMetadataFolder() throws HopException {
      return target.getMetadataFolder();
    }

    @Override
    public String sha256(String path) throws HopException {
      return target.sha256(path);
    }

    @Override
    public void writeFile(String path, InputStream content) throws HopException {
      target.writeFile(path, content);
    }

    @Override
    public InputStream readFile(String path) throws HopException {
      return target.readFile(path);
    }

    @Override
    public List<String> listFiles(String folder) throws HopException {
      return target.listFiles(folder);
    }

    @Override
    public void filesWritten() throws HopException {
      target.filesWritten();
    }

    @Override
    public List<DescribedVariable> getProjectVariables() throws HopException {
      return target.getProjectVariables();
    }

    @Override
    public void setProjectVariables(List<DescribedVariable> variables) throws HopException {
      target.setProjectVariables(variables);
    }

    @Override
    public List<String> getEnvironments() throws HopException {
      return target.getEnvironments();
    }

    @Override
    public List<DescribedVariable> getEnvironmentVariables(String environment) throws HopException {
      return target.getEnvironmentVariables(environment);
    }

    @Override
    public void setEnvironmentVariables(String environment, List<DescribedVariable> variables)
        throws HopException {
      target.setEnvironmentVariables(environment, variables);
    }

    @Override
    public HopInstallSpec getRequirements() throws HopException {
      return target.getRequirements();
    }

    @Override
    public void setRequirements(HopInstallSpec requirements) throws HopException {
      throw new HopException("disk full");
    }

    @Override
    public void commit() throws HopException {
      target.commit();
    }

    @Override
    public void rollback() {
      target.rollback();
    }
  }
}
