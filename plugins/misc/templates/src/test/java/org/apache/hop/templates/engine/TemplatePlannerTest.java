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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.TemplateFixtures;
import org.apache.hop.templates.metadata.AppliedTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TemplatePlannerTest {

  @TempDir Path temp;
  private Path templateFolder;
  private Path project;
  private ScratchFolderTarget target;
  private final TemplatePlanner planner = new TemplatePlanner("2.21.0", null);

  @BeforeEach
  void setUp() throws Exception {
    templateFolder =
        TemplateFixtures.writeItemsTemplate(temp.resolve("template"), "load-files", "1.0.0");
    project = Files.createDirectories(temp.resolve("project"));
    target = scratch("test");
  }

  private ScratchFolderTarget scratch(String... environments) throws Exception {
    return new ScratchFolderTarget(HopVfs.getFileObject(project.toString()), List.of(environments));
  }

  private TemplatePlan plan(TemplateApplyOptions options) throws HopException {
    return planner.plan(TemplateFixtures.read(templateFolder), target, options);
  }

  private static PlannedFile file(TemplatePlan plan, String source) {
    return plan.getFiles().stream()
        .filter(f -> f.getSource().equals(source))
        .findFirst()
        .orElseThrow();
  }

  private static PlannedVariable variable(TemplatePlan plan, String name) {
    return plan.getVariables().stream()
        .filter(v -> v.getName().equals(name))
        .findFirst()
        .orElseThrow();
  }

  @Test
  void addsItemsInAFolderAndMetadataInTheMetadataFolder() throws Exception {
    TemplatePlan plan = plan(new TemplateApplyOptions());
    assertTrue(plan.isApplicable(), plan.getErrors().toString());
    assertEquals("load-files", plan.getFolder());
    assertEquals("load-files/load.hpl", file(plan, "load.hpl").getTarget());
    assertEquals(
        "metadata/rdbms/warehouse.json", file(plan, "metadata/rdbms/warehouse.json").getTarget());
    assertEquals(FileAction.ADD, file(plan, "load.hpl").getAction());
    assertEquals(1, plan.getReview().size());

    assertEquals(PlannedVariable.Action.SET, variable(plan, "SOURCE_FOLDER").getAction());
    assertEquals("/data/in", variable(plan, "SOURCE_FOLDER").getValue());
    assertEquals("test", plan.getEnvironment());
    assertTrue(variable(plan, "DB_PASSWORD").isSecret());

    AppliedTemplate record = new TemplateApplier().apply(plan, target);
    assertTrue(target.isCommitted());
    assertTrue(Files.exists(project.resolve("load-files/load.hpl")));
    assertTrue(Files.exists(project.resolve("metadata/applied-template/load-files.json")));
    assertEquals(2, record.getFiles().size());
    assertEquals(
        List.of("SOURCE_FOLDER project", "DB_PASSWORD environment"),
        record.getVariables().stream().map(v -> v.getName() + " " + v.getScope()).toList());
    assertEquals("/data/in", target.getProjectVariables().get(0).getValue());
    assertEquals("DB_PASSWORD", target.getEnvironmentVariables("test").get(0).getName());
  }

  @Test
  void theRecordReadsBackAndTracksChanges() throws Exception {
    TemplateApplyOptions options = new TemplateApplyOptions();
    options.setCatalogId("samples");
    new TemplateApplier().apply(plan(options), target);

    List<TemplateStatus> statuses = TemplateStatus.of(target);
    assertEquals(1, statuses.size());
    TemplateStatus status = statuses.get(0);
    assertEquals("load-files", status.getId());
    assertEquals("1.0.0", status.getVersion());
    assertEquals("samples", status.getCatalogId());
    assertNotNull(status.getAppliedOn());
    assertTrue(status.getChangedFiles().isEmpty());

    Files.writeString(project.resolve("load-files/load.hpl"), "<pipeline>changed</pipeline>");
    Files.delete(project.resolve("metadata/rdbms/warehouse.json"));
    status = TemplateStatus.of(target).get(0);
    assertEquals(List.of("load-files/load.hpl"), status.getChangedFiles());
    assertEquals(List.of("metadata/rdbms/warehouse.json"), status.getMissingFiles());
  }

  @Test
  void aTemplateIsAddedOnce() throws Exception {
    new TemplateApplier().apply(plan(new TemplateApplyOptions()), target);
    TemplatePlan again = plan(new TemplateApplyOptions());
    assertFalse(again.isApplicable());
    assertTrue(again.getErrors().get(0).contains("already"), again.getErrors().toString());
    assertThrows(HopException.class, () -> new TemplateApplier().apply(again, target));
  }

  @Test
  void handlesFilesThatExist() throws Exception {
    Files.createDirectories(project.resolve("load-files"));
    Files.writeString(project.resolve("load-files/load.hpl"), "<pipeline>mine</pipeline>");
    Files.createDirectories(project.resolve("metadata/rdbms"));
    Files.copy(
        templateFolder.resolve("metadata/rdbms/warehouse.json"),
        project.resolve("metadata/rdbms/warehouse.json"));

    TemplatePlan skip = plan(new TemplateApplyOptions());
    assertEquals(FileAction.SKIP_CONFLICT, file(skip, "load.hpl").getAction());
    assertEquals(
        FileAction.SKIP_IDENTICAL, file(skip, "metadata/rdbms/warehouse.json").getAction());

    TemplateApplyOptions rename = new TemplateApplyOptions();
    rename.setConflicts(ConflictPolicy.RENAME);
    PlannedFile renamed = file(plan(rename), "load.hpl");
    assertEquals(FileAction.RENAME, renamed.getAction());
    assertEquals("load-files/load-1.hpl", renamed.getTarget());

    TemplateApplyOptions overwrite = new TemplateApplyOptions();
    overwrite.setConflicts(ConflictPolicy.OVERWRITE);
    TemplatePlan plan = plan(overwrite);
    assertEquals(FileAction.OVERWRITE, file(plan, "load.hpl").getAction());
    new TemplateApplier().apply(plan, target);
    assertTrue(Files.readString(project.resolve("load-files/load.hpl")).contains("ScriptValueMod"));
  }

  @Test
  void metadataIsNotRenamed() throws Exception {
    Files.createDirectories(project.resolve("metadata/rdbms"));
    Files.writeString(project.resolve("metadata/rdbms/warehouse.json"), "{\"name\":\"mine\"}");
    TemplateApplyOptions rename = new TemplateApplyOptions();
    rename.setConflicts(ConflictPolicy.RENAME);
    TemplatePlan plan = plan(rename);
    assertEquals(FileAction.SKIP_CONFLICT, file(plan, "metadata/rdbms/warehouse.json").getAction());
    assertEquals(1, plan.getWarnings().size());
  }

  @Test
  void theFolderStaysInTheProject() {
    TemplateApplyOptions options = new TemplateApplyOptions();
    options.setFolder("../outside");
    assertThrows(HopException.class, () -> plan(options));
  }

  @Test
  void keepsExistingVariablesUnlessAskedToOverwrite() throws Exception {
    target.setProjectVariables(List.of(new DescribedVariable("SOURCE_FOLDER", "/mine", "")));
    TemplateApplyOptions options = new TemplateApplyOptions();
    options.setValues(Map.of("SOURCE_FOLDER", "/theirs"));
    TemplatePlan plan = plan(options);
    assertEquals(PlannedVariable.Action.KEEP, variable(plan, "SOURCE_FOLDER").getAction());
    new TemplateApplier().apply(plan, target);
    assertEquals("/mine", target.getProjectVariables().get(0).getValue());

    project = Files.createDirectories(temp.resolve("project2"));
    target = scratch("test");
    target.setProjectVariables(List.of(new DescribedVariable("SOURCE_FOLDER", "/mine", "")));
    options.setOverwriteVariables(true);
    plan = plan(options);
    assertEquals(PlannedVariable.Action.SET, variable(plan, "SOURCE_FOLDER").getAction());
    new TemplateApplier().apply(plan, target);
    assertEquals("/theirs", target.getProjectVariables().get(0).getValue());
  }

  @Test
  void choosesTheEnvironment() throws Exception {
    target = scratch("dev", "prod");
    TemplatePlan plan = plan(new TemplateApplyOptions());
    assertFalse(plan.isApplicable());

    TemplateApplyOptions options = new TemplateApplyOptions();
    options.setEnvironment("prod");
    assertEquals("prod", plan(options).getEnvironment());

    options.setEnvironment("other");
    assertFalse(plan(options).isApplicable());

    target = scratch();
    plan = plan(new TemplateApplyOptions());
    assertTrue(plan.isApplicable(), plan.getErrors().toString());
    assertEquals(PlannedVariable.Action.NOT_SET, variable(plan, "DB_PASSWORD").getAction());
    assertEquals(1, plan.getWarnings().size());
  }

  @Test
  void needsTheLicenceAgreementAccepted() throws Exception {
    Path descriptor = templateFolder.resolve("template.yaml");
    Files.writeString(
        descriptor,
        Files.readString(descriptor)
            + "eula:\n  url: https://example.org/eula\n  version: \"2\"\n");
    TemplateApplyOptions options = new TemplateApplyOptions();
    assertFalse(plan(options).isApplicable());
    options.setEulaVersion("1");
    assertFalse(plan(options).isApplicable());
    options.setEulaVersion("2");
    TemplatePlan plan = plan(options);
    assertTrue(plan.isApplicable(), plan.getErrors().toString());
    assertEquals("2", new TemplateApplier().apply(plan, target).getEulaVersion());
  }

  @Test
  void checksTheHopVersion() throws Exception {
    Path descriptor = templateFolder.resolve("template.yaml");
    Files.writeString(descriptor, Files.readString(descriptor) + "hop:\n  min: \"2.22.0\"\n");
    TemplatePlan plan = plan(new TemplateApplyOptions());
    assertFalse(plan.isApplicable());
    assertTrue(plan.getErrors().get(0).contains("2.22.0"));
  }

  @Test
  void mergesRequirements() throws Exception {
    Path descriptor = templateFolder.resolve("template.yaml");
    Files.writeString(
        descriptor,
        Files.readString(descriptor)
            + "requires:\n  plugins:\n    - artifactId: hop-tech-mqtt\n      version: \"2.21.0\"\n");
    TemplatePlan plan = plan(new TemplateApplyOptions());
    assertEquals(1, plan.getRequirementChanges().size());
    new TemplateApplier().apply(plan, target);
    assertEquals("hop-tech-mqtt", target.getRequirements().getPlugins().get(0).getArtifactId());
  }

  @Test
  void anItemsTemplateCannotBringProjectFiles() throws Exception {
    TemplateFixtures.write(templateFolder, Map.of("hop-env.yaml", "plugins: []\n"));
    TemplatePlan plan = plan(new TemplateApplyOptions());
    assertFalse(plan.isApplicable());
  }

  @Test
  void writesOnlyInsideTheTarget() {
    assertThrows(
        HopException.class,
        () ->
            target.writeFile(
                "../escape.txt", new ByteArrayInputStream("x".getBytes(StandardCharsets.UTF_8))));
    assertFalse(Files.exists(temp.resolve("escape.txt")));
  }
}
