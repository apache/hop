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

package org.apache.hop.templates.gui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.catalog.AvailableTemplate;
import org.apache.hop.templates.engine.FileAction;
import org.apache.hop.templates.engine.PlannedFile;
import org.apache.hop.templates.engine.TemplatePlan;
import org.apache.hop.templates.gui.TemplateGuiSupport.Purpose;
import org.apache.hop.templates.model.CatalogEntry;
import org.apache.hop.templates.model.TemplateType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TemplateGuiSupportTest {

  @TempDir Path temp;

  private static AvailableTemplate template(String id, TemplateType type) {
    CatalogEntry entry = new CatalogEntry();
    entry.setId(id);
    entry.setType(type);
    entry.setTitle("Load " + id);
    entry.setDescription("Reads CSV files into a warehouse");
    entry.setTags(List.of("csv", "warehouse"));
    return new AvailableTemplate(null, entry);
  }

  private static TemplatePlan plan(PlannedFile... files) {
    TemplatePlan plan = new TemplatePlan();
    plan.getFiles().addAll(List.of(files));
    return plan;
  }

  private static PlannedFile file(String source, String target, FileAction action) {
    return new PlannedFile(source, target, action, source.startsWith("metadata/"), "00");
  }

  @Test
  void offersTheTypesThePurposeTakes() {
    AvailableTemplate project = template("starter", TemplateType.PROJECT);
    AvailableTemplate items = template("load-files", TemplateType.ITEMS);

    assertTrue(TemplateGuiSupport.isShown(project, Purpose.BROWSE, ""));
    assertTrue(TemplateGuiSupport.isShown(items, Purpose.BROWSE, null));
    assertTrue(TemplateGuiSupport.isShown(project, Purpose.NEW_PROJECT, ""));
    assertFalse(TemplateGuiSupport.isShown(items, Purpose.NEW_PROJECT, ""));
    assertTrue(TemplateGuiSupport.isShown(items, Purpose.ITEMS_IN_FOLDER, ""));
    assertFalse(TemplateGuiSupport.isShown(project, Purpose.ITEMS_IN_FOLDER, ""));
  }

  @Test
  void filtersOnTitleIdDescriptionAndTagsIgnoringCase() {
    AvailableTemplate items = template("load-files", TemplateType.ITEMS);

    assertTrue(TemplateGuiSupport.isShown(items, Purpose.BROWSE, "LOAD"));
    assertTrue(TemplateGuiSupport.isShown(items, Purpose.BROWSE, "-files"));
    assertTrue(TemplateGuiSupport.isShown(items, Purpose.BROWSE, " csv files "));
    assertTrue(TemplateGuiSupport.isShown(items, Purpose.BROWSE, "Warehouse"));
    assertFalse(TemplateGuiSupport.isShown(items, Purpose.BROWSE, "kafka"));
    // the type filter wins over a matching text
    assertFalse(TemplateGuiSupport.isShown(items, Purpose.NEW_PROJECT, "load"));
  }

  @Test
  void asksForThePermissionsOfWhatIsWritten() {
    assertEquals(
        Set.of(),
        TemplateGuiSupport.neededPermissions(
            plan(
                file("a.hpl", "x/a.hpl", FileAction.SKIP_IDENTICAL),
                file("metadata/rdbms/db.json", "metadata/rdbms/db.json", FileAction.SKIP_CONFLICT)),
            false));
    assertEquals(
        Set.of(Permission.FILE_CREATE),
        TemplateGuiSupport.neededPermissions(
            plan(
                file("a.hpl", "a.hpl", FileAction.ADD),
                file("b.hpl", "b-1.hpl", FileAction.RENAME)),
            false));
    assertEquals(
        Set.of(Permission.FILE_CREATE, Permission.EXPLORER_WRITE),
        TemplateGuiSupport.neededPermissions(
            plan(file("a.hpl", "x/a.hpl", FileAction.ADD)), false));
    assertEquals(
        Set.of(
            Permission.FILE_CREATE,
            Permission.EXPLORER_WRITE,
            Permission.FILE_EDIT,
            Permission.METADATA_WRITE),
        TemplateGuiSupport.neededPermissions(
            plan(
                file("a.hpl", "x/a.hpl", FileAction.OVERWRITE),
                file("metadata/rdbms/db.json", "metadata/rdbms/db.json", FileAction.ADD)),
            false));
  }

  @Test
  void aNewProjectTakesNoFilePermissions() {
    assertEquals(
        Set.of(),
        TemplateGuiSupport.neededPermissions(
            plan(file("metadata/rdbms/db.json", "metadata/rdbms/db.json", FileAction.ADD)), true));
  }

  @Test
  void opensOnlyRequestedFilesThatWereWritten() throws Exception {
    Path home = Files.createDirectories(temp.resolve("project"));
    TemplatePlan plan =
        plan(
            file("load.hpl", "load-files/load.hpl", FileAction.ADD),
            file("main.hwf", "load-files/main.hwf", FileAction.SKIP_CONFLICT),
            file("other.hpl", "load-files/other.hpl", FileAction.ADD),
            file("renamed.hpl", "load-files/renamed-1.hpl", FileAction.RENAME));

    List<String> open =
        TemplateGuiSupport.filesToOpen(
            plan, home.toString(), List.of("load.hpl", "main.hwf", "renamed.hpl", "missing.hpl"));

    assertEquals(
        List.of(
            HopVfs.getFileObject(home.resolve("load-files/load.hpl").toString()).getName().getURI(),
            HopVfs.getFileObject(home.resolve("load-files/renamed-1.hpl").toString())
                .getName()
                .getURI()),
        open);
    assertEquals(List.of(), TemplateGuiSupport.filesToOpen(plan, home.toString(), null));
  }

  @Test
  void givesFoldersRelativeToTheProjectHome() throws Exception {
    Path home = Files.createDirectories(temp.resolve("project"));
    Path sub = Files.createDirectories(home.resolve("pipelines/staging"));

    assertEquals("", TemplateGuiSupport.relativeFolder(home.toString(), home.toString()));
    assertEquals(
        "pipelines/staging", TemplateGuiSupport.relativeFolder(home.toString(), sub.toString()));
    Path outside = Files.createDirectories(temp.resolve("elsewhere"));
    assertThrows(
        HopException.class,
        () -> TemplateGuiSupport.relativeFolder(home.toString(), outside.toString()));
    // a sibling with the home as a name prefix is outside too
    Path sibling = Files.createDirectories(temp.resolve("project-old"));
    assertThrows(
        HopException.class,
        () -> TemplateGuiSupport.relativeFolder(home.toString(), sibling.toString()));
  }
}
