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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.ExtensionPointPluginType;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.projects.ProjectsServiceLocator;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.templates.FakeProjectsService;
import org.apache.hop.templates.TemplateFixtures;
import org.apache.hop.templates.catalog.AvailableTemplate;
import org.apache.hop.templates.catalog.CatalogBuilder;
import org.apache.hop.templates.catalog.CatalogListing;
import org.apache.hop.templates.catalog.TemplateCatalogs;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.config.TemplatesConfig;
import org.apache.hop.templates.gui.TemplateGuiSupport.Purpose;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotShell;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The templates dialogs list a catalog, add items to the active project and create a project. */
@Tag("uitest")
class TemplatesDialogUiTest extends SwtBotTestBase {

  private static final Class<?> PKG = TemplatesGuiPlugin.class;

  /** The projects service the dialogs find, as the projects plugin would provide it. */
  static FakeProjectsService projects;

  /** Provides {@link #projects} through the extension point the projects plugin listens on. */
  @ExtensionPoint(
      id = "TemplatesDialogUiTestProjects",
      extensionPointId = "HopProjectsService",
      description = "The fake projects service of TemplatesDialogUiTest")
  public static class FakeProjectsXp implements IExtensionPoint<ProjectsServiceLocator.Request> {
    @Override
    public void callExtensionPoint(
        ILogChannel log, IVariables variables, ProjectsServiceLocator.Request request) {
      request.setService(projects);
    }
  }

  @TempDir Path temp;
  private Path project;
  Path catalog;
  IVariables variables;
  private Object previousOption;

  @BeforeAll
  static void init() throws Exception {
    HopGuiEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            FakeProjectsXp.class.getName(), ExtensionPointPluginType.class, ExtensionPoint.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    projects = new FakeProjectsService();
    project = Files.createDirectories(temp.resolve("demo"));
    projects.homes.put("demo", project.toString());
    projects.projectVariables.put("demo", new ArrayList<>());

    Path sources = temp.resolve("sources");
    TemplateFixtures.writeItemsTemplate(sources.resolve("load-files"), "load-files", "1.0.0");
    TemplateFixtures.write(
        sources.resolve("starter"),
        Map.of(
            "template.yaml",
            TemplateFixtures.itemsDescriptor("starter", "1.0.0")
                .replace("type: items", "type: project")
                .replace("title: Load files", "title: Starter project"),
            "load.hpl",
            TemplateFixtures.PIPELINE,
            "metadata/rdbms/warehouse.json",
            TemplateFixtures.CONNECTION));
    catalog = temp.resolve("catalog");
    List<String> problems = CatalogBuilder.build(sources, catalog, "UI test catalog");
    assertTrue(problems.isEmpty(), problems.toString());

    variables = new Variables();
    variables.initializeFrom(null);
    variables.setVariable(TemplateApplyDialog.VARIABLE_PROJECT_NAME, "demo");
    // an empty samples folder: only the test catalog has templates
    variables.setVariable(
        TemplateCatalogs.VARIABLE_SAMPLES_FOLDER,
        Files.createDirectories(temp.resolve("samples")).toString());

    HopConfig.setInMemoryMode(true);
    previousOption = HopConfig.readOption(TemplatesConfig.CONFIG_KEY);
  }

  @AfterEach
  void tearDown() {
    HopConfig.getInstance().saveOption(TemplatesConfig.CONFIG_KEY, previousOption);
    HopConfig.setInMemoryMode(false);
  }

  AvailableTemplate template(String id) throws Exception {
    CatalogListing listing =
        new TemplateCatalogs(new LogChannel("test"), variables)
            .load(new TemplateCatalogSource("local", catalog.toString()));
    return TemplateCatalogs.find(List.of(listing), id, null, null, null);
  }

  @Test
  void addsItemsToTheActiveProject() throws Exception {
    AvailableTemplate template = template("load-files");
    AtomicBoolean added = new AtomicBoolean();
    AtomicReference<List<String>> preview = new AtomicReference<>();

    withDialog(
        parent ->
            added.set(
                new TemplateApplyDialog(
                        parent, variables, new LogChannel("test"), template, Purpose.BROWSE, null)
                    .open()),
        bot -> {
          SWTBotShell dialog =
              bot.shell(BaseMessages.getString(PKG, "TemplateApplyDialog.Shell.Add", "Load files"));
          setField(dialog, "SOURCE_FOLDER", "/data/landing");
          setField(dialog, "DB_PASSWORD", "secret");
          setField(dialog, label("TemplateApplyDialog.Folder.Label"), "ingest");
          dialog.bot().button(label("TemplateApplyDialog.Button.Preview")).click();
          preview.set(rows(dialog.bot().table()));
          dialog.bot().button(label("TemplateApplyDialog.Button.Add")).click();
          bot.shell(label("TemplateApplyDialog.Added.Title"))
              .bot()
              .button(buttonLabel("System.Button.OK"))
              .click();
        });

    assertTrue(added.get());
    assertTrue(preview.get().contains("File | ingest/load.hpl | added"), preview.get().toString());
    assertTrue(
        preview.get().contains("Metadata | metadata/rdbms/warehouse.json | added"),
        preview.get().toString());
    assertTrue(Files.exists(project.resolve("ingest/load.hpl")));
    assertTrue(Files.exists(project.resolve("metadata/rdbms/warehouse.json")));
    assertEquals("/data/landing", value(projects.projectVariables.get("demo"), "SOURCE_FOLDER"));
  }

  @Test
  void createsAProjectWithAnEnvironment() throws Exception {
    AvailableTemplate template = template("starter");
    Path home = temp.resolve("new-project");
    AtomicBoolean added = new AtomicBoolean();
    AtomicReference<String> environment = new AtomicReference<>();

    withDialog(
        parent ->
            added.set(
                new TemplateApplyDialog(
                        parent,
                        variables,
                        new LogChannel("test"),
                        template,
                        Purpose.NEW_PROJECT,
                        null)
                    .open()),
        bot -> {
          SWTBotShell dialog =
              bot.shell(
                  BaseMessages.getString(
                      PKG, "TemplateApplyDialog.Shell.NewProject", "Starter project"));
          setField(dialog, label("TemplateApplyDialog.ProjectName.Label"), "sales");
          environment.set(field(dialog, label("TemplateApplyDialog.EnvironmentName.Label")));
          setField(dialog, label("TemplateApplyDialog.Home.Label"), home.toString());
          setField(dialog, "SOURCE_FOLDER", "/data/sales");
          dialog.bot().button(label("TemplateApplyDialog.Button.CreateProject")).click();
          bot.shell(label("TemplateApplyDialog.Added.Title"))
              .bot()
              .button(buttonLabel("System.Button.OK"))
              .click();
        });

    assertTrue(added.get());
    assertEquals("sales-dev", environment.get());
    assertEquals(home.toString(), projects.homes.get("sales"));
    assertEquals(List.of("sales-dev"), projects.listEnvironments("sales"));
    assertTrue(Files.exists(home.resolve("load.hpl")));
  }

  @Test
  void listsAndFiltersTheTemplatesOfTheCatalogs() throws Exception {
    TemplatesConfig config = new TemplatesConfig();
    config.getCatalogs().add(new TemplateCatalogSource("local", catalog.toString()));
    config.save();
    AtomicReference<List<String>> all = new AtomicReference<>();
    AtomicReference<List<String>> projectsOnly = new AtomicReference<>();
    AtomicReference<List<String>> filtered = new AtomicReference<>();
    AtomicReference<List<String>> catalogs = new AtomicReference<>();

    withDialog(
        parent -> new TemplatesDialog(parent, variables, Purpose.BROWSE, null).open(),
        bot -> {
          SWTBotShell dialog = bot.shell(label("TemplatesDialog.Shell.Title"));
          all.set(rows(dialog.bot().table()));
          dialog.bot().text(0).setText("starter");
          filtered.set(rows(dialog.bot().table()));
          cTabItem(dialog.bot(), label("TemplatesDialog.Tab.Catalogs")).activate();
          // only the table of the visible tab is found
          catalogs.set(rows(dialog.bot().table()));
          dialog.bot().button(buttonLabel("System.Button.Close")).click();
        });
    withDialog(
        parent -> new TemplatesDialog(parent, variables, Purpose.NEW_PROJECT, null).open(),
        bot -> {
          SWTBotShell dialog = bot.shell(label("TemplatesDialog.Shell.NewProject"));
          projectsOnly.set(rows(dialog.bot().table()));
          dialog.bot().button(buttonLabel("System.Button.Close")).click();
        });

    assertEquals(2, all.get().size(), all.get().toString());
    assertEquals(1, filtered.get().size(), filtered.get().toString());
    assertTrue(filtered.get().get(0).startsWith("Starter project | starter | 1.0.0"));
    assertEquals(1, projectsOnly.get().size(), projectsOnly.get().toString());
    assertTrue(projectsOnly.get().get(0).startsWith("Starter project"));
    assertEquals(2, catalogs.get().size(), catalogs.get().toString());
    assertTrue(catalogs.get().get(1).startsWith("local"), catalogs.get().toString());
    assertFalse(catalogs.get().get(0).startsWith("local"), catalogs.get().toString());
  }

  // ---------------------------------------------------------------------------------------------

  private static String label(String key) {
    return BaseMessages.getString(PKG, key);
  }

  /** The cells of every row, the row number column left out, joined with " | ". */
  private static List<String> rows(SWTBotTable table) {
    List<String> rows = new ArrayList<>();
    for (int row = 0; row < table.rowCount(); row++) {
      List<String> cells = new ArrayList<>();
      for (int column = 1; column < table.columnCount(); column++) {
        cells.add(table.cell(row, column));
      }
      String text = String.join(" | ", cells);
      // No separators after the last cell with text
      while (text.endsWith(" | ")) {
        text = text.substring(0, text.length() - 3);
      }
      rows.add(text);
    }
    return rows;
  }

  void setField(SWTBotShell dialog, String labelText, String value) {
    display.syncExec(
        () -> {
          Control field = fieldAfter(dialog.widget, labelText);
          if (field instanceof TextVar textVar) {
            textVar.setText(value);
          } else {
            ((Text) field).setText(value);
          }
        });
  }

  private String field(SWTBotShell dialog, String labelText) {
    AtomicReference<String> value = new AtomicReference<>();
    display.syncExec(
        () -> {
          Control field = fieldAfter(dialog.widget, labelText);
          value.set(
              field instanceof TextVar textVar ? textVar.getText() : ((Text) field).getText());
        });
    return value.get();
  }

  /** The field a label of the dialog describes: the control created right after it. */
  private static Control fieldAfter(Composite composite, String labelText) {
    Control[] children = composite.getChildren();
    for (int i = 0; i < children.length; i++) {
      if (children[i] instanceof Label label && labelText.equals(label.getText())) {
        // a push button such as Browse can come between the label and its field
        for (int j = i + 1; j < children.length; j++) {
          if (!(children[j] instanceof Button button) || (button.getStyle() & SWT.CHECK) != 0) {
            return children[j];
          }
        }
      }
      if (children[i] instanceof Composite child && !(children[i] instanceof TextVar)) {
        Control found = fieldAfter(child, labelText);
        if (found != null) {
          return found;
        }
      }
    }
    if (composite instanceof Shell) {
      throw new IllegalStateException("No field labelled " + labelText);
    }
    return null;
  }

  private static String value(List<DescribedVariable> list, String name) {
    return list.stream()
        .filter(v -> name.equals(v.getName()))
        .map(DescribedVariable::getValue)
        .findFirst()
        .orElse(null);
  }
}
