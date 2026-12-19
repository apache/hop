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

package org.apache.hop.templates.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The editor of an applied template shows every field and writes the same values back. */
@Tag("uitest")
class AppliedTemplateWidgetsUiTest extends SwtBotTestBase {

  @BeforeAll
  static void registerGuiPluginElements() throws Exception {
    if (GuiRegistry.getInstance()
            .findGuiElements(
                AppliedTemplate.class.getName(), AppliedTemplate.GUI_PLUGIN_ELEMENT_PARENT_ID)
        == null) {
      HopGuiEnvironment.init();
    }
  }

  private static AppliedTemplate record() {
    AppliedTemplate record = new AppliedTemplate("load-files");
    record.setTitle("Load files");
    record.setVersion("1.2.0");
    record.setType("ITEMS");
    record.setCatalogId("acme");
    record.setCatalogUrl("https://templates.acme.example/catalog.yaml");
    record.setFolder("load-files");
    record.setAppliedOn("2026-12-17T14:09:44Z");
    record.setEulaVersion("2");
    record.getVariables().add(new AppliedTemplateVariable("SOURCE_FOLDER", "project"));
    record.getVariables().add(new AppliedTemplateVariable("DB_PASSWORD", "environment"));
    record.getFiles().add(new AppliedTemplateFile("load-files/load.hpl", "9c99fd95"));
    record.getFiles().add(new AppliedTemplateFile("metadata/rdbms/warehouse.json", "5e43e039"));
    return record;
  }

  @Test
  void showsAndWritesBackEveryField() {
    ensureDisplay();
    Shell shell = new Shell(display);
    shell.setLayout(new FormLayout());
    PrintStream originalErr = System.err;
    ByteArrayOutputStream errors = new ByteArrayOutputStream();
    try {
      System.setErr(new PrintStream(errors, true, StandardCharsets.UTF_8));
      AppliedTemplate record = record();
      GuiCompositeWidgets widgets =
          GuiCompositeWidgets.addScrolledComposite(
              shell,
              new Variables(),
              null,
              null,
              AppliedTemplate.GUI_PLUGIN_ELEMENT_PARENT_ID,
              record);
      shell.layout(true, true);
      assertNotNull(widgets.getWidgetsMap().get("files"));
      assertNotNull(widgets.getWidgetsMap().get("variables"));

      AppliedTemplate back = new AppliedTemplate("load-files");
      widgets.getWidgetsContents(back, AppliedTemplate.GUI_PLUGIN_ELEMENT_PARENT_ID);

      assertEquals("Load files", back.getTitle());
      assertEquals("1.2.0", back.getVersion());
      assertEquals("acme", back.getCatalogId());
      assertEquals("2026-12-17T14:09:44Z", back.getAppliedOn());
      assertEquals("2", back.getEulaVersion());
      assertEquals(
          List.of("SOURCE_FOLDER project", "DB_PASSWORD environment"),
          back.getVariables().stream().map(v -> v.getName() + " " + v.getScope()).toList());
      assertEquals(
          List.of("load-files/load.hpl 9c99fd95", "metadata/rdbms/warehouse.json 5e43e039"),
          back.getFiles().stream().map(f -> f.getPath() + " " + f.getSha256()).toList());
    } finally {
      System.setErr(originalErr);
      shell.dispose();
    }
    assertFalse(errors.toString(StandardCharsets.UTF_8).contains("Exception"), errors.toString());
  }
}
