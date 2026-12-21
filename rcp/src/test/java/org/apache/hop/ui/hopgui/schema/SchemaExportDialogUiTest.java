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

package org.apache.hop.ui.hopgui.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.schema.HopSchemaExportOptions;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGuiEnvironment;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotShell;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("uitest")
class SchemaExportDialogUiTest extends SwtBotTestBase {
  private static final Class<?> PKG = HopGuiSchemaPlugin.class;
  // The check boxes carry no text: their labels are separate. They come in the order of the
  // options.
  private static final int METADATA = 0;
  private static final int EXTENSION_POINTS = 1;
  private static final int XML_SCHEMAS = 2;

  @BeforeAll
  static void init() throws Exception {
    HopGuiEnvironment.init();
  }

  @Test
  void okHandsBackTheFolderAndWhatToExport() {
    HopSchemaExportOptions options = new HopSchemaExportOptions();
    AtomicBoolean ok = new AtomicBoolean();
    Variables variables = new Variables();

    withDialog(
        parent -> ok.set(new SchemaExportDialog(parent, variables, options).open()),
        bot -> {
          SWTBotShell dialog =
              bot.shell(BaseMessages.getString(PKG, "SchemaExportDialog.Shell.Title"));
          assertTrue(dialog.bot().checkBox(METADATA).isChecked());
          display.syncExec(() -> folderField(dialog).setText("${java.io.tmpdir}/schemas"));
          dialog.bot().checkBox(EXTENSION_POINTS).click();
          assertTrue(dialog.bot().checkBox(XML_SCHEMAS).isChecked());
          dialog.bot().checkBox(XML_SCHEMAS).click();
          dialog.bot().button(buttonLabel("System.Button.OK")).click();
        });

    assertTrue(ok.get());
    assertEquals("${java.io.tmpdir}/schemas", options.getFolder());
    assertTrue(options.isMetadata());
    assertFalse(options.isExtensionPoints());
    assertFalse(options.isXmlSchemas());
  }

  @Test
  void cancelChangesNothing() {
    HopSchemaExportOptions options = new HopSchemaExportOptions();
    AtomicBoolean ok = new AtomicBoolean(true);

    withDialog(
        parent -> ok.set(new SchemaExportDialog(parent, new Variables(), options).open()),
        bot -> {
          SWTBotShell dialog =
              bot.shell(BaseMessages.getString(PKG, "SchemaExportDialog.Shell.Title"));
          display.syncExec(() -> folderField(dialog).setText("/somewhere"));
          dialog.bot().button(buttonLabel("System.Button.Cancel")).click();
        });

    assertFalse(ok.get());
    assertEquals(null, options.getFolder());
    assertTrue(options.isExtensionPoints());
  }

  /** The dialog has one text field: the folder. */
  private static TextVar folderField(SWTBotShell dialog) {
    List<TextVar> fields = new ArrayList<>();
    collect(dialog.widget, fields);
    assertEquals(1, fields.size(), fields.toString());
    return fields.get(0);
  }

  private static void collect(Composite composite, List<TextVar> fields) {
    for (Control child : composite.getChildren()) {
      if (child instanceof TextVar textVar) {
        fields.add(textVar);
      } else if (child instanceof Composite nested) {
        collect(nested, fields);
      }
    }
  }
}
