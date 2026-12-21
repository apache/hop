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

import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.schema.HopSchemaExportOptions;
import org.apache.hop.schema.HopSchemaService;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.hopgui.HopGui;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Shell;

/** Tools &gt; Export schemas: what {@code hop schema -o} writes, from Hop GUI. */
@GuiPlugin
public class HopGuiSchemaPlugin {
  private static final Class<?> PKG = HopGuiSchemaPlugin.class;

  public static final String ID_MAIN_MENU_TOOLS_EXPORT_SCHEMAS = "40220-menu-tools-export-schemas";

  @GuiMenuElement(
      root = HopGui.ID_MAIN_MENU,
      id = ID_MAIN_MENU_TOOLS_EXPORT_SCHEMAS,
      label = "i18n::HopGuiSchemaPlugin.Menu.ExportSchemas.Text",
      toolTip = "i18n::HopGuiSchemaPlugin.Menu.ExportSchemas.Tooltip",
      parentId = HopGui.ID_MAIN_MENU_TOOLS_PARENT_ID)
  public void menuToolsExportSchemas() {
    HopGui hopGui = HopGui.getInstance();
    Shell shell = hopGui.getShell();
    IVariables variables = hopGui.getVariables();
    HopSchemaExportOptions options = new HopSchemaExportOptions();
    while (new SchemaExportDialog(shell, variables, options).open()) {
      String problem = problem(options);
      if (problem == null) {
        export(shell, variables, options);
        return;
      }
      MessageBox box = new MessageBox(shell, SWT.OK | SWT.ICON_WARNING);
      box.setText(BaseMessages.getString(PKG, "HopGuiSchemaPlugin.Incomplete.Header"));
      box.setMessage(problem);
      box.open();
    }
  }

  /** What keeps the options from being exported, or null when they can be. */
  static String problem(HopSchemaExportOptions options) {
    if (StringUtils.isBlank(options.getFolder())) {
      return BaseMessages.getString(PKG, "HopGuiSchemaPlugin.NoFolder.Message");
    }
    if (!options.isMetadata() && !options.isExtensionPoints() && !options.isXmlSchemas()) {
      return BaseMessages.getString(PKG, "HopGuiSchemaPlugin.NothingSelected.Message");
    }
    return null;
  }

  private static void export(Shell shell, IVariables variables, HopSchemaExportOptions options) {
    try {
      FileObject folder = HopVfs.getFileObject(variables.resolve(options.getFolder()));
      List<FileObject> written =
          HopSchemaService.export(
              folder, options.isMetadata(), options.isExtensionPoints(), options.isXmlSchemas());
      MessageBox box = new MessageBox(shell, SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "HopGuiSchemaPlugin.Exported.Header"));
      box.setMessage(
          BaseMessages.getString(
              PKG,
              "HopGuiSchemaPlugin.Exported.Message",
              Integer.toString(written.size()),
              HopVfs.getFriendlyURI(folder)));
      box.open();
    } catch (HopException e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "HopGuiSchemaPlugin.Error.Header"),
          BaseMessages.getString(PKG, "HopGuiSchemaPlugin.Error.Message"),
          e);
    }
  }
}
