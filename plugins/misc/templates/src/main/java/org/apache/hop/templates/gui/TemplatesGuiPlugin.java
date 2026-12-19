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

import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.templates.gui.TemplateGuiSupport.Purpose;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerFile;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;

/**
 * Where Hop GUI and Hop Web offer templates: Tools > Templates, Add project > From a template, and
 * the context menu of the file explorer.
 */
@GuiPlugin
public class TemplatesGuiPlugin {
  private static final Class<?> PKG = TemplatesGuiPlugin.class;

  public static final String ID_MAIN_MENU_TOOLS_TEMPLATES = "40210-menu-tools-templates";

  /** Reserved by the projects plugin in its Add project menu. */
  public static final String ID_CONTEXT_MENU_PROJECT_ADD_FROM_TEMPLATE =
      "context-menu-project-40013-add-from-template";

  public static final String CONTEXT_MENU_PROJECT = "context-menu-project";
  public static final String CONTEXT_MENU_PROJECT_ADD = "context-menu-project-40010-add";

  public static final String CONTEXT_MENU_ADD_TEMPLATE_HERE =
      "Templates-ContextMenu-10260-AddTemplateHere";

  public TemplatesGuiPlugin() {
    // Instantiated by the GUI plugin system
  }

  @GuiMenuElement(
      root = HopGui.ID_MAIN_MENU,
      id = ID_MAIN_MENU_TOOLS_TEMPLATES,
      label = "i18n::TemplatesGuiPlugin.Menu.Templates.Text",
      parentId = HopGui.ID_MAIN_MENU_TOOLS_PARENT_ID,
      image = "template.svg")
  public void menuToolsTemplates() {
    open(Purpose.BROWSE, null);
  }

  @GuiMenuElement(
      root = CONTEXT_MENU_PROJECT,
      parentId = CONTEXT_MENU_PROJECT_ADD,
      id = ID_CONTEXT_MENU_PROJECT_ADD_FROM_TEMPLATE,
      label = "i18n::TemplatesGuiPlugin.Menu.ProjectFromTemplate.Label",
      toolTip = "i18n::TemplatesGuiPlugin.Menu.ProjectFromTemplate.Tooltip")
  public void addProjectFromTemplate() {
    open(Purpose.NEW_PROJECT, null);
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_ADD_TEMPLATE_HERE,
      label = "i18n::TemplatesGuiPlugin.Context.AddTemplateHere",
      image = "template.svg")
  public void addTemplateHere() {
    ExplorerPerspective perspective = ExplorerPerspective.getInstance();
    ExplorerFile selected = perspective == null ? null : perspective.getSelectedFile();
    if (selected == null || selected.getFilename() == null) {
      return;
    }
    try {
      FileObject file = HopVfs.getFileObject(selected.getFilename());
      FileObject folder = file.isFolder() ? file : file.getParent();
      open(Purpose.ITEMS_IN_FOLDER, HopVfs.getFilename(folder));
    } catch (Exception e) {
      HopGui hopGui = HopGui.getInstance();
      new ErrorDialog(
          hopGui.getActiveShell(),
          BaseMessages.getString(PKG, "TemplatesGuiPlugin.Error.Title"),
          BaseMessages.getString(PKG, "TemplatesGuiPlugin.Error.Message"),
          e);
    }
  }

  private static void open(Purpose purpose, String folder) {
    HopGui hopGui = HopGui.getInstance();
    try {
      new TemplatesDialog(hopGui.getActiveShell(), hopGui.getVariables(), purpose, folder).open();
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getActiveShell(),
          BaseMessages.getString(PKG, "TemplatesGuiPlugin.Error.Title"),
          BaseMessages.getString(PKG, "TemplatesGuiPlugin.Error.Message"),
          e);
    }
  }
}
