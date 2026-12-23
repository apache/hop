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

package org.apache.hop.projects.config;

import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.projects.util.ProjectsUtil;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.IGuiPluginModelWidgetsListener;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;

public final class ProjectsConfigWidgetsListener implements IGuiPluginModelWidgetsListener {
  private final ProjectsConfigOptionPlugin plugin;

  public ProjectsConfigWidgetsListener(final IConfigOptions options) {
    plugin = (ProjectsConfigOptionPlugin) options;
  }

  @Override
  public void widgetModified(GuiCompositeWidgets compositeWidgets, String widgetId) {
    persistContents(compositeWidgets);
  }

  @Override
  public void persistContents(GuiCompositeWidgets compositeWidgets) {
    final var config = ProjectsConfigSingleton.getConfig();
    for (final var entry : compositeWidgets.getWidgetsMap().entrySet()) {
      final var control = entry.getValue();
      switch (entry.getKey()) {
        case ProjectsConfigOptionPlugin.WIDGET_ID_ENABLE_PROJECTS:
          plugin.setEnabled(((Button) control).getSelection());
          config.setEnabled(plugin.getEnabled());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_PROJECT_MANDATORY:
          plugin.setProjectMandatory(((Button) control).getSelection());
          config.setProjectMandatory(plugin.getProjectMandatory());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_ENVIRONMENT_MANDATORY:
          plugin.setEnvironmentMandatory(((Button) control).getSelection());
          config.setEnvironmentMandatory(plugin.getEnvironmentMandatory());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_DEFAULT_PROJECT:
          String defProject = ((ComboVar) control).getText();
          if (!StringUtils.isEmpty(defProject)) {
            boolean defParentPrjExists = ProjectsUtil.projectExists(defProject);
            if (!defParentPrjExists) {
              MessageBox box =
                  new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_ERROR);
              box.setText(
                  BaseMessages.getString(
                      ProjectsConfigOptionPlugin.class,
                      "ProjectConfig.ProjectNotExists.Error.Header"));
              box.setMessage(
                  BaseMessages.getString(
                      ProjectsConfigOptionPlugin.class,
                      "ProjectConfig.ProjectNotExists.DefaultProject.Error.Message",
                      defProject));
              box.open();
            } else {
              plugin.setDefaultProject(defProject);
              config.setDefaultProject(plugin.getDefaultProject());
            }
          }
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_DEFAULT_ENVIRONMENT:
          plugin.setDefaultEnvironment(((TextVar) control).getText());
          config.setDefaultEnvironment(plugin.getDefaultEnvironment());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_STANDARD_PARENT_PROJECT:
          String stdParentProject = ((ComboVar) control).getText();
          if (!StringUtils.isEmpty(stdParentProject)) {
            boolean stdParentPrjExists = ProjectsUtil.projectExists(stdParentProject);
            if (!stdParentPrjExists) {
              MessageBox box =
                  new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_ERROR);
              box.setText(
                  BaseMessages.getString(
                      ProjectsConfigOptionPlugin.class,
                      "ProjectConfig.ProjectNotExists.Error.Header"));
              box.setMessage(
                  BaseMessages.getString(
                      ProjectsConfigOptionPlugin.class,
                      "ProjectConfig.ProjectNotExists.StandardProject.Error.Message",
                      stdParentProject));
              box.open();
            } else {
              plugin.setStandardParentProject(stdParentProject);
              config.setStandardParentProject(plugin.getStandardParentProject());
            }
          }
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_STANDARD_PROJECTS_FOLDER:
          plugin.setStandardProjectsFolder(((TextVar) control).getText());
          config.setStandardProjectsFolder(plugin.getStandardProjectsFolder());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_DEFAULT_PROJECT_CONFIG_FILENAME:
          plugin.setDefaultProjectConfigFile(((TextVar) control).getText());
          config.setDefaultProjectConfigFile(plugin.getDefaultProjectConfigFile());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_SORT_BY_NAME_LAST_USED_PROJECTS:
          plugin.setSortByNameLastUsedProjects(((Button) control).getSelection());
          config.setSortByNameLastUsedProjects(plugin.getSortByNameLastUsedProjects());
          break;
        case ProjectsConfigOptionPlugin.WIDGET_ID_CLEAR_DB_CACHE:
          plugin.setClearingDbCacheWhenSwitching(((Button) control).getSelection());
          config.setClearingDbCacheWhenSwitching(plugin.getClearingDbCacheWhenSwitching());
          break;
        default:
          break;
      }
    }
    // Save the project...
    //
    try {
      ProjectsConfigSingleton.saveConfig();
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(
              ProjectsConfigOptionPlugin.class, "ProjectConfig.SavingOption.ErrorDialog.Header"),
          BaseMessages.getString(
              ProjectsConfigOptionPlugin.class, "ProjectConfig.SavingOption.ErrorDialog.Message"),
          e);
    }
  }
}
