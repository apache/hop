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

package org.apache.hop.projects.xp;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.projects.config.ProjectsConfig;
import org.apache.hop.projects.config.ProjectsConfigSingleton;
import org.apache.hop.projects.environment.LifecycleEnvironment;
import org.apache.hop.projects.gui.ProjectsGuiPlugin;
import org.apache.hop.projects.project.Project;
import org.apache.hop.projects.project.ProjectConfig;
import org.apache.hop.ui.hopgui.HopGuiEnableProjectExtension;

/**
 * Switches Hop GUI to a registered project when another plugin asks, such as the templates plugin
 * after it created a project. It goes the same way as picking the project in the project list,
 * access rules of Hop Web included.
 */
@ExtensionPoint(
    id = "HopGuiEnableProject",
    extensionPointId = "HopGuiEnableProject",
    description = "Switch Hop GUI to a registered project another plugin asks for")
public class HopGuiEnableProjectExtensionPoint
    implements IExtensionPoint<HopGuiEnableProjectExtension> {

  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, HopGuiEnableProjectExtension request)
      throws HopException {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    ProjectConfig projectConfig = config.findProjectConfig(request.projectName());
    if (projectConfig == null) {
      throw new HopException("Project '" + request.projectName() + "' is not registered");
    }
    LifecycleEnvironment environment =
        request.environmentName() == null
            ? null
            : config.findEnvironment(request.environmentName());
    Project project = projectConfig.loadProject(variables);
    ProjectsGuiPlugin.updateProjectToolItem(request.projectName());
    ProjectsGuiPlugin.enableHopGuiProject(request.projectName(), project, environment);
  }
}
