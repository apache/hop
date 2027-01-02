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

package org.apache.hop.projects.util;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.projects.config.ProjectsConfig;
import org.apache.hop.projects.config.ProjectsConfigSingleton;
import org.apache.hop.projects.environment.EnvironmentVariablesImportHelper;
import org.apache.hop.projects.environment.LifecycleEnvironment;
import org.apache.hop.projects.project.Project;
import org.apache.hop.projects.project.ProjectConfig;

/** The projects plugin's {@link IProjectsService}, for plugins that cannot use its classes. */
public class ProjectsService implements IProjectsService {

  @Override
  public List<String> listProjectNames() {
    return new ArrayList<>(ProjectsConfigSingleton.getConfig().listProjectConfigNames());
  }

  @Override
  public void reload() {
    ProjectsConfigSingleton.reload();
  }

  @Override
  public String getProjectHome(String projectName, IVariables variables) {
    ProjectConfig projectConfig =
        ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
    return projectConfig == null ? null : variables.resolve(projectConfig.getProjectHome());
  }

  @Override
  public String getParentProject(String projectName, IVariables variables) throws HopException {
    return StringUtils.trimToNull(
        variables.resolve(loadProject(projectName, variables).getParentProjectName()));
  }

  @Override
  public boolean isReadOnly(String projectName) {
    ProjectConfig projectConfig =
        ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
    return projectConfig != null && projectConfig.isReadOnly();
  }

  @Override
  public String addProject(String projectName, String projectHome, IVariables variables)
      throws HopException {
    if (StringUtils.isBlank(projectName) || StringUtils.isBlank(projectHome)) {
      throw new HopException("A project needs a name and a home folder");
    }
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    if (config.findProjectConfig(projectName) != null) {
      throw new HopException("Project '" + projectName + "' exists already");
    }
    String configFilename = variables.resolve(config.getDefaultProjectConfigFile());
    if (StringUtils.isBlank(configFilename)) {
      configFilename = ProjectsConfig.DEFAULT_PROJECT_CONFIG_FILENAME;
    }
    ProjectConfig projectConfig = new ProjectConfig(projectName, projectHome, configFilename);

    Project project = new Project();
    String createdConfigFile = null;
    try (FileObject home = HopVfs.getFileObject(variables.resolve(projectHome))) {
      FileObject configFile = home.resolveFile(configFilename);
      project.setConfigFilename(configFile.getName().getURI());
      if (configFile.exists()) {
        project.readFromFile();
      } else {
        project.setParentProjectName(config.findRegisteredStandardParentProject());
        project.saveToFile();
        createdConfigFile = configFile.getName().getURI();
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          "Error creating the configuration of project '" + projectName + "'", e);
    }

    config.addProjectConfig(projectConfig);
    ProjectsConfigSingleton.saveConfig();
    return createdConfigFile;
  }

  @Override
  public void removeProject(String projectName) throws HopException {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    if (config.removeProjectConfig(projectName) != null) {
      ProjectsConfigSingleton.saveConfig();
    }
  }

  @Override
  public List<DescribedVariable> getProjectVariables(String projectName, IVariables variables)
      throws HopException {
    List<DescribedVariable> copy = new ArrayList<>();
    for (DescribedVariable variable : loadProject(projectName, variables).getDescribedVariables()) {
      copy.add(new DescribedVariable(variable));
    }
    return copy;
  }

  @Override
  public void setProjectVariables(
      String projectName, List<DescribedVariable> projectVariables, IVariables variables)
      throws HopException {
    Project project = loadProject(projectName, variables);
    for (DescribedVariable variable : projectVariables) {
      project.setDescribedVariable(new DescribedVariable(variable));
    }
    project.saveToFile();
  }

  @Override
  public void removeProjectVariables(String projectName, List<String> names, IVariables variables)
      throws HopException {
    Project project = loadProject(projectName, variables);
    if (project.getDescribedVariables().removeIf(v -> names.contains(v.getName()))) {
      project.saveToFile();
    }
  }

  @Override
  public String getMetadataFolder(String projectName, IVariables variables) throws HopException {
    ProjectConfig projectConfig =
        ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
    if (projectConfig == null) {
      throw new HopException("Project '" + projectName + "' is not registered");
    }
    Project project = projectConfig.loadProject(variables);
    IVariables projectVariables = new Variables();
    projectVariables.copyFrom(variables);
    projectVariables.setVariable(
        ProjectsUtil.VARIABLE_PROJECT_HOME, variables.resolve(projectConfig.getProjectHome()));
    String folder = Const.NVL(project.getMetadataBaseFolder(), "${PROJECT_HOME}/metadata");
    return projectVariables.resolve(folder);
  }

  private Project loadProject(String projectName, IVariables variables) throws HopException {
    return registered(projectName).loadProject(variables);
  }

  private static ProjectConfig registered(String projectName) throws HopException {
    ProjectConfig projectConfig =
        ProjectsConfigSingleton.getConfig().findProjectConfig(projectName);
    if (projectConfig == null) {
      throw new HopException("Project '" + projectName + "' is not registered");
    }
    return projectConfig;
  }

  @Override
  public List<String> listEnvironments(String projectName) {
    List<String> names = new ArrayList<>();
    for (LifecycleEnvironment environment :
        ProjectsConfigSingleton.getConfig().findEnvironmentsOfProject(projectName)) {
      names.add(environment.getName());
    }
    return names;
  }

  @Override
  public List<String> getEnvironmentConfigFiles(String environmentName) {
    LifecycleEnvironment environment =
        ProjectsConfigSingleton.getConfig().findEnvironment(environmentName);
    if (environment == null || environment.getConfigurationFiles() == null) {
      return new ArrayList<>();
    }
    return new ArrayList<>(environment.getConfigurationFiles());
  }

  @Override
  public List<String> resolveEnvironmentConfigFiles(String environmentName) throws HopException {
    List<String> files = getEnvironmentConfigFiles(environmentName);
    List<String> resolved = new ArrayList<>();
    for (int i = 0; i < files.size(); i++) {
      ProjectConfig projectConfig =
          registered(
              ProjectsConfigSingleton.getConfig()
                  .findEnvironment(environmentName)
                  .getProjectName());
      // A path can use the variables of the project and those of the files before it
      IVariables variables = Variables.getADefaultVariableSpace();
      projectConfig
          .loadProject(variables)
          .modifyVariables(variables, projectConfig, files.subList(0, i), environmentName);
      resolved.add(variables.resolve(files.get(i)));
    }
    return resolved;
  }

  @Override
  public void addEnvironment(
      String environmentName, String projectName, String purpose, List<String> configFiles)
      throws HopException {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    if (StringUtils.isBlank(environmentName)) {
      throw new HopException("An environment needs a name");
    }
    if (config.findEnvironment(environmentName) != null) {
      throw new HopException("Environment '" + environmentName + "' exists already");
    }
    config.addEnvironment(
        new LifecycleEnvironment(
            environmentName,
            Const.NVL(purpose, ""),
            projectName,
            configFiles == null ? new ArrayList<>() : new ArrayList<>(configFiles)));
    ProjectsConfigSingleton.saveConfig();
  }

  @Override
  public void removeEnvironment(String environmentName) throws HopException {
    ProjectsConfig config = ProjectsConfigSingleton.getConfig();
    if (config.removeEnvironment(environmentName) != null) {
      ProjectsConfigSingleton.saveConfig();
    }
  }

  @Override
  public String suggestEnvironmentConfigFile(
      String projectName, String environmentName, IVariables variables) throws HopException {
    String home = getProjectHome(projectName, variables);
    if (StringUtils.isBlank(home)) {
      throw new HopException("Project '" + projectName + "' is not registered");
    }
    String filename = EnvironmentVariablesImportHelper.defaultConfigFilename(environmentName);
    try (FileObject parent = HopVfs.getFileObject(home).getParent()) {
      FileObject folder = parent == null ? HopVfs.getFileObject(home) : parent;
      return folder.resolveFile(filename).getName().getURI();
    } catch (Exception e) {
      throw new HopException(
          "Error suggesting a configuration file for '" + environmentName + "'", e);
    }
  }

  @Override
  public String suggestProjectHome(String projectName, IVariables variables) {
    String folder =
        variables.resolve(ProjectsConfigSingleton.getConfig().getStandardProjectsFolder());
    if (StringUtils.isBlank(folder) || StringUtils.isBlank(projectName)) {
      return null;
    }
    return StringUtils.removeEnd(folder, "/") + "/" + projectName;
  }
}
