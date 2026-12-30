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

package org.apache.hop.mcp.serve;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.AvailablePlugin;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;

/**
 * The projects plugin and the marketplace as the manage tools see them: the files are real, what
 * Hop registers is in memory.
 */
class McpTestHopServices
    implements McpManageTools.Services, IProjectsService, IPluginInstallService {
  static final String CONFIG_FILENAME = "project-config.json";

  final Map<String, Path> homes = new LinkedHashMap<>();
  final Map<String, String> parents = new LinkedHashMap<>();
  final Map<String, String> environmentProjects = new LinkedHashMap<>();
  final Map<String, List<String>> environmentFiles = new LinkedHashMap<>();
  final Map<String, String> purposes = new LinkedHashMap<>();
  final Set<String> readOnly = new HashSet<>();
  final List<AvailablePlugin> offered = new ArrayList<>();
  final List<String> installed = new ArrayList<>();

  /** Where new projects go, or null for nowhere. */
  Path projectsFolder;

  /** What fails, or null: "variables" or "environment". */
  String failing;

  /** Whether what is registered is still there after a reload. */
  boolean saves = true;

  int reloads;

  McpTestHopServices(Path projectsFolder) {
    this.projectsFolder = projectsFolder;
  }

  /** A project that is there already, with its files. */
  Path project(String name, DescribedVariable... variables) throws Exception {
    Path home = Files.createDirectories(projectsFolder.resolve(name));
    homes.put(name, home);
    write(home.resolve(CONFIG_FILENAME), variables);
    return home;
  }

  /** An environment that is there already, with its file. */
  Path environment(String name, String project, DescribedVariable... variables) throws Exception {
    Path file = projectsFolder.resolve(name + ".json");
    write(file, variables);
    environmentProjects.put(name, project);
    environmentFiles.put(name, List.of(file.toString()));
    return file;
  }

  static void write(Path file, DescribedVariable... variables) throws Exception {
    DescribedVariablesConfigFile config = new DescribedVariablesConfigFile(file.toString());
    config.setDescribedVariables(new ArrayList<>(List.of(variables)));
    config.saveToFile();
  }

  static List<DescribedVariable> read(Path file) throws HopException {
    DescribedVariablesConfigFile config = new DescribedVariablesConfigFile(file.toString());
    config.readFromFile();
    return config.getDescribedVariables();
  }

  @Override
  public IProjectsService projects() {
    return this;
  }

  @Override
  public IPluginInstallService plugins() {
    return this;
  }

  @Override
  public void reload() {
    reloads++;
    if (!saves) {
      homes.clear();
      environmentProjects.clear();
    }
  }

  @Override
  public List<String> listProjectNames() {
    return new ArrayList<>(homes.keySet());
  }

  @Override
  public String getProjectHome(String projectName, IVariables variables) {
    Path home = homes.get(projectName);
    return home == null ? null : home.toString();
  }

  @Override
  public String getParentProject(String projectName, IVariables variables) {
    return parents.get(projectName);
  }

  @Override
  public String addProject(String projectName, String projectHome, IVariables variables)
      throws HopException {
    Path file = Path.of(projectHome).resolve(CONFIG_FILENAME);
    try {
      write(file);
    } catch (Exception e) {
      throw new HopException("Unable to write", e);
    }
    homes.put(projectName, Path.of(projectHome));
    if (homes.containsKey("default")) {
      parents.put(projectName, "default");
    }
    return file.toUri().toString();
  }

  @Override
  public void removeProject(String projectName) {
    homes.remove(projectName);
  }

  @Override
  public String getMetadataFolder(String projectName, IVariables variables) {
    return homes.get(projectName).resolve("metadata").toString();
  }

  @Override
  public List<DescribedVariable> getProjectVariables(String projectName, IVariables variables)
      throws HopException {
    Path file = homes.get(projectName).resolve(CONFIG_FILENAME);
    if (!Files.exists(file)) {
      throw new HopException("Unable to read " + file);
    }
    return read(file);
  }

  @Override
  public void setProjectVariables(
      String projectName, List<DescribedVariable> projectVariables, IVariables variables)
      throws HopException {
    if ("variables".equals(failing)) {
      throw new HopException("The disk is full");
    }
    DescribedVariablesConfigFile config = config(projectName);
    projectVariables.forEach(config::setDescribedVariable);
    config.saveToFile();
  }

  @Override
  public void removeProjectVariables(String projectName, List<String> names, IVariables variables)
      throws HopException {
    DescribedVariablesConfigFile config = config(projectName);
    List<DescribedVariable> kept = new ArrayList<>(config.getDescribedVariables());
    kept.removeIf(variable -> names.contains(variable.getName()));
    config.setDescribedVariables(kept);
    config.saveToFile();
  }

  private DescribedVariablesConfigFile config(String projectName) throws HopException {
    DescribedVariablesConfigFile config =
        new DescribedVariablesConfigFile(
            homes.get(projectName).resolve(CONFIG_FILENAME).toString());
    config.readFromFile();
    return config;
  }

  @Override
  public List<String> listEnvironments(String projectName) {
    return environmentProjects.entrySet().stream()
        .filter(entry -> projectName.equals(entry.getValue()))
        .map(Map.Entry::getKey)
        .toList();
  }

  @Override
  public List<String> getEnvironmentConfigFiles(String environmentName) {
    return environmentFiles.getOrDefault(environmentName, List.of());
  }

  @Override
  public List<String> resolveEnvironmentConfigFiles(String environmentName) {
    Path home = homes.get(environmentProjects.get(environmentName));
    return getEnvironmentConfigFiles(environmentName).stream()
        .map(file -> file.replace("${PROJECT_HOME}", home.toString()))
        .toList();
  }

  @Override
  public boolean isReadOnly(String projectName) {
    return readOnly.contains(projectName);
  }

  @Override
  public void addEnvironment(
      String environmentName, String projectName, String purpose, List<String> configFiles)
      throws HopException {
    if ("environment".equals(failing)) {
      throw new HopException("The disk is full");
    }
    environmentProjects.put(environmentName, projectName);
    environmentFiles.put(environmentName, configFiles);
    purposes.put(environmentName, purpose);
  }

  @Override
  public void removeEnvironment(String environmentName) {
    environmentProjects.remove(environmentName);
  }

  @Override
  public String suggestEnvironmentConfigFile(
      String projectName, String environmentName, IVariables variables) {
    return homes
        .get(projectName)
        .resolveSibling(environmentName.replace(' ', '-') + ".json")
        .toUri()
        .toString();
  }

  @Override
  public String suggestProjectHome(String projectName, IVariables variables) {
    return projectsFolder == null ? null : projectsFolder + "/" + projectName;
  }

  @Override
  public List<String> findMissing(HopInstallSpec spec) {
    return List.of();
  }

  @Override
  public void install(HopInstallSpec spec) {
    for (HopInstallSpec.PluginRef plugin : spec.getPlugins()) {
      installed.add(plugin.getGroupId() + ":" + plugin.getArtifactId() + ":" + plugin.getVersion());
    }
  }

  @Override
  public List<AvailablePlugin> findAvailable(String filter) {
    return offered.stream()
        .filter(plugin -> filter == null || plugin.artifactId().contains(filter))
        .toList();
  }

  /** An optional plugin of Hop, as the marketplace offers it. */
  static AvailablePlugin plugin(String groupId, String artifactId, boolean installed) {
    return new AvailablePlugin(
        groupId, artifactId, "2.21.0", "The plugin", "Input", "", "apache", installed);
  }
}
