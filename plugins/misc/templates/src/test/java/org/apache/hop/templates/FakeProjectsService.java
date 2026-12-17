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

package org.apache.hop.templates;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;

/** Projects and environments in memory. Only the project configuration file is written. */
public class FakeProjectsService implements IProjectsService {

  public static final String CONFIG_FILENAME = "project-config.json";

  public final Map<String, String> homes = new LinkedHashMap<>();
  public final Map<String, List<DescribedVariable>> projectVariables = new LinkedHashMap<>();
  public final Map<String, String> environmentProject = new LinkedHashMap<>();
  public final Map<String, List<String>> environmentFiles = new LinkedHashMap<>();

  /** Makes {@link #setProjectVariables} fail, to test the rollback. */
  public boolean failOnSetProjectVariables;

  @Override
  public List<String> listProjectNames() {
    return new ArrayList<>(homes.keySet());
  }

  @Override
  public String getProjectHome(String projectName, IVariables variables) {
    return homes.get(projectName);
  }

  @Override
  public String addProject(String projectName, String projectHome, IVariables variables)
      throws HopException {
    if (homes.containsKey(projectName)) {
      throw new HopException("exists");
    }
    // like the real service: write a configuration file when the folder has none
    Path configFile = Path.of(projectHome).resolve(CONFIG_FILENAME);
    String created = null;
    if (Files.isDirectory(configFile.getParent()) && !Files.exists(configFile)) {
      try {
        Files.writeString(configFile, "{}");
      } catch (IOException e) {
        throw new HopException("Unable to write " + configFile, e);
      }
      created = configFile.toUri().toString();
    }
    homes.put(projectName, projectHome);
    projectVariables.put(projectName, new ArrayList<>());
    return created;
  }

  @Override
  public void removeProject(String projectName) {
    homes.remove(projectName);
    projectVariables.remove(projectName);
  }

  @Override
  public String getMetadataFolder(String projectName, IVariables variables) {
    return homes.get(projectName) + "/metadata";
  }

  @Override
  public List<DescribedVariable> getProjectVariables(String projectName, IVariables variables) {
    List<DescribedVariable> copy = new ArrayList<>();
    for (DescribedVariable variable : projectVariables.getOrDefault(projectName, List.of())) {
      copy.add(new DescribedVariable(variable));
    }
    return copy;
  }

  @Override
  public void setProjectVariables(
      String projectName, List<DescribedVariable> variables, IVariables space) throws HopException {
    if (failOnSetProjectVariables) {
      throw new HopException("project configuration cannot be written");
    }
    List<DescribedVariable> current = projectVariables.get(projectName);
    for (DescribedVariable variable : variables) {
      current.removeIf(v -> v.getName().equals(variable.getName()));
      current.add(new DescribedVariable(variable));
    }
  }

  @Override
  public void removeProjectVariables(String projectName, List<String> names, IVariables variables) {
    projectVariables.get(projectName).removeIf(v -> names.contains(v.getName()));
  }

  @Override
  public List<String> listEnvironments(String projectName) {
    List<String> names = new ArrayList<>();
    environmentProject.forEach(
        (environment, project) -> {
          if (project.equals(projectName)) {
            names.add(environment);
          }
        });
    return names;
  }

  @Override
  public List<String> getEnvironmentConfigFiles(String environmentName) {
    return environmentFiles.getOrDefault(environmentName, List.of());
  }

  @Override
  public void addEnvironment(
      String environmentName, String projectName, String purpose, List<String> configFiles)
      throws HopException {
    if (environmentProject.containsKey(environmentName)) {
      throw new HopException("exists");
    }
    environmentProject.put(environmentName, projectName);
    environmentFiles.put(environmentName, new ArrayList<>(configFiles));
  }

  @Override
  public void removeEnvironment(String environmentName) {
    environmentProject.remove(environmentName);
    environmentFiles.remove(environmentName);
  }

  @Override
  public String suggestEnvironmentConfigFile(
      String projectName, String environmentName, IVariables variables) {
    return homes.get(projectName) + "/../" + environmentName + "-config.json";
  }
}
