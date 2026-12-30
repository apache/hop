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

package org.apache.hop.core.projects;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;

/**
 * The project and environment operations other plugins need, without depending on the projects
 * plugin's classes. The projects plugin provides the implementation; obtain it with {@link
 * ProjectsServiceLocator#find}.
 *
 * <p>Every change is saved right away: to hop-config.json for projects and environments, and to the
 * project's configuration file for project variables.
 */
public interface IProjectsService {

  /** The names of the registered projects. */
  List<String> listProjectNames();

  /**
   * Read the projects and environments from hop-config.json again. Another Hop process, such as Hop
   * GUI, may have saved some since this one started, and a change here would undo that. For a
   * process that runs for a long time and changes little.
   */
  default void reload() throws HopException {}

  /**
   * @return the resolved home folder of the project, or {@code null} when it is not registered
   */
  String getProjectHome(String projectName, IVariables variables) throws HopException;

  /**
   * @return the project whose variables and metadata this one inherits, or {@code null} when it has
   *     no parent project
   */
  default String getParentProject(String projectName, IVariables variables) throws HopException {
    return null;
  }

  /** Whether a project is read-only: Hop GUI never writes its configuration file. */
  default boolean isReadOnly(String projectName) {
    return false;
  }

  /**
   * Register a project whose files are in {@code projectHome}, the way <i>Add project → In a
   * folder</i> does: the standard parent project becomes its parent, and the project configuration
   * file is created when the folder has none. An existing configuration file is kept.
   *
   * @return the configuration file this call created, so that a caller can remove it again, or
   *     {@code null} when the folder had one already
   * @throws HopException when a project with this name is registered already
   */
  String addProject(String projectName, String projectHome, IVariables variables)
      throws HopException;

  /** Unregister a project. Its files are left alone. Nothing happens when it is not registered. */
  void removeProject(String projectName) throws HopException;

  /**
   * @return the resolved metadata folder of the project
   */
  String getMetadataFolder(String projectName, IVariables variables) throws HopException;

  /** The variables defined in the project's configuration file. */
  List<DescribedVariable> getProjectVariables(String projectName, IVariables variables)
      throws HopException;

  /**
   * Add or update variables in the project's configuration file. Other variables are kept.
   *
   * @param projectVariables name, value and description of each variable to set
   */
  void setProjectVariables(
      String projectName, List<DescribedVariable> projectVariables, IVariables variables)
      throws HopException;

  /** Remove variables from the project's configuration file. Unknown names are ignored. */
  void removeProjectVariables(String projectName, List<String> names, IVariables variables)
      throws HopException;

  /** The names of the environments of a project. */
  List<String> listEnvironments(String projectName);

  /**
   * @return the configuration files of an environment, unresolved, or an empty list when the
   *     environment does not exist
   */
  List<String> getEnvironmentConfigFiles(String environmentName);

  /**
   * The configuration files of an environment as Hop finds them when it starts with that
   * environment: with the variables of the project it belongs to, such as {@code ${PROJECT_HOME}},
   * whichever project is in use.
   *
   * @return an empty list when the environment does not exist
   */
  default List<String> resolveEnvironmentConfigFiles(String environmentName) throws HopException {
    return getEnvironmentConfigFiles(environmentName);
  }

  /**
   * Register an environment for a project.
   *
   * @param purpose the purpose, such as {@code Development}; may be empty
   * @throws HopException when an environment with this name is registered already
   */
  void addEnvironment(
      String environmentName, String projectName, String purpose, List<String> configFiles)
      throws HopException;

  /** Unregister an environment. Its files are left alone. */
  void removeEnvironment(String environmentName) throws HopException;

  /**
   * The configuration file Hop suggests for a new environment of a project: next to the project
   * folder, named after the environment, as the environment dialog does.
   */
  String suggestEnvironmentConfigFile(
      String projectName, String environmentName, IVariables variables) throws HopException;

  /**
   * Where a new project with this name would go by default: in the standard projects folder of the
   * projects settings, as Add project proposes it.
   *
   * @return a folder, or {@code null} when there is no standard projects folder
   */
  default String suggestProjectHome(String projectName, IVariables variables) {
    return null;
  }
}
