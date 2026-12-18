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

package org.apache.hop.templates.engine;

import java.io.InputStream;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.variables.DescribedVariable;

/**
 * Where a template is added. The engine writes only through this interface, in three kinds of
 * change that a target may store in different places:
 *
 * <ul>
 *   <li><b>content</b>: files, with paths relative to the project home;
 *   <li><b>configuration</b>: variable values, project-wide or per environment;
 *   <li><b>requirements</b>: the plugins and jars the project needs (hop-env.yaml).
 * </ul>
 *
 * <p>Hop GUI, Hop Web and the command line use {@link ProjectFolderTarget}. Another front end can
 * supply its own, for example one that commits the content and keeps the configuration elsewhere. A
 * target keeps track of what it changed: {@link #rollback()} undoes all of it, {@link #commit()}
 * makes it final.
 */
public interface ITemplateTarget {

  /** What the user is adding to, for messages: a project name or a folder. */
  String getDescription();

  /** The folder metadata items go in, relative to the project home, such as {@code metadata}. */
  String getMetadataFolder() throws HopException;

  /**
   * @return the SHA-256 of a file in hex, or {@code null} when the file does not exist
   */
  String sha256(String path) throws HopException;

  void writeFile(String path, InputStream content) throws HopException;

  /**
   * @return the content of a file, or {@code null} when it does not exist
   */
  InputStream readFile(String path) throws HopException;

  /**
   * @return the names of the files directly in a folder, or an empty list when it does not exist
   */
  List<String> listFiles(String folder) throws HopException;

  /**
   * Called once the files are written and before any configuration is changed. A target that
   * creates a project registers it here, so the project can hold its own variables.
   */
  default void filesWritten() throws HopException {}

  List<DescribedVariable> getProjectVariables() throws HopException;

  /** Add or update these project variables; others are kept. */
  void setProjectVariables(List<DescribedVariable> variables) throws HopException;

  /** The environments that can receive environment variables. */
  List<String> getEnvironments() throws HopException;

  List<DescribedVariable> getEnvironmentVariables(String environment) throws HopException;

  /** Add or update these variables of an environment; others are kept. */
  void setEnvironmentVariables(String environment, List<DescribedVariable> variables)
      throws HopException;

  /**
   * @return the project's requirements, or an empty spec when it has none
   */
  HopInstallSpec getRequirements() throws HopException;

  void setRequirements(HopInstallSpec requirements) throws HopException;

  /** Keep every change. */
  void commit() throws HopException;

  /** Undo every change made since the target was created, as far as possible. */
  void rollback();
}
