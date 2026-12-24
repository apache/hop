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

package org.apache.hop.agent;

import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/** What a tool gets from its host for one call: the project, the caller and the proposals. */
public interface IAgentToolContext {

  /** The name of the active project, or null when none is active. */
  String getProjectName();

  /** The home folder of the active project, or null when none is active. */
  String getProjectHome();

  /**
   * The variables of the active project, without the values of the variables the host keeps secret:
   * whatever the tool resolves with them may end up in its result.
   */
  IVariables getVariables();

  /** The metadata of the active project, or of the Hop installation when none is active. */
  IHopMetadataProvider getMetadataProvider();

  /**
   * Who calls the tool, such as the subject of an access token, or null when the host can't tell.
   */
  String getCaller();

  /** Where the tool logs to. */
  ILogChannel getLog();

  /**
   * A file of the active project that the tool may read, which may or may not exist.
   *
   * @param path the path relative to the project home, such as {@code load/orders.hpl}
   * @return the file
   * @throws IllegalArgumentException when there is no active project, or the path leaves the
   *     project home, names a hidden file or folder, or is excluded by the host's configuration
   * @throws HopException when the project home can't be read
   */
  FileObject getProjectFile(String path) throws HopException;

  /**
   * Whether the host's configuration leaves a file out, by its path relative to the project home.
   */
  boolean isExcluded(String path);

  /**
   * Keep a change as a proposal of the caller, to be written by this tool's {@link
   * IAgentTool#apply(AgentToolProposal, IAgentToolContext)} when the caller applies it. Only for a
   * tool of the {@link AgentToolScope#PROPOSE} scope.
   *
   * @param change the change
   * @return the proposal as the host shows it to the agent, its id included
   * @throws HopException when the host can't keep it
   */
  Object propose(AgentToolChange change) throws HopException;

  /**
   * A proposal of the caller, made by any tool.
   *
   * @param id the id of the proposal
   * @return the proposal, or null when the caller has none with that id
   */
  AgentToolProposal getProposal(String id);
}
