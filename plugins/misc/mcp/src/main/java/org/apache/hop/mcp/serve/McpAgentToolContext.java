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

import java.util.regex.Pattern;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * What an agent tool gets from {@code hop mcp serve} for a call: the active project, its variables
 * without secrets, its metadata, the caller, and, in the propose scope, the caller's proposals.
 */
final class McpAgentToolContext implements IAgentToolContext {
  private final String toolId;
  private final String projectName;
  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables projectVariables;
  private final IVariables safeVariables;
  private final IHopMetadataProvider metadataProvider;

  /** The tools whose proposals this context makes and gets, or null in the read scope. */
  private final McpProposeTools proposeTools;

  /**
   * @param toolId the tool that is called
   * @param projectName the active project, or null
   * @param projectHome its home folder, or null when no project is active
   * @param excludedFiles the files the configuration leaves out, or null for none
   * @param variables the variables of the project, which the files are found with
   * @param redactor what tells the variables that are kept secret
   * @param metadataProvider the metadata of the project
   * @param proposeTools the propose tools of the caller, or null in the read scope
   */
  McpAgentToolContext(
      String toolId,
      String projectName,
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      McpRedactor redactor,
      IHopMetadataProvider metadataProvider,
      McpProposeTools proposeTools) {
    this.toolId = toolId;
    this.projectName = projectName;
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.projectVariables = variables;
    this.safeVariables = redactor.checkVariables(variables);
    this.metadataProvider = metadataProvider;
    this.proposeTools = proposeTools;
  }

  @Override
  public String getProjectName() {
    return projectName;
  }

  @Override
  public String getProjectHome() {
    return projectHome;
  }

  @Override
  public IVariables getVariables() {
    return safeVariables;
  }

  @Override
  public IHopMetadataProvider getMetadataProvider() {
    return metadataProvider;
  }

  @Override
  public String getCaller() {
    return proposeTools == null ? null : proposeTools.owner();
  }

  @Override
  public ILogChannel getLog() {
    return LogChannel.GENERAL;
  }

  @Override
  public FileObject getProjectFile(String path) throws HopException {
    if (projectHome == null) {
      throw new IllegalArgumentException("No project is active");
    }
    if (path == null || path.isBlank()) {
      throw new IllegalArgumentException("A path relative to the project home is required");
    }
    return McpProposeTools.projectFile(projectHome, excludedFiles, projectVariables, path, null)
        .file();
  }

  @Override
  public boolean isExcluded(String path) {
    return McpConfiguration.isExcluded(excludedFiles, path);
  }

  @Override
  public Object propose(AgentToolChange change) throws HopException {
    if (proposeTools == null) {
      throw new HopException("Only a tool of the propose scope can make a proposal");
    }
    return proposeTools.proposeAgentChange(toolId, change);
  }

  @Override
  public AgentToolProposal getProposal(String id) {
    return proposeTools == null ? null : proposeTools.agentProposal(id);
  }
}
