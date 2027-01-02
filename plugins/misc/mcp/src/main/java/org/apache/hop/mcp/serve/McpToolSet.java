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

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.Builder;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * The MCP tools of a Hop project, per scope: what {@code hop mcp serve} serves, for a server that
 * embeds them in a process of its own. Build it with {@code builder()}, then serve {@link
 * #tools(McpJsonMapper)} to one client, or {@link #forCallers(McpJsonMapper)} to callers that each
 * see only their own proposals.
 *
 * <p>A scope is left out when there is nothing to serve it with: the propose, apply and run scopes
 * need a project, and the apply scope needs the propose scope. {@code getScopes()} gives the scopes
 * that are served. Only the read tools of a harvest (list_nodes, get_node, search_nodes) need a
 * knowledge store: without one, the read scope offers get_metadata_schema, and in a project
 * validate_file, list_executions and get_execution.
 *
 * <p>With the run scope, close the tool set when you are done: that stops what it still runs.
 */
public final class McpToolSet implements AutoCloseable {
  /** The scopes that are served, in the order of {@link McpScope}. */
  @Getter private final Set<McpScope> scopes;

  /** The project the tools are for, or null for only the Hop installation. */
  @Getter private final String projectName;

  private final McpReadTools readTools;
  private final McpProposeTools proposeTools;
  private final McpApplyTools applyTools;
  private final McpRunTools runTools;

  /**
   * @param scopes the scopes to serve
   * @param projectName the name of the project, or null for none: the read tools serve its nodes of
   *     the knowledge store
   * @param projectHome the home folder of the project, or null for none: the files the tools read,
   *     validate and write are relative to it
   * @param variables what resolves the variables in the files of the project
   * @param metadataProvider the metadata of the project
   * @param excludedFiles the files, relative to the project home, that the tools don't touch; null
   *     for none
   * @param redactor what keeps secrets out; null for the default redaction patterns
   * @param proposals where the proposals are kept; null for a new store with the default expiry
   * @param knowledgeStore the knowledge store a harvest wrote, or null to leave the tools of the
   *     harvest out. The caller opens and closes it.
   * @param log where applied proposals, and what is started and stopped, are logged; null for the
   *     general log channel
   * @param agentTools the agent tools to serve next to the server's own; null for those of this
   *     plugin and every other plugin in the plugin registry (see {@link McpAgentTools})
   */
  @Builder
  private McpToolSet(
      Collection<McpScope> scopes,
      String projectName,
      String projectHome,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      Pattern excludedFiles,
      McpRedactor redactor,
      McpProposals proposals,
      IMcpKnowledgeStoreConnection knowledgeStore,
      ILogChannel log,
      McpAgentTools agentTools) {
    Objects.requireNonNull(variables, "variables");
    Objects.requireNonNull(metadataProvider, "metadataProvider");
    this.projectName = StringUtils.trimToNull(projectName);
    String home = StringUtils.trimToNull(projectHome);
    // The files of a project are only served when it has a name and a home
    boolean project = this.projectName != null && home != null;
    ILogChannel logging = log == null ? LogChannel.GENERAL : log;
    McpAgentTools agents = agentTools == null ? McpAgentTools.fromRegistry(logging) : agentTools;
    McpRedactor redacting =
        redactor == null ? new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS) : redactor;
    Set<McpScope> asked =
        scopes == null || scopes.isEmpty()
            ? EnumSet.noneOf(McpScope.class)
            : EnumSet.copyOf(scopes);

    if (asked.contains(McpScope.PROPOSE) && project) {
      proposeTools =
          new McpProposeTools(
              home,
              excludedFiles,
              variables,
              metadataProvider,
              redacting,
              proposals == null ? new McpProposals(null) : proposals,
              this.projectName,
              agents);
    } else {
      proposeTools = null;
    }
    applyTools =
        asked.contains(McpScope.APPLY) && proposeTools != null
            ? new McpApplyTools(proposeTools, logging)
            : null;
    runTools =
        asked.contains(McpScope.RUN) && project
            ? new McpRunTools(home, excludedFiles, variables, metadataProvider, redacting, logging)
            : null;
    if (asked.contains(McpScope.READ)) {
      // Files are validated only in a project: their paths are relative to its home
      McpValidateTools validateTools =
          project
              ? new McpValidateTools(home, excludedFiles, variables, metadataProvider, redacting)
              : null;
      readTools =
          new McpReadTools(
              knowledgeStore, this.projectName, redacting, metadataProvider, validateTools, agents);
    } else {
      readTools = null;
    }

    Set<McpScope> served = EnumSet.noneOf(McpScope.class);
    if (readTools != null) {
      served.add(McpScope.READ);
    }
    if (proposeTools != null) {
      served.add(McpScope.PROPOSE);
    }
    if (applyTools != null) {
      served.add(McpScope.APPLY);
    }
    if (runTools != null) {
      served.add(McpScope.RUN);
    }
    this.scopes = Collections.unmodifiableSet(served);
  }

  /** The tools of every scope that is served, for one client: over STDIO, say. */
  public List<SyncToolSpecification> tools(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    if (readTools != null) {
      tools.addAll(readTools.specifications(jsonMapper));
    }
    if (proposeTools != null) {
      tools.addAll(proposeTools.specifications(jsonMapper));
    }
    if (applyTools != null) {
      tools.addAll(applyTools.specifications(jsonMapper));
    }
    if (runTools != null) {
      tools.addAll(runTools.specifications(jsonMapper));
    }
    return tools;
  }

  /**
   * The tools per scope, for callers that each see only the proposals they made, and stop only what
   * they started: over HTTP, with the subject of an access token as the caller.
   */
  public Map<McpScope, McpCallerTools> forCallers(McpJsonMapper jsonMapper) {
    Map<McpScope, McpCallerTools> tools = new EnumMap<>(McpScope.class);
    if (readTools != null) {
      tools.put(McpScope.READ, McpCallerTools.shared(readTools.specifications(jsonMapper)));
    }
    if (proposeTools != null) {
      tools.put(McpScope.PROPOSE, new McpCallerProposeTools(proposeTools, jsonMapper));
    }
    if (applyTools != null) {
      tools.put(McpScope.APPLY, new McpCallerProposeTools(applyTools, jsonMapper));
    }
    if (runTools != null) {
      tools.put(McpScope.RUN, new McpCallerRunTools(runTools, jsonMapper));
    }
    return tools;
  }

  /** Stop the pipelines and workflows that callers started, and wait a moment for them. */
  @Override
  public void close() {
    if (runTools != null) {
      runTools.close();
    }
  }

  /** What the server tells a client about these tools when it connects. */
  public String instructions(McpJsonMapper jsonMapper) {
    return McpStdioServer.instructions(projectName, tools(jsonMapper));
  }
}
