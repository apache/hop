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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.AgentTools;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.PluginRegistry;

/**
 * The agent tools {@code hop mcp serve} serves next to its own: the tools of this plugin that are
 * agent tools, {@code get_documentation}, {@code get_metadata_schema} and {@code
 * propose_metadata_object}, and those of other plugins (see {@link
 * org.apache.hop.agent.plugin.AgentToolPluginType}).
 *
 * <p>The server keeps its rules for them as for its own tools: a tool is served only in its scope,
 * every result and error is redacted, a result of project text is wrapped as project data, the
 * files the configuration excludes can't be read or proposed, and a proposal belongs to the caller
 * who made it. Each tool is called one call at a time.
 */
public final class McpAgentTools {
  /** The names of the tools this server serves itself, which no agent tool may take. */
  static final Set<String> RESERVED =
      Set.of(
          McpManageTools.LIST_PROJECTS,
          McpManageTools.CREATE_PROJECT,
          McpManageTools.CREATE_ENVIRONMENT,
          McpManageTools.SET_VARIABLES,
          McpManageTools.LIST_PLUGINS,
          McpManageTools.INSTALL_PLUGIN,
          McpReadTools.LIST_NODES,
          McpReadTools.GET_NODE,
          McpReadTools.SEARCH_NODES,
          McpComponentTools.GET_COMPONENT_SCHEMA,
          McpValidateTools.VALIDATE_FILE,
          McpExecutionTools.LIST_EXECUTIONS,
          McpExecutionTools.GET_EXECUTION,
          McpExecutionTools.GET_EXECUTION_LOG,
          McpProposeTools.PROPOSE_PIPELINE_CHANGE,
          McpProposeTools.PROPOSE_WORKFLOW_CHANGE,
          McpProposeTools.GET_PROPOSAL,
          McpProposeTools.LIST_PROPOSALS,
          McpFileTools.COMPARE_FILES,
          McpFileTools.GET_TRANSFORM,
          McpFileTools.GET_ACTION,
          McpApplyTools.APPLY_PROPOSAL,
          McpApplyTools.REJECT_PROPOSAL);

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private final List<AgentTools.Loaded> tools;

  private McpAgentTools(List<AgentTools.Loaded> tools) {
    List<AgentTools.Loaded> sorted = new ArrayList<>(tools);
    sorted.sort(Comparator.comparing(AgentTools.Loaded::name));
    this.tools = List.copyOf(sorted);
  }

  /** The agent tools of this plugin. */
  private static List<AgentTools.Loaded> ownTools() {
    return List.of(
        new AgentTools.Loaded(McpGetDocumentationTool.ID, new McpGetDocumentationTool()),
        new AgentTools.Loaded(McpMetadataTools.GET_METADATA_SCHEMA, new McpGetMetadataSchemaTool()),
        new AgentTools.Loaded(
            McpMetadataTools.PROPOSE_METADATA_OBJECT, new McpProposeMetadataObjectTool()));
  }

  /** Only the agent tools of this plugin. */
  public static McpAgentTools own() {
    return new McpAgentTools(ownTools());
  }

  /** The agent tools of this plugin and those of every other plugin in the plugin registry. */
  public static McpAgentTools fromRegistry(ILogChannel log) {
    return of(AgentTools.load(PluginRegistry.getInstance(), log), log);
  }

  /**
   * The agent tools of this plugin and these. A tool that takes the name of one of this server's
   * own tools is left out with an error in the log; the registry's copy of a tool of this plugin is
   * left out without one.
   *
   * @param others the agent tools of other plugins
   * @param log where to log a tool that is left out
   */
  public static McpAgentTools of(Collection<AgentTools.Loaded> others, ILogChannel log) {
    List<AgentTools.Loaded> own = ownTools();
    List<AgentTools.Loaded> tools = new ArrayList<>(own);
    Set<String> names = new HashSet<>();
    own.forEach(tool -> names.add(tool.name()));
    for (AgentTools.Loaded tool : others) {
      boolean ownCopy =
          own.stream()
              .anyMatch(
                  o ->
                      o.name().equals(tool.name())
                          && o.tool().getClass() == tool.tool().getClass());
      if (ownCopy) {
        continue;
      }
      if (RESERVED.contains(tool.name()) || !names.add(tool.name())) {
        log.logError(
            "Agent tool '"
                + tool.name()
                + "' is left out: hop mcp serve already has a tool of that name");
        continue;
      }
      tools.add(tool);
    }
    return new McpAgentTools(tools);
  }

  /** The names of the tools, in the order they are served. */
  public List<String> names() {
    return tools.stream().map(AgentTools.Loaded::name).toList();
  }

  /** The tool of that name, or null. */
  IAgentTool tool(String name) {
    for (AgentTools.Loaded tool : tools) {
      if (tool.name().equals(name)) {
        return tool.tool();
      }
    }
    return null;
  }

  /**
   * The tools of a scope as MCP tools, by name.
   *
   * @param scope the scope
   * @param project whether a project is active: a tool that needs one is left out without it
   * @param redactor what keeps secrets out of the results and errors
   * @param contexts the context of a call, by the name of the tool
   */
  List<SyncToolSpecification> specifications(
      McpJsonMapper jsonMapper,
      AgentToolScope scope,
      boolean project,
      McpRedactor redactor,
      Function<String, IAgentToolContext> contexts) {
    List<SyncToolSpecification> specifications = new ArrayList<>();
    for (AgentTools.Loaded loaded : tools) {
      IAgentTool tool = loaded.tool();
      if (tool.getScope() != scope || (tool.needsProject() && !project)) {
        continue;
      }
      Tool definition =
          Tool.builder()
              .name(loaded.name())
              .description(tool.getDescription())
              .inputSchema(jsonMapper, tool.getInputSchema())
              .annotations(scope == AgentToolScope.READ ? McpTools.READ_ONLY : McpTools.KEEPS_STATE)
              .build();
      specifications.add(
          SyncToolSpecification.builder()
              .tool(definition)
              .callHandler(
                  (exchange, request) ->
                      call(tool, request, redactor, contexts.apply(loaded.name())))
              .build());
    }
    return specifications;
  }

  /**
   * A call of a tool, one at a time, with its result or error redacted and, if need be, wrapped.
   */
  @SuppressWarnings("java:S2445") // the one shared tool instance: its calls run one at a time
  static CallToolResult call(
      IAgentTool tool, CallToolRequest request, McpRedactor redactor, IAgentToolContext context) {
    boolean projectData = tool.returnsProjectData();
    try {
      Map<String, Object> arguments = request.arguments() == null ? Map.of() : request.arguments();
      Object result;
      synchronized (tool) {
        result = tool.call(arguments, context);
      }
      // As JSON reads it: maps, lists, texts, numbers and booleans, so all of it is redacted
      Object redacted = redactor.redactValue(OBJECT_MAPPER.convertValue(result, Object.class));
      String json = OBJECT_MAPPER.writeValueAsString(redacted);
      if (!projectData) {
        return CallToolResult.builder().addTextContent(json).build();
      }
      CallToolResult.Builder builder = CallToolResult.builder().addTextContent(McpTools.wrap(json));
      if (redacted instanceof Map<?, ?>) {
        builder.structuredContent(redacted);
      }
      return builder.build();
    } catch (Exception | LinkageError e) {
      // Without an answer for a class that can't be loaded, the client would wait for one
      String message = redactor.redactXml(McpTools.message(e));
      if (!(e instanceof IllegalArgumentException) && !(e instanceof HopException)) {
        context.getLog().logError("Agent tool failed", e);
      }
      return CallToolResult.builder()
          .addTextContent(projectData ? McpTools.wrap(message) : message)
          .isError(true)
          .build();
    }
  }
}
