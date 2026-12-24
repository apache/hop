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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.agent.plugin.AgentToolPluginType;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;

/** Finds the agent tools in the plugin registry, for a host to serve. */
public final class AgentTools {

  /** What a tool may be named: as MCP clients take tool names. */
  public static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]{1,64}");

  private static final ObjectMapper MAPPER = HopJson.newMapper();

  /**
   * A tool and its name.
   *
   * @param name the name an agent calls it by: its plugin id
   * @param tool the tool
   */
  public record Loaded(String name, IAgentTool tool) {}

  private AgentTools() {}

  /**
   * One instance of every agent tool in the registry, ordered by name. A tool that can't be loaded,
   * or whose name, description, input schema or scope isn't usable, is left out with an error in
   * the log.
   *
   * @param registry the plugin registry
   * @param log where to log a tool that is left out
   * @return the tools
   */
  public static List<Loaded> load(PluginRegistry registry, ILogChannel log) {
    List<Loaded> tools = new ArrayList<>();
    List<IPlugin> plugins = registry.getPlugins(AgentToolPluginType.class);
    for (IPlugin plugin : plugins) {
      String name = plugin.getIds()[0];
      try {
        IAgentTool tool = registry.loadClass(plugin, IAgentTool.class);
        String problem = problem(name, tool);
        if (problem == null) {
          tools.add(new Loaded(name, tool));
        } else {
          log.logError("Agent tool '" + name + "' is left out: " + problem);
        }
      } catch (Exception | LinkageError e) {
        log.logError("Agent tool '" + name + "' is left out: it can't be loaded", e);
      }
    }
    tools.sort(Comparator.comparing(Loaded::name));
    return tools;
  }

  /** What makes a tool unusable, or null when it can be served. */
  static String problem(String name, IAgentTool tool) {
    if (name == null || !NAME.matcher(name).matches()) {
      return "its id is not letters, digits, underscores and hyphens, at most 64";
    }
    if (tool == null) {
      return "it is not an IAgentTool";
    }
    if (tool.getScope() == null) {
      return "it has no scope";
    }
    if (StringUtils.isBlank(tool.getDescription())) {
      return "it has no description";
    }
    String schema = tool.getInputSchema();
    try {
      JsonNode node = schema == null ? null : MAPPER.readTree(schema);
      if (node == null || !node.isObject() || !"object".equals(node.path("type").asText())) {
        return "its input schema is not a JSON Schema of type object";
      }
    } catch (Exception e) {
      return "its input schema is not JSON: " + e.getMessage();
    }
    return null;
  }
}
