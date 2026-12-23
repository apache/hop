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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.Strings;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mcp.harvest.McpIds;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpStoreCapability;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * The tools of the {@code read} scope: list, get and search the nodes a harvest wrote, and validate
 * a file of the active project. They serve the Hop installation and one project, never the other
 * projects that share the store, and every node goes through the {@link McpRedactor} first.
 */
public final class McpReadTools {
  public static final String LIST_NODES = "list_nodes";
  public static final String GET_NODE = "get_node";
  public static final String SEARCH_NODES = "search_nodes";

  static final int DEFAULT_LIST_LIMIT = 200;
  static final int MAX_LIST_LIMIT = 1000;
  static final int DEFAULT_SEARCH_LIMIT = 50;
  static final int MAX_SEARCH_LIMIT = 200;

  private static final String LABEL = "label";
  private static final String NODES = "nodes";
  private static final String DESCRIPTION = "description";

  private final IMcpKnowledgeStoreConnection connection;
  private final String project;
  private final McpRedactor redactor;
  private final IHopMetadataProvider metadataProvider;
  private final McpValidateTools validateTools;

  /**
   * @param connection the store, used by one tool call at a time
   * @param project the project to serve, or null to serve only the Hop installation
   * @param redactor what keeps secrets out
   */
  public McpReadTools(
      IMcpKnowledgeStoreConnection connection, String project, McpRedactor redactor) {
    this(connection, project, redactor, null);
  }

  /**
   * @param connection the store, used by one tool call at a time
   * @param project the project to serve, or null to serve only the Hop installation
   * @param redactor what keeps secrets out
   * @param metadataProvider the metadata whose types get_metadata_schema describes, or null to
   *     leave that tool out
   */
  public McpReadTools(
      IMcpKnowledgeStoreConnection connection,
      String project,
      McpRedactor redactor,
      IHopMetadataProvider metadataProvider) {
    this(connection, project, redactor, metadataProvider, null);
  }

  /**
   * @param connection the store, used by one tool call at a time, or null to leave the tools of the
   *     harvest out
   * @param project the project to serve, or null to serve only the Hop installation
   * @param redactor what keeps secrets out
   * @param metadataProvider the metadata whose types get_metadata_schema describes, or null to
   *     leave that tool out
   * @param validateTools what validates the files of the active project, or null to leave
   *     validate_file out
   */
  public McpReadTools(
      IMcpKnowledgeStoreConnection connection,
      String project,
      McpRedactor redactor,
      IHopMetadataProvider metadataProvider,
      McpValidateTools validateTools) {
    this.connection = connection;
    this.project = project;
    this.redactor = redactor;
    this.metadataProvider = metadataProvider;
    this.validateTools = validateTools;
  }

  /**
   * The tools, as far as the store can answer them: the nodes of the harvest when there is a store,
   * search only for a store that can search, the property keys of the transform and action plugins,
   * the metadata schemas when there is metadata to describe, and validate_file when there is a
   * project whose files it can validate.
   */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    if (connection != null) {
      tools.addAll(harvestSpecifications(jsonMapper));
    }
    tools.add(McpComponentTools.specification(jsonMapper));
    if (metadataProvider != null) {
      tools.add(McpMetadataTools.schemaTool(jsonMapper, metadataProvider));
    }
    if (validateTools != null) {
      tools.add(validateTools.specification(jsonMapper));
    }
    return tools;
  }

  /** The tools that list, get and search the nodes of the harvest. */
  private List<SyncToolSpecification> harvestSpecifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            LIST_NODES,
            "List the nodes with one label. Of the active Hop project: its pipelines, workflows,"
                + " transforms, actions, metadata objects, variable names and the project itself."
                + " Of the Hop installation: the transform, action, metadata, database, VFS and"
                + " variable resolver types. Returns the id, name and description of each node;"
                + " get_node gives the details.",
            """
            {"type": "object",
             "properties": {
               "label": {"type": "string", "enum": %s},
               "offset": {"type": "integer", "minimum": 0, "description": "Skip this many nodes"},
               "limit": {"type": "integer", "minimum": 1, "maximum": %d,
                         "description": "The most nodes to return, %d by default"}},
             "required": ["label"]}
            """
                .formatted(labelsJson(), MAX_LIST_LIMIT, DEFAULT_LIST_LIMIT),
            McpTools.READ_ONLY,
            connection,
            redactor,
            this::listNodes));
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            GET_NODE,
            "Get one node by id: its label, name, description, properties and its edges to and"
                + " from other nodes. Edge types: CONTAINS (a pipeline or workflow and its"
                + " transforms or actions), IS_A (a transform or action and its type), HOP_TO,"
                + " USES (a metadata object), REFERENCES (a pipeline or workflow), USES_VARIABLE,"
                + " DEFINES_VARIABLE and HAS_PARENT (a parent project).",
            """
            {"type": "object",
             "properties": {"id": {"type": "string", "description": "The id of the node"}},
             "required": ["id"]}
            """,
            McpTools.READ_ONLY,
            connection,
            redactor,
            this::getNode));
    if (connection.getCapabilities().contains(McpStoreCapability.SEARCH)) {
      tools.add(
          McpTools.projectSpecification(
              jsonMapper,
              SEARCH_NODES,
              "Find the nodes of the active Hop project and the Hop installation whose name or"
                  + " description contains a text, ignoring case. Returns the id, label, name and"
                  + " description of each node; get_node gives the details.",
              """
              {"type": "object",
               "properties": {
                 "text": {"type": "string", "minLength": 1},
                 "label": {"type": "string", "enum": %s,
                           "description": "Only nodes with this label"},
                 "limit": {"type": "integer", "minimum": 1, "maximum": %d,
                           "description": "The most nodes to return, %d by default"}},
               "required": ["text"]}
              """
                  .formatted(labelsJson(), MAX_SEARCH_LIMIT, DEFAULT_SEARCH_LIMIT),
              McpTools.READ_ONLY,
              connection,
              redactor,
              this::searchNodes));
    }
    return tools;
  }

  Map<String, Object> listNodes(Map<String, Object> arguments) throws HopException {
    String label = label(arguments, true);
    int offset = Math.max(0, McpTools.integer(arguments, "offset", 0));
    int limit =
        Math.clamp(McpTools.integer(arguments, "limit", DEFAULT_LIST_LIMIT), 1, MAX_LIST_LIMIT);
    List<HarvestNode> nodes;
    if (McpIds.RUNTIME_LABELS.contains(label)) {
      nodes = connection.findNodes(null, label);
    } else {
      nodes = project == null ? List.of() : connection.findNodes(project, label);
    }
    List<Map<String, Object>> summaries = new ArrayList<>();
    int from = Math.min(offset, nodes.size());
    int to = from + Math.min(limit, nodes.size() - from);
    for (HarvestNode node : nodes.subList(from, to)) {
      summaries.add(summary(redactor.redact(node), false));
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(LABEL, label);
    result.put("total", nodes.size());
    result.put("offset", offset);
    result.put(NODES, summaries);
    return result;
  }

  Map<String, Object> getNode(Map<String, Object> arguments) throws HopException {
    String id = McpTools.text(arguments, "id");
    HarvestNode node = connection.getNode(id);
    if (node == null || !isServed(node)) {
      throw new HopException("There is no node with id '" + id + "'");
    }
    node = redactor.redact(node);
    Map<String, Object> result = summary(node, true);
    if (node.project() != null) {
      result.put("project", node.project());
    }
    if (!node.properties().isEmpty()) {
      result.put("properties", node.properties());
    }
    List<Map<String, String>> edges = new ArrayList<>();
    for (HarvestEdge edge : connection.getEdges(id)) {
      if (isServed(edge.fromId()) && isServed(edge.toId())) {
        Map<String, String> served = new LinkedHashMap<>();
        served.put("from", edge.fromId());
        served.put("type", edge.type());
        served.put("to", edge.toId());
        edges.add(served);
      }
    }
    result.put("edges", edges);
    return result;
  }

  Map<String, Object> searchNodes(Map<String, Object> arguments) throws HopException {
    String text = McpTools.text(arguments, "text");
    String label = label(arguments, false);
    int limit =
        Math.clamp(McpTools.integer(arguments, "limit", DEFAULT_SEARCH_LIMIT), 1, MAX_SEARCH_LIMIT);
    List<HarvestNode> nodes = new ArrayList<>();
    if (project != null && (label == null || McpIds.PROJECT_LABELS.contains(label))) {
      nodes.addAll(connection.searchNodes(project, text, label, limit));
    }
    if (nodes.size() < limit && (label == null || McpIds.RUNTIME_LABELS.contains(label))) {
      nodes.addAll(connection.searchNodes(null, text, label, limit - nodes.size()));
    }
    List<Map<String, Object>> summaries = new ArrayList<>();
    for (HarvestNode node : nodes) {
      HarvestNode served = redactor.redact(node);
      // A node found by text that was redacted would tell what the redacted text contains.
      if (Strings.CI.contains(served.name(), text)
          || Strings.CI.contains(served.textContent(), text)) {
        summaries.add(summary(served, true));
      }
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("text", text);
    result.put(NODES, summaries);
    return result;
  }

  private boolean isServed(HarvestNode node) {
    return node.project() == null
        ? McpIds.isRuntimeNode(node.id())
        : node.project().equals(project);
  }

  private boolean isServed(String id) {
    return McpIds.isRuntimeNode(id) || McpIds.isProjectNode(id, project);
  }

  private static Map<String, Object> summary(HarvestNode node, boolean withLabel) {
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("id", node.id());
    if (withLabel) {
      summary.put(LABEL, node.label());
    }
    summary.put("name", node.name());
    if (node.textContent() != null) {
      summary.put(DESCRIPTION, node.textContent());
    }
    return summary;
  }

  private static String label(Map<String, Object> arguments, boolean required) {
    Object value = arguments.get(LABEL);
    if (value == null && !required) {
      return null;
    }
    String label = value == null ? null : value.toString();
    if (!McpIds.PROJECT_LABELS.contains(label) && !McpIds.RUNTIME_LABELS.contains(label)) {
      throw new IllegalArgumentException("Unknown label '" + label + "'");
    }
    return label;
  }

  private static String labelsJson() {
    List<String> labels = new ArrayList<>(McpIds.PROJECT_LABELS);
    labels.addAll(McpIds.RUNTIME_LABELS);
    StringBuilder json = new StringBuilder("[");
    for (String label : labels) {
      json.append(json.length() > 1 ? "," : "").append('"').append(label).append('"');
    }
    return json.append(']').toString();
  }
}
