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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.Strings;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.harvest.McpIds;
import org.apache.hop.mcp.harvest.ProjectHarvester;
import org.apache.hop.mcp.harvest.TableFinder;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpStoreCapability;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * The tools of the {@code read} scope: list, get and search the nodes a harvest wrote, validate a
 * file of the active project, and list and get its executions. They serve the Hop installation and
 * one project, never the other projects that share the store, and every node goes through the
 * {@link McpRedactor} first.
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
  static final String OTHER_LABELS = "otherLabels";
  static final String HARVESTED_AT = "harvestedAt";
  static final String FILE = "file";
  static final String STATUS = "status";
  static final String STATUS_UNCHANGED = "unchanged";
  static final String STATUS_CHANGED = "changed";
  static final String STATUS_GONE = "gone";
  static final String UNKNOWN_TABLES = "unknownTables";

  private final IMcpKnowledgeStoreConnection connection;
  private final String project;
  private final McpRedactor redactor;
  private final IHopMetadataProvider metadataProvider;
  private final McpValidateTools validateTools;

  /** list_executions and get_execution, or null without a project. */
  private final McpExecutionTools executionTools;

  /** The agent tools of the read scope are served among these. */
  private final McpAgentTools agentTools;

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
   *     validate_file and the tools of executions out. get_node compares the files it finds with
   *     the harvest: without it, get_node doesn't tell whether a file changed since.
   */
  public McpReadTools(
      IMcpKnowledgeStoreConnection connection,
      String project,
      McpRedactor redactor,
      IHopMetadataProvider metadataProvider,
      McpValidateTools validateTools) {
    this(connection, project, redactor, metadataProvider, validateTools, McpAgentTools.own());
  }

  /**
   * @param connection the store, used by one tool call at a time, or null to leave the tools of the
   *     harvest out
   * @param project the project to serve, or null to serve only the Hop installation
   * @param redactor what keeps secrets out
   * @param metadataProvider the metadata of the project, or null to leave the agent tools out, such
   *     as get_metadata_schema
   * @param validateTools what validates the files of the active project, or null to leave
   *     validate_file, the tools of executions and the agent tools that need a project out
   * @param agentTools the agent tools to serve: those of the read scope are served among these
   */
  public McpReadTools(
      IMcpKnowledgeStoreConnection connection,
      String project,
      McpRedactor redactor,
      IHopMetadataProvider metadataProvider,
      McpValidateTools validateTools,
      McpAgentTools agentTools) {
    this.agentTools = agentTools;
    this.connection = connection;
    this.project = project;
    this.redactor = redactor;
    this.metadataProvider = metadataProvider;
    this.validateTools = validateTools;
    this.executionTools =
        validateTools == null || metadataProvider == null
            ? null
            : new McpExecutionTools(
                validateTools.projectHome(),
                validateTools.excludedFiles(),
                validateTools.variables(),
                metadataProvider,
                redactor);
  }

  /**
   * The tools, as far as the store can answer them: the nodes of the harvest when there is a store,
   * search only for a store that can search, the property keys of the transform and action plugins,
   * the metadata schemas when there is metadata to describe, and validate_file, list_executions and
   * get_execution when there is a project they can be about.
   */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    if (connection != null) {
      tools.addAll(harvestSpecifications(jsonMapper));
    }
    tools.add(McpComponentTools.specification(jsonMapper));
    if (metadataProvider != null) {
      tools.addAll(
          agentTools.specifications(
              jsonMapper,
              AgentToolScope.READ,
              validateTools != null,
              redactor,
              this::agentContext));
    }
    if (validateTools != null) {
      tools.add(validateTools.specification(jsonMapper));
    }
    if (executionTools != null) {
      tools.addAll(executionTools.readSpecifications(jsonMapper));
    }
    return tools;
  }

  /** What an agent tool of the read scope gets for a call. */
  private IAgentToolContext agentContext(String toolId) {
    return validateTools == null
        ? new McpAgentToolContext(
            toolId, project, null, null, new Variables(), redactor, metadataProvider, null)
        : new McpAgentToolContext(
            toolId,
            project,
            validateTools.projectHome(),
            validateTools.excludedFiles(),
            validateTools.variables(),
            redactor,
            metadataProvider,
            null);
  }

  /** The tools that list, get and search the nodes of the harvest. */
  private List<SyncToolSpecification> harvestSpecifications(McpJsonMapper jsonMapper) {
    List<SyncToolSpecification> tools = new ArrayList<>();
    tools.add(
        McpTools.projectSpecification(
            jsonMapper,
            LIST_NODES,
            "List the nodes with one label. Of the active Hop project: its pipelines, workflows,"
                + " transforms, actions, metadata objects, variable names, the database tables it"
                + " uses and the project itself."
                + " Of the Hop installation: the transform, action, metadata, database, VFS and"
                + " variable resolver types. Returns the id, name and description of each node,"
                + " and when the harvest wrote it (harvestedAt); get_node gives the details.",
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
                + " DEFINES_VARIABLE, HAS_PARENT (a parent project), READS and WRITES (a database"
                + " table) and USES_TABLE (a table it uses in another way, such as to check that it"
                + " exists). A table with the name ? stands for the tables of its connection that"
                + " the harvest can't tell, such as one that a field names: unknownTables of"
                + " another table points to it, as what it names may use that table too."
                + " harvestedAt says when the"
                + " harvest wrote the node. For a pipeline or workflow, and a transform or action"
                + " in one, file says whether the file is unchanged, changed or gone since that"
                + " harvest: when it changed or is gone, the node may be out of date, and running"
                + " 'hop mcp harvest' updates it.",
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
                  + " description of each node, and when the harvest wrote it (harvestedAt);"
                  + " get_node gives the details. It doesn't search what a pipeline or workflow"
                  + " uses: to find what uses a variable, a metadata object, a database table, a"
                  + " pipeline or a workflow, search for that by its own name, a pipeline or"
                  + " workflow without the .hpl or .hwf extension, and follow its edges with"
                  + " get_node. Data files,"
                  + " such as a CSV file, aren't nodes: finding nothing doesn't mean that nothing"
                  + " uses the file. When nothing with the label is found, otherLabels says how"
                  + " many nodes with other labels match.",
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
    List<HarvestNode> page = nodes.subList(from, to);
    Map<String, Instant> times = harvestTimes(page);
    for (HarvestNode node : page) {
      summaries.add(summary(redactor.redact(node), false, times.get(node.sourceId())));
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
    List<HarvestEdge> stored = connection.getEdges(id);
    Map<String, Object> file = fileStatus(node, stored);
    Instant harvestedAt = harvestTimes(List.of(node)).get(node.sourceId());
    node = redactor.redact(node);
    Map<String, Object> result = summary(node, true, harvestedAt);
    if (node.project() != null) {
      result.put("project", node.project());
    }
    Map<String, String> properties = new LinkedHashMap<>(node.properties());
    // Compared for the agent: file says what it found
    properties.remove(ProjectHarvester.PROPERTY_FILE_HASH);
    if (!properties.isEmpty()) {
      result.put("properties", properties);
    }
    if (file != null) {
      result.put(FILE, file);
    }
    List<Map<String, String>> edges = new ArrayList<>();
    for (HarvestEdge edge : stored) {
      if (isServed(edge.fromId()) && isServed(edge.toId())) {
        Map<String, String> served = new LinkedHashMap<>();
        served.put("from", edge.fromId());
        served.put("type", edge.type());
        served.put("to", edge.toId());
        edges.add(served);
      }
    }
    result.put("edges", edges);
    if (McpIds.LABEL_TABLE.equals(node.label()) && !TableFinder.UNKNOWN.equals(node.name())) {
      putUnknownTables(
          result,
          "What this names uses tables of the same connection that the harvest can't tell: it may"
              + " use this table too",
          List.of(
              McpIds.tableNode(
                  node.project(),
                  properties.get(ProjectHarvester.PROPERTY_CONNECTION),
                  TableFinder.UNKNOWN)));
    }
    return result;
  }

  /**
   * Tell which nodes stand for tables that aren't known. Without it, an agent takes the uses of a
   * table that it finds for all there are.
   *
   * @param ids the nodes, as far as the store has them
   */
  private void putUnknownTables(Map<String, Object> result, String message, List<String> ids)
      throws HopException {
    List<Map<String, Object>> unknown = new ArrayList<>();
    for (String id : ids) {
      if (connection.getNode(id) != null) {
        Map<String, Object> table = new LinkedHashMap<>();
        table.put("id", id);
        table.put("uses", connection.getEdges(id).size());
        unknown.add(table);
      }
    }
    if (!unknown.isEmpty()) {
      Map<String, Object> tables = new LinkedHashMap<>();
      tables.put("message", message);
      tables.put(NODES, unknown);
      result.put(UNKNOWN_TABLES, tables);
    }
  }

  Map<String, Object> searchNodes(Map<String, Object> arguments) throws HopException {
    String text = McpTools.text(arguments, "text");
    String label = label(arguments, false);
    int limit =
        Math.clamp(McpTools.integer(arguments, "limit", DEFAULT_SEARCH_LIMIT), 1, MAX_SEARCH_LIMIT);
    List<Map<String, Object>> summaries = matches(text, label, limit);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("text", text);
    result.put(NODES, summaries);
    if (summaries.isEmpty() && label != null) {
      Map<String, Integer> others = otherLabels(text, label);
      if (!others.isEmpty()) {
        result.put(OTHER_LABELS, others);
        result.put(
            "message",
            "No node with label '"
                + label
                + "' has this text in its name or description, but nodes with other labels do."
                + " Search for them without the label or with one of these: get_node on a match"
                + " shows its edges, such as what uses it");
      }
      if (McpIds.LABEL_TABLE.equals(label) && project != null) {
        putUnknownTables(
            result,
            "These stand for tables that the harvest can't tell, such as one that a field names:"
                + " get_node shows what uses them",
            connection.findNodes(project, McpIds.LABEL_TABLE).stream()
                .filter(node -> TableFinder.UNKNOWN.equals(node.name()))
                .map(HarvestNode::id)
                .toList());
      }
    }
    return result;
  }

  /** The nodes that match as they are served: after redaction, up to the limit. */
  private List<Map<String, Object>> matches(String text, String label, int limit)
      throws HopException {
    List<HarvestNode> stored = storedMatches(text, label, limit);
    List<Map<String, Object>> served = servedMatches(stored, text);
    if (served.size() < limit && stored.size() >= limit && limit < MAX_SEARCH_LIMIT) {
      // Matches that redaction drops took the place of others: look further for those
      served = servedMatches(storedMatches(text, label, MAX_SEARCH_LIMIT), text);
    }
    return served.subList(0, Math.min(limit, served.size()));
  }

  private List<HarvestNode> storedMatches(String text, String label, int limit)
      throws HopException {
    List<HarvestNode> nodes = new ArrayList<>();
    if (project != null && (label == null || McpIds.PROJECT_LABELS.contains(label))) {
      nodes.addAll(connection.searchNodes(project, text, label, limit));
    }
    if (nodes.size() < limit && (label == null || McpIds.RUNTIME_LABELS.contains(label))) {
      nodes.addAll(connection.searchNodes(null, text, label, limit - nodes.size()));
    }
    return nodes;
  }

  private List<Map<String, Object>> servedMatches(List<HarvestNode> nodes, String text)
      throws HopException {
    List<Map<String, Object>> summaries = new ArrayList<>();
    Map<String, Instant> times = harvestTimes(nodes);
    for (HarvestNode node : nodes) {
      HarvestNode served = redactor.redact(node);
      // A node found by text that was redacted would tell what the redacted text contains.
      if (Strings.CI.contains(served.name(), text)
          || Strings.CI.contains(served.textContent(), text)) {
        summaries.add(summary(served, true, times.get(node.sourceId())));
      }
    }
    return summaries;
  }

  /**
   * How many nodes with each other label match, {@link #MAX_SEARCH_LIMIT} at most. Without it, an
   * agent that looks for the pipelines that use a variable by the name of the variable takes an
   * empty result for an answer.
   */
  private Map<String, Integer> otherLabels(String text, String label) throws HopException {
    Map<String, Integer> others = new LinkedHashMap<>();
    for (String other : labels()) {
      if (!other.equals(label)) {
        int count = matches(text, other, MAX_SEARCH_LIMIT).size();
        if (count > 0) {
          others.put(other, count);
        }
      }
    }
    return others;
  }

  private Map<String, Instant> harvestTimes(Collection<HarvestNode> nodes) throws HopException {
    List<String> sourceIds = new ArrayList<>();
    for (HarvestNode node : nodes) {
      if (node.sourceId() != null) {
        sourceIds.add(node.sourceId());
      }
    }
    return sourceIds.isEmpty() ? Map.of() : connection.getHarvestTimes(sourceIds);
  }

  /**
   * How the file of a pipeline or workflow node, or of the transform or action node it contains,
   * compares with the harvest: null when there is no such file, no project to find it in, or the
   * harvest kept no hash of it (a store harvested by an older Hop).
   */
  private Map<String, Object> fileStatus(HarvestNode node, List<HarvestEdge> edges)
      throws HopException {
    if (validateTools == null || project == null || !project.equals(node.project())) {
      return null;
    }
    HarvestNode fileNode = null;
    if (McpIds.LABEL_PIPELINE.equals(node.label()) || McpIds.LABEL_WORKFLOW.equals(node.label())) {
      fileNode = node;
    } else if (McpIds.LABEL_TRANSFORM.equals(node.label())
        || McpIds.LABEL_ACTION.equals(node.label())) {
      for (HarvestEdge edge : edges) {
        if (McpIds.EDGE_CONTAINS.equals(edge.type()) && node.id().equals(edge.toId())) {
          fileNode = connection.getNode(edge.fromId());
          break;
        }
      }
    }
    if (fileNode == null || !project.equals(fileNode.project())) {
      return null;
    }
    String path = fileNode.properties().get(ProjectHarvester.PROPERTY_PATH);
    String harvestedHash = fileNode.properties().get(ProjectHarvester.PROPERTY_FILE_HASH);
    if (path == null || harvestedHash == null) {
      return null;
    }
    McpProposeTools.ProjectFile file;
    try {
      file = validateTools.projectFile(path);
    } catch (IllegalArgumentException e) {
      // Excluded since the harvest, say: this server doesn't read it
      return null;
    }
    String status;
    try {
      if (!file.file().isFile()) {
        status = STATUS_GONE;
      } else if (harvestedHash.equals(ProjectHarvester.fileHash(file.file()))) {
        status = STATUS_UNCHANGED;
      } else {
        status = STATUS_CHANGED;
      }
    } catch (FileSystemException e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("path", redactor.redact(fileNode).properties().get(ProjectHarvester.PROPERTY_PATH));
    result.put(STATUS, status);
    if (STATUS_CHANGED.equals(status)) {
      result.put(
          "message",
          "The file changed since the harvest: this node may be out of date. Run 'hop mcp"
              + " harvest' to update the knowledge store.");
    } else if (STATUS_GONE.equals(status)) {
      result.put(
          "message",
          "The file is gone since the harvest. Run 'hop mcp harvest' to update the knowledge"
              + " store.");
    }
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

  private static Map<String, Object> summary(
      HarvestNode node, boolean withLabel, Instant harvestedAt) {
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("id", node.id());
    if (withLabel) {
      summary.put(LABEL, node.label());
    }
    summary.put("name", node.name());
    if (node.textContent() != null) {
      summary.put(DESCRIPTION, node.textContent());
    }
    if (harvestedAt != null) {
      summary.put(HARVESTED_AT, harvestedAt.toString());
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

  private static List<String> labels() {
    List<String> labels = new ArrayList<>(McpIds.PROJECT_LABELS);
    labels.addAll(McpIds.RUNTIME_LABELS);
    return labels;
  }

  private static String labelsJson() {
    StringBuilder json = new StringBuilder("[");
    for (String label : labels()) {
      json.append(json.length() > 1 ? "," : "").append('"').append(label).append('"');
    }
    return json.append(']').toString();
  }
}
