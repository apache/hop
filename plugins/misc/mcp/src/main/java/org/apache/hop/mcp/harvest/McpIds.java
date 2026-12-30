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

package org.apache.hop.mcp.harvest;

import java.util.List;

/** Builds the ids of nodes and sources, so that every harvester names things the same way. */
public final class McpIds {
  public static final String RUNTIME_PREFIX = "runtime:";

  public static final String LABEL_PROJECT = "project";
  public static final String LABEL_PIPELINE = "pipeline";
  public static final String LABEL_WORKFLOW = "workflow";
  public static final String LABEL_TRANSFORM = "transform";
  public static final String LABEL_ACTION = "action";
  public static final String LABEL_METADATA = "metadata";
  public static final String LABEL_VARIABLE = "variable";
  public static final String LABEL_TABLE = "table";

  public static final String LABEL_TRANSFORM_TYPE = "transform-type";
  public static final String LABEL_ACTION_TYPE = "action-type";
  public static final String LABEL_METADATA_TYPE = "metadata-type";
  public static final String LABEL_DATABASE_TYPE = "database-type";
  public static final String LABEL_VFS_TYPE = "vfs-type";
  public static final String LABEL_VARIABLE_RESOLVER_TYPE = "variable-resolver-type";

  public static final String EDGE_CONTAINS = "CONTAINS";
  public static final String EDGE_IS_A = "IS_A";
  public static final String EDGE_HOP_TO = "HOP_TO";
  public static final String EDGE_USES = "USES";
  public static final String EDGE_REFERENCES = "REFERENCES";
  public static final String EDGE_USES_VARIABLE = "USES_VARIABLE";
  public static final String EDGE_DEFINES_VARIABLE = "DEFINES_VARIABLE";
  public static final String EDGE_HAS_PARENT = "HAS_PARENT";

  /** From a transform or action to a table it reads rows of. */
  public static final String EDGE_READS = "READS";

  /** From a transform or action to a table it writes, changes or deletes rows of. */
  public static final String EDGE_WRITES = "WRITES";

  /** From a transform or action to a table it uses in another way, or in one that isn't known. */
  public static final String EDGE_USES_TABLE = "USES_TABLE";

  /** The labels of the nodes of a project. */
  public static final List<String> PROJECT_LABELS =
      List.of(
          LABEL_PROJECT,
          LABEL_PIPELINE,
          LABEL_WORKFLOW,
          LABEL_TRANSFORM,
          LABEL_ACTION,
          LABEL_METADATA,
          LABEL_VARIABLE,
          LABEL_TABLE);

  /** The labels of the nodes the Hop installation provides. */
  public static final List<String> RUNTIME_LABELS =
      List.of(
          LABEL_TRANSFORM_TYPE,
          LABEL_ACTION_TYPE,
          LABEL_METADATA_TYPE,
          LABEL_DATABASE_TYPE,
          LABEL_VFS_TYPE,
          LABEL_VARIABLE_RESOLVER_TYPE);

  private McpIds() {}

  /** Whether a node id is of a type that the Hop installation provides. */
  public static boolean isRuntimeNode(String id) {
    int colon = id == null ? -1 : id.indexOf(':');
    return colon > 0 && RUNTIME_LABELS.contains(id.substring(0, colon));
  }

  /** Whether a node id is of a node of this project. */
  public static boolean isProjectNode(String id, String project) {
    int colon = id == null || project == null ? -1 : id.indexOf(':');
    if (colon <= 0 || !PROJECT_LABELS.contains(id.substring(0, colon))) {
      return false;
    }
    String rest = id.substring(colon + 1);
    String escaped = escape(project);
    return rest.equals(escaped) || rest.startsWith(escaped + ":");
  }

  /**
   * A name as one part of an id: {@code %}, {@code :}, {@code #} and {@code /} are written as
   * {@code %25}, {@code %3A}, {@code %23} and {@code %2F}, so that the parts of an id can't run
   * into each other. Projects {@code sales} and {@code sales:eu} then never share a prefix.
   */
  public static String escape(String name) {
    return escapePath(name).replace("/", "%2F");
  }

  /** A relative path as one part of an id: as {@link #escape(String)}, keeping the slashes. */
  public static String escapePath(String path) {
    if (path == null) {
      return "";
    }
    return path.replace("%", "%25").replace(":", "%3A").replace("#", "%23");
  }

  /** A type that the Hop installation provides, such as a transform plugin. */
  public static String runtimeNode(String label, String pluginId) {
    return label + ":" + escape(pluginId);
  }

  public static String runtimeSource(String label, String pluginId) {
    return RUNTIME_PREFIX + label + ":" + escape(pluginId);
  }

  /** All the sources of one project start with this. */
  public static String projectPrefix(String project) {
    return "project:" + escape(project) + ":";
  }

  public static String projectNode(String project) {
    return "project:" + escape(project);
  }

  public static String projectSource(String project) {
    return projectPrefix(project) + "project";
  }

  public static String variablesSource(String project) {
    return projectPrefix(project) + "variables";
  }

  public static String tablesSource(String project) {
    return projectPrefix(project) + "tables";
  }

  public static String fileSource(String project, String relativePath) {
    return projectPrefix(project) + "file:" + escapePath(relativePath);
  }

  /** The sources of the objects of one metadata type of a project start with this. */
  public static String metadataTypeSourcePrefix(String project, String key) {
    return projectPrefix(project) + "metadata:" + escape(key) + "/";
  }

  public static String metadataSource(String project, String key, String name) {
    return metadataTypeSourcePrefix(project, key) + escape(name);
  }

  /** A pipeline or workflow file, by its path relative to the project home. */
  public static String fileNode(String label, String project, String relativePath) {
    return label + ":" + escape(project) + ":" + escapePath(relativePath);
  }

  /** A transform in a pipeline or an action in a workflow. */
  public static String partNode(String label, String project, String relativePath, String name) {
    return label + ":" + escape(project) + ":" + escapePath(relativePath) + "#" + escape(name);
  }

  public static String metadataNode(String project, String key, String name) {
    return LABEL_METADATA + ":" + escape(project) + ":" + escape(key) + "/" + escape(name);
  }

  public static String variableNode(String project, String name) {
    return LABEL_VARIABLE + ":" + escape(project) + ":" + escape(name);
  }

  /** A database table, by the connection it is reached with and its name, schema included. */
  public static String tableNode(String project, String connection, String table) {
    return LABEL_TABLE + ":" + escape(project) + ":" + escape(connection) + "/" + escape(table);
  }
}
