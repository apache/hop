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

  private McpIds() {}

  /** A type that the Hop installation provides, such as a transform plugin. */
  public static String runtimeNode(String label, String pluginId) {
    return label + ":" + pluginId;
  }

  public static String runtimeSource(String label, String pluginId) {
    return RUNTIME_PREFIX + label + ":" + pluginId;
  }

  /** All the sources of one project start with this. */
  public static String projectPrefix(String project) {
    return "project:" + project + ":";
  }

  public static String projectNode(String project) {
    return "project:" + project;
  }

  public static String projectSource(String project) {
    return projectPrefix(project) + "project";
  }

  public static String variablesSource(String project) {
    return projectPrefix(project) + "variables";
  }

  public static String fileSource(String project, String relativePath) {
    return projectPrefix(project) + "file:" + relativePath;
  }

  public static String metadataSource(String project, String key, String name) {
    return projectPrefix(project) + "metadata:" + key + "/" + name;
  }

  /** A pipeline or workflow file, by its path relative to the project home. */
  public static String fileNode(String label, String project, String relativePath) {
    return label + ":" + project + ":" + relativePath;
  }

  /** A transform in a pipeline or an action in a workflow. */
  public static String partNode(String label, String project, String relativePath, String name) {
    return label + ":" + project + ":" + relativePath + "#" + name;
  }

  public static String metadataNode(String project, String key, String name) {
    return LABEL_METADATA + ":" + project + ":" + key + "/" + name;
  }

  public static String variableNode(String project, String name) {
    return LABEL_VARIABLE + ":" + project + ":" + name;
  }
}
