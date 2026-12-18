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

package org.apache.hop.mcp.store;

import java.util.Map;

/**
 * One thing an MCP client can look up: a transform type, a pipeline, a connection, a variable.
 *
 * @param id unique in the store, for example {@code pipeline:my-project:etl/load.hpl}
 * @param project the project the node belongs to, null for what the Hop installation provides
 * @param label what kind of node this is, for example {@code pipeline} or {@code transform-type}
 * @param name the name a person would use for it
 * @param sourceId the harvest source the node came from: replacing a source replaces its nodes
 * @param properties extra facts, never a password or the value of a variable
 * @param textContent text to search on, such as a description, may be null
 */
public record HarvestNode(
    String id,
    String project,
    String label,
    String name,
    String sourceId,
    Map<String, String> properties,
    String textContent) {

  public HarvestNode {
    properties = properties == null ? Map.of() : Map.copyOf(properties);
  }
}
