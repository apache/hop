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

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;

/** An open knowledge store. Not thread-safe: use one connection per thread. */
public interface IMcpKnowledgeStoreConnection extends AutoCloseable {

  /** Create what the store needs, such as tables, when it isn't there yet. Safe to repeat. */
  void initialize() throws HopException;

  /**
   * The content hash of every source of a project, or of the Hop installation.
   *
   * @param project the project, null for the sources of the Hop installation
   * @return source id to content hash
   */
  Map<String, String> getSourceHashes(String project) throws HopException;

  /**
   * When the sources were last written: by the harvest that found them new or changed. A harvest
   * that finds a source as it was leaves its time alone.
   *
   * @param sourceIds the sources to look up
   * @return source id to harvest time, for the sources the store has and knows the time of. A store
   *     that keeps no times returns an empty map.
   */
  default Map<String, Instant> getHarvestTimes(Collection<String> sourceIds) throws HopException {
    return Map.of();
  }

  /** The projects that have sources in the store. */
  Set<String> getProjects() throws HopException;

  /**
   * Write a harvest in one transaction: replace the given sources (or add the new ones) and remove
   * the sources with the given ids. When anything fails, the store is left as it was.
   */
  void write(List<HarvestSource> replace, Collection<String> delete) throws HopException;

  /**
   * Replace the nodes and edges of a source in one transaction, or add them when the source is new.
   */
  default void replaceSource(HarvestSource source) throws HopException {
    write(List.of(source), List.of());
  }

  /** Remove a source with its nodes and edges. Nothing happens when it isn't there. */
  default void deleteSource(String sourceId) throws HopException {
    write(List.of(), List.of(sourceId));
  }

  /** The node with this id, or null. */
  HarvestNode getNode(String id) throws HopException;

  /** The edges that start or end at the node with this id. */
  List<HarvestEdge> getEdges(String nodeId) throws HopException;

  /**
   * The nodes with a label, in one project or in the Hop installation.
   *
   * @param project the project, null for the nodes the Hop installation provides
   * @param label the label, for example {@code pipeline}
   * @return the nodes, ordered by id
   */
  List<HarvestNode> findNodes(String project, String label) throws HopException;

  /** What this store can do beyond reading nodes and edges. None by default. */
  default Set<McpStoreCapability> getCapabilities() {
    return Set.of();
  }

  /**
   * The nodes whose name or description contains a text, ignoring the case of at least ASCII
   * letters. Only for a store with {@link McpStoreCapability#SEARCH}.
   *
   * @param project the project, null for the nodes the Hop installation provides
   * @param text the text to look for
   * @param label only nodes with this label, or null for any label
   * @param limit the most nodes to return
   * @return the nodes, ordered by id
   * @throws HopException when the store can't search
   */
  default List<HarvestNode> searchNodes(String project, String text, String label, int limit)
      throws HopException {
    throw new HopException("This knowledge store can't search");
  }

  @Override
  void close() throws HopException;
}
