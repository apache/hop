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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Everything one source contributes to the store: a pipeline file, a metadata object, a transform
 * plugin. A harvest replaces a source as a whole, and skips it when its content hash is the one the
 * store already has.
 *
 * @param sourceId unique in the store, for example {@code project:my-project:file:etl/load.hpl}
 * @param project the project the source belongs to, null for the Hop installation
 * @param nodes the nodes of this source
 * @param edges the edges starting from those nodes
 */
public record HarvestSource(
    String sourceId, String project, List<HarvestNode> nodes, List<HarvestEdge> edges) {

  public HarvestSource {
    nodes = List.copyOf(nodes);
    edges = List.copyOf(edges);
  }

  /** A source of the Hop installation, of no project. */
  public HarvestSource(String sourceId, List<HarvestNode> nodes, List<HarvestEdge> edges) {
    this(sourceId, null, nodes, edges);
  }

  /**
   * A hash of what this source puts in the store, the same for the same nodes and edges in any
   * order.
   */
  public String contentHash() {
    StringBuilder content =
        new StringBuilder(sourceId).append('\u0000').append(project).append('\n');
    List<HarvestNode> sortedNodes = new ArrayList<>(nodes);
    sortedNodes.sort(Comparator.comparing(HarvestNode::id));
    for (HarvestNode node : sortedNodes) {
      content
          .append("N\u0000")
          .append(node.id())
          .append('\u0000')
          .append(node.project())
          .append('\u0000')
          .append(node.label())
          .append('\u0000')
          .append(node.name())
          .append('\u0000')
          .append(node.textContent());
      for (Map.Entry<String, String> property : new TreeMap<>(node.properties()).entrySet()) {
        content.append('\u0000').append(property.getKey()).append('=').append(property.getValue());
      }
      content.append('\n');
    }
    List<String> sortedEdges = new ArrayList<>();
    for (HarvestEdge edge : edges) {
      sortedEdges.add(edge.fromId() + '\u0000' + edge.type() + '\u0000' + edge.toId());
    }
    sortedEdges.sort(Comparator.naturalOrder());
    for (String edge : sortedEdges) {
      content.append("E\u0000").append(edge).append('\n');
    }
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return HexFormat.of()
          .formatHex(digest.digest(content.toString().getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }
}
