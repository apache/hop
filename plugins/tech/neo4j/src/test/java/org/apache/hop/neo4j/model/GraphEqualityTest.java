/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.neo4j.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.HashSet;
import java.util.List;
import org.apache.hop.neo4j.core.data.GraphData;
import org.apache.hop.neo4j.core.data.GraphNodeData;
import org.apache.hop.neo4j.core.data.GraphRelationshipData;
import org.junit.jupiter.api.Test;

/** Graph model and graph data objects that are equal must hash alike, to work in sets and maps. */
class GraphEqualityTest {

  @Test
  void nodesWithTheSameNameInAnotherCase() {
    GraphNode first = new GraphNode();
    first.setName("Customer");
    GraphNode second = new GraphNode();
    second.setName("CUSTOMER");

    assertOneEntry(first, second);
  }

  @Test
  void relationshipsWithTheSameNameInAnotherCase() {
    GraphRelationship first = new GraphRelationship();
    first.setName("Bought");
    GraphRelationship second = new GraphRelationship();
    second.setName("bought");

    assertOneEntry(first, second);
  }

  @Test
  void modelsWithTheSameNameInAnotherCase() {
    GraphModel first = new GraphModel();
    first.setName("Sales");
    GraphModel second = new GraphModel();
    second.setName("SALES");

    assertOneEntry(first, second);
  }

  @Test
  void nodeDataWithTheSameId() {
    assertOneEntry(new GraphNodeData("n1"), new GraphNodeData("n1"));
    assertNotEquals(new GraphNodeData("n1"), new GraphNodeData("n2"));
  }

  @Test
  void relationshipDataWithTheSameIdInAnotherCase() {
    GraphRelationshipData first = new GraphRelationshipData();
    first.setId("Rel-1");
    GraphRelationshipData second = new GraphRelationshipData();
    second.setId("rel-1");

    assertOneEntry(first, second);
  }

  @Test
  void graphDataIsOnlyEqualToItselfAndNeverThrows() {
    GraphData graph = new GraphData();

    assertEquals(graph, graph);
    // This used to throw "equals() not yet implemented on GraphData".
    assertNotEquals(graph, new GraphData());
    assertEquals(2, new HashSet<>(List.of(graph, new GraphData())).size());
  }

  private static void assertOneEntry(Object first, Object second) {
    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    assertEquals(1, new HashSet<>(List.of(first, second)).size());
  }
}
