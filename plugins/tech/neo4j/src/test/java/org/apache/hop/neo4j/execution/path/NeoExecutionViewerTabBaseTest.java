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

package org.apache.hop.neo4j.execution.path;

import static org.apache.hop.neo4j.CypherAssertions.assertNoSizeOfPatternExpression;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.neo4j.execution.path.base.NeoExecutionViewerTabBase;
import org.junit.jupiter.api.Test;

class NeoExecutionViewerTabBaseTest {

  @Test
  void lineageCypherIsDirectedAndBoundByChildId() {
    String cypher = NeoExecutionViewerTabBase.buildPathToRootCypher(true);

    assertTrue(cypher.contains("MATCH (child:Execution {id: $executionId })"));
    assertTrue(cypher.contains("[:EXECUTES*]->(child)"));
    assertFalse(cypher.contains("MATCH(top:Execution), (child:Execution"));
    assertNoSizeOfPatternExpression(cypher);
  }

  @Test
  void lineageCypherFindsTheRootByItsMissingParentRelationship() {
    String cypher = NeoExecutionViewerTabBase.buildPathToRootCypher(true);

    // Neo4j logging nodes have no parentId, and shortestPath fails when start and end coincide
    assertTrue(cypher.contains("WHERE NOT ()-[:EXECUTES]->(top)"));
    assertFalse(cypher.contains("parentId IS NULL"));
    assertFalse(cypher.contains("shortestPath"));
  }

  @Test
  void pathCyphersSkipTheNodesOfNeo4jLogging() {
    // Before Hop 2.21 graph logging wrote a second node per execution, which has a type and none
    // of the properties the location registers. Since 2.21 the one node has the type too, see
    // issue #9981.
    //
    String locationNodesOnly =
        "all(n IN nodes(p) WHERE (n.type IS NULL OR n.parentId IS NOT NULL"
            + " OR n.executorXml IS NOT NULL) )";
    assertTrue(NeoExecutionViewerTabBase.buildPathToRootCypher(true).contains(locationNodesOnly));
    assertTrue(NeoExecutionViewerTabBase.buildPathToFailedCypher().contains(locationNodesOnly));
  }

  @Test
  void errorPathCypherUsesALeafPredicateAndBooleanFailed() {
    String cypher = NeoExecutionViewerTabBase.buildPathToFailedCypher();

    assertTrue(cypher.contains("child.failed = true"));
    // A failed execution is a leaf when it executed nothing of the location: graph logging can
    // hang nodes of its own under it (issue #9981).
    assertTrue(
        cypher.contains(
            "AND   size([(child)-[:EXECUTES]->(grandChild:Execution) WHERE (grandChild.type IS NULL"
                + " OR grandChild.parentId IS NOT NULL OR grandChild.executorXml IS NOT NULL)"
                + " | grandChild]) = 0"));
    assertTrue(cypher.contains("[:EXECUTES*]->(child:Execution)"));
    assertNoSizeOfPatternExpression(cypher);
  }

  @Test
  void rootExecutionLineageDoesNotWalkAPath() {
    String cypher = NeoExecutionViewerTabBase.buildPathToRootCypher(false);

    assertTrue(cypher.contains("RETURN e"));
    assertFalse(cypher.contains("shortestPath"));
  }
}
