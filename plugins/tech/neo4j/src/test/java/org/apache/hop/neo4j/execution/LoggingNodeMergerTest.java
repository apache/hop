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

package org.apache.hop.neo4j.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.graph.IGraphTransaction;
import org.junit.jupiter.api.Test;

/** The statements which merge the pairs of Execution nodes Hop 2.20 left, issue #9981. */
class LoggingNodeMergerTest {

  @Test
  void aLoggingNodeIsOneTheLocationDidNotRegister() {
    assertEquals(
        "(l.type IS NOT NULL AND l.parentId IS NULL AND l.executorXml IS NULL) ",
        NeoExecutionInfoLocation.loggingNodeCondition("l"));
    assertEquals(
        "(n.type IS NULL OR n.parentId IS NOT NULL OR n.executorXml IS NOT NULL) ",
        NeoExecutionInfoLocation.locationNodeCondition("n"));
  }

  @Test
  void pairsAreReadInTheOrderOfTheirId() {
    String cypher = LoggingNodeMerger.pairIdsCypher();
    assertTrue(cypher.contains("l.id > $after"), cypher);
    assertTrue(cypher.contains("n.id = l.id AND n.type IS NULL"), cypher);
    assertTrue(cypher.endsWith("ORDER BY id LIMIT $limit"), cypher);
  }

  @Test
  void relationshipsMoveToTheLocationNode() {
    assertEquals(
        "UNWIND $ids AS pairId MATCH (l:Execution)-[:EXECUTES]->(o) WHERE l.id = pairId AND "
            + "(l.type IS NOT NULL AND l.parentId IS NULL AND l.executorXml IS NULL) "
            + "MATCH (n:Execution) WHERE n.id = pairId AND n.type IS NULL AND o <> n "
            + "MERGE (n)-[:EXECUTES]->(o) ",
        LoggingNodeMerger.moveRelationshipsCypher("EXECUTES", true));
    String incoming = LoggingNodeMerger.moveRelationshipsCypher("EXECUTES", false);
    assertTrue(incoming.contains("MATCH (o)-[:EXECUTES]->(l:Execution) "), incoming);
    assertTrue(incoming.endsWith("MERGE (o)-[:EXECUTES]->(n) "), incoming);
  }

  @Test
  void theLocationKeepsItsOwnValues() {
    String cypher = LoggingNodeMerger.mergePropertiesAndRemoveCypher();
    assertTrue(
        cypher.contains(
            "WITH n, l, properties(n) AS own, properties(l) AS logged "
                + "DETACH DELETE l SET n += logged SET n += own "),
        cypher);
  }

  @Test
  void relationshipTypesAreQuotedWhenNeeded() {
    assertEquals(
        "EXECUTION_OF_PIPELINE", LoggingNodeMerger.quoteRelationshipType("EXECUTION_OF_PIPELINE"));
    // Graph usage relationships are PERFORMS_ followed by the usage of a Neo4j transform
    assertEquals(
        "`PERFORMS_NODE CREATE`", LoggingNodeMerger.quoteRelationshipType("PERFORMS_NODE CREATE"));
    assertEquals("`a``b`", LoggingNodeMerger.quoteRelationshipType("a`b"));
  }

  @Test
  void aBatchMovesEveryRelationshipTypeBeforeMergingTheProperties() throws Exception {
    List<String> statements = new ArrayList<>();
    IGraphTransaction transaction = mock(IGraphTransaction.class);
    when(transaction.execute(anyString(), anyMap()))
        .thenAnswer(
            invocation -> {
              String statement = invocation.getArgument(0);
              statements.add(statement);
              if (statement.contains("MATCH (l:Execution)-[r]->()")) {
                return List.of(
                    Map.of("relationshipType", "EXECUTION_OF_TRANSFORM"),
                    Map.of("relationshipType", "EXECUTES"));
              }
              if (statement.contains("MATCH ()-[r]->(l:Execution)")) {
                return List.of(Map.of("relationshipType", "EXECUTES"));
              }
              if (statement.contains("AS merged")) {
                return List.of(Map.of("merged", 2L));
              }
              return List.of();
            });

    assertEquals(2L, LoggingNodeMerger.mergeBatch(transaction, List.of("a", "b")));

    assertEquals(6, statements.size(), statements.toString());
    assertTrue(statements.get(1).contains("MERGE (n)-[:EXECUTION_OF_TRANSFORM]->(o)"));
    assertTrue(statements.get(2).contains("MERGE (n)-[:EXECUTES]->(o)"));
    assertTrue(statements.get(4).contains("MERGE (o)-[:EXECUTES]->(n)"));
    assertTrue(statements.get(5).contains("DETACH DELETE l"));
  }
}
