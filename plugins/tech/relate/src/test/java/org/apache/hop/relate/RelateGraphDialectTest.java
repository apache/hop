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

package org.apache.hop.relate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.GraphConstraintDefinition;
import org.apache.hop.core.graph.GraphConstraintType;
import org.apache.hop.core.graph.GraphDatabaseCapabilities;
import org.apache.hop.core.graph.GraphIndex;
import org.apache.hop.core.graph.GraphIndexDefinition;
import org.apache.hop.core.graph.GraphObjectType;
import org.apache.hop.core.graph.GraphStatement;
import org.apache.hop.core.graph.GraphVectorIndexDefinition;
import org.apache.hop.core.graph.GraphVectorSearchDefinition;
import org.apache.hop.core.graph.GraphVectorSimilarity;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphDialect;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The statements of the Relate dialect, run on the embedded engine: what the Graph index and Graph
 * constraint actions, Graph Output and Graph Vector Search generate is what Relate accepts.
 */
class RelateGraphDialectTest {

  private static final IGraphDialect DIALECT = RelateGraphDialect.INSTANCE;

  @BeforeAll
  static void setUp() throws HopException {
    RelateTestSupport.assumeRelate();
  }

  @Test
  void capabilities() {
    Map<String, Boolean> capabilities = GraphDatabaseCapabilities.getCapabilities(DIALECT);
    assertEquals("RELATE", DIALECT.getId());
    assertTrue(capabilities.get("cypher"));
    assertTrue(capabilities.get("supportingNodeIndexes"));
    assertTrue(capabilities.get("supportingRelationshipIndexes"));
    assertTrue(capabilities.get("supportingVectorIndexes"));
    assertTrue(capabilities.get("supportingVectorSearch"));
    assertTrue(capabilities.get("supportingRelationshipVectorSearch"));
    assertTrue(capabilities.get("supportingConstraints"));
    assertTrue(capabilities.get("supportingShortestPath"));
    assertTrue(capabilities.get("supportingSchemaChangesInTransactions"));
    assertEquals(
        Set.of(
            GraphConstraintType.UNIQUE, GraphConstraintType.NOT_NULL, GraphConstraintType.NODE_KEY),
        DIALECT.getNodeConstraintTypes());
    assertEquals(
        Set.of(GraphConstraintType.UNIQUE, GraphConstraintType.NOT_NULL),
        DIALECT.getRelationshipConstraintTypes());
  }

  @Test
  void statementsCommittingThemselvesNeedAutoCommit() {
    assertTrue(
        DIALECT.isRequiringAutoCommit(
            "MATCH (n) CALL (n) { SET n.done = true } IN TRANSACTIONS OF 100 ROWS"));
    assertTrue(
        DIALECT.isRequiringAutoCommit(
            "UNWIND $rows AS row CALL { WITH row CREATE (:A) } IN TRANSACTIONS"));
    assertFalse(DIALECT.isRequiringAutoCommit("CREATE INDEX i FOR (n:A) ON (n.b)"));
    assertFalse(DIALECT.isRequiringAutoCommit("MATCH (n) CALL (n) { SET n.x = 1 } RETURN n"));
    assertFalse(DIALECT.isRequiringAutoCommit(null));
  }

  /** Every index the Graph index action creates exists afterwards and is gone after the drop. */
  @Test
  void indexesAreCreatedAndDropped() throws Exception {
    List<GraphIndexDefinition> definitions =
        List.of(
            new GraphIndexDefinition(
                "person_name", GraphObjectType.NODE, "Person", List.of("name")),
            new GraphIndexDefinition(
                "person_full_name", GraphObjectType.NODE, "Person", List.of("first", "last")),
            new GraphIndexDefinition(
                "knows_since", GraphObjectType.RELATIONSHIP, "KNOWS", List.of("since")),
            new GraphIndexDefinition(
                "odd name", GraphObjectType.NODE, "Label with spaces", List.of("a`b")));
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      for (GraphIndexDefinition definition : definitions) {
        String create = DIALECT.getCreateIndexStatement(definition);
        connection.execute(create, Map.of());
        // IF NOT EXISTS: creating it again is fine
        connection.execute(create, Map.of());
      }
      List<GraphIndex> indexes = connection.getIndexes();
      for (GraphIndexDefinition definition : definitions) {
        GraphIndex index = find(indexes, definition.name());
        assertEquals(List.of(definition.objectName()), index.labelsOrTypes());
        assertEquals(definition.properties(), index.properties());
        assertEquals(definition.objectType() == GraphObjectType.RELATIONSHIP, index.relationship());
        assertFalse(index.unique());
      }
      for (GraphIndexDefinition definition : definitions) {
        String drop = DIALECT.getDropIndexStatement(definition);
        connection.execute(drop, Map.of());
        // IF EXISTS: dropping it again is fine
        connection.execute(drop, Map.of());
      }
      assertEquals(List.of(), connection.getIndexes());
    }
  }

  /** Every constraint the Graph constraint action creates is enforced, then dropped. */
  @Test
  void constraintsAreEnforcedAndDropped() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      List<GraphConstraintDefinition> definitions = new ArrayList<>();
      definitions.add(constraint("person_id", "Person", GraphConstraintType.UNIQUE, "id"));
      definitions.add(constraint("person_name", "Person", GraphConstraintType.NOT_NULL, "name"));
      definitions.add(
          constraint("person_key", "Person", GraphConstraintType.NODE_KEY, "first", "last"));
      definitions.add(
          constraint("company_pair", "Company", GraphConstraintType.UNIQUE, "country", "vat"));
      definitions.add(
          new GraphConstraintDefinition(
              "works_id",
              GraphObjectType.RELATIONSHIP,
              GraphConstraintType.UNIQUE,
              "WORKS_AT",
              List.of("id")));
      definitions.add(
          new GraphConstraintDefinition(
              "works_role",
              GraphObjectType.RELATIONSHIP,
              GraphConstraintType.NOT_NULL,
              "WORKS_AT",
              List.of("role")));
      for (GraphConstraintDefinition definition : definitions) {
        String create = DIALECT.getCreateConstraintStatement(definition);
        connection.execute(create, Map.of());
        connection.execute(create, Map.of());
      }
      Set<String> names = new TreeSet<>();
      connection
          .execute("SHOW CONSTRAINTS", Map.of())
          .forEach(row -> names.add(row.get("name").toString()));
      assertEquals(
          new TreeSet<>(
              List.of(
                  "person_id",
                  "person_name",
                  "person_key",
                  "company_pair",
                  "works_id",
                  "works_role")),
          names);

      connection.execute(
          "CREATE (:Person {id: 1, name: 'A', first: 'a', last: 'b'})-[:WORKS_AT {id: 1, role:"
              + " 'x'}]->(:Company {country: 'BE', vat: '1'})",
          Map.of());
      assertViolation(connection, "CREATE (:Person {id: 1, name: 'B', first: 'c', last: 'd'})");
      assertViolation(connection, "CREATE (:Person {id: 2, first: 'c', last: 'd'})");
      assertViolation(connection, "CREATE (:Person {id: 3, name: 'C', first: 'e'})");
      assertViolation(connection, "CREATE (:Company {country: 'BE', vat: '1'})");
      assertViolation(
          connection,
          "MATCH (p:Person), (c:Company) CREATE (p)-[:WORKS_AT {id: 1, role: 'y'}]->(c)");
      assertViolation(
          connection, "MATCH (p:Person), (c:Company) CREATE (p)-[:WORKS_AT {id: 2}]->(c)");

      // The unique and key constraints are unique indexes for model validation
      List<GraphIndex> indexes = connection.getIndexes();
      assertTrue(find(indexes, "person_id").unique());
      assertTrue(find(indexes, "person_key").unique());

      for (GraphConstraintDefinition definition : definitions) {
        String drop = DIALECT.getDropConstraintStatement(definition);
        connection.execute(drop, Map.of());
        connection.execute(drop, Map.of());
      }
      assertEquals(List.of(), connection.execute("SHOW CONSTRAINTS", Map.of()));
    }
  }

  /** Graph Output creates a unique constraint for one key property and an index for several. */
  @Test
  void nodeKeyIndexes() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      connection.execute(
          DIALECT.getCreateNodeKeyIndexStatement("Customer", List.of("id")), Map.of());
      connection.execute(
          DIALECT.getCreateNodeKeyIndexStatement("Order", List.of("customer", "number")), Map.of());
      connection.execute(
          DIALECT.getCreateNodeIndexStatement("ticket_status", "Ticket", List.of("status")),
          Map.of());
      List<GraphIndex> indexes = connection.getIndexes();
      assertTrue(
          indexes.stream().anyMatch(index -> index.unique() && index.covers("Customer", "id")));
      assertTrue(
          indexes.stream().anyMatch(index -> !index.unique() && index.properties().size() == 2));
      assertTrue(find(indexes, "ticket_status").covers("Ticket", "status"));
    }
  }

  /** Vector indexes and searches over nodes and relationships, with Neo4j's scores. */
  @Test
  void vectorIndexesAndSearch() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      connection.execute(
          DIALECT.getCreateVectorIndexStatement(
              new GraphVectorIndexDefinition(
                  "doc_vectors",
                  GraphObjectType.NODE,
                  "Doc",
                  List.of("embedding"),
                  3,
                  GraphVectorSimilarity.COSINE,
                  null)),
          Map.of());
      connection.execute(
          DIALECT.getCreateVectorIndexStatement(
              new GraphVectorIndexDefinition(
                  "link_vectors",
                  GraphObjectType.RELATIONSHIP,
                  "LINK",
                  List.of("embedding"),
                  3,
                  GraphVectorSimilarity.EUCLIDEAN,
                  null)),
          Map.of());
      connection.execute(
          "UNWIND $docs AS doc CREATE (:Doc {name: doc.name, embedding: doc.embedding})",
          Map.of(
              "docs",
              List.of(
                  Map.of("name", "same", "embedding", new float[] {1f, 0f, 0f}),
                  Map.of("name", "close", "embedding", new float[] {1f, 1f, 0f}),
                  Map.of("name", "opposite", "embedding", new float[] {-1f, 0f, 0f}))));
      connection.execute(
          "CREATE (:N)-[:LINK {name: 'near', embedding: [1.0, 0.0, 0.0]}]->(:N),"
              + " (:N)-[:LINK {name: 'far', embedding: [3.0, 0.0, 0.0]}]->(:N)",
          Map.of());

      List<Map<String, Object>> nodes =
          search(connection, "doc_vectors", false, GraphVectorSimilarity.COSINE);
      assertEquals(List.of("same", "close", "opposite"), names(nodes));
      assertEquals(1.0, score(nodes.get(0)), 1e-6);
      assertEquals(Math.sqrt(0.5), score(nodes.get(1)), 1e-6);
      assertEquals(-1.0, score(nodes.get(2)), 1e-6);

      List<Map<String, Object>> relationships =
          search(connection, "link_vectors", true, GraphVectorSimilarity.EUCLIDEAN);
      assertEquals(List.of("near", "far"), names(relationships));
      assertEquals(1.0, score(relationships.get(0)), 1e-6);
      assertEquals(1.0 / (1.0 + 4.0), score(relationships.get(1)), 1e-6);

      List<GraphIndex> indexes = connection.getIndexes();
      assertTrue(find(indexes, "doc_vectors").covers("Doc", "embedding"));
      assertTrue(find(indexes, "link_vectors").relationship());

      connection.execute(
          DIALECT.getDropVectorIndexStatement(
              new GraphVectorIndexDefinition(
                  "doc_vectors",
                  GraphObjectType.NODE,
                  "Doc",
                  List.of("embedding"),
                  null,
                  null,
                  null)),
          Map.of());
      assertTrue(
          connection.getIndexes().stream().noneMatch(index -> "doc_vectors".equals(index.name())));
    }
  }

  @Test
  void vectorSearchNeedsAnIndexName() {
    GraphVectorSearchDefinition search =
        new GraphVectorSearchDefinition(
            "",
            "Doc",
            "embedding",
            3,
            List.of(),
            GraphVectorSimilarity.COSINE,
            GraphObjectType.NODE);
    assertThrows(HopException.class, () -> DIALECT.getVectorSearchStatement(search));
  }

  private static List<Map<String, Object>> search(
      IGraphConnection connection,
      String index,
      boolean relationship,
      GraphVectorSimilarity similarity)
      throws HopException {
    GraphStatement statement =
        DIALECT.getVectorSearchStatement(
            new GraphVectorSearchDefinition(
                index,
                null,
                null,
                10,
                List.of("name"),
                similarity,
                relationship ? GraphObjectType.RELATIONSHIP : GraphObjectType.NODE));
    Map<String, Object> parameters = new HashMap<>(statement.parameters());
    parameters.put(GraphVectorSearchDefinition.PARAMETER_VECTOR, List.of(1.0, 0.0, 0.0));
    return connection.execute(statement.statement(), parameters);
  }

  private static List<String> names(List<Map<String, Object>> rows) {
    List<String> names = new ArrayList<>();
    rows.forEach(
        row -> names.add((String) row.get(GraphVectorSearchDefinition.getPropertyColumn(0))));
    return names;
  }

  private static double score(Map<String, Object> row) {
    return ((Number) row.get(GraphVectorSearchDefinition.COLUMN_SCORE)).doubleValue();
  }

  private static GraphConstraintDefinition constraint(
      String name, String label, GraphConstraintType type, String... properties) {
    return new GraphConstraintDefinition(
        name, GraphObjectType.NODE, type, label, List.of(properties));
  }

  private static void assertViolation(IGraphConnection connection, String statement) {
    HopException error =
        assertThrows(HopException.class, () -> connection.execute(statement, Map.of()), statement);
    assertTrue(
        String.valueOf(error.getCause()).contains("Constraint")
            || String.valueOf(error.getCause()).contains("constraint"),
        String.valueOf(error.getCause()));
  }

  private static GraphIndex find(List<GraphIndex> indexes, String name) {
    return indexes.stream()
        .filter(index -> name.equals(index.name()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("No index " + name + " in " + indexes));
  }
}
