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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.relatedb.RelateException;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.GraphNodeValue;
import org.apache.hop.core.graph.GraphPathValue;
import org.apache.hop.core.graph.GraphRelationshipValue;
import org.apache.hop.core.graph.GraphSchema;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphTransaction;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Statements, transactions and results on the embedded Relate engine. */
class RelateGraphConnectionTest {

  @BeforeAll
  static void setUp() throws HopException {
    RelateTestSupport.assumeRelate();
  }

  /** Every type a Hop row or a transform passes as a parameter is bound and comes back. */
  @Test
  void parametersOfHopTypes() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      Map<String, Object> parameters = new LinkedHashMap<>();
      parameters.put("string", "text");
      parameters.put("integer", 42L);
      parameters.put("number", 1.5);
      parameters.put("boolean", true);
      parameters.put("bigNumber", new BigDecimal("2.25"));
      parameters.put("binary", new byte[] {1, 2, 3});
      parameters.put("date", new Date(0L));
      parameters.put("timestamp", Timestamp.valueOf("2026-12-03 10:15:30"));
      parameters.put("localDate", LocalDate.of(2026, 12, 3));
      parameters.put("vector", new float[] {0.5f, 0.25f});
      parameters.put("list", List.of("a", "b"));
      parameters.put("map", Map.of("key", 1L));
      parameters.put("nothing", null);
      parameters.put("utc", ZonedDateTime.of(2026, 12, 3, 10, 0, 0, 0, ZoneId.of("UTC")));
      parameters.put("cet", ZonedDateTime.of(2026, 12, 3, 10, 0, 0, 0, ZoneId.of("CET")));
      parameters.put(
          "brussels", ZonedDateTime.of(2026, 12, 3, 10, 0, 0, 0, ZoneId.of("Europe/Brussels")));

      StringBuilder returns = new StringBuilder("RETURN ");
      for (String name : parameters.keySet()) {
        returns.append(returns.length() > 7 ? ", " : "").append('$').append(name);
        returns.append(" AS ").append(name);
      }
      Map<String, Object> row = connection.execute(returns.toString(), parameters).get(0);

      assertEquals("text", row.get("string"));
      assertEquals(42L, row.get("integer"));
      assertEquals(1.5, row.get("number"));
      assertEquals(true, row.get("boolean"));
      assertEquals(2.25, row.get("bigNumber"));
      assertEquals("AQID", row.get("binary"));
      assertEquals(new Date(0L).toInstant(), RelateValuesTest.toInstant(row.get("date")));
      assertEquals(LocalDateTime.of(2026, 12, 3, 10, 15, 30), row.get("timestamp"));
      assertEquals(LocalDate.of(2026, 12, 3), row.get("localDate"));
      assertEquals(List.of(0.5, 0.25), row.get("vector"));
      assertEquals(List.of("a", "b"), row.get("list"));
      assertEquals(Map.of("key", 1L), row.get("map"));
      assertEquals(
          Instant.parse("2026-12-03T10:00:00Z"), RelateValuesTest.toInstant(row.get("utc")));
      assertEquals(
          Instant.parse("2026-12-03T09:00:00Z"), RelateValuesTest.toInstant(row.get("cet")));
      assertEquals(ZoneId.of("Europe/Brussels"), ((ZonedDateTime) row.get("brussels")).getZone());
      assertTrue(row.containsKey("nothing"));
      assertEquals(null, row.get("nothing"));
    }
  }

  @Test
  void nodesRelationshipsAndPaths() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      connection.execute(
          "CREATE (:Person {name: 'Alice'})-[:KNOWS {since: 2020}]->(:Person {name: 'Bob'})",
          Map.of());
      Map<String, Object> row =
          connection
              .execute("MATCH p = (a:Person)-[r:KNOWS]->(b:Person) RETURN p, a, r, b", Map.of())
              .get(0);
      GraphNodeValue alice = assertInstanceOf(GraphNodeValue.class, row.get("a"));
      GraphNodeValue bob = assertInstanceOf(GraphNodeValue.class, row.get("b"));
      GraphRelationshipValue knows = assertInstanceOf(GraphRelationshipValue.class, row.get("r"));
      GraphPathValue path = assertInstanceOf(GraphPathValue.class, row.get("p"));

      assertEquals(List.of("Person"), alice.labels());
      assertEquals("Alice", alice.properties().get("name"));
      assertEquals("KNOWS", knows.type());
      assertEquals(alice.id(), knows.startNodeId());
      assertEquals(bob.id(), knows.endNodeId());
      assertEquals(2020L, knows.properties().get("since"));
      assertEquals(List.of(alice, bob), path.nodes());
      assertEquals(List.of(knows), path.relationships());
    }
  }

  @Test
  void aTransactionCommitsOrRollsBack() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      assertTrue(connection.isSupportingTransactions());
      try (IGraphTransaction transaction = connection.beginTransaction()) {
        transaction.execute("CREATE (:Kept)", Map.of());
        transaction.commit();
      }
      try (IGraphTransaction transaction = connection.beginTransaction()) {
        transaction.execute("CREATE (:Dropped)", Map.of());
        transaction.rollback();
      }
      // Closing a transaction which isn't committed rolls it back
      try (IGraphTransaction transaction = connection.beginTransaction()) {
        transaction.execute("CREATE (:Dropped)", Map.of());
      }
      assertEquals(1, RelateTestSupport.count(connection, "MATCH (n:Kept) RETURN count(n)"));
      assertEquals(0, RelateTestSupport.count(connection, "MATCH (n:Dropped) RETURN count(n)"));
    }
  }

  /** A failed statement fails the whole transaction: nothing of it is committed. */
  @Test
  void aFailedWriteRollsBack() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      HopException error =
          assertThrows(
              HopException.class,
              () ->
                  connection.executeWrite(
                      transaction -> {
                        transaction.execute("CREATE (:Half)", Map.of());
                        return transaction.execute("CREATE (", Map.of());
                      }));
      assertTrue(error.getMessage().contains("CREATE ("), error.getMessage());
      assertEquals(0, RelateTestSupport.count(connection, "MATCH (n:Half) RETURN count(n)"));
      // The session can run the next transaction
      connection.executeWrite(transaction -> transaction.execute("CREATE (:Next)", Map.of()));
      assertEquals(1, RelateTestSupport.count(connection, "MATCH (n:Next) RETURN count(n)"));
    }
  }

  @Test
  void aClosedTransactionRefusesStatements() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      IGraphTransaction transaction = connection.beginTransaction();
      transaction.commit();
      assertThrows(HopException.class, () -> transaction.execute("RETURN 1", Map.of()));
      // Committing or rolling back again does nothing
      transaction.commit();
      transaction.rollback();
      transaction.close();
    }
  }

  /**
   * A transaction which loses a write-write conflict is run again: the other connection commits a
   * change to the same node between the first read and the commit.
   */
  @Test
  void executeWriteRetriesAWriteWriteConflict() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection connection = database.connect(null, RelateTestSupport.variables(), name);
        IGraphConnection other = database.connect(null, RelateTestSupport.variables(), name)) {
      connection.execute("CREATE (:Counter {id: 1, value: 0})", Map.of());
      AtomicInteger attempts = new AtomicInteger();
      long value =
          connection.executeWrite(
              transaction -> {
                transaction.execute(
                    "MATCH (c:Counter {id: 1}) SET c.value = c.value + 1", Map.of());
                if (attempts.incrementAndGet() == 1) {
                  other.execute("MATCH (c:Counter {id: 1}) SET c.value = c.value + 10", Map.of());
                }
                return 0L;
              });
      assertEquals(0L, value);
      assertEquals(2, attempts.get());
      assertEquals(11L, RelateTestSupport.count(connection, "MATCH (c:Counter) RETURN c.value"));
    }
  }

  /** Writers on several threads, each with its own connection, all get their rows in. */
  @Test
  void concurrentWritersWithAUniqueKey() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection setup = database.connect(null, RelateTestSupport.variables(), name)) {
      setup.execute(
          RelateGraphDialect.INSTANCE.getCreateNodeKeyIndexStatement("Key", List.of("id")),
          Map.of());
      ExecutorService executor = Executors.newFixedThreadPool(4);
      try {
        List<Future<?>> futures = new ArrayList<>();
        for (int thread = 0; thread < 4; thread++) {
          futures.add(
              executor.submit(
                  () -> {
                    try (IGraphConnection connection =
                        database.connect(null, RelateTestSupport.variables(), name)) {
                      for (long i = 0; i < 50; i++) {
                        long id = i % 10;
                        connection.executeWrite(
                            transaction ->
                                transaction.execute(
                                    "MERGE (k:Key {id: $id}) SET k.writes = coalesce(k.writes, 0)"
                                        + " + 1",
                                    Map.of("id", id)));
                      }
                    }
                    return null;
                  }));
        }
        for (Future<?> future : futures) {
          future.get();
        }
      } finally {
        executor.shutdown();
      }
      assertEquals(10L, RelateTestSupport.count(setup, "MATCH (k:Key) RETURN count(k)"));
      assertEquals(200L, RelateTestSupport.count(setup, "MATCH (k:Key) RETURN sum(k.writes)"));
    }
  }

  @Test
  void onlyRetryableErrorsAreTransient() {
    assertFalse(RelateGraphConnection.isTransient(new HopException("plain")));
    assertFalse(RelateGraphConnection.isTransient(new HopException("x", new RelateException("y"))));
  }

  /** Relate only runs CALL { ... } IN TRANSACTIONS on its own, as the dialect tells the callers. */
  @Test
  void callInTransactionsRunsOnItsOwn() throws Exception {
    String statement =
        "UNWIND range(1, 5) AS i CALL (i) { CREATE (:Batch {i: i}) } IN TRANSACTIONS OF 2 ROWS";
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      assertTrue(connection.getGraphDialect().isRequiringAutoCommit(statement));
      assertThrows(
          HopException.class,
          () -> connection.executeWrite(transaction -> transaction.execute(statement, Map.of())));
      connection.execute(statement, Map.of());
      assertEquals(5, RelateTestSupport.count(connection, "MATCH (n:Batch) RETURN count(n)"));
    }
  }

  @Test
  void theSchemaIsSampled() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      connection.execute(
          "CREATE (:Person {name: 'Alice', age: 42})-[:WORKS_AT {since: 2020}]->(:Company"
              + " {name: 'Hop'})",
          Map.of());
      connection.execute(
          RelateGraphDialect.INSTANCE.getCreateNodeKeyIndexStatement("Person", List.of("name")),
          Map.of());
      GraphSchema schema = connection.getSchema(0);
      String text = schema.toString();
      assertTrue(text.contains("Person"), text);
      assertTrue(text.contains("Company"), text);
      assertTrue(text.contains("WORKS_AT"), text);
      assertTrue(text.contains("since"), text);
      assertTrue(
          schema.indexes().stream().anyMatch(index -> index.covers("Person", "name")),
          "The unique constraint on Person.name is listed");
    }
  }

  @Test
  void anErrorNamesTheStatementAndTheStore() throws Exception {
    try (IGraphConnection connection = RelateTestSupport.connectInMemory()) {
      HopException error =
          assertThrows(HopException.class, () -> connection.execute("MATCH (n RETURN n", Map.of()));
      assertTrue(error.getMessage().contains("in memory"), error.getMessage());
      assertTrue(error.getMessage().contains("MATCH (n RETURN n"), error.getMessage());
    }
  }

  @Test
  void closingTwiceIsHarmless() throws Exception {
    IGraphConnection connection = RelateTestSupport.connectInMemory();
    assertDoesNotThrow(connection::close);
    assertDoesNotThrow(connection::close);
  }
}
