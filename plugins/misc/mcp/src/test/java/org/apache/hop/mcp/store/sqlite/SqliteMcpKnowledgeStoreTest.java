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

package org.apache.hop.mcp.store.sqlite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpStoreCapability;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SqliteMcpKnowledgeStoreTest {

  @TempDir Path tempDir;

  private SqliteMcpKnowledgeStore store;
  private IVariables variables;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    variables = new Variables();
    variables.setVariable("STORE_FOLDER", tempDir.toString());
    store = new SqliteMcpKnowledgeStore();
    store.setFilename("${STORE_FOLDER}/sub/folder/store.db");
  }

  private IMcpKnowledgeStoreConnection connect() throws HopException {
    IMcpKnowledgeStoreConnection connection = store.connect(LogChannel.GENERAL, variables, null);
    connection.initialize();
    return connection;
  }

  private static HarvestNode node(String id, String project, String label, String sourceId) {
    return new HarvestNode(id, project, label, id + "-name", sourceId, Map.of("k", "v"), "text");
  }

  @Test
  void createsTheFileAndItsFolders() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      // Twice: initialize is safe to repeat
      connection.initialize();
    }
    assertTrue(tempDir.resolve("sub/folder/store.db").toFile().exists());
  }

  @Test
  void replaceSourceWritesNodesAndEdges() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.replaceSource(
          new HarvestSource(
              "s1",
              List.of(node("a", "p", "pipeline", "s1"), node("b", "p", "transform", "s1")),
              List.of(new HarvestEdge("a", "CONTAINS", "b"))));

      HarvestNode a = connection.getNode("a");
      assertNotNull(a);
      assertEquals("p", a.project());
      assertEquals("pipeline", a.label());
      assertEquals("a-name", a.name());
      assertEquals("s1", a.sourceId());
      assertEquals(Map.of("k", "v"), a.properties());
      assertEquals("text", a.textContent());

      assertEquals(List.of(new HarvestEdge("a", "CONTAINS", "b")), connection.getEdges("a"));
      // Edges are found from both ends
      assertEquals(List.of(new HarvestEdge("a", "CONTAINS", "b")), connection.getEdges("b"));
      assertEquals(1, connection.findNodes("p", "transform").size());
      assertNull(connection.getNode("missing"));
    }
  }

  @Test
  void replaceSourceDropsWhatTheSourceNoLongerHas() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.replaceSource(
          new HarvestSource(
              "s1",
              List.of(node("a", "p", "pipeline", "s1"), node("b", "p", "transform", "s1")),
              List.of(new HarvestEdge("a", "CONTAINS", "b"))));
      connection.replaceSource(
          new HarvestSource("s1", List.of(node("a", "p", "pipeline", "s1")), List.of()));

      assertNull(connection.getNode("b"));
      assertTrue(connection.getEdges("a").isEmpty());
      assertNotNull(connection.getNode("a"));
    }
  }

  @Test
  void deleteSourceLeavesOtherSourcesAlone() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.replaceSource(
          new HarvestSource(
              "s1",
              List.of(node("a", "p", "pipeline", "s1")),
              List.of(new HarvestEdge("a", "USES", "c"))));
      connection.replaceSource(
          new HarvestSource("s2", List.of(node("c", "p", "metadata", "s2")), List.of()));

      connection.deleteSource("s1");
      // Deleting what isn't there does nothing
      connection.deleteSource("s1");

      assertNull(connection.getNode("a"));
      assertTrue(connection.getEdges("c").isEmpty());
      assertNotNull(connection.getNode("c"));
      assertEquals(
          Map.of("s2", connection.getSourceHashes(null).get("s2")),
          connection.getSourceHashes(null));
    }
  }

  @Test
  void sourceHashesAreSelectedByProject() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      HarvestSource percent = new HarvestSource("s1", "a%b", List.of(), List.of());
      HarvestSource other = new HarvestSource("s2", "aXb", List.of(), List.of());
      HarvestSource longer = new HarvestSource("s3", "a%b:eu", List.of(), List.of());
      HarvestSource runtime = new HarvestSource("s4", List.of(), List.of());
      connection.write(List.of(percent, other, longer, runtime), List.of());

      // No wildcards, no prefixes: one project is one project
      assertEquals(Map.of("s1", percent.contentHash()), connection.getSourceHashes("a%b"));
      assertEquals(Map.of("s4", runtime.contentHash()), connection.getSourceHashes(null));
      assertEquals(Set.of("a%b", "aXb", "a%b:eu"), connection.getProjects());
    }
  }

  @Test
  void harvestTimesAreThoseOfTheLastWrite() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      Instant before = Instant.now();
      connection.write(
          List.of(
              new HarvestSource("s1", "p", List.of(), List.of()),
              new HarvestSource("s2", List.of(), List.of())),
          List.of());
      Instant written = Instant.now();

      // More ids than one query takes, most of them unknown
      List<String> ids = new ArrayList<>();
      for (int i = 0; i < 2 * SqliteMcpKnowledgeStoreConnection.MAX_IDS_PER_QUERY + 1; i++) {
        ids.add("unknown-" + i);
      }
      ids.add("s2");
      ids.add("s1");
      Map<String, Instant> times = connection.getHarvestTimes(ids);
      assertEquals(Set.of("s1", "s2"), times.keySet());
      for (Instant time : times.values()) {
        assertFalse(time.isBefore(before));
        assertFalse(time.isAfter(written));
      }

      connection.replaceSource(new HarvestSource("s1", "p", List.of(), List.of()));
      Map<String, Instant> after = connection.getHarvestTimes(List.of("s1", "s2"));
      assertFalse(after.get("s1").isBefore(written));
      assertEquals(times.get("s2"), after.get("s2"));
      assertTrue(connection.getHarvestTimes(List.of()).isEmpty());
    }
  }

  @Test
  void writeReplacesAndDeletesInOneGo() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.write(
          List.of(
              new HarvestSource("s1", "p", List.of(node("a", "p", "pipeline", "s1")), List.of()),
              new HarvestSource("s2", "p", List.of(node("b", "p", "pipeline", "s2")), List.of())),
          List.of());
      HarvestSource changed =
          new HarvestSource("s2", "p", List.of(node("c", "p", "pipeline", "s2")), List.of());
      connection.write(List.of(changed), List.of("s1", "missing"));

      assertEquals(Map.of("s2", changed.contentHash()), connection.getSourceHashes("p"));
      assertNull(connection.getNode("a"));
      assertNull(connection.getNode("b"));
      assertNotNull(connection.getNode("c"));
    }
  }

  @Test
  void aFailedWriteChangesNothing() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      HarvestSource first =
          new HarvestSource("s1", "p", List.of(node("a", "p", "pipeline", "s1")), List.of());
      connection.write(List.of(first), List.of());

      // The delete and the first source are fine, the second source breaks NOT NULL
      HarvestSource good =
          new HarvestSource("s2", "p", List.of(node("b", "p", "pipeline", "s2")), List.of());
      HarvestSource broken =
          new HarvestSource("s3", "p", List.of(node("c", "p", null, "s3")), List.of());
      assertThrows(
          HopException.class, () -> connection.write(List.of(good, broken), List.of("s1")));

      assertEquals(Map.of("s1", first.contentHash()), connection.getSourceHashes("p"));
      assertNotNull(connection.getNode("a"));
      assertNull(connection.getNode("b"));
    }
  }

  @Test
  void aWriteWaitsForAnotherWriter() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      // Another process holds the write lock for longer than the 3 seconds SQLite JDBC waits by
      // default
      Connection other = DriverManager.getConnection(url());
      Statement statement = other.createStatement();
      statement.execute("BEGIN IMMEDIATE");
      Thread release =
          new Thread(
              () -> {
                try {
                  Thread.sleep(4_000);
                  statement.execute("COMMIT");
                  other.close();
                } catch (Exception e) {
                  throw new IllegalStateException(e);
                }
              });
      release.start();
      try {
        HarvestSource source =
            new HarvestSource("s1", "p", List.of(node("a", "p", "pipeline", "s1")), List.of());
        connection.write(List.of(source), List.of());
        assertNotNull(connection.getNode("a"));
      } finally {
        release.join();
      }
    }
  }

  @Test
  void aStoreOfAnOlderSchemaIsRebuilt() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.write(
          List.of(
              new HarvestSource("s1", "p", List.of(node("a", "p", "pipeline", "s1")), List.of())),
          List.of());
    }
    try (Connection connection = DriverManager.getConnection(url());
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "UPDATE mcp_store_info SET value = '1' WHERE name = 'schema_version'");
    }
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      // Emptied for the next harvest to fill
      assertNull(connection.getNode("a"));
      assertEquals(Set.of(), connection.getProjects());
    }
    try (Connection connection = DriverManager.getConnection(url());
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT value FROM mcp_store_info WHERE name = 'schema_version'")) {
      assertTrue(resultSet.next());
      assertEquals(
          Integer.toString(SqliteMcpKnowledgeStoreConnection.SCHEMA_VERSION),
          resultSet.getString(1));
    }
  }

  @Test
  void findNodesSeparatesProjectsFromTheInstallation() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.replaceSource(
          new HarvestSource(
              "s1",
              List.of(
                  node("t1", null, "transform-type", "s1"),
                  node("t2", "p", "transform-type", "s1"),
                  node("t3", "q", "transform-type", "s1")),
              List.of()));

      assertEquals(List.of("t1"), ids(connection.findNodes(null, "transform-type")));
      assertEquals(List.of("t2"), ids(connection.findNodes("p", "transform-type")));
    }
  }

  @Test
  void aFailedReplaceKeepsWhatWasThere() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      connection.replaceSource(
          new HarvestSource("s1", List.of(node("a", "p", "pipeline", "s1")), List.of()));
      String hash = connection.getSourceHashes(null).get("s1");

      // A node without a label breaks the NOT NULL constraint halfway through the replace
      HarvestSource broken =
          new HarvestSource(
              "s1",
              List.of(node("b", "p", "pipeline", "s1"), node("c", "p", null, "s1")),
              List.of());
      assertThrows(HopException.class, () -> connection.replaceSource(broken));

      assertNotNull(connection.getNode("a"));
      assertNull(connection.getNode("b"));
      assertEquals(hash, connection.getSourceHashes(null).get("s1"));
    }
  }

  @Test
  void aStoreOfANewerHopIsRefused() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      // created
    }
    try (Connection connection = DriverManager.getConnection(url());
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "UPDATE mcp_store_info SET value = '"
              + (SqliteMcpKnowledgeStoreConnection.SCHEMA_VERSION + 1)
              + "' WHERE name = 'schema_version'");
    }
    HopException e = assertThrows(HopException.class, this::connect);
    assertTrue(e.getMessage().contains("newer Hop"), e.getMessage());
  }

  @Test
  void onlyLocalFilesAreAccepted() {
    store.setFilename("ram:///store.db");
    assertThrows(HopException.class, () -> store.getRealFilename(variables));
    store.setFilename("${UNDEFINED_FOLDER}/store.db");
    assertThrows(HopException.class, () -> store.getRealFilename(variables));
  }

  private String url() {
    return "jdbc:sqlite:" + tempDir.resolve("sub/folder/store.db");
  }

  private static List<String> ids(List<HarvestNode> nodes) {
    return nodes.stream().map(HarvestNode::id).toList();
  }

  @Test
  void searchFindsNodesByNameOrDescription() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      assertTrue(connection.getCapabilities().contains(McpStoreCapability.SEARCH));
      connection.write(
          List.of(
              new HarvestSource(
                  "p1",
                  "p",
                  List.of(
                      new HarvestNode(
                          "p1", "p", "pipeline", "Load Customers", "p1", Map.of(), null),
                      new HarvestNode(
                          "p2", "p", "pipeline", "orders", "p1", Map.of(), "Reads CUSTOMER rows"),
                      new HarvestNode(
                          "p3", "p", "workflow", "customers_100%", "p1", Map.of(), null),
                      new HarvestNode(
                          "p4", "p", "workflow", "customers_1000", "p1", Map.of(), null)),
                  List.of()),
              new HarvestSource(
                  "q1",
                  "q",
                  List.of(
                      new HarvestNode("q1", "q", "pipeline", "customers", "q1", Map.of(), null)),
                  List.of()),
              new HarvestSource(
                  "r1",
                  List.of(
                      new HarvestNode(
                          "r1", null, "transform-type", "Customer lookup", "r1", Map.of(), null)),
                  List.of())),
          List.of());

      // Name or description, ignoring case, in one project only
      assertEquals(
          List.of("p1", "p2", "p3", "p4"), ids(connection.searchNodes("p", "customer", null, 10)));
      assertEquals(List.of("q1"), ids(connection.searchNodes("q", "CUSTOMER", null, 10)));
      // The Hop installation
      assertEquals(List.of("r1"), ids(connection.searchNodes(null, "customer", null, 10)));
      // One label, and a limit
      assertEquals(
          List.of("p1", "p2"), ids(connection.searchNodes("p", "customer", "pipeline", 10)));
      assertEquals(List.of("p1"), ids(connection.searchNodes("p", "customer", null, 1)));
      // % and _ are plain characters, not wildcards
      assertEquals(List.of("p3"), ids(connection.searchNodes("p", "100%", null, 10)));
      assertEquals(List.of("p3", "p4"), ids(connection.searchNodes("p", "s_1", null, 10)));
      assertEquals(List.of(), ids(connection.searchNodes("p", "Load_Customers", null, 10)));
    }
  }
}
