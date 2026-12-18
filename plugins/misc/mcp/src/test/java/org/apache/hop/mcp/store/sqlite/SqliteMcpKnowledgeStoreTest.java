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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.store.HarvestEdge;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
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
          Map.of("s2", connection.getSourceHashes("").get("s2")), connection.getSourceHashes(""));
    }
  }

  @Test
  void sourceHashesAreSelectedByPrefixLiterally() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      HarvestSource percent = new HarvestSource("project:a%b:x", List.of(), List.of());
      HarvestSource other = new HarvestSource("project:aXb:x", List.of(), List.of());
      connection.replaceSource(percent);
      connection.replaceSource(other);

      // A % or _ in a project name is no wildcard
      assertEquals(
          Map.of("project:a%b:x", percent.contentHash()),
          connection.getSourceHashes("project:a%b:"));
      assertEquals(2, connection.getSourceHashes("project:").size());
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
      String hash = connection.getSourceHashes("").get("s1");

      // A node without a label breaks the NOT NULL constraint halfway through the replace
      HarvestSource broken =
          new HarvestSource(
              "s1",
              List.of(node("b", "p", "pipeline", "s1"), node("c", "p", null, "s1")),
              List.of());
      assertThrows(HopException.class, () -> connection.replaceSource(broken));

      assertNotNull(connection.getNode("a"));
      assertNull(connection.getNode("b"));
      assertEquals(hash, connection.getSourceHashes("").get("s1"));
    }
  }

  @Test
  void aStoreOfANewerHopIsRefused() throws Exception {
    try (IMcpKnowledgeStoreConnection connection = connect()) {
      // created
    }
    String url = "jdbc:sqlite:" + tempDir.resolve("sub/folder/store.db");
    try (Connection connection = DriverManager.getConnection(url);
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

  private static List<String> ids(List<HarvestNode> nodes) {
    return nodes.stream().map(HarvestNode::id).toList();
  }
}
