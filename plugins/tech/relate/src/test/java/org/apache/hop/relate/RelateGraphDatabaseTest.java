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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ai.relatedb.Database;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.GraphDatabaseMeta;
import org.apache.hop.core.graph.GraphDatabasePlugin;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.variables.IVariables;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Relate connection type: where its stores are and how long they stay open. */
class RelateGraphDatabaseTest {

  @TempDir Path folder;

  @BeforeAll
  static void setUp() throws HopException {
    RelateTestSupport.assumeRelate();
  }

  @Test
  void theTypeIsAPlugin() {
    GraphDatabasePlugin plugin = RelateGraphDatabase.class.getAnnotation(GraphDatabasePlugin.class);
    assertEquals("RELATE", plugin.id());
    assertEquals(RelateGraphDialect.INSTANCE, new RelateGraphDatabase().getGraphDialect());
    assertEquals(RelateGraphDatabase.IN_MEMORY, new RelateGraphDatabase().getLocation());
  }

  @Test
  void anEmptyLocationIsInMemory() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    for (String location : new String[] {null, "", "  ", ":memory:", ":MEMORY:"}) {
      database.setLocation(location);
      RelateGraphDatabase.StoreLocation storeLocation =
          database.getStoreLocation(RelateTestSupport.variables(), "graph");
      assertTrue(storeLocation.inMemory(), "for " + location);
      assertEquals("memory:graph", storeLocation.key());
    }
  }

  @Test
  void anInMemoryStoreCantBeReadOnly() {
    RelateGraphDatabase database = new RelateGraphDatabase();
    database.setReadOnly(true);
    assertThrows(
        HopException.class,
        () -> database.getStoreLocation(RelateTestSupport.variables(), "graph"));
  }

  /** The connections with the same name share an in-memory store, other names have their own. */
  @Test
  void inMemoryStoresAreSharedByName() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection first = database.connect(null, RelateTestSupport.variables(), name);
        IGraphConnection second = database.connect(null, RelateTestSupport.variables(), name);
        IGraphConnection other = RelateTestSupport.connectInMemory()) {
      first.execute("CREATE (:Shared)", Map.of());
      assertEquals(1, RelateTestSupport.count(second, "MATCH (n:Shared) RETURN count(n)"));
      assertEquals(0, RelateTestSupport.count(other, "MATCH (n:Shared) RETURN count(n)"));
      assertSame(
          ((RelateGraphConnection) first).getStore(), ((RelateGraphConnection) second).getStore());
      assertEquals(2, RelateStores.getConnectionCount("memory:" + name));
    }
    assertFalse(RelateStores.isOpen("memory:" + name));
  }

  /** Outside a pipeline or workflow, an in-memory store is gone with its last connection. */
  @Test
  void anInMemoryStoreEndsWithItsLastConnection() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    String name = RelateTestSupport.uniqueName();
    try (IGraphConnection connection =
        database.connect(null, RelateTestSupport.variables(), name)) {
      connection.execute("CREATE (:Gone)", Map.of());
    }
    try (IGraphConnection connection =
        database.connect(null, RelateTestSupport.variables(), name)) {
      assertEquals(0, RelateTestSupport.count(connection, "MATCH (n) RETURN count(n)"));
    }
  }

  @Test
  void aFileStoreKeepsItsGraph() throws Exception {
    for (String file : new String[] {"single.rl", "folder-store"}) {
      RelateGraphDatabase database = new RelateGraphDatabase();
      Path store = folder.resolve("sub").resolve(file);
      database.setLocation(store.toString());
      String name = RelateTestSupport.uniqueName();
      try (IGraphConnection connection =
          database.connect(null, RelateTestSupport.variables(), name)) {
        connection.execute("CREATE (:Persisted {file: $file})", Map.of("file", file));
      }
      String key = database.getStoreLocation(RelateTestSupport.variables(), name).key();
      assertFalse(RelateStores.isOpen(key), "The store is closed with its last connection");
      assertTrue(Files.exists(store), "The store and its folder are created: " + store);
      if (file.endsWith(".rl")) {
        assertTrue(Files.isRegularFile(store));
      } else {
        assertTrue(Files.isDirectory(store));
      }
      // Closed, so Relate itself can open it again
      try (Database direct = Database.open(store.toString());
          Database.Connection session = direct.connect()) {
        assertEquals(file, session.query("MATCH (n:Persisted) RETURN n.file").rows().get(0).get(0));
      }
    }
  }

  @Test
  void aFileStoreIsSharedInThisJvm() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    database.setLocation(folder.resolve("shared.rl").toString());
    IVariables variables = RelateTestSupport.variables();
    try (IGraphConnection first = database.connect(null, variables, "a");
        IGraphConnection second = database.connect(null, variables, "b")) {
      // Different connection names, the same file: one store
      assertSame(
          ((RelateGraphConnection) first).getStore(), ((RelateGraphConnection) second).getStore());
      first.execute("CREATE (:One)", Map.of());
      assertEquals(1, RelateTestSupport.count(second, "MATCH (n:One) RETURN count(n)"));
    }
  }

  @Test
  void theLocationUsesVariablesAndFileUrls() throws Exception {
    IVariables variables = RelateTestSupport.variables();
    variables.setVariable("GRAPH_FOLDER", folder.toString());
    RelateGraphDatabase database = new RelateGraphDatabase();
    database.setLocation("${GRAPH_FOLDER}/variables.rl");
    assertEquals(
        folder.resolve("variables.rl").toString(),
        database.getStoreLocation(variables, "graph").path());
    database.setLocation(folder.resolve("url.rl").toUri().toString());
    assertEquals(
        folder.resolve("url.rl").toString(), database.getStoreLocation(variables, "graph").path());
  }

  /** The native library of Relate reads local files only. */
  @Test
  void aStoreIsLocal() {
    RelateGraphDatabase database = new RelateGraphDatabase();
    database.setLocation("ram:///graph.rl");
    HopException error =
        assertThrows(
            HopException.class,
            () -> database.getStoreLocation(RelateTestSupport.variables(), "graph"));
    assertTrue(error.getMessage().contains("local"), error.getMessage());
  }

  @Test
  void aReadOnlyStoreRefusesWrites() throws Exception {
    Path store = folder.resolve("read-only");
    RelateGraphDatabase writer = new RelateGraphDatabase();
    writer.setLocation(store.toString());
    try (IGraphConnection connection = writer.connect(null, RelateTestSupport.variables(), "w")) {
      connection.execute("CREATE (:Fixed)", Map.of());
    }
    RelateGraphDatabase reader = new RelateGraphDatabase();
    reader.setLocation(store.toString());
    reader.setReadOnly(true);
    try (IGraphConnection connection = reader.connect(null, RelateTestSupport.variables(), "r")) {
      assertEquals(1, RelateTestSupport.count(connection, "MATCH (n:Fixed) RETURN count(n)"));
      assertThrows(HopException.class, () -> connection.execute("CREATE (:New)", Map.of()));
    }
  }

  /** A read-only connection works next to a writing one, on the store as it was when opened. */
  @Test
  void aReadOnlyStoreNextToAWriter() throws Exception {
    Path store = folder.resolve("both");
    RelateGraphDatabase writer = new RelateGraphDatabase();
    writer.setLocation(store.toString());
    RelateGraphDatabase reader = new RelateGraphDatabase();
    reader.setLocation(store.toString());
    reader.setReadOnly(true);
    try (IGraphConnection writing = writer.connect(null, RelateTestSupport.variables(), "w")) {
      writing.execute("CREATE (:Before)", Map.of());
      try (IGraphConnection reading = reader.connect(null, RelateTestSupport.variables(), "r")) {
        assertNotSame(
            ((RelateGraphConnection) writing).getStore(),
            ((RelateGraphConnection) reading).getStore());
        assertTrue(RelateTestSupport.count(reading, "MATCH (n) RETURN count(n)") <= 1);
      }
    }
  }

  /** Relate opens folder stores read only, not single-file stores: the error says so. */
  @Test
  void aSingleFileStoreDoesNotOpenReadOnly() throws Exception {
    Path store = folder.resolve("single-file.rl");
    RelateGraphDatabase writer = new RelateGraphDatabase();
    writer.setLocation(store.toString());
    try (IGraphConnection connection = writer.connect(null, RelateTestSupport.variables(), "w")) {
      connection.execute("CREATE (:Fixed)", Map.of());
    }
    RelateGraphDatabase reader = new RelateGraphDatabase();
    reader.setLocation(store.toString());
    reader.setReadOnly(true);
    try (IGraphConnection connection = reader.connect(null, RelateTestSupport.variables(), "r")) {
      // A later Relate version opens it: then it reads the graph
      assertEquals(1, RelateTestSupport.count(connection, "MATCH (n:Fixed) RETURN count(n)"));
    } catch (HopException e) {
      assertTrue(e.getMessage().contains("folder stores read only"), e.getMessage());
    }
  }

  @Test
  void aMissingReadOnlyStoreIsAnError() {
    RelateGraphDatabase database = new RelateGraphDatabase();
    database.setLocation(folder.resolve("missing").toString());
    database.setReadOnly(true);
    HopException error =
        assertThrows(
            HopException.class,
            () -> database.connect(null, RelateTestSupport.variables(), "missing"));
    assertTrue(error.getMessage().contains("missing"), error.getMessage());
    assertTrue(error.getMessage().contains("has to exist"), error.getMessage());
  }

  @Test
  void theTestReportsTheVersionAndTheStore() throws Exception {
    RelateGraphDatabase database = new RelateGraphDatabase();
    String result = database.test(RelateTestSupport.variables(), "graph");
    assertTrue(result.matches("Relate \\d++\\.\\d++.*, in memory \\(graph\\)"), result);

    database.setLocation(folder.resolve("tested.rl").toString());
    result = new GraphDatabaseMeta("graph", database).test(RelateTestSupport.variables());
    assertTrue(result.contains("tested.rl"), result);
  }
}
