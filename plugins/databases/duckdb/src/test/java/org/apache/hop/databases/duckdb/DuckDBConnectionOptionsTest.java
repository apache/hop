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

package org.apache.hop.databases.duckdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.nio.file.Path;
import java.util.Properties;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The shared in-memory database and the read-only option, against the real DuckDB driver. */
class DuckDBConnectionOptionsTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().searchPlugins();
  }

  private static DuckDBDatabaseMeta dialect(String sharedInMemoryName, boolean readOnly) {
    DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
    dialect.setSharedInMemoryName(sharedInMemoryName);
    dialect.setReadOnly(readOnly);
    return dialect;
  }

  private static DatabaseMeta connection(String databaseName, DuckDBDatabaseMeta dialect) {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(dialect);
    databaseMeta.setName("duckdb");
    databaseMeta.setDBName(databaseName);
    databaseMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    return databaseMeta;
  }

  private static Database open(DatabaseMeta databaseMeta, IVariables variables)
      throws HopDatabaseException {
    Database database =
        new Database(
            new SimpleLoggingObject("test", LoggingObjectType.GENERAL, null),
            variables,
            databaseMeta);
    database.connect();
    return database;
  }

  @Test
  void aFileIsTheDatabaseName() throws Exception {
    assertEquals(
        "jdbc:duckdb:/data/sales.duckdb",
        dialect(null, false).getURL("", "", "/data/sales.duckdb"));
  }

  @Test
  void memoryWithoutASharedNameIsPrivateToTheConnection() throws Exception {
    assertEquals("jdbc:duckdb:", dialect(null, false).getURL("", "", "memory"));
    assertEquals("jdbc:duckdb:", dialect("  ", false).getURL("", "", "memory"));
    assertEquals("jdbc:duckdb:", dialect(null, false).getURL("", "", ""));
  }

  @Test
  void memoryWithASharedNameIsNamed() throws Exception {
    assertEquals("jdbc:duckdb::memory:staging", dialect("staging", false).getURL("", "", "memory"));
    assertEquals("jdbc:duckdb::memory:staging", dialect(" staging ", false).getURL("", "", null));
  }

  @Test
  void theSharedNameIsIgnoredForAFile() throws Exception {
    assertEquals(
        "jdbc:duckdb:/data/sales.duckdb",
        dialect("staging", false).getURL("", "", "/data/sales.duckdb"));
  }

  @Test
  void theSharedNameTakesVariables() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("RUN", "run42");
    assertEquals(
        "jdbc:duckdb::memory:hop_run42",
        connection("memory", dialect("hop_${RUN}", false)).getURL(variables));
  }

  /** The name counts for the whole process, where several projects run. */
  @Test
  void theSharedNameIsTheProjectsOwn() throws Exception {
    DatabaseMeta databaseMeta = connection("memory", dialect("staging", false));
    assertEquals("jdbc:duckdb::memory:sales/staging", databaseMeta.getURL(project("sales")));
    assertEquals("jdbc:duckdb::memory:staging", databaseMeta.getURL(project("")));
  }

  /** A name that looks like that of another project stays in its own. */
  @Test
  void aSharedNameCannotReachAnotherProject() throws Exception {
    assertEquals(
        "jdbc:duckdb::memory:sales%2Fstaging",
        connection("memory", dialect("sales/staging", false)).getURL(new Variables()));
  }

  @Test
  void twoProjectsWithTheSameSharedNameHaveTheirOwnDatabase() throws Exception {
    DatabaseMeta databaseMeta = connection("memory", dialect("projectTest", false));
    try (Database sales = open(databaseMeta, project("sales"));
        Database salesToo = open(databaseMeta, project("sales"));
        Database finance = open(databaseMeta, project("finance"))) {
      sales.execStatement("CREATE TABLE project_rows AS SELECT 1 AS id");
      assertEquals(1L, salesToo.getOneRow("SELECT id FROM project_rows").getInteger(0));
      assertThrows(
          HopDatabaseException.class, () -> finance.getOneRow("SELECT id FROM project_rows"));
    }
  }

  /** A semicolon starts the options of a DuckDB URL, a dollar or percent sign a Hop variable. */
  @Test
  void projectAndSharedNamesTakeAnyCharacter() throws Exception {
    DatabaseMeta databaseMeta = connection("memory", dialect("a;b=c %%d%% ${e} é", false));
    IVariables variables = project("Sales & co; #1");
    try (Database writer = open(databaseMeta, variables);
        Database reader = open(databaseMeta, variables)) {
      writer.execStatement("CREATE TABLE odd_rows AS SELECT 3 AS id");
      assertEquals(3L, reader.getOneRow("SELECT id FROM odd_rows").getInteger(0));
    }
  }

  private static IVariables project(String name) {
    Variables variables = new Variables();
    variables.setVariable("HOP_PROJECT_NAME", name);
    return variables;
  }

  /** Two transforms, two connections: what one writes, the other reads. */
  @Test
  void connectionsWithTheSameSharedNameSeeTheSameDatabase() throws Exception {
    DatabaseMeta databaseMeta = connection("memory", dialect("sharedTest", false));
    Database writer = open(databaseMeta, new Variables());
    Database reader = open(databaseMeta, new Variables());
    try {
      writer.execStatement("CREATE TABLE shared_rows AS SELECT 42 AS answer");
      assertEquals(42L, reader.getOneRow("SELECT answer FROM shared_rows").getInteger(0));
    } finally {
      writer.disconnect();
      reader.disconnect();
    }
  }

  /** DuckDB's own default, kept for a connection without a shared name. */
  @Test
  void connectionsWithoutASharedNameDoNotSeeEachOther() throws Exception {
    DatabaseMeta databaseMeta = connection("memory", dialect(null, false));
    Database writer = open(databaseMeta, new Variables());
    Database reader = open(databaseMeta, new Variables());
    try {
      writer.execStatement("CREATE TABLE private_rows AS SELECT 1 AS id");
      assertThrows(
          HopDatabaseException.class, () -> reader.getOneRow("SELECT id FROM private_rows"));
    } finally {
      writer.disconnect();
      reader.disconnect();
    }
  }

  @Test
  void readOnlyIsADriverProperty() {
    Properties properties =
        connection("/data/sales.duckdb", dialect(null, true))
            .getConnectionProperties(new Variables());
    assertEquals("true", properties.getProperty(DuckDBDatabaseMeta.READ_ONLY_PROPERTY));
    assertTrue(
        connection("/data/sales.duckdb", dialect(null, false))
            .getConnectionProperties(new Variables())
            .isEmpty());
  }

  /** DuckDB refuses to open an in-memory database for reading only. */
  @Test
  void readOnlyHasNoEffectInMemory() throws Exception {
    try (Database database =
        open(connection("memory", dialect("readOnlyTest", true)), new Variables())) {
      database.execStatement("CREATE TABLE writable (id INTEGER)");
    }
  }

  @Test
  void aReadOnlyConnectionReadsButDoesNotWrite(@TempDir Path folder) throws Exception {
    String file = folder.resolve("readonly.duckdb").toString();

    Database writer = open(connection(file, dialect(null, false)), new Variables());
    writer.execStatement("CREATE TABLE facts AS SELECT 7 AS fact");
    writer.disconnect();

    Database reader = open(connection(file, dialect(null, true)), new Variables());
    try {
      assertEquals(7L, reader.getOneRow("SELECT fact FROM facts").getInteger(0));
      HopDatabaseException refused =
          assertThrows(
              HopDatabaseException.class,
              () -> reader.execStatement("INSERT INTO facts VALUES (8)"));
      assertFalse(refused.getMessage().isEmpty());
    } finally {
      reader.disconnect();
    }
  }

  @Test
  void theOptionsSurviveACopyOfTheConnection() {
    DatabaseMeta original = connection("memory", dialect("staging", true));
    DatabaseMeta copy = new DatabaseMeta(original);
    DuckDBDatabaseMeta copied = (DuckDBDatabaseMeta) copy.getIDatabase();
    assertEquals("staging", copied.getSharedInMemoryName());
    assertTrue(copied.isReadOnly());
  }

  @Test
  void theOptionsAreStoredWithTheConnection(@TempDir Path folder) throws Exception {
    JsonMetadataParser<DatabaseMeta> parser =
        new JsonMetadataParser<>(
            DatabaseMeta.class,
            new JsonMetadataProvider(
                new HopTwoWayPasswordEncoder(), folder.toString(), new Variables()));

    String json =
        parser.getJsonObject(connection("memory", dialect("staging", true))).toJSONString();

    DatabaseMeta loaded;
    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      loaded = parser.loadJsonObject(DatabaseMeta.class, jsonParser);
    }
    DuckDBDatabaseMeta dialect = (DuckDBDatabaseMeta) loaded.getIDatabase();
    assertEquals("staging", dialect.getSharedInMemoryName());
    assertTrue(dialect.isReadOnly());
  }
}
