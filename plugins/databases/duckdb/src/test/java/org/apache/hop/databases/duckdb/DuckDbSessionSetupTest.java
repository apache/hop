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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Extensions and secrets on a new connection, against the real DuckDB driver. */
class DuckDbSessionSetupTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (Class<?> type :
        List.of(
            DuckDbSecretsTest.TestMinioConnection.class,
            DuckDbSecretsTest.TestAzureConnection.class)) {
      String key = type.getAnnotation(HopMetadata.class).key();
      if (registry.findPluginWithId(MetadataPluginType.class, key) == null) {
        registry.registerPluginClass(type.getName(), MetadataPluginType.class, HopMetadata.class);
      }
    }
  }

  private static DatabaseMeta connection(DuckDBDatabaseMeta dialect) {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(dialect);
    databaseMeta.setName("duckdb");
    databaseMeta.setDBName("memory");
    databaseMeta.setAccessType(DatabaseMeta.TYPE_ACCESS_NATIVE);
    return databaseMeta;
  }

  private static Database database(DatabaseMeta databaseMeta, IVariables variables) {
    return new Database(
        new SimpleLoggingObject("test", LoggingObjectType.GENERAL, null), variables, databaseMeta);
  }

  private static String setting(Connection connection, String sql) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(sql);
        ResultSet resultSet = statement.executeQuery()) {
      return resultSet.next() ? resultSet.getString(1) : null;
    }
  }

  @Test
  void theFolderComesFirstThenEachExtensionIsInstalledAndLoaded() throws Exception {
    assertEquals(
        List.of(
            "SET extension_directory = '/opt/duck''s'",
            "INSTALL httpfs",
            "LOAD httpfs",
            "INSTALL spatial",
            "LOAD spatial"),
        DuckDbSessionSetup.extensionStatements(" /opt/duck's ", "httpfs, ,spatial"));
    assertTrue(DuckDbSessionSetup.extensionStatements(null, null).isEmpty());
  }

  @Test
  void anExtensionNameIsAnIdentifier() {
    assertThrows(
        HopDatabaseException.class,
        () -> DuckDbSessionSetup.extensionStatements(null, "json; DROP TABLE x"));
  }

  @Test
  void nothingToPrepareWithoutSettings() {
    assertFalse(DuckDbSessionSetup.isNeeded(new DuckDBDatabaseMeta()));
  }

  /** json is built into the driver, so this needs no download. */
  @Test
  void theConnectionUsesTheExtensionFolderAndLoadsTheExtensions(@TempDir Path folder)
      throws Exception {
    DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
    dialect.setExtensionDirectory("${EXTENSIONS}");
    dialect.setExtensions("json");
    Variables variables = new Variables();
    variables.setVariable("EXTENSIONS", folder.toString());

    Database database = database(connection(dialect), variables);
    database.connect();
    try {
      assertEquals(
          folder.toString(),
          setting(database.getConnection(), "SELECT current_setting('extension_directory')"));
      assertEquals(
          "true",
          setting(
              database.getConnection(),
              "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'json'"));
    } finally {
      database.disconnect();
    }
  }

  @Test
  void aStorageConnectionThatDoesNotExistFailsTheConnect(@TempDir Path folder) {
    DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
    dialect.setStorageConnections("missing-bucket");
    Variables variables = new Variables();
    variables.setVariable(Const.HOP_METADATA_FOLDER, folder.toString());

    Database database = database(connection(dialect), variables);
    HopDatabaseException failure = assertThrows(HopDatabaseException.class, database::connect);
    assertTrue(
        Const.getStackTracker(failure).contains("missing-bucket"), Const.getStackTracker(failure));
    assertNull(database.getConnection());
  }

  /**
   * The secret really is created. S3 secrets come with DuckDB's httpfs extension, which DuckDB
   * downloads the first time, so this is skipped where it cannot be had.
   */
  @Test
  void aMinioConnectionBecomesAnS3Secret() throws Exception {
    try (Connection connection = DriverManager.getConnection("jdbc:duckdb:")) {
      assumeTrue(available(connection, "httpfs"), "httpfs cannot be installed");

      MemoryMetadataProvider provider = metadata("lake");
      DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
      dialect.setStorageConnections("lake=s3://lake-bucket");
      DuckDbSessionSetup.apply(dialect, connection, new Variables(), null, provider);

      assertEquals(
          "s3 ['s3://lake-bucket']",
          setting(
              connection,
              "SELECT type || ' ' || CAST(scope AS VARCHAR) FROM duckdb_secrets()"
                  + " WHERE name = 'lake'"));
    }
  }

  /**
   * The transforms of a pipeline connect at the same moment, and each makes the same secrets. With
   * secrets of the whole database DuckDB fails most of them with a write-write conflict.
   */
  @Test
  void connectionsOpenedAtTheSameTimeAllGetTheSecret(@TempDir Path folder) throws Exception {
    assumeExtension("httpfs");
    DatabaseMeta databaseMeta = file(folder, "lake");
    IVariables execution = execution(metadata("lake"));

    int transforms = 16;
    CountDownLatch together = new CountDownLatch(1);
    List<Future<String>> connects = new ArrayList<>();
    try (Database open = database(databaseMeta, execution);
        ExecutorService executor = Executors.newFixedThreadPool(transforms)) {
      open.connect();
      for (int i = 0; i < transforms; i++) {
        connects.add(
            executor.submit(
                () -> {
                  together.await();
                  try (Database database = database(databaseMeta, execution)) {
                    database.connect();
                    return setting(database.getConnection(), "SELECT name FROM duckdb_secrets()");
                  }
                }));
      }
      together.countDown();
      for (Future<String> connect : connects) {
        assertEquals("lake", connect.get());
      }
    }
  }

  /** A file can be open in several projects at once: each connection has the secrets of its own. */
  @Test
  void aSecretIsOnlyThereForItsOwnConnection(@TempDir Path folder) throws Exception {
    assumeExtension("httpfs");
    DatabaseMeta databaseMeta = file(folder, "lake");
    String whichKey =
        "SELECT regexp_extract(secret_string, 'key_id=([^;]*)', 1) FROM duckdb_secrets()";

    try (Database sales = database(databaseMeta, execution(minio("lake", "sales-key", "pw")));
        Database finance = database(databaseMeta, execution(minio("lake", "finance-key", "pw")));
        Database reader = database(file(folder, null), execution(metadata("x")))) {
      sales.connect();
      finance.connect();
      reader.connect();

      assertEquals("sales-key", setting(sales.getConnection(), whichKey));
      assertEquals("finance-key", setting(finance.getConnection(), whichKey));
      assertNull(setting(reader.getConnection(), whichKey));
      assertNull(
          setting(reader.getConnection(), "SELECT name FROM which_secret('s3://lake/x', 's3')"));
    }
  }

  /** Any SQL can turn on DuckDB's query log, which holds the text of every statement after that. */
  @Test
  void theQueryLogHoldsTheStatementsWithoutTheCredentials(@TempDir Path folder) throws Exception {
    assumeExtension("httpfs");
    assumeExtension("azure");
    MemoryMetadataProvider provider = minio("lake", "minioadmin", "minio-pw");
    DuckDbSecretsTest.TestAzureConnection azure = new DuckDbSecretsTest.TestAzureConnection();
    azure.setName("archive");
    azure.setStorageAccountName("acct");
    azure.setStorageAccountKey("YXp1cmUtcHc=");
    provider.getSerializer(DuckDbSecretsTest.TestAzureConnection.class).save(azure);

    try (Database other = database(file(folder, null), execution(metadata("x")));
        Database database = database(file(folder, "lake, archive"), execution(provider))) {
      other.connect();
      setting(other.getConnection(), "CALL enable_logging(level = 'trace')");
      database.connect();
      assertEquals("2", setting(database.getConnection(), "SELECT count(*) FROM duckdb_secrets()"));

      // The values searched for are put together, not to find this query itself.
      String count = "SELECT count(DISTINCT message) FROM duckdb_logs WHERE message LIKE ";
      assertEquals(
          "2", setting(other.getConnection(), count + "'CREATE OR REPLACE SECRET%IN connection%'"));
      assertEquals("0", setting(other.getConnection(), count + "'%minio' || '-pw%'"));
      assertEquals("0", setting(other.getConnection(), count + "'%YXp1' || 'cmUtcHc%'"));
    }
  }

  /** A pipeline sent to a Hop Server brings its own metadata, which is not that of the server. */
  @Test
  void theStorageConnectionsAreThoseOfTheExecution(@TempDir Path folder) throws Exception {
    MemoryMetadataProvider provider = metadata("lake");
    Database database = database(file(folder, "lake"), execution(provider));
    assertSame(provider, DuckDbSessionSetup.metadataProvider(database));
  }

  private static MemoryMetadataProvider metadata(String storageConnection) throws Exception {
    return minio(storageConnection, "minioadmin", "minio-pw");
  }

  private static MemoryMetadataProvider minio(String name, String accessKey, String secretKey)
      throws Exception {
    MemoryMetadataProvider provider = new MemoryMetadataProvider();
    DuckDbSecretsTest.TestMinioConnection minio = new DuckDbSecretsTest.TestMinioConnection();
    minio.setName(name);
    minio.setAccessKey(accessKey);
    minio.setSecretKey(secretKey);
    minio.setEndPointHostname("localhost:9000");
    provider.getSerializer(DuckDbSecretsTest.TestMinioConnection.class).save(minio);
    return provider;
  }

  /** The variables of a running pipeline: they know the metadata of the run. */
  private static IVariables execution(IHopMetadataProvider metadataProvider) {
    return new Variables() {
      @Override
      public IHopMetadataProvider getMetadataProvider() {
        return metadataProvider;
      }
    };
  }

  private static DatabaseMeta file(Path folder, String storageConnections) {
    DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
    dialect.setStorageConnections(storageConnections);
    DatabaseMeta databaseMeta = connection(dialect);
    databaseMeta.setDBName(folder.resolve("shared.duckdb").toString());
    return databaseMeta;
  }

  private static void assumeExtension(String extension) throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:duckdb:")) {
      assumeTrue(available(connection, extension), extension + " cannot be installed");
    }
  }

  private static boolean available(Connection connection, String extension) {
    try (PreparedStatement install = connection.prepareStatement("INSTALL " + extension);
        PreparedStatement load = connection.prepareStatement("LOAD " + extension)) {
      install.execute();
      load.execute();
      return true;
    } catch (SQLException e) {
      return false;
    }
  }
}
