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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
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

/**
 * The session setup without network or extensions. Installing and loading real extensions, and the
 * secrets DuckDB makes from storage connections, are tested in integration-tests/duckdb.
 */
class DuckDbSessionSetupTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    Class<?> type = DuckDbSecretsTest.TestMinioConnection.class;
    String key = type.getAnnotation(HopMetadata.class).key();
    if (registry.findPluginWithId(MetadataPluginType.class, key) == null) {
      registry.registerPluginClass(type.getName(), MetadataPluginType.class, HopMetadata.class);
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

  @Test
  void theFolderIsQuotedAndTheExtensionsAreNames() throws Exception {
    assertEquals(
        "SET extension_directory = '/opt/duck''s'",
        DuckDbSessionSetup.folderStatement(" /opt/duck's "));
    assertNull(DuckDbSessionSetup.folderStatement(" "));
    assertEquals(
        List.of("httpfs", "spatial"), DuckDbSessionSetup.extensionNames("httpfs, ,spatial"));
    assertTrue(DuckDbSessionSetup.extensionNames(null).isEmpty());
  }

  @Test
  void anExtensionNameIsAnIdentifier() {
    assertThrows(
        HopDatabaseException.class, () -> DuckDbSessionSetup.extensionNames("json; DROP TABLE x"));
  }

  @Test
  void nothingToPrepareWithoutSettings() {
    assertFalse(DuckDbSessionSetup.isNeeded(new DuckDBDatabaseMeta()));
  }

  /** INSTALL downloads even an extension that is built into the driver, like json. */
  @Test
  void anExtensionDuckDbAlreadyHasIsLoadedWithoutInstallingIt() throws Exception {
    assertEquals(
        List.of(
            "SET extension_directory = '/opt/duckdb'",
            DuckDbSessionSetup.INSTALLED_SQL,
            "LOAD json"),
        statementsFor("json", true));
  }

  @Test
  void anExtensionDuckDbDoesNotHaveIsInstalledThenLoaded() throws Exception {
    assertEquals(
        List.of(
            "SET extension_directory = '/opt/duckdb'",
            DuckDbSessionSetup.INSTALLED_SQL,
            "INSTALL httpfs",
            "LOAD httpfs"),
        statementsFor("httpfs", false));
  }

  /** The statements the setup prepares, where DuckDB says whether the extension is installed. */
  private static List<String> statementsFor(String extension, boolean installed) throws Exception {
    List<String> statements = new ArrayList<>();
    ResultSet answer = mock(ResultSet.class);
    when(answer.next()).thenReturn(true);
    when(answer.getBoolean(1)).thenReturn(installed);
    PreparedStatement check = mock(PreparedStatement.class);
    when(check.executeQuery()).thenReturn(answer);
    Connection connection = mock(Connection.class);
    when(connection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              statements.add(sql);
              return DuckDbSessionSetup.INSTALLED_SQL.equals(sql)
                  ? check
                  : mock(PreparedStatement.class);
            });

    DuckDBDatabaseMeta dialect = new DuckDBDatabaseMeta();
    dialect.setExtensionDirectory("/opt/duckdb");
    dialect.setExtensions(extension);
    DuckDbSessionSetup.apply(dialect, connection, new Variables(), null, null);

    verify(check).setString(1, extension);
    return statements;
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

  /** A pipeline sent to a Hop Server brings its own metadata, which is not that of the server. */
  @Test
  void theStorageConnectionsAreThoseOfTheExecution(@TempDir Path folder) throws Exception {
    MemoryMetadataProvider provider = metadata("lake");
    Database database = database(file(folder, "lake"), execution(provider));
    assertSame(provider, DuckDbSessionSetup.metadataProvider(database));
  }

  private static MemoryMetadataProvider metadata(String storageConnection) throws Exception {
    MemoryMetadataProvider provider = new MemoryMetadataProvider();
    DuckDbSecretsTest.TestMinioConnection minio = new DuckDbSecretsTest.TestMinioConnection();
    minio.setName(storageConnection);
    minio.setAccessKey("minioadmin");
    minio.setSecretKey("minio-pw");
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
}
