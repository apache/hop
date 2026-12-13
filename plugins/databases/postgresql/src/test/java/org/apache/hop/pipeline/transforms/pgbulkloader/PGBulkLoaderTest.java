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

package org.apache.hop.pipeline.transforms.pgbulkloader;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.postgresql.copy.PGCopyOutputStream;

class PGBulkLoaderTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private TransformMockHelper<PGBulkLoaderMeta, PGBulkLoaderData> transformMockHelper;
  private PGBulkLoader pgBulkLoader;

  private static final String CONNECTION_NAME = "PSQLConnect";
  private static final String CONNECTION_DB_NAME = "test1181";
  private static final String CONNECTION_DB_HOST = "localhost";
  private static final String CONNECTION_DB_PORT = "5093";
  private static final String CONNECTION_DB_USERNAME = "postgres";
  private static final String CONNECTION_DB_PASSWORD = "password";
  private static final String DB_NAME_OVVERRIDE = "test1181_2";
  private static final String DB_NAME_EMPTY = "";

  @BeforeAll
  static void setupBeforeClass() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {

    PluginRegistry.getInstance()
        .registerPluginClass(
            PostgreSqlDatabaseMeta.class.getName(),
            DatabasePluginType.class,
            DatabaseMetaPlugin.class);

    transformMockHelper =
        new TransformMockHelper<>(
            "PostgreSQL Bulk Loader", PGBulkLoaderMeta.class, PGBulkLoaderData.class);
    when(transformMockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(transformMockHelper.iLogChannel);
    when(transformMockHelper.pipeline.isRunning()).thenReturn(true);

    pgBulkLoader =
        new PGBulkLoader(
            transformMockHelper.transformMeta,
            transformMockHelper.iTransformMeta,
            transformMockHelper.iTransformData,
            0,
            transformMockHelper.pipelineMeta,
            transformMockHelper.pipeline);
  }

  @AfterEach
  void tearDown() {
    transformMockHelper.cleanUp();
  }

  @Test
  void booleanFieldBytesForPgCopyText_usesPostgresAcceptableLiterals() throws HopValueException {
    ValueMetaBoolean meta = new ValueMetaBoolean("active");
    assertArrayEquals(
        "t".getBytes(StandardCharsets.UTF_8),
        PGBulkLoader.booleanFieldBytesForPgCopyText(meta, Boolean.TRUE, StandardCharsets.UTF_8));
    assertArrayEquals(
        "f".getBytes(StandardCharsets.UTF_8),
        PGBulkLoader.booleanFieldBytesForPgCopyText(meta, Boolean.FALSE, StandardCharsets.UTF_8));
    assertNull(PGBulkLoader.booleanFieldBytesForPgCopyText(meta, null, StandardCharsets.UTF_8));
  }

  @Test
  void binaryFieldBytesForPgCopyText_usesPostgresByteaHex() throws HopValueException {
    ValueMetaBinary meta = new ValueMetaBinary("hash");
    byte[] bytes = {(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef};
    assertArrayEquals(
        "\\xdeadbeef".getBytes(StandardCharsets.UTF_8),
        PGBulkLoader.binaryFieldBytesForPgCopyText(meta, bytes, StandardCharsets.UTF_8));
    assertArrayEquals(
        "\\x".getBytes(StandardCharsets.UTF_8),
        PGBulkLoader.binaryFieldBytesForPgCopyText(meta, new byte[0], StandardCharsets.UTF_8));
    assertNull(PGBulkLoader.binaryFieldBytesForPgCopyText(meta, null, StandardCharsets.UTF_8));
  }

  @Test
  void testCreateCommandLine() throws Exception {
    PGBulkLoaderMeta meta = mock(PGBulkLoaderMeta.class);

    when(transformMockHelper.pipelineMeta.findDatabase(any(), any()))
        .thenReturn(getDatabaseMetaSpy());

    doReturn(new ArrayList<>()).when(meta).getMappings();
    doReturn(CONNECTION_NAME).when(meta).getConnection();
    PGBulkLoaderData data = mock(PGBulkLoaderData.class);

    PGBulkLoader spy =
        spy(
            new PGBulkLoader(
                transformMockHelper.transformMeta,
                meta,
                data,
                0,
                transformMockHelper.pipelineMeta,
                transformMockHelper.pipeline));

    doReturn(new Object[0]).when(spy).getRow();
    doReturn("").when(spy).getCopyCommand();
    doNothing().when(spy).connect();
    doNothing().when(spy).processTruncate();
    spy.init();
    spy.processRow();
    verify(spy).processTruncate();
  }

  @Test
  void testDBNameOverridden_IfDbNameOverrideSetUp() throws Exception {
    // Db Name Override is set up
    PGBulkLoaderMeta pgBulkLoaderMock = getPgBulkLoaderMock(DB_NAME_OVVERRIDE);
    doReturn(CONNECTION_NAME).when(transformMockHelper.iTransformMeta).getConnection();
    when(transformMockHelper.pipelineMeta.findDatabase(any(), any()))
        .thenReturn(getDatabaseMetaSpy());
    Database database = pgBulkLoader.getDatabase(pgBulkLoader, pgBulkLoaderMock);
    assertNotNull(database);
    // Verify DB name is overridden
    assertEquals(DB_NAME_OVVERRIDE, database.getDatabaseMeta().getDatabaseName());
    // Check additionally other connection information
    assertEquals(CONNECTION_NAME, database.getDatabaseMeta().getName());
    assertEquals(CONNECTION_DB_HOST, database.getDatabaseMeta().getHostname());
    assertEquals(CONNECTION_DB_PORT, database.getDatabaseMeta().getPort());
    assertEquals(CONNECTION_DB_USERNAME, database.getDatabaseMeta().getUsername());
    assertEquals(CONNECTION_DB_PASSWORD, database.getDatabaseMeta().getPassword());
  }

  @Test
  void testDBNameNOTOverridden_IfDbNameOverrideEmpty() throws Exception {
    // Db Name Override is empty
    PGBulkLoaderMeta pgBulkLoaderMock = getPgBulkLoaderMock(DB_NAME_EMPTY);
    doReturn(CONNECTION_NAME).when(transformMockHelper.iTransformMeta).getConnection();
    DatabaseMeta databaseMeta = getDatabaseMetaSpy();
    when(transformMockHelper.pipelineMeta.findDatabase(any(), any())).thenReturn(databaseMeta);
    Database database = pgBulkLoader.getDatabase(pgBulkLoader, pgBulkLoaderMock);
    assertNotNull(database);
    // Verify DB name is NOT overridden
    assertEquals(CONNECTION_DB_NAME, database.getDatabaseMeta().getDatabaseName());
    // Check additionally other connection information
    assertEquals(CONNECTION_NAME, database.getDatabaseMeta().getName());
    assertEquals(CONNECTION_DB_HOST, database.getDatabaseMeta().getHostname());
    assertEquals(CONNECTION_DB_PORT, database.getDatabaseMeta().getPort());
    assertEquals(CONNECTION_DB_USERNAME, database.getDatabaseMeta().getUsername());
    assertEquals(CONNECTION_DB_PASSWORD, database.getDatabaseMeta().getPassword());
  }

  @Test
  void testDBNameNOTOverridden_IfDbNameOverrideNull() throws Exception {
    // Db Name Override is null
    PGBulkLoaderMeta pgBulkLoaderMock = getPgBulkLoaderMock(null);
    doReturn(CONNECTION_NAME).when(transformMockHelper.iTransformMeta).getConnection();
    DatabaseMeta databaseMeta = getDatabaseMetaSpy();
    when(transformMockHelper.pipelineMeta.findDatabase(any(), any())).thenReturn(databaseMeta);
    Database database = pgBulkLoader.getDatabase(pgBulkLoader, pgBulkLoaderMock);
    assertNotNull(database);
    // Verify DB name is NOT overridden
    assertEquals(CONNECTION_DB_NAME, database.getDatabaseMeta().getDatabaseName());
    // Check additionally other connection information
    assertEquals(CONNECTION_NAME, database.getDatabaseMeta().getName());
    assertEquals(CONNECTION_DB_HOST, database.getDatabaseMeta().getHostname());
    assertEquals(CONNECTION_DB_PORT, database.getDatabaseMeta().getPort());
    assertEquals(CONNECTION_DB_USERNAME, database.getDatabaseMeta().getUsername());
    assertEquals(CONNECTION_DB_PASSWORD, database.getDatabaseMeta().getPassword());
  }

  @Test
  void testProcessRow_StreamIsNull() throws Exception {
    PGBulkLoader pgBulkLoaderStreamIsNull = mock(PGBulkLoader.class);
    doReturn(null).when(pgBulkLoaderStreamIsNull).getRow();
    PGBulkLoaderMeta meta = mock(PGBulkLoaderMeta.class);
    PGBulkLoaderData data = mock(PGBulkLoaderData.class);
    assertEquals(false, pgBulkLoaderStreamIsNull.init());
  }

  /**
   * Testing the ability that if no connection is specified, we will mark it as a fail and log the
   * appropriate reason to the user by throwing a HopException.
   */
  @Test
  void testNoDatabaseConnection() {
    doReturn(null).when(transformMockHelper.iTransformMeta).getConnection();
    assertFalse(pgBulkLoader.init());
    // Verify that the database connection being set to null throws a HopException with the
    // following message.
    // If the method does not throw a Hop Exception, then the DB was set and not null for this
    // test. Fail it.
    HopException aHopException =
        assertThrows(
            HopException.class,
            () -> pgBulkLoader.verifyDatabaseConnection(),
            "Database Connection is not null, this fails the test.");
    assertTrue(
        aHopException.getMessage().contains("There is no connection defined in this transform."));
  }

  /** An empty connection name passed init() and only failed with an NPE on the first row. */
  @Test
  void emptyConnectionFailsInit() {
    doReturn("").when(transformMockHelper.iTransformMeta).getConnection();
    assertFalse(pgBulkLoader.init());
    HopException e = assertThrows(HopException.class, pgBulkLoader::verifyDatabaseConnection);
    assertTrue(e.getMessage().contains("There is no connection defined in this transform."));
  }

  /**
   * A connection that was deleted, or a variable that names no connection, passed init() and only
   * failed with an NPE on the first row. Init now fails with a message naming the connection.
   */
  @Test
  void unknownConnectionFailsInitNamingTheConnection() {
    doReturn("deleted-connection").when(transformMockHelper.iTransformMeta).getConnection();
    when(transformMockHelper.pipelineMeta.findDatabase(any(), any())).thenReturn(null);
    assertFalse(pgBulkLoader.init());
    HopException e = assertThrows(HopException.class, pgBulkLoader::verifyDatabaseConnection);
    assertTrue(e.getMessage().contains("'deleted-connection'"), e.getMessage());
  }

  /** A known connection still passes the check. */
  @Test
  void knownConnectionPassesVerification() {
    doReturn(CONNECTION_NAME).when(transformMockHelper.iTransformMeta).getConnection();
    when(transformMockHelper.pipelineMeta.findDatabase(any(), any()))
        .thenReturn(getDatabaseMetaSpy());
    assertDoesNotThrow(pgBulkLoader::verifyDatabaseConnection);
  }

  private PGBulkLoader disposableLoader(PGBulkLoaderData data, PGCopyOutputStream copyOut)
      throws Exception {
    PGBulkLoader loader =
        spy(
            new PGBulkLoader(
                transformMockHelper.transformMeta,
                transformMockHelper.iTransformMeta,
                data,
                0,
                transformMockHelper.pipelineMeta,
                transformMockHelper.pipeline));
    Field field = PGBulkLoader.class.getDeclaredField("pgCopyOut");
    field.setAccessible(true);
    field.set(loader, copyOut);
    return loader;
  }

  /**
   * A stop or an error leaves the COPY open. dispose() must abort it - not endCopy(), which would
   * commit the partial rows - and release the connection. Issue 8288.
   */
  @Test
  void disposeCancelsAnActiveCopyAndDisconnects() throws Exception {
    PGBulkLoaderData data = new PGBulkLoaderData();
    Database db = mock(Database.class);
    data.db = db;
    PGCopyOutputStream copyOut = mock(PGCopyOutputStream.class);
    // Active on entry (so the copy is cancelled), inactive afterwards (a successful cancel), so the
    // stream is then closed without an endCopy() commit.
    when(copyOut.isActive()).thenReturn(true, false);

    PGBulkLoader loader = disposableLoader(data, copyOut);
    loader.dispose();

    verify(copyOut).cancelCopy();
    verify(copyOut, never()).endCopy();
    verify(copyOut).close();
    verify(db).disconnect();
    assertNull(data.db);
  }

  /**
   * The normal end-of-input path already finished and closed the COPY. dispose() then only has to
   * release the connection, and must not touch the already-closed copy.
   */
  @Test
  void disposeDoesNotCancelAnAlreadyFinishedCopy() throws Exception {
    PGBulkLoaderData data = new PGBulkLoaderData();
    Database db = mock(Database.class);
    data.db = db;
    PGCopyOutputStream copyOut = mock(PGCopyOutputStream.class);
    when(copyOut.isActive()).thenReturn(false);

    PGBulkLoader loader = disposableLoader(data, copyOut);
    loader.dispose();

    verify(copyOut, never()).cancelCopy();
    verify(copyOut).close();
    verify(db).disconnect();
  }

  /**
   * If cancelCopy() throws (a broken connection mid-load, the likely case), dispose() must not fall
   * through to close() - pgjdbc's close() runs endCopy() on a still-active copy, committing the
   * very rows we are discarding. The connection is torn down instead. Issue 8288 review follow-up.
   */
  @Test
  void disposeDoesNotCommitWhenCancelFailsOnAnActiveCopy() throws Exception {
    PGBulkLoaderData data = new PGBulkLoaderData();
    Database db = mock(Database.class);
    data.db = db;
    PGCopyOutputStream copyOut = mock(PGCopyOutputStream.class);
    when(copyOut.isActive()).thenReturn(true);
    doThrow(new SQLException("connection reset")).when(copyOut).cancelCopy();

    PGBulkLoader loader = disposableLoader(data, copyOut);
    loader.dispose();

    verify(copyOut).cancelCopy();
    verify(copyOut, never()).endCopy();
    verify(copyOut, never()).close();
    verify(db).disconnect();
    assertNull(data.db);
  }

  /** A transform stopped before the first row opened neither the copy nor the connection. */
  @Test
  void disposeSurvivesWithoutACopyOrConnection() throws Exception {
    PGBulkLoaderData data = new PGBulkLoaderData();
    data.db = null;
    PGBulkLoader loader = disposableLoader(data, null);

    assertDoesNotThrow(loader::dispose);
  }

  private static PGBulkLoaderMeta getPgBulkLoaderMock(String DbNameOverride) {
    PGBulkLoaderMeta pgBulkLoaderMetaMock = mock(PGBulkLoaderMeta.class);
    when(pgBulkLoaderMetaMock.getDbNameOverride()).thenReturn(DbNameOverride);

    return pgBulkLoaderMetaMock;
  }

  private static DatabaseMeta getDatabaseMetaSpy() {
    return spy(
        new DatabaseMeta(
            CONNECTION_NAME,
            "POSTGRESQL",
            "Native",
            CONNECTION_DB_HOST,
            CONNECTION_DB_NAME,
            CONNECTION_DB_PORT,
            CONNECTION_DB_USERNAME,
            CONNECTION_DB_PASSWORD));
  }
}
