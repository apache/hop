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

package org.apache.hop.databases.iotdb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Date;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.utility.DockerImageName;

/** The table model through Hop's Database API against a real IoTDB server. */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class IoTDBDatabaseMetaIT {

  private static final String IMAGE = "apache/iotdb:2.0.12-standalone";
  private static final int PORT = 6667;
  private static final String DATABASE = "hop_iotdb";
  private static final String TABLE = "readings";

  private static GenericContainer<?> container;
  private static DatabaseMeta databaseMeta;

  @BeforeAll
  static void setUp() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(IoTDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");

    container =
        new GenericContainer<>(DockerImageName.parse(IMAGE))
            .withExposedPorts(PORT)
            .withCommand("bash", "-c", startupCommand())
            .waitingFor(
                new WaitAllStrategy()
                    .withStrategy(
                        Wait.forLogMessage(
                            ".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                    .withStrategy(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofMinutes(3)));
    container.start();

    createDatabase();
    databaseMeta = databaseMeta();
    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      database.execStatement(createTableStatement());
    }
  }

  @AfterAll
  static void tearDown() {
    if (container != null) {
      container.stop();
    }
  }

  @Test
  void insertsAndReadsTableModelRows() throws Exception {
    Timestamp time = Timestamp.valueOf(LocalDateTime.of(2024, 3, 1, 12, 0, 0, 123_000_000));
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaTimestamp("time"));
    rowMeta.addValueMeta(new ValueMetaString("device"));
    rowMeta.addValueMeta(new ValueMetaString("model"));
    rowMeta.addValueMeta(new ValueMetaNumber("temperature"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("energy"));
    rowMeta.addValueMeta(new ValueMetaBoolean("active"));
    rowMeta.addValueMeta(new ValueMetaString("note"));
    Object[] row = {time, "dev-1", "M1", 42.5, new BigDecimal("12.25"), true, "ready"};

    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      assertFalse(database.getUseBatchInsert(true));
      database.setCommit(1000);
      database.prepareInsert(rowMeta, TABLE);
      database.setValuesInsert(rowMeta, row);
      database.insertRow();
      database.commit(true);
    }

    List<Object[]> rows;
    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      rows =
          database.getRows(
              "SELECT time, device, model, temperature, energy, active, note FROM readings"
                  + " WHERE device = 'dev-1'",
              -1);
    }

    assertEquals(1, rows.size());
    Object[] result = rows.get(0);
    assertEquals(time.getTime(), ((Timestamp) result[0]).getTime());
    assertEquals("dev-1", result[1]);
    assertEquals("M1", result[2]);
    assertEquals(42.5d, ((Number) result[3]).doubleValue(), 0.0000001d);
    assertEquals(12.25d, ((Number) result[4]).doubleValue(), 0.0000001d);
    assertEquals(Boolean.TRUE, result[5]);
    assertEquals("ready", result[6]);
  }

  @Test
  void writesHopDateValuesIntoTimeColumns() throws Exception {
    Date time =
        new Date(
            Timestamp.valueOf(LocalDateTime.of(2024, 3, 1, 12, 34, 56, 789_000_000)).getTime());
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaDate("time"));
    rowMeta.addValueMeta(new ValueMetaString("device"));
    rowMeta.addValueMeta(new ValueMetaNumber("temperature"));
    rowMeta.addValueMeta(new ValueMetaString("note"));
    Object[] row = {time, "dev-date-1", 23.5d, "date write"};

    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      database.execStatement("DROP TABLE IF EXISTS date_time_test");
      database.execStatement(
          "CREATE TABLE date_time_test ("
              + "time TIMESTAMP TIME, "
              + "device STRING TAG, "
              + "temperature DOUBLE FIELD, "
              + "note STRING FIELD"
              + ")");
      database.prepareInsert(rowMeta, "date_time_test");
      database.setValuesInsert(rowMeta, row);
      database.insertRow();
      database.commit(true);

      List<Object[]> rows =
          database.getRows("SELECT time FROM date_time_test WHERE device = 'dev-date-1'", -1);
      assertEquals(1, rows.size());
      assertEquals(time.getTime(), ((Timestamp) rows.get(0)[0]).getTime());
    }
  }

  @Test
  void readsIoTDBDateColumns() throws Exception {
    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      database.execStatement("DROP TABLE IF EXISTS calendar_dates");
      database.execStatement(
          "CREATE TABLE calendar_dates ("
              + "time TIMESTAMP TIME, "
              + "device STRING TAG, "
              + "day DATE FIELD"
              + ")");
    }

    try (Connection connection =
            DriverManager.getConnection(databaseMeta.getURL(new Variables()), "root", "root");
        PreparedStatement insert =
            connection.prepareStatement(
                "INSERT INTO calendar_dates (time, device, day) VALUES (?, ?, ?)")) {
      insert.setTimestamp(1, Timestamp.valueOf(LocalDateTime.of(2024, 3, 1, 12, 0)));
      insert.setString(2, "dev-date-read");
      insert.setDate(3, java.sql.Date.valueOf("2024-03-01"));
      insert.executeUpdate();
    }

    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      List<Object[]> rows =
          database.getRows("SELECT day FROM calendar_dates WHERE device = 'dev-date-read'", -1);
      assertEquals(1, rows.size());
      assertEquals(java.sql.Date.valueOf("2024-03-01"), rows.get(0)[0]);
    }
  }

  @Test
  void tableStructureUpdatesWorkAgainstIoTDB() throws Exception {
    IoTDBDatabaseMeta nativeMeta = new IoTDBDatabaseMeta();
    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      database.execStatement("DROP TABLE IF EXISTS alter_test");
      database.execStatement(
          "CREATE TABLE alter_test ("
              + "time TIMESTAMP TIME, "
              + "device STRING TAG, "
              + "temperature DOUBLE FIELD, "
              + "pressure FLOAT FIELD"
              + ")");

      database.execStatement(
          nativeMeta.getAddColumnStatement(
              "alter_test", new ValueMetaString("humidity"), null, false, null, false));
      assertEquals(0, database.getRows("SELECT humidity FROM alter_test", -1).size());

      database.execStatement(
          nativeMeta.getModifyColumnStatement(
              "alter_test", new ValueMetaNumber("pressure"), null, false, null, false));
      assertEquals(0, database.getRows("SELECT pressure FROM alter_test", -1).size());

      database.execStatement(
          nativeMeta.getDropColumnStatement(
              "alter_test", new ValueMetaString("humidity"), null, false, null, false));
      assertThrows(
          HopDatabaseException.class,
          () -> database.getRows("SELECT humidity FROM alter_test", -1));
    }
  }

  @Test
  void truncateDeletesTableRows() throws Exception {
    IoTDBDatabaseMeta nativeMeta = new IoTDBDatabaseMeta();
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaTimestamp("time"));
    rowMeta.addValueMeta(new ValueMetaString("device"));
    rowMeta.addValueMeta(new ValueMetaNumber("temperature"));
    Object[] row = {Timestamp.valueOf(LocalDateTime.of(2024, 3, 1, 12, 0)), "dev-delete", 1.5d};

    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      database.execStatement("DROP TABLE IF EXISTS delete_test");
      database.execStatement(
          "CREATE TABLE delete_test ("
              + "time TIMESTAMP TIME, "
              + "device STRING TAG, "
              + "temperature DOUBLE FIELD"
              + ")");
      database.prepareInsert(rowMeta, "delete_test");
      database.setValuesInsert(rowMeta, row);
      database.insertRow();
      database.commit(true);
      assertEquals(1, database.getRows("SELECT device FROM delete_test", -1).size());

      database.execStatement(nativeMeta.getTruncateTableStatement("delete_test"));
      assertEquals(0, database.getRows("SELECT device FROM delete_test", -1).size());
    }
  }

  @Test
  void metadataListsTheTable() throws Exception {
    try (Database database = new Database(log(), new Variables(), databaseMeta)) {
      database.connect();
      DatabaseMetaData jdbcMetaData = database.getDatabaseMetaData();
      try (ResultSet tables = jdbcMetaData.getTables(null, DATABASE, TABLE, null)) {
        boolean found = false;
        while (tables.next()) {
          if (TABLE.equals(tables.getString("TABLE_NAME"))) {
            found = true;
            break;
          }
        }
        assertTrue(found, "The metadata should list " + TABLE);
      }
    }
  }

  private static void createDatabase() throws Exception {
    String url =
        new IoTDBDatabaseMeta()
            .getURL(container.getHost(), Integer.toString(container.getMappedPort(PORT)), "");
    try (Connection connection = DriverManager.getConnection(url, "root", "root");
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE);
    }
  }

  private static DatabaseMeta databaseMeta() {
    return new DatabaseMeta(
        "iotdb",
        "IOTDB",
        "Native",
        container.getHost(),
        DATABASE,
        Integer.toString(container.getMappedPort(PORT)),
        "root",
        "root");
  }

  private static String createTableStatement() {
    return "CREATE TABLE "
        + DATABASE
        + "."
        + TABLE
        + " ("
        + "time TIMESTAMP TIME, "
        + "device STRING TAG, "
        + "model STRING ATTRIBUTE, "
        + "temperature DOUBLE FIELD, "
        + "energy DOUBLE FIELD, "
        + "active BOOLEAN FIELD, "
        + "note STRING FIELD"
        + ")";
  }

  private static LoggingObject log() {
    return new LoggingObject("iotdb-test");
  }

  private static String startupCommand() {
    return "set -e; "
        + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
        + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
        + "grep -q \"^${key}=${value}$\" \"$file\"; }; "
        + "set_property MEMORY_SIZE 768M /iotdb/conf/datanode-env.sh; "
        + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
        + "exec /iotdb/sbin/entrypoint.sh all";
  }
}
