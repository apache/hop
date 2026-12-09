/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.databases.mysql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.IBatchRowListener;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlOperation;
import org.apache.hop.core.database.dml.DmlPlan;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatementBuilder;
import org.apache.hop.core.database.dml.DmlStatements;
import org.apache.hop.core.database.dml.DmlSupport;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.junit.batch.DownloadedJdbcDriver;
import org.apache.hop.junit.dml.RealDriverDmlScenario;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Runs the multi-row INSERT, UPDATE, DELETE and ON DUPLICATE KEY statements the MySQL dialect
 * declares against MySQL 9 through a multi-row batch, both upsert entries (row alias and {@code
 * VALUES(c)}), also with server-side prepared statements at the parameter limit, with the
 * Connector/J Hop downloads (it is not shipped, and not a build dependency). Needs Docker; runs
 * with {@code -Dhop.it.dml=true}.
 */
@EnabledIfSystemProperty(named = "hop.it.dml", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class MySqlDmlIT {

  private static final String PASSWORD = "hop-dml";
  private static GenericContainer<?> container;
  private static DownloadedJdbcDriver driver;

  @BeforeAll
  static void startContainer() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    container =
        new GenericContainer<>("mysql:9")
            .withEnv("MYSQL_ROOT_PASSWORD", PASSWORD)
            .withEnv("MYSQL_DATABASE", "hop")
            .withExposedPorts(3306)
            .waitingFor(Wait.forLogMessage(".*ready for connections.*port: 3306.*\\n", 1));
    container.start();
    MySqlDatabaseMeta dialect = new MySqlDatabaseMeta();
    driver =
        DownloadedJdbcDriver.load(
            dialect.getDriverDownload(),
            dialect.getDriverClass(),
            Path.of("target", "jdbc-drivers"));
  }

  @AfterAll
  static void stopContainer() {
    if (container != null) {
      container.stop();
    }
  }

  private static Connection connect(String options) throws Exception {
    String url =
        "jdbc:mysql://"
            + container.getHost()
            + ":"
            + container.getMappedPort(3306)
            + "/hop?allowPublicKeyRetrieval=true&useSSL=false";
    if (!options.isEmpty()) {
      url += "&" + options;
    }
    return driver.connect(url, "root", PASSWORD);
  }

  private static DatabaseMeta databaseMeta() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new MySqlDatabaseMeta());
    return databaseMeta;
  }

  @ParameterizedTest
  @CsvSource(
      value = {"1;", "2;", "5;", "2;useServerPrepStmts=true", "5;useServerPrepStmts=true"},
      delimiter = ';')
  void theDeclaredStatementsWork(int rowsPerStatement, String options) throws Exception {
    try (Connection connection = connect(options == null ? "" : options)) {
      String server = "mysql x" + rowsPerStatement + (options == null ? "" : " " + options);
      System.out.println(server + ": " + connection.getMetaData().getDatabaseProductVersion());
      RealDriverDmlScenario.assertDeclaredStatements(
              connection, databaseMeta(), "DML_TEST", rowsPerStatement)
          .forEach(sql -> System.out.println(server + ": " + sql));
    }
  }

  @ParameterizedTest
  @CsvSource(value = {"''", "useServerPrepStmts=true"})
  void statementsAtTheParameterLimitWork(String options) throws Exception {
    try (Connection connection = connect(options)) {
      RealDriverDmlScenario.assertLimitsHold(connection, databaseMeta(), "DML_LIMIT", 100_000)
          .forEach(line -> System.out.println("mysql " + options + ": " + line));
    }
  }

  /**
   * What an upsert of one row reports with Connector/J's defaults ({@code useAffectedRows=false},
   * so the server counts found rows): 1 for an insert, 2 for an update, 1 for a row found
   * unchanged. A multi-row batch reports a row of a multi-row upsert as {@code SUCCESS_NO_INFO}.
   */
  @Test
  void updateCountsOfAnUpsert() throws Exception {
    try (Connection connection = connect("")) {
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS DML_COUNTS");
        statement.execute("CREATE TABLE DML_COUNTS (ID INT PRIMARY KEY, V VARCHAR(10))");
      }
      List<DmlColumn> keys = List.of(DmlColumn.of("ID"));
      List<DmlColumn> values = List.of(DmlColumn.of("V"));
      DmlSyntax syntax = new MySqlDatabaseMeta().getDmlSyntax();
      for (DmlSyntax.Upsert upsert : syntax.upserts(UpsertForm.ON_DUPLICATE_KEY)) {
        String sql =
            DmlStatementBuilder.build(
                    databaseMeta(),
                    syntax,
                    upsert,
                    DmlSpec.upsert("DML_COUNTS", keys, values, values, true),
                    1)
                .getSql();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
          int id = upsert.rowAlias() ? 1 : 2;
          statement.setInt(1, id);
          statement.setString(2, "a");
          int inserted = statement.executeUpdate();
          statement.setString(2, "b");
          int updated = statement.executeUpdate();
          int unchanged = statement.executeUpdate();
          System.out.println(
              "MySQL "
                  + sql
                  + ": insert="
                  + inserted
                  + ", update="
                  + updated
                  + ", unchanged="
                  + unchanged);
          assertEquals(1, inserted);
          assertEquals(2, updated);
          assertTrue(unchanged == 1 || unchanged == 0, "unchanged " + unchanged);
        }
      }
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE DML_COUNTS");
      }
    }
  }

  /**
   * A table of 1000 columns, 999 of them VARCHAR(5) in ASCII: InnoDB keeps short values in the row,
   * and the longest such a row can be has to fit in half a page (8126 bytes) when the table is
   * created. The parameter limit caps a statement at 65 rows.
   */
  @ParameterizedTest
  @CsvSource(value = {"''", "useServerPrepStmts=true"})
  void aWideTableIsWrittenInStatementsOfSeveralRows(String options) throws Exception {
    try (Connection connection = connect(options)) {
      System.out.println(
          "mysql "
              + options
              + ": "
              + RealDriverDmlScenario.assertWideTableWritten(
                  connection,
                  databaseMeta(),
                  "DML_WIDE",
                  999,
                  "VARCHAR(5) CHARACTER SET ascii",
                  5,
                  1000));
    }
  }

  /**
   * The values of one statement have to fit in one packet of the server's max_allowed_packet, where
   * a batch of one-row statements only needs each row to fit. 4 MB is the default of MySQL 5.7 and
   * of many hosted servers; 100 rows of 4 values of 64 KB make a statement of 25 MB.
   */
  @ParameterizedTest
  @CsvSource(value = {"''", "useServerPrepStmts=true"})
  void aStatementLargerThanTheServersPacketLimitIsWritten(String options) throws Exception {
    long previous;
    try (Connection admin = connect("");
        Statement statement = admin.createStatement()) {
      try (ResultSet resultSet = statement.executeQuery("SELECT @@GLOBAL.max_allowed_packet")) {
        resultSet.next();
        previous = resultSet.getLong(1);
      }
      statement.execute("SET GLOBAL max_allowed_packet = 4194304");
    }
    // The driver reads the limit when it connects.
    try (Connection connection = connect(options)) {
      System.out.println(
          "mysql max_allowed_packet=4M "
              + options
              + ": "
              + RealDriverDmlScenario.assertWideTableWritten(
                  connection, databaseMeta(), "DML_PACKET", 4, "MEDIUMTEXT", 65_536, 100));
    } finally {
      try (Connection admin = connect("");
          Statement statement = admin.createStatement()) {
        statement.execute("SET GLOBAL max_allowed_packet = " + previous);
      }
    }
  }

  /**
   * Outside strict SQL mode a multi-row INSERT writes the column default for a NULL in a NOT NULL
   * column and only warns, where the one-row INSERT fails. The plan then falls back to one row per
   * statement, and says why.
   */
  @Test
  void withoutStrictModeInsertsAreOneRowPerStatement() throws Exception {
    try (Connection connection = connect("")) {
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS DML_LOOSE");
        statement.execute("CREATE TABLE DML_LOOSE (ID INT PRIMARY KEY, V VARCHAR(10) NOT NULL)");
        statement.execute("SET SESSION sql_mode = ''");
        // What the plan protects against: the bad row is changed instead of refused.
        statement.executeUpdate("INSERT INTO DML_LOOSE VALUES (1, 'a'), (2, NULL)");
        try (ResultSet rs = statement.executeQuery("SELECT V FROM DML_LOOSE WHERE ID = 2")) {
          assertTrue(rs.next());
          assertEquals("", rs.getString(1));
        }
        assertThrows(
            SQLException.class,
            () -> statement.executeUpdate("INSERT INTO DML_LOOSE VALUES (3, NULL)"));
      }
      DmlSpec insert = DmlSpec.insert("DML_LOOSE", List.of(DmlColumn.of("ID"), DmlColumn.of("V")));
      DmlSupport.Options options = new DmlSupport.Options(null, 100, false);

      DmlPlan loose =
          DmlSupport.planStatements(
              databaseMeta(), connection.getMetaData(), insert, null, "DML_LOOSE", options);
      System.out.println("mysql sql_mode='': " + loose.getNote());
      assertEquals(1, loose.getRowsPerStatement());
      assertTrue(loose.getNote().contains("STRICT_TRANS_TABLES"), loose.getNote());

      try (Statement statement = connection.createStatement()) {
        statement.execute("SET SESSION sql_mode = 'STRICT_TRANS_TABLES'");
      }
      DmlPlan strict =
          DmlSupport.planStatements(
              databaseMeta(), connection.getMetaData(), insert, null, "DML_LOOSE", options);
      assertEquals(100, strict.getRowsPerStatement());

      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE DML_LOOSE");
      }
    }
  }

  /**
   * A table without transactions (MyISAM) writes a bad row of a multi-row INSERT with an adjusted
   * value in strict mode too, where a one-row INSERT fails. The plan gives it one row per
   * statement, and an InnoDB table several, a temporary one too.
   */
  @Test
  void aTableWithoutTransactionsGetsOneRowPerStatement() throws Exception {
    try (Connection connection = connect("")) {
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS DML_MYISAM");
        statement.execute(
            "CREATE TABLE DML_MYISAM (ID INT PRIMARY KEY, V VARCHAR(5) NOT NULL) ENGINE=MyISAM");
        statement.execute(
            "CREATE TEMPORARY TABLE DML_TEMP (ID INT PRIMARY KEY, V VARCHAR(5) NOT NULL)"
                + " ENGINE=InnoDB");
        // What the plan protects against, in the default strict mode.
        try (ResultSet rs = statement.executeQuery("SELECT @@SESSION.sql_mode")) {
          assertTrue(rs.next());
          assertTrue(MySqlDatabaseMeta.isStrictSqlMode(rs.getString(1)), rs.getString(1));
        }
        statement.executeUpdate(
            "INSERT INTO DML_MYISAM VALUES (1, 'ok'), (2, NULL), (3, 'toolong')");
        List<String> values = new ArrayList<>();
        try (ResultSet rs = statement.executeQuery("SELECT V FROM DML_MYISAM ORDER BY ID")) {
          while (rs.next()) {
            values.add(rs.getString(1));
          }
        }
        assertEquals(List.of("ok", "", "toolo"), values);
        assertThrows(
            SQLException.class,
            () -> statement.executeUpdate("INSERT INTO DML_MYISAM VALUES (4, NULL)"));
      }
      List<DmlColumn> columns = List.of(DmlColumn.of("ID"), DmlColumn.of("V"));

      DmlPlan myisam =
          DmlSupport.planStatements(
              databaseMeta(), connection.getMetaData(), DmlSpec.insert("DML_MYISAM", columns), 100);
      System.out.println("mysql MyISAM: " + myisam.getNote());
      assertEquals(1, myisam.getRowsPerStatement());
      assertTrue(myisam.getNote().contains("MyISAM"), myisam.getNote());

      DmlPlan temporary =
          DmlSupport.planStatements(
              databaseMeta(), connection.getMetaData(), DmlSpec.insert("DML_TEMP", columns), 100);
      assertEquals(100, temporary.getRowsPerStatement(), temporary.getNote());
      assertTrue(temporary.getMaxStatementBytes() > 0);

      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE DML_MYISAM");
      }
    }
  }

  /**
   * Bytes that aren't valid UTF-8, as a key and as a new value, in an UPDATE of several rows on a
   * connection with Hop's default options: {@code useCursorFetch=true} makes the server prepare the
   * statement, and a parameter of the derived table is then utf8mb4 text that can't hold those
   * bytes (error 3854). Cast as bound, every row is written by the one multi-row statement; without
   * the cast that statement fails and each row is written on its own, the same rows, more slowly.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void bytesThatArentUtf8AreUpdatedInOneStatement(boolean castAsBound) throws Exception {
    int rows = 4;
    try (Connection connection = connect("useCursorFetch=true&defaultFetchSize=500")) {
      connection.setAutoCommit(false);
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS DML_BYTES");
        statement.execute(
            "CREATE TABLE DML_BYTES (ID INT, BK VARBINARY(8), V VARBINARY(8), J JSON,"
                + " PRIMARY KEY (ID, BK))");
      }
      try (PreparedStatement insert =
          connection.prepareStatement("INSERT INTO DML_BYTES VALUES (?, ?, 0x00, '{}')")) {
        for (int id = 1; id <= rows; id++) {
          insert.setInt(1, id);
          insert.setBytes(2, notUtf8(id, 0));
          insert.executeUpdate();
        }
      }
      connection.commit();

      IRowMeta bindRowMeta = new RowMeta();
      bindRowMeta.addValueMeta(new ValueMetaInteger("ID"));
      bindRowMeta.addValueMeta(new ValueMetaBinary("BK"));
      bindRowMeta.addValueMeta(new ValueMetaBinary("V"));
      bindRowMeta.addValueMeta(new ValueMetaString("J"));
      DmlSpec spec =
          DmlSpec.update(
              "DML_BYTES",
              List.of(DmlColumn.of("ID"), DmlColumn.of("BK")),
              List.of(DmlColumn.of("V"), DmlColumn.of("J")));
      if (castAsBound) {
        spec = spec.withParametersCastAsBound(new MySqlDatabaseMeta(), bindRowMeta);
      }
      DmlPlan plan =
          DmlPlan.multiRow(DmlOperation.UPDATE, new MySqlDatabaseMeta().getDmlSyntax(), rows, null);
      DmlStatements statements =
          new DmlStatements(
              databaseMeta(),
              plan,
              spec,
              connection,
              (statement, parameterIndex, sourceIndex, value) -> {
                try {
                  if (value instanceof byte[] bytes) {
                    statement.setBytes(parameterIndex, bytes);
                  } else if (value instanceof Long id) {
                    statement.setLong(parameterIndex, id);
                  } else {
                    statement.setString(parameterIndex, (String) value);
                  }
                } catch (SQLException e) {
                  throw new HopDatabaseException(e);
                }
              },
              bindRowMeta);
      MultiRowBatch batch =
          new MultiRowBatch(
              connection, statements, new MySqlDatabaseMeta().getBatchFailureContract(), true);
      List<Long> written = new ArrayList<>();
      try {
        for (long id = 1; id <= rows; id++) {
          batch.add(
              new Object[] {id, notUtf8((int) id, 0), notUtf8((int) id, 1), "{\"id\": " + id + "}"},
              new Object[] {id});
        }
        batch.flush(
            new IBatchRowListener() {
              @Override
              public void rowWritten(Object[] outputRow) {
                written.add((Long) outputRow[0]);
              }

              @Override
              public void rowRejected(Object[] outputRow, String message, boolean attempted) {
                throw new AssertionError("row " + outputRow[0] + " rejected: " + message);
              }
            });
      } finally {
        batch.close();
      }
      System.out.println(
          "mysql bytes, cast as bound "
              + castAsBound
              + ": "
              + statements.statement(rows).getSql()
              + " -> fallback rows "
              + batch.getFallbackRows());

      assertEquals(List.of(1L, 2L, 3L, 4L), written);
      try (Statement statement = connection.createStatement();
          ResultSet rs = statement.executeQuery("SELECT ID, V, J FROM DML_BYTES ORDER BY ID")) {
        for (int id = 1; id <= rows; id++) {
          assertTrue(rs.next());
          assertEquals(id, rs.getInt(1));
          assertArrayEquals(notUtf8(id, 1), rs.getBytes(2));
          assertEquals("{\"id\": " + id + "}", rs.getString(3));
        }
      }
      assertEquals(castAsBound ? 0 : rows, batch.getFallbackRows());
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE DML_BYTES");
      }
      connection.commit();
    }
  }

  /**
   * A timestamp with fractional seconds, as a key and as a new value, in an UPDATE of several rows
   * on a connection with Hop's default options, with a NULL in the first row as Hop binds it
   * ({@code setNull(Types.TIMESTAMP)}). A server-prepared derived table with a NULL in a column
   * types that column as a DATETIME without fractional seconds: without the cast the statement
   * works, but writes 12:34:56 for 12:34:56.123452 in every other row, where the UPDATE of one row
   * writes the fraction. Cast as bound, the fraction is kept.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fractionalSecondsAreKeptInAnUpdateOfSeveralRows(boolean castAsBound) throws Exception {
    int rows = 4;
    try (Connection connection = connect("useCursorFetch=true&defaultFetchSize=500")) {
      connection.setAutoCommit(false);
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS DML_FRACTION");
        statement.execute(
            "CREATE TABLE DML_FRACTION (ID INT, KTS DATETIME(6), TS DATETIME(6), T TIMESTAMP(6),"
                + " PRIMARY KEY (ID, KTS))");
      }
      try (PreparedStatement insert =
          connection.prepareStatement("INSERT INTO DML_FRACTION VALUES (?, ?, NULL, NULL)")) {
        for (int id = 1; id <= rows; id++) {
          insert.setInt(1, id);
          insert.setTimestamp(2, fraction(id, 0));
          insert.executeUpdate();
        }
      }
      connection.commit();

      IRowMeta bindRowMeta = new RowMeta();
      bindRowMeta.addValueMeta(new ValueMetaInteger("ID"));
      bindRowMeta.addValueMeta(new ValueMetaTimestamp("KTS"));
      bindRowMeta.addValueMeta(new ValueMetaTimestamp("TS"));
      bindRowMeta.addValueMeta(new ValueMetaDate("T"));
      DmlSpec spec =
          DmlSpec.update(
              "DML_FRACTION",
              List.of(DmlColumn.of("ID"), DmlColumn.of("KTS")),
              List.of(DmlColumn.of("TS"), DmlColumn.of("T")));
      if (castAsBound) {
        spec = spec.withParametersCastAsBound(new MySqlDatabaseMeta(), bindRowMeta);
      }
      DmlPlan plan =
          DmlPlan.multiRow(DmlOperation.UPDATE, new MySqlDatabaseMeta().getDmlSyntax(), rows, null);
      DmlStatements statements =
          new DmlStatements(
              databaseMeta(),
              plan,
              spec,
              connection,
              (statement, parameterIndex, sourceIndex, value) -> {
                try {
                  if (value == null) {
                    statement.setNull(parameterIndex, Types.TIMESTAMP);
                  } else if (value instanceof Timestamp timestamp) {
                    statement.setTimestamp(parameterIndex, timestamp);
                  } else {
                    statement.setLong(parameterIndex, (Long) value);
                  }
                } catch (SQLException e) {
                  throw new HopDatabaseException(e);
                }
              },
              bindRowMeta);
      MultiRowBatch batch =
          new MultiRowBatch(
              connection, statements, new MySqlDatabaseMeta().getBatchFailureContract(), true);
      try {
        for (long id = 1; id <= rows; id++) {
          int n = (int) id;
          batch.add(
              new Object[] {
                id, fraction(n, 0), n == 1 ? null : fraction(n, 1), n == 1 ? null : fraction(n, 2)
              },
              new Object[] {id});
        }
        batch.flush(
            new IBatchRowListener() {
              @Override
              public void rowWritten(Object[] outputRow) {
                // checked in the table
              }

              @Override
              public void rowRejected(Object[] outputRow, String message, boolean attempted) {
                throw new AssertionError("row " + outputRow[0] + " rejected: " + message);
              }
            });
      } finally {
        batch.close();
      }
      System.out.println(
          "mysql fractional seconds, cast as bound "
              + castAsBound
              + ": "
              + statements.statement(rows).getSql());

      assertEquals(0, batch.getFallbackRows());
      try (Statement statement = connection.createStatement();
          ResultSet rs = statement.executeQuery("SELECT ID, TS, T FROM DML_FRACTION ORDER BY ID")) {
        for (int id = 1; id <= rows; id++) {
          assertTrue(rs.next());
          assertEquals(id, rs.getInt(1));
          if (id == 1) {
            assertNull(rs.getTimestamp(2));
            assertNull(rs.getTimestamp(3));
          } else if (castAsBound) {
            assertEquals(fraction(id, 1), rs.getTimestamp(2));
            assertEquals(fraction(id, 2), rs.getTimestamp(3));
          } else {
            // What the cast prevents: the fraction is cut off.
            assertEquals(0, rs.getTimestamp(2).getNanos(), "row " + id);
            assertEquals(0, rs.getTimestamp(3).getNanos(), "row " + id);
          }
        }
      }
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE DML_FRACTION");
      }
      connection.commit();
    }
  }

  /** A timestamp with microseconds, different per row and per variant. */
  private static Timestamp fraction(int id, int variant) {
    Timestamp timestamp = Timestamp.valueOf("2024-03-0" + (variant + 1) + " 12:34:56");
    timestamp.setNanos((123_450 + id) * 1000);
    return timestamp;
  }

  /** Bytes that are not valid UTF-8: 0xD5 needs a continuation byte, 0x1A isn't one. */
  private static byte[] notUtf8(int id, int variant) {
    return new byte[] {(byte) 0xD5, 0x1A, (byte) 0xBB, (byte) (0xD8 + variant), (byte) id};
  }

  /**
   * Times 100,000 inserted rows, also with the driver rewriting a batch of one-row INSERTs into
   * INSERTs of several rows itself. Run with {@code -Dhop.dml.benchmark=true}.
   */
  @ParameterizedTest
  @CsvSource(value = {"''", "rewriteBatchedStatements=true"})
  @EnabledIfSystemProperty(named = "hop.dml.benchmark", matches = "true")
  void measure(String options) throws Exception {
    try (Connection connection = connect(options)) {
      RealDriverDmlScenario.assertWrittenAndTime(
              connection, databaseMeta(), "DML_BENCH", 100_000, 100, 1000)
          .forEach(line -> System.out.println("mysql " + options + " BENCH " + line));
    }
  }
}
