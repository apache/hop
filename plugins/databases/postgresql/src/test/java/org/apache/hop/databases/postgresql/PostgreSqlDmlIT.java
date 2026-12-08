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

package org.apache.hop.databases.postgresql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlColumns;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatementBuilder;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.junit.dml.RealDriverDmlScenario;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Runs the multi-row INSERT, UPDATE, DELETE and upsert statements the PostgreSQL dialect declares
 * against PostgreSQL 18 and 14 through a multi-row batch, with and without pgjdbc's {@code
 * reWriteBatchedInserts}, at the parameter limit, and checks why the derived tables are cast on
 * every row. Needs Docker; run with {@code -Dtest=PostgreSqlDmlIT}. {@code
 * -Dhop.dml.benchmark=true} also times 100,000 rows of each operation, one row per statement
 * against 100.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class PostgreSqlDmlIT {

  private static final Map<String, PostgreSQLContainer<?>> CONTAINERS = new HashMap<>();

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
  }

  @AfterAll
  static void stopContainers() {
    CONTAINERS.values().forEach(PostgreSQLContainer::stop);
  }

  private static synchronized PostgreSQLContainer<?> container(String image) {
    return CONTAINERS.computeIfAbsent(
        image,
        name -> {
          PostgreSQLContainer<?> container = new PostgreSQLContainer<>(name);
          container.start();
          return container;
        });
  }

  private static Connection connect(String image, boolean rewrite) throws SQLException {
    PostgreSQLContainer<?> container = container(image);
    String url = container.getJdbcUrl();
    if (rewrite) {
      url += (url.contains("?") ? "&" : "?") + "reWriteBatchedInserts=true";
    }
    return DriverManager.getConnection(url, container.getUsername(), container.getPassword());
  }

  private static DatabaseMeta databaseMeta(boolean rewrite) {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new PostgreSqlDatabaseMeta());
    if (rewrite) {
      databaseMeta.addExtraOption(databaseMeta.getPluginId(), "reWriteBatchedInserts", "true");
    }
    return databaseMeta;
  }

  @ParameterizedTest
  @CsvSource({
    "postgres:18, 1, false",
    "postgres:18, 2, false",
    "postgres:18, 5, false",
    "postgres:18, 2, true",
    "postgres:18, 5, true",
    "postgres:14, 1, false",
    "postgres:14, 2, false",
    "postgres:14, 5, false",
  })
  void theDeclaredStatementsWork(String image, int rowsPerStatement, boolean rewrite)
      throws Exception {
    try (Connection connection = connect(image, rewrite)) {
      String server = image + (rewrite ? " rewrite" : "") + " x" + rowsPerStatement;
      System.out.println(server + ": " + connection.getMetaData().getDatabaseProductVersion());
      RealDriverDmlScenario.assertDeclaredStatements(
              connection, databaseMeta(rewrite), "dml_test", rowsPerStatement)
          .forEach(sql -> System.out.println(server + ": " + sql));
    }
  }

  /**
   * An UPDATE of changed rows only that returns its rows, on a key that is not unique: a row that
   * changes two records comes back twice, an unchanged row and a missing key not at all.
   */
  @ParameterizedTest
  @CsvSource({"postgres:18", "postgres:14"})
  void anUpdateReturnsTheRowsThatChanged(String image) throws Exception {
    DmlSpec spec =
        DmlSpec.update(
                "dml_returning",
                List.of(new DmlColumn("id", "int8")),
                List.of(new DmlColumn("name", "varchar")),
                true)
            .withRowNumbersReturned();
    String sql =
        DmlStatementBuilder.build(
                databaseMeta(false), new PostgreSqlDatabaseMeta().getDmlSyntax(), null, spec, 3)
            .getSql();
    try (Connection connection = connect(image, false);
        Statement setUp = connection.createStatement()) {
      setUp.execute("DROP TABLE IF EXISTS dml_returning");
      setUp.execute("CREATE TABLE dml_returning (id BIGINT, name VARCHAR(20))");
      setUp.execute(
          "INSERT INTO dml_returning VALUES (1, 'a'), (1, 'b'), (2, 'x'), (3, 'c'), (3, NULL)");
      List<Integer> returned = new ArrayList<>();
      try (PreparedStatement update = connection.prepareStatement(sql)) {
        // Row 1 changes both records of key 1, row 2 nothing, row 3 a key that is not there.
        Object[] parameters = {1L, "z", 2L, "x", 4L, "q"};
        for (int i = 0; i < parameters.length; i++) {
          update.setObject(i + 1, parameters[i]);
        }
        try (ResultSet rows = update.executeQuery()) {
          while (rows.next()) {
            returned.add(rows.getInt(1));
          }
        }
      }
      assertEquals(List.of(1, 1), returned, sql);
      try (ResultSet rows =
          setUp.executeQuery("SELECT count(*) FROM dml_returning WHERE name = 'z'")) {
        assertTrue(rows.next());
        assertEquals(2, rows.getInt(1));
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"postgres:18, false", "postgres:18, true", "postgres:14, false"})
  void statementsAtTheParameterLimitWork(String image, boolean rewrite) throws Exception {
    try (Connection connection = connect(image, rewrite)) {
      RealDriverDmlScenario.assertLimitsHold(
              connection, databaseMeta(rewrite), "dml_limit", 100_000)
          .forEach(line -> System.out.println(image + (rewrite ? " rewrite" : "") + ": " + line));
    }
  }

  /**
   * A table of 1000 columns, 999 of them VARCHAR(6): about as wide as a row of short values gets
   * before it no longer fits a page. The parameter limit caps a statement at 65 rows.
   */
  @ParameterizedTest
  @CsvSource({"postgres:18, false", "postgres:18, true"})
  void aWideTableIsWrittenInStatementsOfSeveralRows(String image, boolean rewrite)
      throws Exception {
    try (Connection connection = connect(image, rewrite)) {
      System.out.println(
          image
              + (rewrite ? " rewrite" : "")
              + ": "
              + RealDriverDmlScenario.assertWideTableWritten(
                  connection, databaseMeta(rewrite), "dml_wide", 999, "VARCHAR(6)", 6, 1000));
    }
  }

  /** 65535 parameters is the real limit: pgjdbc refuses to prepare a statement with one more. */
  @Test
  void oneParameterMoreThanTheLimitIsRefused() throws Exception {
    try (Connection connection = connect("postgres:18", false)) {
      for (int parameters : new int[] {65535, 65536}) {
        StringBuilder sql = new StringBuilder("SELECT 1 WHERE 1 IN (");
        for (int i = 0; i < parameters; i++) {
          sql.append(i == 0 ? "?" : ", ?");
        }
        sql.append(')');
        if (parameters == 65535) {
          try (PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            for (int i = 1; i <= parameters; i++) {
              statement.setInt(i, i);
            }
            statement.executeQuery().close();
          }
        } else {
          SQLException e =
              assertThrows(SQLException.class, () -> connection.prepareStatement(sql.toString()));
          System.out.println("PostgreSQL with " + parameters + " parameters: " + e.getMessage());
        }
      }
    }
  }

  /**
   * Why every row of a derived table is cast. A cast on the first row alone types the untyped
   * parameters of the other rows (a timestamp), but a typed parameter of another row that doesn't
   * match the first row's type (a bigint bound for a varchar column) fails.
   */
  @Test
  void aCastOnTheFirstRowAloneIsNotEnough() throws Exception {
    try (Connection connection = connect("postgres:18", false)) {
      connection.setAutoCommit(true);
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS dml_casts");
        statement.execute(
            "CREATE TABLE dml_casts (id INTEGER PRIMARY KEY, ts TIMESTAMP, v VARCHAR)");
        statement.execute("INSERT INTO dml_casts VALUES (1, NULL, NULL), (2, NULL, NULL)");
      }
      String firstRowOnly =
          "UPDATE dml_casts AS t SET ts = s.ts, v = s.v FROM (VALUES"
              + " (CAST(? AS int4), CAST(? AS timestamp), CAST(? AS varchar)), (?, ?, ?))"
              + " AS s (id, ts, v) WHERE t.id = s.id";
      Timestamp ts = Timestamp.valueOf("2026-10-22 10:11:12");
      try (PreparedStatement statement = connection.prepareStatement(firstRowOnly)) {
        statement.setInt(1, 1);
        statement.setTimestamp(2, ts);
        statement.setString(3, "a");
        statement.setInt(4, 2);
        statement.setTimestamp(5, ts);
        statement.setString(6, "b");
        assertEquals(2, statement.executeUpdate(), "untyped parameters of row 2 follow row 1");
        statement.setLong(6, 42L);
        SQLException e = assertThrows(SQLException.class, statement::executeUpdate);
        System.out.println("PostgreSQL, first row cast, bigint for varchar: " + e.getMessage());
      }

      // The builder's statement, with every row cast, takes both.
      List<DmlColumn> columns =
          DmlColumns.fromTable(
              connection.getMetaData(),
              new PostgreSqlDatabaseMeta(),
              null,
              "dml_casts",
              List.of("id", "ts", "v"));
      DmlSyntax syntax = new PostgreSqlDatabaseMeta().getDmlSyntax();
      String everyRow =
          DmlStatementBuilder.build(
                  databaseMeta(false),
                  syntax,
                  null,
                  DmlSpec.update("dml_casts", columns.subList(0, 1), columns.subList(1, 3)),
                  2)
              .getSql();
      System.out.println("PostgreSQL multi-row UPDATE: " + everyRow);
      try (PreparedStatement statement = connection.prepareStatement(everyRow)) {
        statement.setInt(1, 1);
        statement.setTimestamp(2, ts);
        statement.setString(3, "a");
        statement.setInt(4, 2);
        statement.setTimestamp(5, ts);
        statement.setLong(6, 42L);
        assertEquals(2, statement.executeUpdate());
      }
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE dml_casts");
      }
    }
  }

  /**
   * With {@code reWriteBatchedInserts=true} pgjdbc also folds a batch of INSERTs that already carry
   * several rows into larger ones, and reports {@code SUCCESS_NO_INFO} for each; the entry it
   * blames for a failure then counts its own statements. The dialect gives no hint for a failed
   * INSERT with a VALUES list of several rows, with or without the option, so a multi-row batch
   * never trusts such an entry number.
   */
  @Test
  void multiRowInsertsAndTheBatchEntryHint() throws Exception {
    PostgreSqlDatabaseMeta dialect = new PostgreSqlDatabaseMeta();
    for (boolean rewrite : new boolean[] {false, true}) {
      try (Connection connection = connect("postgres:18", rewrite)) {
        connection.setAutoCommit(true);
        try (Statement statement = connection.createStatement()) {
          statement.execute("DROP TABLE IF EXISTS dml_rewrite");
          statement.execute(
              "CREATE TABLE dml_rewrite (id INTEGER PRIMARY KEY, v VARCHAR NOT NULL)");
        }
        connection.setAutoCommit(false);
        String twoRows = "INSERT INTO dml_rewrite (id, v) VALUES (?, ?), (?, ?)";
        try (PreparedStatement statement = connection.prepareStatement(twoRows)) {
          for (int entry = 0; entry < 3; entry++) {
            statement.setInt(1, entry * 2 + 1);
            statement.setString(2, "a");
            statement.setInt(3, entry * 2 + 2);
            statement.setString(4, "b");
            statement.addBatch();
          }
          int[] counts = statement.executeBatch();
          connection.commit();
          System.out.println(
              "PostgreSQL rewrite=" + rewrite + ", 3 two-row INSERTs: " + Arrays.toString(counts));
          if (rewrite) {
            // pgjdbc folds multi-row INSERTs too, in powers of two (3 entries: 2 + 1), and then
            // only says the folded ones succeeded.
            assertArrayEquals(
                new int[] {Statement.SUCCESS_NO_INFO, Statement.SUCCESS_NO_INFO, 2}, counts);
          } else {
            assertArrayEquals(new int[] {2, 2, 2}, counts);
          }

          // Entry 1 of 3 fails on its second row.
          for (int entry = 0; entry < 3; entry++) {
            statement.setInt(1, 100 + entry * 2);
            statement.setString(2, "a");
            statement.setInt(3, 101 + entry * 2);
            if (entry == 1) {
              statement.setNull(4, java.sql.Types.VARCHAR);
            } else {
              statement.setString(4, "b");
            }
            statement.addBatch();
          }
          BatchUpdateException e =
              assertThrows(BatchUpdateException.class, statement::executeBatch);
          connection.rollback();
          int hint = dialect.getFailedBatchEntry(e);
          System.out.println(
              "PostgreSQL rewrite="
                  + rewrite
                  + ", entry 1 of 3 fails: hint "
                  + hint
                  + ", message: "
                  + e.getMessage());
          // The message shows a VALUES list of several rows, which is what a rewritten batch looks
          // like: no hint, so the batch recovers without one rather than trust a wrong entry.
          assertEquals(-1, hint);
        }
        try (Statement statement = connection.createStatement()) {
          statement.execute("DROP TABLE dml_rewrite");
        }
        connection.commit();
      }
    }
  }

  /** The hint for a failed multi-row UPDATE, whose rows are cast: the failing statement. */
  @Test
  void theBatchEntryHintOfAMultiRowUpdateIsTheStatement() throws Exception {
    try (Connection connection = connect("postgres:18", false)) {
      connection.setAutoCommit(true);
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS dml_hint");
        statement.execute("CREATE TABLE dml_hint (id INTEGER PRIMARY KEY, v VARCHAR NOT NULL)");
        statement.execute("INSERT INTO dml_hint SELECT g, 'x' FROM generate_series(1, 10) g");
      }
      connection.setAutoCommit(false);
      List<DmlColumn> columns =
          DmlColumns.fromTable(
              connection.getMetaData(),
              new PostgreSqlDatabaseMeta(),
              null,
              "dml_hint",
              List.of("id", "v"));
      String sql =
          DmlStatementBuilder.build(
                  databaseMeta(false),
                  new PostgreSqlDatabaseMeta().getDmlSyntax(),
                  null,
                  DmlSpec.update("dml_hint", columns.subList(0, 1), columns.subList(1, 2)),
                  2)
              .getSql();
      try (PreparedStatement statement = connection.prepareStatement(sql)) {
        for (int entry = 0; entry < 4; entry++) {
          statement.setInt(1, entry * 2 + 1);
          statement.setString(2, "y");
          statement.setInt(3, entry * 2 + 2);
          if (entry == 2) {
            statement.setNull(4, java.sql.Types.VARCHAR);
          } else {
            statement.setString(4, "y");
          }
          statement.addBatch();
        }
        BatchUpdateException e = assertThrows(BatchUpdateException.class, statement::executeBatch);
        connection.rollback();
        int hint = new PostgreSqlDatabaseMeta().getFailedBatchEntry(e);
        System.out.println("PostgreSQL multi-row UPDATE, entry 2 of 4 fails: hint " + hint);
        assertTrue(hint == -1 || hint == 2, "hint " + hint);
      }
      try (Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE dml_hint");
      }
      connection.commit();
    }
  }

  /**
   * Times 100,000 rows of every operation and form, one row per statement against 100 and 1000,
   * commit every 1000 rows, with and without {@code reWriteBatchedInserts}. Run with {@code
   * -Dhop.dml.benchmark=true}.
   */
  @Test
  @EnabledIfSystemProperty(named = "hop.dml.benchmark", matches = "true")
  void measure() throws Exception {
    for (boolean rewrite : new boolean[] {false, true}) {
      try (Connection connection = connect("postgres:18", rewrite)) {
        for (int rowsPerStatement : new int[] {100, 1000}) {
          List<String> lines =
              RealDriverDmlScenario.assertWrittenAndTime(
                  connection, databaseMeta(rewrite), "dml_bench", 100_000, rowsPerStatement, 1000);
          assertNotNull(lines);
          lines.forEach(
              line ->
                  System.out.println(
                      "postgres:18" + (rewrite ? " rewrite" : "") + " BENCH " + line));
        }
      }
    }
  }

  /**
   * Times the two DELETE forms of several rows against each other, with 100 rows per statement. Run
   * with {@code -Dhop.dml.benchmark=true}.
   */
  @Test
  @EnabledIfSystemProperty(named = "hop.dml.benchmark", matches = "true")
  void measureDeleteForms() throws Exception {
    for (DmlSyntax.DeleteForm form :
        new DmlSyntax.DeleteForm[] {
          DmlSyntax.DeleteForm.ROW_VALUE_IN,
          DmlSyntax.DeleteForm.USING_SOURCE,
          DmlSyntax.DeleteForm.ROW_VALUE_IN,
          DmlSyntax.DeleteForm.USING_SOURCE
        }) {
      DatabaseMeta databaseMeta = new DatabaseMeta();
      databaseMeta.setIDatabase(
          new PostgreSqlDatabaseMeta() {
            @Override
            public DmlSyntax getDmlSyntax() {
              return super.getDmlSyntax().withDeleteForm(form);
            }
          });
      try (Connection connection = connect("postgres:18", false)) {
        for (int rowsPerStatement : new int[] {100, 1000}) {
          RealDriverDmlScenario.assertWrittenAndTime(
                  connection, databaseMeta, "dml_bench", 100_000, rowsPerStatement, 1000)
              .stream()
              .filter(line -> line.startsWith("DELETE"))
              .forEach(line -> System.out.println("postgres:18 " + form + " BENCH " + line));
        }
      }
    }
  }
}
