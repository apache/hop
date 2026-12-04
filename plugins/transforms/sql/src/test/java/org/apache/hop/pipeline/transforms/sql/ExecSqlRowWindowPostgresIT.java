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

package org.apache.hop.pipeline.transforms.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.engines.local.transaction.SharedConnectionRun;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Sql;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Execute SQL with a commit size and an error hop on PostgreSQL, where a failed statement aborts
 * the transaction: with the row window (the default), with {@code
 * HOP_DATABASE_BATCH_RECOVERY=LEGACY} (a savepoint per row) and in a transactional pipeline (a
 * savepoint per row on the shared connection), for a parameterised INSERT and UPDATE. All three
 * must write the same rows, with the same counts, and send the same rows to the error hop.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class ExecSqlRowWindowPostgresIT {

  private static final int ROWS = 2_000;
  private static final int COMMIT_SIZE = 100;

  private static PostgreSQLContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    SharedConnectionRun.registerConnectionGroupExtensionPoint();
    container = new PostgreSQLContainer<>("postgres:16-alpine");
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** Every 97th row, the first and the last. */
  static List<Long> bad(int rows) {
    List<Long> bad = new ArrayList<>();
    bad.add(1L);
    for (long id = 97; id < rows; id += 97) {
      bad.add(id);
    }
    bad.add((long) rows);
    return bad;
  }

  /**
   * The table before the run: for an INSERT the bad ids, whose insert fails; for an UPDATE every
   * id, named old.
   */
  static void fill(DatabaseMeta databaseMeta, Sql sql, int rows, List<Long> bad) throws Exception {
    if (sql == Sql.INSERT) {
      StringBuilder values = new StringBuilder();
      for (long id : bad) {
        values.append(values.length() == 0 ? "" : ", ").append('(').append(id).append(", 'seed')");
      }
      ExecSqlRun.execute(databaseMeta, "INSERT INTO target VALUES " + values);
    } else {
      ExecSqlRun.execute(
          databaseMeta,
          "INSERT INTO target SELECT g, 'old' FROM generate_series(1, " + rows + ") g");
    }
  }

  /** The input: rN to insert, uN to update with; a bad UPDATE has a name too long. */
  static List<Object[]> input(Sql sql, int rows, List<Long> bad) {
    List<Object[]> input = new ArrayList<>();
    for (long id = 1; id <= rows; id++) {
      String name;
      if (sql == Sql.INSERT) {
        name = "r" + id;
      } else {
        name = bad.contains(id) ? ExecSqlRowWindowPins.TOO_LONG : "u" + id;
      }
      input.add(new Object[] {id, name});
    }
    return input;
  }

  static Stream<Arguments> modes() {
    List<Arguments> arguments = new ArrayList<>();
    for (Sql sql : Sql.values()) {
      for (String mode : new String[] {"window", "LEGACY", "transactional"}) {
        arguments.add(Arguments.of(sql, mode));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modes")
  void everyRowOnExactlyOneStream(Sql sql, String mode) throws Exception {
    List<Long> bad = bad(ROWS);
    DatabaseMeta databaseMeta = ExecSqlRowWindowPinPostgresIT.database(container);
    fill(databaseMeta, sql, ROWS, bad);
    ExecSqlRun run =
        ExecSqlRun.on(databaseMeta)
            .sql(sql.text, sql.arguments)
            .recovery("LEGACY".equals(mode) ? "LEGACY" : null)
            .errorHop(true)
            .commitSize(COMMIT_SIZE);
    if ("transactional".equals(mode)) {
      run.connectionGroup("execute-sql-window-" + UUID.randomUUID());
    }
    Result r = run.run(ExecSqlRowWindowPins.idNameRowMeta(), input(sql, ROWS, bad));

    int good = ROWS - bad.size();
    assertEquals("window".equals(mode), r.window);
    assertEquals(!"window".equals(mode), r.useSavepoints);
    List<Object> goodIds = new ArrayList<>();
    for (long id = 1; id <= ROWS; id++) {
      if (!bad.contains(id)) {
        goodIds.add(id);
      }
    }
    assertEquals(goodIds, r.outputKeys());
    assertEquals(new ArrayList<Object>(bad), r.errorKeys());
    assertEquals(Collections.nCopies(bad.size(), "ExecSql001"), r.errorCodes());
    for (String description : r.errorDescriptions()) {
      assertEquals(
          sql == Sql.INSERT ? "sql:duplicate" : "sql:too-long",
          ExecSqlRowWindowPins.kind(description));
    }
    // Every good row inserted or updated one row
    String countField = sql == Sql.INSERT ? ExecSqlRun.INSERTED : ExecSqlRun.UPDATED;
    assertEquals(Collections.nCopies(good, 1L), r.outputField(countField));
    assertEquals(good, sql == Sql.INSERT ? r.linesOutput : r.linesUpdated);
    assertEquals(good, r.linesWritten);
    assertEquals(bad.size(), r.linesRejected);
    assertEquals(0, r.errorCount);
    String written = sql == Sql.INSERT ? "name LIKE 'r%'" : "name LIKE 'u%'";
    assertEquals(
        good,
        ExecSqlRun.query(databaseMeta, "SELECT id FROM target WHERE " + written).size(),
        "the good rows are in the table");
    assertEquals(
        bad.size(),
        ExecSqlRun.query(databaseMeta, "SELECT id FROM target WHERE name IN ('seed', 'old')")
            .size(),
        "the bad rows are untouched");
  }

  /**
   * A stopped transform rolls back its open window and doesn't pass on its rows: row 1 was
   * committed by the replay when row 2 failed, rows 3 and 4 were still in the window.
   */
  @Test
  void aStoppedTransformDoesNotPassOnTheRowsItsWindowDidNotCommit() throws Exception {
    DatabaseMeta databaseMeta = ExecSqlRowWindowPinPostgresIT.database(container);
    ExecSqlRun.execute(databaseMeta, "INSERT INTO target VALUES (2, 'seed')");
    Result r =
        ExecSqlRun.on(databaseMeta)
            .sql(Sql.INSERT.text, Sql.INSERT.arguments)
            .errorHop(true)
            .commitSize(3)
            .afterRow(
                (processed, transform) -> {
                  if (processed == 4) {
                    transform.stopAll();
                  }
                })
            .run(ExecSqlRowWindowPins.idNameRowMeta(), input(Sql.INSERT, 10, List.of()));

    assertTrue(r.window);
    assertTrue(r.stopped);
    assertEquals(List.of(1L), r.outputKeys());
    assertEquals(List.of(2L), r.errorKeys());
    assertEquals(
        List.of("1:r1", "2:seed"),
        ExecSqlRun.query(databaseMeta, ExecSqlRowWindowPins.SELECT_TARGET));
  }
}
