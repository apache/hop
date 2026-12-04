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

package org.apache.hop.pipeline.transforms.insertupdate;

import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchH2Test.countersFor;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.ids;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.idsWithout;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.rows;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.tableWrittenExcept;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateMultiRowSwitchTest.Outcome;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchPinTest.Model;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchPinTest.Scenario;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.Result;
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
 * Insert/Update with "Use batch updates" and several rows per INSERT and UPDATE statement on
 * PostgreSQL, whose contract LOSES_WHOLE_BATCH is validated: a failed statement aborts the
 * transaction. A statement of several rows that fails is run again row by row, so every row still
 * reaches exactly one stream, in input order, after its commit; the switches give one row per
 * statement again.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class InsertUpdateMultiRowPostgresIT {

  private static PostgreSQLContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container = new PostgreSQLContainer<>("postgres:16-alpine");
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  private static DatabaseMeta target(int n) throws Exception {
    return InsertUpdateBatchBehaviourPostgresIT.target(container, "POSTGRESQL", n);
  }

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    long[][] badSets = {{}, {1}, {2}, {20}, {21}, {40}, {3, 4}, {1, 2, 3, 4, 5}, {2, 7, 8, 33}};
    for (int rowsPerStatement : new int[] {3, 100}) {
      for (long[] bad : badSets) {
        arguments.add(Arguments.of(rowsPerStatement, bad));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "x{0}, bad rows {1}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(int rowsPerStatement, long[] bad) throws Exception {
    DatabaseMeta db = target(40);

    Result r =
        InsertUpdateRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(20)
            .rowsPerStatement(rowsPerStatement)
            .watchCommits()
            .run(rows(40, bad));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(idsWithout(40, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(Collections.nCopies(bad.length, "ISU002"), r.errorCodes());
    assertTrue(
        r.errorField(InsertUpdateRun.ERROR_DESCRIPTIONS).stream()
            .allMatch(d -> ((String) d).contains("violates check constraint")),
        r.errorField(InsertUpdateRun.ERROR_DESCRIPTIONS).toString());
    assertEquals(tableWrittenExcept(40, bad), InsertUpdateRun.table(db));
    assertEquals(countersFor(40, bad), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertEquals("MultiRowBatch", r.insertBatchClass);
    assertEquals("MultiRowBatch", r.updateBatchClass);
    assertEquals(rowsPerStatement, r.insertRowsPerStatement);
    assertEquals(rowsPerStatement, r.updateRowsPerStatement);
  }

  static Stream<Arguments> pinned() {
    List<Arguments> arguments = new ArrayList<>();
    for (Scenario scenario : Scenario.values()) {
      for (int rowsPerStatement : new int[] {1, 100}) {
        arguments.add(Arguments.of(scenario, rowsPerStatement));
      }
    }
    return arguments.stream();
  }

  /** The pinned runs of the recovered batches, on PostgreSQL, at one and at 100 rows. */
  @ParameterizedTest(name = "{0}, {1} rows per statement")
  @MethodSource("pinned")
  void everyRowAsRowByRowInItsWindow(Scenario scenario, int rowsPerStatement) throws Exception {
    DatabaseMeta db = target(scenario.maxId());

    Result r =
        InsertUpdateRun.on(db)
            .batch(true)
            .errorHop(scenario.errorHop)
            .commitSize(64)
            .rowsPerStatement(rowsPerStatement)
            .watchCommits()
            .configure(scenario.options())
            .run(scenario.input());

    InsertUpdateRecoveredBatchPinTest.assertAsModelled(Model.of(scenario, 64), r, db, scenario);
    assertEquals(rowsPerStatement > 1 ? "MultiRowBatch" : "RecoverableBatch", r.insertBatchClass);
  }

  /**
   * Columns of many types, updated and inserted through the casts of a derived table of several
   * rows: the table ends up exactly as with one row per statement.
   */
  @Test
  void typedColumnsEndUpAsWithOneRowPerStatement() throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("amount"));
    rowMeta.addValueMeta(new ValueMetaDate("day"));
    rowMeta.addValueMeta(new ValueMetaTimestamp("at"));
    rowMeta.addValueMeta(new ValueMetaBoolean("flag"));
    List<Object[]> input = new ArrayList<>();
    for (long id = 1; id <= 60; id++) {
      input.add(
          new Object[] {
            id,
            id % 13 == 0 ? InsertUpdateRun.BAD : "n" + id + (id % 7 == 0 ? "  " : ""),
            id % 5 == 0 ? null : new BigDecimal(id + ".25"),
            new Date(1_700_000_000_000L + id * 86_400_000L),
            new Timestamp(1_700_000_000_000L + id * 1_234L),
            id % 2 == 0
          });
    }
    List<Outcome> outcomes = new ArrayList<>();
    for (int rowsPerStatement : new int[] {1, 100}) {
      DatabaseMeta db = InsertUpdateBatchBehaviourPostgresIT.databaseMeta(container, "POSTGRESQL");
      InsertUpdateRun.execute(
          db,
          "DROP TABLE IF EXISTS target",
          "CREATE TABLE target (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(20) NOT NULL CHECK"
              + " (name <> 'bad'), amount NUMERIC(12, 2), day DATE, at TIMESTAMP, flag BOOLEAN)",
          "INSERT INTO target (id, name) SELECT g, 'x' FROM generate_series(1, 60, 2) g");
      Result r =
          InsertUpdateRun.on(db)
              .batch(true)
              .errorHop(true)
              .commitSize(25)
              .rowsPerStatement(rowsPerStatement)
              .configure(
                  meta -> {
                    List<InsertUpdateValue> values =
                        meta.getInsertUpdateLookupField().getValueFields();
                    for (String column : new String[] {"amount", "day", "at", "flag"}) {
                      values.add(new InsertUpdateValue(column, column, true));
                    }
                  })
              .run(rowMeta, input);
      assertEquals(ids(13, 26, 39, 52), r.errorKeys());
      outcomes.add(
          new Outcome(
              InsertUpdateRun.query(
                  db, "SELECT id, name, amount, day, at, flag FROM target ORDER BY id"),
              InsertUpdateRecoveredBatchPinTest.lines(r.output),
              InsertUpdateRecoveredBatchPinTest.lines(r.errors),
              r.errorCodes(),
              List.of(),
              List.of(),
              r.outputSizeAtRead,
              r.errorSizeAtRead,
              r.counters(),
              r.errorCount,
              r.stopped,
              r.recoveredBatches,
              r.useSavepoints,
              0,
              0,
              r.insertBatchClass,
              r.updateBatchClass));
    }
    assertEquals("MultiRowBatch", outcomes.get(1).insertBatchClass());
    assertEquals("MultiRowBatch", outcomes.get(1).updateBatchClass());
    assertEquals(outcomes.get(0).rows(), outcomes.get(1).rows());
  }

  /** With a switch, 100 rows per statement run exactly as one. */
  @Test
  void theSwitchesGiveOneRowPerStatement() throws Exception {
    for (String off : new String[] {"variable", "connection", "legacy"}) {
      List<Outcome> outcomes = new ArrayList<>();
      for (int rowsPerStatement : new int[] {1, 100}) {
        DatabaseMeta db = target(30);
        db.setMultiRowDmlDisabled(off.equals("connection"));
        InsertUpdateRun run =
            InsertUpdateRun.on(db)
                .batch(true)
                .errorHop(true)
                .commitSize(10)
                .rowsPerStatement(rowsPerStatement)
                .recovery(off.equals("legacy") ? "LEGACY" : null);
        if (off.equals("variable")) {
          run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
        }
        outcomes.add(Outcome.of(run.run(rows(30, 4, 9, 22)), db));
      }
      assertEquals(outcomes.get(0), outcomes.get(1), off);
    }
  }
}
