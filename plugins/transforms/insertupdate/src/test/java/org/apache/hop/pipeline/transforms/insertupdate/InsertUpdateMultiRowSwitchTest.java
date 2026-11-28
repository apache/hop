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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches that turn statements of several rows off: the variable HOP_DATABASE_MULTI_ROW_DML,
 * the connection option "Write one row per statement", and HOP_DATABASE_BATCH_RECOVERY=LEGACY.
 *
 * <p>With a switch on, an Insert/Update that asks for 100 rows per statement must do exactly what
 * one that asks for 1 does: the same table, the same rows on the main output and the error hop, in
 * the same order and at the same moments, the same error fields and the same counters. A switch on
 * its own must not change a run of one row per statement either. Each run is compared with its
 * twin, so this pins the one-row path as it is, without restating it.
 */
class InsertUpdateMultiRowSwitchTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** H2 declares a multi-row INSERT, DuckDB a multi-row INSERT and UPDATE. */
  enum Db {
    H2,
    DUCKDB
  }

  /** How statements of several rows are switched off, or not. */
  enum Switch {
    NONE,
    VARIABLE,
    CONNECTION,
    LEGACY
  }

  /** What the transform is asked to do, on a table that holds the odd ids up to the largest. */
  enum Scenario {
    /** 23 rows, commit size 10: two full windows and a remainder. */
    CLEAN(10, true, true),
    /** Refused rows go to the error hop, inserts and updates, one in the last window. */
    ERROR_HOP(10, true, true, 3, 8, 9, 17, 20),
    /** Keys that come back while they wait in a batch, refused rows among them. */
    REPEATED_KEYS(25, true, true),
    /** A refused update in the second window without an error hop stops the transform. */
    FAILURE_WITHOUT_ERROR_HOP(10, true, false, 13),
    /** Batch updates off, with an error hop: rows per statement never applies. */
    NO_BATCH(5, false, true, 4, 9);

    final int commitSize;
    final boolean batch;
    final boolean errorHop;
    final long[] bad;

    Scenario(int commitSize, boolean batch, boolean errorHop, long... bad) {
      this.commitSize = commitSize;
      this.batch = batch;
      this.errorHop = errorHop;
      this.bad = bad;
    }

    int maxId() {
      return this == REPEATED_KEYS ? 40 : 23;
    }

    List<Object[]> input() {
      return this == REPEATED_KEYS
          ? InsertUpdateRecoveredBatchPinTest.random(17L, 120, 40)
          : InsertUpdateRun.rows(this == FAILURE_WITHOUT_ERROR_HOP ? 25 : 23, bad);
    }
  }

  /** Everything observable about a run, to compare two runs with. */
  record Outcome(
      List<String> table,
      List<String> output,
      List<String> errors,
      List<Object> errorCodes,
      List<Object> errorDescriptions,
      List<Object> errorFields,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<Long> counters,
      long errorCount,
      boolean stopped,
      boolean recoveredBatches,
      boolean useSavepoints,
      int insertRowsPerStatement,
      int updateRowsPerStatement,
      String insertBatchClass,
      String updateBatchClass) {

    static Outcome of(Result r, DatabaseMeta db) throws Exception {
      boolean errorHop = r.errorRowMeta != null;
      return new Outcome(
          InsertUpdateRun.table(db),
          InsertUpdateRecoveredBatchPinTest.lines(r.output),
          InsertUpdateRecoveredBatchPinTest.lines(r.errors),
          errorHop ? r.errorCodes() : List.of(),
          errorHop ? r.errorField(InsertUpdateRun.ERROR_DESCRIPTIONS) : List.of(),
          errorHop ? r.errorField(InsertUpdateRun.ERROR_FIELDS) : List.of(),
          r.outputSizeAtRead,
          r.errorSizeAtRead,
          r.counters(),
          r.errorCount,
          r.stopped,
          r.recoveredBatches,
          r.useSavepoints,
          r.insertRowsPerStatement,
          r.updateRowsPerStatement,
          r.insertBatchClass,
          r.updateBatchClass);
    }

    /**
     * The same, without the error descriptions and how the rows were written: a database's message
     * for a refused row can quote the statement it refused.
     */
    Outcome rows() {
      return new Outcome(
          table,
          output,
          errors,
          errorCodes,
          List.of(),
          errorFields,
          outputSizeAtRead,
          errorSizeAtRead,
          counters,
          errorCount,
          stopped,
          recoveredBatches,
          useSavepoints,
          0,
          0,
          null,
          null);
    }
  }

  static DatabaseMeta database(Db db, boolean optionDisabled, int maxId) throws Exception {
    String id = UUID.randomUUID().toString().replace("-", "");
    DatabaseMeta databaseMeta =
        db == Db.H2
            ? new DatabaseMeta(
                "switch",
                "H2",
                "Native",
                "",
                "mem:switch" + id + ";DB_CLOSE_DELAY=-1",
                "",
                "sa",
                "")
            : new DatabaseMeta(
                "switch",
                "DuckDB",
                "Native",
                "",
                folder.resolve(id + ".duckdb").toString(),
                "",
                "",
                "");
    databaseMeta.setMultiRowDmlDisabled(optionDisabled);
    InsertUpdateRun.createTarget(databaseMeta, maxId);
    return databaseMeta;
  }

  static Outcome run(Db db, Scenario scenario, Switch off, int rowsPerStatement) throws Exception {
    DatabaseMeta databaseMeta = database(db, off == Switch.CONNECTION, scenario.maxId());
    InsertUpdateRun run =
        InsertUpdateRun.on(databaseMeta)
            .recovery(off == Switch.LEGACY ? "LEGACY" : null)
            .batch(scenario.batch)
            .errorHop(scenario.errorHop)
            .commitSize(scenario.commitSize)
            .rowsPerStatement(rowsPerStatement);
    if (off == Switch.VARIABLE) {
      run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
    }
    Result r = run.run(scenario.input());
    assertTrue(r.initialized);
    return Outcome.of(r, databaseMeta);
  }

  static Stream<Arguments> switchedOff() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION, Switch.LEGACY}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchedOff")
  void aHundredRowsPerStatementSwitchedOffRunsAsOne(Db db, Scenario scenario, Switch off)
      throws Exception {
    Outcome hundred = run(db, scenario, off, 100);
    Outcome one = run(db, scenario, off, 1);

    assertTrue(hundred.insertRowsPerStatement() <= 1);
    assertTrue(hundred.updateRowsPerStatement() <= 1);
    assertNotEquals("MultiRowBatch", hundred.insertBatchClass());
    assertNotEquals("MultiRowBatch", hundred.updateBatchClass());
    assertEquals(one, hundred);
  }

  static Stream<Arguments> switchesOfThisOption() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchesOfThisOption")
  void theSwitchChangesNothingAtOneRowPerStatement(Db db, Scenario scenario, Switch off)
      throws Exception {
    assertEquals(run(db, scenario, Switch.NONE, 1), run(db, scenario, off, 1));
  }

  static Stream<Arguments> batchedScenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        if (scenario.batch) {
          arguments.add(Arguments.of(db, scenario));
        }
      }
    }
    return arguments.stream();
  }

  /**
   * Without a switch the same runs do write several rows per statement, so the tests above can
   * fail; the rows themselves end up the same.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("batchedScenarios")
  void withoutASwitchSeveralRowsPerStatementAreWritten(Db db, Scenario scenario) throws Exception {
    Outcome hundred = run(db, scenario, Switch.NONE, 100);
    Outcome one = run(db, scenario, Switch.NONE, 1);

    assertEquals("MultiRowBatch", hundred.insertBatchClass());
    assertTrue(hundred.insertRowsPerStatement() > 1);
    assertNotNull(hundred.updateBatchClass());
    assertEquals(
        db == Db.DUCKDB ? "MultiRowBatch" : "RecoverableBatch", hundred.updateBatchClass());
    assertNotEquals(one, hundred);
    assertEquals(one.rows(), hundred.rows());
  }
}
