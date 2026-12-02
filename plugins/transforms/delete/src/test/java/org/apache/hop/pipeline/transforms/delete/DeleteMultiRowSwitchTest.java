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

package org.apache.hop.pipeline.transforms.delete;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.delete.DeleteRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches that turn statements of several rows off: the variable HOP_DATABASE_MULTI_ROW_DML,
 * the connection option "Write one row per statement", and HOP_DATABASE_BATCH_RECOVERY=LEGACY.
 *
 * <p>With a switch on, a Delete that asks for 100 rows per statement must do exactly what one that
 * asks for 1 does: the same table, the same rows on the main output and the error hop, in the same
 * order and at the same moments, the same error fields and the same counters. A switch on its own
 * must not change a run of one row per statement either. Each run is compared with its twin, so
 * this pins the one-row path as it is, without restating it.
 */
class DeleteMultiRowSwitchTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance()
        .registerClassPathPlugin(DeleteMultiRowTest.MultiRowH2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** Both declare a DELETE of several rows. */
  enum Db {
    H2_MULTI_ROW,
    DUCKDB
  }

  /** How statements of several rows are switched off, or not. */
  enum Switch {
    NONE,
    VARIABLE,
    CONNECTION,
    LEGACY
  }

  /** What the transform is asked to do. */
  enum Scenario {
    /** 23 rows, commit size 10: two full commits and a remainder. */
    CLEAN(23, 10, true, false),
    /** Referenced ids go to the error hop, one of them in the last, partial commit. */
    ERROR_HOP(23, 10, true, true, 3, 8, 9, 17, 20),
    /** A referenced id in the second commit without an error hop stops the transform. */
    FAILURE_WITHOUT_ERROR_HOP(25, 10, true, false, 13),
    /** Batch deletes off, with an error hop: rows per statement never applies. */
    NO_BATCH(12, 5, false, true, 4, 9);

    final int rows;
    final int commitSize;
    final boolean batch;
    final boolean errorHop;
    final long[] referenced;

    Scenario(int rows, int commitSize, boolean batch, boolean errorHop, long... referenced) {
      this.rows = rows;
      this.commitSize = commitSize;
      this.batch = batch;
      this.errorHop = errorHop;
      this.referenced = referenced;
    }
  }

  /** Everything observable about a run, to compare two runs with. */
  record Outcome(
      List<Object> table,
      List<Object> outputKeys,
      List<Object> errorKeys,
      List<Object> errorCodes,
      List<Object> errorDescriptions,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<Long> counters,
      long errorCount,
      boolean stopped,
      int rowsPerStatement,
      String batchClass) {}

  private static DatabaseMeta database(Db db, boolean optionDisabled, long... referenced)
      throws Exception {
    DatabaseMeta databaseMeta =
        db == Db.H2_MULTI_ROW
            ? new DatabaseMeta(
                "switch",
                DeleteMultiRowTest.MULTI_ROW_H2,
                "Native",
                "",
                "mem:switch" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1",
                "",
                "sa",
                "")
            : new DatabaseMeta(
                "switch",
                "DuckDB",
                "Native",
                "",
                folder.resolve(UUID.randomUUID() + ".duckdb").toString(),
                "",
                "",
                "");
    databaseMeta.setMultiRowDmlDisabled(optionDisabled);
    return databaseMeta;
  }

  private static Outcome run(Db db, Scenario scenario, Switch off, int rowsPerStatement)
      throws Exception {
    DatabaseMeta databaseMeta = database(db, off == Switch.CONNECTION);
    DeleteRun.createTarget(databaseMeta, scenario.rows, scenario.referenced);
    DeleteRun run =
        DeleteRun.on(databaseMeta)
            .recovery(off == Switch.LEGACY ? "LEGACY" : null)
            .batch(scenario.batch)
            .errorHop(scenario.errorHop)
            .commitSize(scenario.commitSize)
            .configure(meta -> meta.setRowsPerStatement(Integer.toString(rowsPerStatement)));
    if (off == Switch.VARIABLE) {
      run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
    }
    Result r = run.run(DeleteRun.rows(scenario.rows));
    assertTrue(r.initialized);
    return new Outcome(
        DeleteRun.remaining(databaseMeta),
        r.outputKeys(),
        r.errorKeys(),
        scenario.errorHop ? r.errorCodes() : List.of(),
        scenario.errorHop ? r.errorField(DeleteRun.ERROR_DESCRIPTIONS) : List.of(),
        r.outputSizeAtRead,
        r.errorSizeAtRead,
        r.counters(),
        r.errorCount,
        r.stopped,
        r.rowsPerStatement,
        r.batchClass);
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

    assertNotEquals(MultiRowBatch.class.getSimpleName(), hundred.batchClass());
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
   * fail; what reaches the table and the streams is still the same.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("batchedScenarios")
  void withoutASwitchSeveralRowsPerStatementAreWritten(Db db, Scenario scenario) throws Exception {
    Outcome hundred = run(db, scenario, Switch.NONE, 100);
    Outcome one = run(db, scenario, Switch.NONE, 1);

    assertEquals(MultiRowBatch.class.getSimpleName(), hundred.batchClass());
    assertEquals(scenario.commitSize, hundred.rowsPerStatement());
    assertNotEquals(one, hundred);
    assertEquals(one.table(), hundred.table());
    assertEquals(one.outputKeys(), hundred.outputKeys());
    assertEquals(one.errorKeys(), hundred.errorKeys());
    assertEquals(one.errorCodes(), hundred.errorCodes());
    assertEquals(one.errorDescriptions(), hundred.errorDescriptions());
    assertEquals(one.outputSizeAtRead(), hundred.outputSizeAtRead());
    assertEquals(one.errorSizeAtRead(), hundred.errorSizeAtRead());
    assertEquals(one.counters(), hundred.counters());
    assertEquals(one.stopped(), hundred.stopped());
  }
}
