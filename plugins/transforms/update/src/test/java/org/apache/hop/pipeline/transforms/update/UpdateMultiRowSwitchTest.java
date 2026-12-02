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

package org.apache.hop.pipeline.transforms.update;

import static org.apache.hop.pipeline.transforms.update.UpdateRun.rows;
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
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches that turn statements of several rows off for Update: the variable
 * HOP_DATABASE_MULTI_ROW_DML, the connection option "Write one row per statement", and
 * HOP_DATABASE_BATCH_RECOVERY=LEGACY.
 *
 * <p>With a switch on, an Update that asks for 100 rows per statement must do exactly what one that
 * asks for 1 does: the same table, the same rows on the main output and the error hop, in the same
 * order, at the same moments and after the same commits, the same error fields and the same
 * counters. A switch on its own must not change a run of one row per statement either. DuckDB is
 * used because it declares a multi-row UPDATE and a validated batch failure contract; H2 updates
 * one row per statement anyway.
 */
class UpdateMultiRowSwitchTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** How statements of several rows are switched off, or not. */
  enum Switch {
    NONE,
    VARIABLE,
    CONNECTION,
    LEGACY
  }

  /** What the transform is asked to do; the table holds ids 1..target. */
  enum Scenario {
    /** 23 rows, commit size 10: two full commits and a remainder. */
    CLEAN(23, 23, 10, true, false, false),
    /** Refused names go to the error hop, one of them in the last, partial commit. */
    ERROR_HOP(23, 23, 10, true, true, false, 3, 8, 9, 17, 20),
    /** A refused name in the second commit without an error hop stops the transform. */
    FAILURE_WITHOUT_ERROR_HOP(25, 25, 10, true, false, false, 13),
    /** Keys 16..20 are not in the table: the lookup sends them to the error hop. */
    KEYS_NOT_FOUND(20, 15, 10, true, true, false, 4),
    /** "Skip lookup": the UPDATE runs for every row without a SELECT first. */
    SKIP_LOOKUP(23, 23, 10, true, true, true, 5, 12),
    /** Batch updates off: rows per statement never applies. */
    NO_BATCH(12, 12, 5, false, true, false, 4, 9);

    final int rows;
    final int target;
    final int commitSize;
    final boolean batch;
    final boolean errorHop;
    final boolean skipLookup;
    final long[] bad;

    Scenario(
        int rows,
        int target,
        int commitSize,
        boolean batch,
        boolean errorHop,
        boolean skipLookup,
        long... bad) {
      this.rows = rows;
      this.target = target;
      this.commitSize = commitSize;
      this.batch = batch;
      this.errorHop = errorHop;
      this.skipLookup = skipLookup;
      this.bad = bad;
    }
  }

  /** Everything observable about a run, to compare two runs with. */
  record Outcome(
      List<String> table,
      List<Object> outputKeys,
      List<Object> errorKeys,
      List<Object> errorCodes,
      List<Object> errorDescriptions,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<String> committedAtOutput,
      List<Long> counters,
      long errors,
      boolean stopped,
      String thrown,
      String batchClass) {}

  private static Outcome run(Scenario scenario, Switch off, int rowsPerStatement) throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "duckdb",
            "DuckDB",
            "Native",
            "",
            folder.resolve(UUID.randomUUID() + ".duckdb").toString(),
            "",
            "",
            "");
    databaseMeta.setMultiRowDmlDisabled(off == Switch.CONNECTION);
    UpdateRun.createTarget(databaseMeta, scenario.target);

    UpdateRun run =
        UpdateRun.on(databaseMeta)
            .batch(scenario.batch)
            .errorHop(scenario.errorHop)
            .commitSize(scenario.commitSize)
            .watchCommits()
            .recovery(off == Switch.LEGACY ? "LEGACY" : null)
            .configure(
                meta -> {
                  meta.setRowsPerStatement(Integer.toString(rowsPerStatement));
                  meta.setSkipLookup(scenario.skipLookup);
                });
    if (off == Switch.VARIABLE) {
      run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
    }
    Result r = run.run(rows(scenario.rows, scenario.bad));
    assertTrue(r.initialized);
    return new Outcome(
        UpdateRun.table(databaseMeta),
        r.outputKeys(),
        r.errorKeys(),
        scenario.errorHop ? r.errorCodes() : List.of(),
        scenario.errorHop ? r.errorField(UpdateRun.ERROR_DESCRIPTIONS) : List.of(),
        r.outputSizeAtRead,
        r.errorSizeAtRead,
        r.committedAtOutput,
        r.counters(),
        r.errorCount,
        r.stopped,
        r.thrown == null ? null : r.thrown.getClass().getName() + ": " + r.thrown.getMessage(),
        r.batchClass);
  }

  static Stream<Arguments> switchedOff() {
    List<Arguments> arguments = new ArrayList<>();
    for (Scenario scenario : Scenario.values()) {
      for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION, Switch.LEGACY}) {
        arguments.add(Arguments.of(scenario, off));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("switchedOff")
  void aHundredRowsPerStatementSwitchedOffRunsAsOne(Scenario scenario, Switch off)
      throws Exception {
    Outcome hundred = run(scenario, off, 100);
    Outcome one = run(scenario, off, 1);

    assertNotEquals(MultiRowBatch.class.getSimpleName(), hundred.batchClass());
    assertEquals(one, hundred);
  }

  static Stream<Arguments> switchesOfThisOption() {
    List<Arguments> arguments = new ArrayList<>();
    for (Scenario scenario : Scenario.values()) {
      for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION}) {
        arguments.add(Arguments.of(scenario, off));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("switchesOfThisOption")
  void theSwitchChangesNothingAtOneRowPerStatement(Scenario scenario, Switch off) throws Exception {
    assertEquals(run(scenario, Switch.NONE, 1), run(scenario, off, 1));
  }

  /**
   * Without a switch the same runs do write several rows per statement: the tests above can fail.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Scenario.class,
      names = {"CLEAN", "ERROR_HOP", "FAILURE_WITHOUT_ERROR_HOP", "KEYS_NOT_FOUND", "SKIP_LOOKUP"})
  void withoutASwitchSeveralRowsPerStatementAreWritten(Scenario scenario) throws Exception {
    Outcome hundred = run(scenario, Switch.NONE, 100);
    Outcome one = run(scenario, Switch.NONE, 1);

    assertNotNull(hundred.batchClass());
    assertEquals(MultiRowBatch.class.getSimpleName(), hundred.batchClass());
    assertNotEquals(one, hundred);
    // The rows themselves end up the same, on the same streams, with the same counters.
    assertEquals(one.table(), hundred.table());
    assertEquals(one.outputKeys(), hundred.outputKeys());
    assertEquals(one.errorKeys(), hundred.errorKeys());
    assertEquals(one.errorCodes(), hundred.errorCodes());
    assertEquals(one.counters(), hundred.counters());
    assertEquals(one.errors(), hundred.errors());
  }
}
