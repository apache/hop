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

package org.apache.hop.pipeline.transforms.tableoutput;

import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRowMeta;
import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.junit.batch.AbortingJdbcDriver;
import org.apache.hop.pipeline.engines.local.transaction.SharedConnectionRun;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRowWindowPins.Mode;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRowWindowPins.Scenario;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches back from the row window to a savepoint per row, for Table output row by row with an
 * error hop on H2 that aborts like PostgreSQL.
 *
 * <p>The reference is the savepoint run as it always was: the same database without a validated
 * batch failure contract, which never had a row window. With {@code
 * HOP_DATABASE_BATCH_RECOVERY=LEGACY}, with the connection's "As before", and on a connection
 * shared by a transactional pipeline, a run must equal it exactly: the table, every row on the main
 * output and the error hop with all their fields, in the same order and at the same moments, and
 * the counters, with a savepoint per row. Without a switch the row window is used instead: one
 * savepoint for the run plus one per replay, the same table, rows, error fields and counters; only
 * the moments the written rows leave differ.
 */
class TableOutputRowWindowSwitchTest {

  /** The same database without a validated contract: the savepoint per row as it always was. */
  @DatabaseMetaPlugin(
      type = "H2_ABORTING_UNVALIDATED",
      typeDescription = "H2 that aborts like PostgreSQL, without a validated contract")
  public static class UnvalidatedH2DatabaseMeta extends AbortingH2DatabaseMeta {
    @Override
    public BatchFailureContract getBatchFailureContract() {
      return null;
    }
  }

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(AbortingH2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(UnvalidatedH2DatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    SharedConnectionRun.registerConnectionGroupExtensionPoint();
  }

  /** Everything observable about a run, to compare two runs with. */
  record Outcome(
      List<String> table,
      List<List<Object>> output,
      List<List<Object>> errors,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<Long> counters,
      boolean stopped) {

    /** The same run, without the moments the rows left. */
    Outcome withoutMoments() {
      return new Outcome(table, output, errors, List.of(), List.of(), counters, stopped);
    }
  }

  /** A run and what the database saw. */
  record Run(Outcome outcome, boolean window, long savepoints) {}

  private static String newDatabaseName() {
    return "mem:switch" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1";
  }

  static DatabaseMeta database(String type, String name, long... seeded) throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta("switch", type, "Native", "", name, "", "sa", "");
    TableOutputRun.execute(databaseMeta, TableOutputRowWindowPins.CREATE_TARGET);
    for (long id : seeded) {
      TableOutputRun.execute(databaseMeta, "INSERT INTO target VALUES (" + id + ", 'seed')");
    }
    return databaseMeta;
  }

  static List<List<Object>> rows(List<Object[]> rows) {
    List<List<Object>> lists = new ArrayList<>();
    for (Object[] row : rows) {
      lists.add(Arrays.asList(row));
    }
    return lists;
  }

  /** Runs a scenario in a mode, or on the database without a contract when mode is null. */
  static Run run(Mode mode, Scenario scenario) throws Exception {
    String name = newDatabaseName();
    DatabaseMeta databaseMeta =
        database(mode == null ? "H2_ABORTING_UNVALIDATED" : "H2_ABORTING", name, scenario.failing);
    TableOutputRun run =
        TableOutputRowWindowPins.on(databaseMeta, mode == null ? Mode.DEFAULT : mode, scenario);
    long savepointsBefore = AbortingJdbcDriver.stats("h2:" + name).savepoints.get();
    Result r = run.run(idNameRowMeta(), idNameRows(scenario.rows));
    assertTrue(r.initialized);
    long savepoints = AbortingJdbcDriver.stats("h2:" + name).savepoints.get() - savepointsBefore;
    Outcome outcome =
        new Outcome(
            TableOutputRun.query(databaseMeta, TableOutputRowWindowPins.SELECT_TARGET),
            rows(r.output),
            rows(r.errors),
            r.outputSizeAtRead,
            r.errorSizeAtRead,
            List.of(
                r.linesRead,
                r.linesWritten,
                r.linesOutput,
                r.linesUpdated,
                r.linesRejected,
                r.errorCount),
            r.stopped);
    return new Run(outcome, r.window, savepoints);
  }

  static Stream<Arguments> switchedBack() {
    List<Arguments> arguments = new ArrayList<>();
    for (Mode mode : new Mode[] {Mode.LEGACY, Mode.AS_BEFORE, Mode.TRANSACTIONAL}) {
      for (Scenario scenario : Scenario.values()) {
        if (scenario.errorHop) {
          arguments.add(Arguments.of(mode, scenario));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("switchedBack")
  void switchedBackItRunsAsASavepointPerRow(Mode mode, Scenario scenario) throws Exception {
    Run reference = run(null, scenario);
    Run switched = run(mode, scenario);

    assertFalse(reference.window());
    assertFalse(switched.window());
    assertEquals(scenario.rows, reference.savepoints(), "a savepoint per row");
    assertEquals(reference.savepoints(), switched.savepoints());
    assertEquals(reference.outcome(), switched.outcome());
  }

  static Stream<Arguments> withErrorHop() {
    return Arrays.stream(Scenario.values()).filter(s -> s.errorHop).map(Arguments::of);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("withErrorHop")
  void withoutASwitchTheRowWindowIsUsed(Scenario scenario) throws Exception {
    Run reference = run(null, scenario);
    Run window = run(Mode.DEFAULT, scenario);

    assertTrue(window.window());
    // One savepoint before the first row, which keeps work from before the window, and one per
    // replay batch at most: not one per row
    assertTrue(
        window.savepoints() >= 1 && window.savepoints() <= 1 + scenario.failing.length,
        "savepoints: " + window.savepoints());
    // The same table, rows, error descriptions and counters
    assertEquals(reference.outcome().withoutMoments(), window.outcome().withoutMoments());
    // A failing row goes to the error hop when it fails, as with a savepoint per row
    assertEquals(reference.outcome().errorSizeAtRead(), window.outcome().errorSizeAtRead());
  }

  @Test
  void aCleanRunSetsOneSavepointInsteadOfOnePerRow() throws Exception {
    Run window = run(Mode.DEFAULT, Scenario.CLEAN_COMMIT_3);

    assertTrue(window.window());
    assertEquals(1, window.savepoints());
  }

  /**
   * Without an error hop there is no savepoint per row to replace: the window is not used, and the
   * run is the one it always was.
   */
  @Test
  void withoutAnErrorHopNothingChanges() throws Exception {
    Run reference = run(null, Scenario.NO_ERROR_HOP_COMMIT_3);
    Run run = run(Mode.DEFAULT, Scenario.NO_ERROR_HOP_COMMIT_3);

    assertFalse(run.window());
    assertEquals(0, run.savepoints());
    assertEquals(reference.outcome(), run.outcome());
  }

  /**
   * A transform that is stopped no longer passes on the rows its window didn't commit: they are
   * rolled back. With a savepoint per row they were passed on as they were written, and committed
   * when the transform ended.
   */
  @Test
  void aStoppedTransformDoesNotPassOnTheRowsItsWindowDidNotCommit() throws Exception {
    DatabaseMeta window = database("H2_ABORTING", newDatabaseName());
    Result w = stopAfter(window, null, 5, false);
    assertTrue(w.window);
    assertEquals(List.of(1L, 2L, 3L), w.outputKeys(), "the committed window of rows 1-3");
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3"),
        TableOutputRun.query(window, TableOutputRowWindowPins.SELECT_TARGET));
    assertTrue(w.stopped);

    DatabaseMeta legacy = database("H2_ABORTING", newDatabaseName());
    Result l = stopAfter(legacy, "LEGACY", 5, false);
    assertFalse(l.window);
    assertEquals(List.of(1L, 2L, 3L, 4L, 5L), l.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3", "4:r4", "5:r5"),
        TableOutputRun.query(legacy, TableOutputRowWindowPins.SELECT_TARGET));
  }

  /**
   * When another transform fails, the open window is rolled back and its rows are not passed on.
   * With a savepoint per row they were passed on as they were written, and committed when the
   * transform ended, failed or not.
   */
  @Test
  void aFailedTransformDoesNotPassOnTheRowsItsWindowDidNotCommit() throws Exception {
    DatabaseMeta window = database("H2_ABORTING", newDatabaseName());
    Result w = stopAfter(window, null, 5, true);
    assertTrue(w.window);
    assertEquals(List.of(1L, 2L, 3L), w.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3"),
        TableOutputRun.query(window, TableOutputRowWindowPins.SELECT_TARGET));

    DatabaseMeta legacy = database("H2_ABORTING", newDatabaseName());
    Result l = stopAfter(legacy, "LEGACY", 5, true);
    assertFalse(l.window);
    assertEquals(List.of(1L, 2L, 3L, 4L, 5L), l.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3", "4:r4", "5:r5"),
        TableOutputRun.query(legacy, TableOutputRowWindowPins.SELECT_TARGET));
  }

  /** Stops the transform after a number of rows, at commit size 3, as a failure elsewhere would. */
  private static Result stopAfter(
      DatabaseMeta databaseMeta, String recovery, int rows, boolean failed) throws Exception {
    return TableOutputRun.on(databaseMeta)
        .recovery(recovery)
        .batch(false)
        .errorHop(true)
        .commitSize(3)
        .afterRow(
            (processed, transform) -> {
              if (processed == rows) {
                if (failed) {
                  transform.setErrors(1);
                }
                transform.stopAll();
              }
            })
        .run(idNameRowMeta(), idNameRows(10));
  }

  /**
   * The truncate before the first row is in the transaction of the first window. A failing row
   * rolls the window back: the truncate must stay, as with a savepoint per row.
   */
  @ParameterizedTest(name = "recovery {0}")
  @MethodSource("recoveries")
  void theTruncateStaysWhenTheFirstWindowIsReplayed(String recovery) throws Exception {
    DatabaseMeta databaseMeta = database("H2_ABORTING", newDatabaseName());
    TableOutputRun.execute(
        databaseMeta,
        "INSERT INTO target VALUES (100, 'old')",
        "INSERT INTO target VALUES (101, 'old')");
    // Row 3 fails: a value too long for the column
    List<Object[]> input = idNameRows(6);
    input.get(2)[1] = "x".repeat(30);
    Result r =
        TableOutputRun.on(databaseMeta)
            .recovery(recovery)
            .batch(false)
            .errorHop(true)
            .commitSize(5)
            .configure(meta -> meta.setTruncateTable(true))
            .run(idNameRowMeta(), input);

    assertEquals(recovery == null, r.window);
    assertEquals(List.of(3L), r.errorKeys());
    assertEquals(List.of(1L, 2L, 4L, 5L, 6L), r.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "4:r4", "5:r5", "6:r6"),
        TableOutputRun.query(databaseMeta, TableOutputRowWindowPins.SELECT_TARGET));
  }

  static Stream<String> recoveries() {
    return Stream.of(null, "LEGACY");
  }
}
