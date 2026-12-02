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
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Mode;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Scenario;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Sql;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches back from the row window to a savepoint per row, for Execute SQL with a commit size
 * and an error hop on H2 that aborts like PostgreSQL.
 *
 * <p>The reference is the savepoint run as it always was: the same database without a validated
 * batch failure contract, which never had a row window. With {@code
 * HOP_DATABASE_BATCH_RECOVERY=LEGACY}, with the connection's "As before", and on a connection
 * shared by a transactional pipeline, a run must equal it exactly: the table, every row on the main
 * output (with its counts) and the error hop with all their fields, in the same order and at the
 * same moments, and the counters, with a savepoint per row. Without a switch the row window is used
 * instead: one savepoint for the run plus one per replay, the same table, rows, error fields and
 * counters; only the moments the written rows leave differ.
 */
class ExecSqlRowWindowSwitchTest {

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

  static DatabaseMeta database(String type, String name) throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta("switch", type, "Native", "", name, "", "sa", "");
    ExecSqlRun.execute(databaseMeta, ExecSqlRowWindowPins.CREATE_TARGET);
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
  static Run run(Sql sql, Mode mode, Scenario scenario) throws Exception {
    String name = newDatabaseName();
    DatabaseMeta databaseMeta =
        database(mode == null ? "H2_ABORTING_UNVALIDATED" : "H2_ABORTING", name);
    ExecSqlRowWindowPins.fill(databaseMeta, sql, scenario);
    ExecSqlRun run =
        ExecSqlRowWindowPins.on(databaseMeta, sql, mode == null ? Mode.DEFAULT : mode, scenario);
    long savepointsBefore = AbortingJdbcDriver.stats("h2:" + name).savepoints.get();
    Result r =
        run.run(ExecSqlRowWindowPins.idNameRowMeta(), ExecSqlRowWindowPins.input(sql, scenario));
    assertTrue(r.initialized);
    long savepoints = AbortingJdbcDriver.stats("h2:" + name).savepoints.get() - savepointsBefore;
    Outcome outcome =
        new Outcome(
            ExecSqlRun.query(databaseMeta, ExecSqlRowWindowPins.SELECT_TARGET),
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
    for (Sql sql : Sql.values()) {
      for (Mode mode : new Mode[] {Mode.LEGACY, Mode.AS_BEFORE, Mode.TRANSACTIONAL}) {
        for (Scenario scenario : Scenario.values()) {
          if (scenario.errorHop) {
            arguments.add(Arguments.of(sql, mode, scenario));
          }
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchedBack")
  void switchedBackItRunsAsASavepointPerRow(Sql sql, Mode mode, Scenario scenario)
      throws Exception {
    Run reference = run(sql, null, scenario);
    Run switched = run(sql, mode, scenario);

    assertFalse(reference.window());
    assertFalse(switched.window());
    assertEquals(scenario.rows, reference.savepoints(), "a savepoint per row");
    assertEquals(reference.savepoints(), switched.savepoints());
    assertEquals(reference.outcome(), switched.outcome());
  }

  static Stream<Arguments> withErrorHop() {
    List<Arguments> arguments = new ArrayList<>();
    for (Sql sql : Sql.values()) {
      for (Scenario scenario : Scenario.values()) {
        if (scenario.errorHop) {
          arguments.add(Arguments.of(sql, scenario));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("withErrorHop")
  void withoutASwitchTheRowWindowIsUsed(Sql sql, Scenario scenario) throws Exception {
    Run reference = run(sql, null, scenario);
    Run window = run(sql, Mode.DEFAULT, scenario);

    assertTrue(window.window());
    // One savepoint before the first row, which keeps work from before the window, and one per
    // replay batch at most: not one per row
    assertTrue(
        window.savepoints() >= 1 && window.savepoints() <= 1 + scenario.failing.length,
        "savepoints: " + window.savepoints());
    // The same table, rows with their counts, error descriptions and counters
    assertEquals(reference.outcome().withoutMoments(), window.outcome().withoutMoments());
    // A failing row goes to the error hop when it fails, as with a savepoint per row
    assertEquals(reference.outcome().errorSizeAtRead(), window.outcome().errorSizeAtRead());
  }

  @ParameterizedTest
  @EnumSource(Sql.class)
  void aCleanRunSetsOneSavepointInsteadOfOnePerRow(Sql sql) throws Exception {
    Run window = run(sql, Mode.DEFAULT, Scenario.CLEAN_COMMIT_3);

    assertTrue(window.window());
    assertEquals(1, window.savepoints());
  }

  @ParameterizedTest
  @EnumSource(Sql.class)
  void withoutAnErrorHopNothingChanges(Sql sql) throws Exception {
    Run reference = run(sql, null, Scenario.NO_ERROR_HOP_COMMIT_3);
    Run run = run(sql, Mode.DEFAULT, Scenario.NO_ERROR_HOP_COMMIT_3);

    assertFalse(run.window());
    assertEquals(0, run.savepoints());
    assertEquals(reference.outcome(), run.outcome());
  }

  /**
   * A transform that is stopped, or that fails because another one did, rolls back the open window
   * and doesn't pass on its rows, as it already did with a savepoint per row.
   */
  @ParameterizedTest(name = "failed {0}")
  @MethodSource("failedOrStopped")
  void aStoppedOrFailedTransformDoesNotPassOnTheRowsItsWindowDidNotCommit(
      boolean failed, String recovery) throws Exception {
    DatabaseMeta databaseMeta = database("H2_ABORTING", newDatabaseName());
    Result r =
        ExecSqlRun.on(databaseMeta)
            .sql(Sql.INSERT.text, Sql.INSERT.arguments)
            .recovery(recovery)
            .errorHop(true)
            .commitSize(3)
            .afterRow(
                (processed, transform) -> {
                  if (processed == 5) {
                    if (failed) {
                      transform.setErrors(1);
                    }
                    transform.stopAll();
                  }
                })
            .run(
                ExecSqlRowWindowPins.idNameRowMeta(),
                ExecSqlRowWindowPins.input(Sql.INSERT, Scenario.CLEAN_COMMIT_3));

    assertEquals(recovery == null, r.window);
    assertEquals(List.of(1L, 2L, 3L), r.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3"),
        ExecSqlRun.query(databaseMeta, ExecSqlRowWindowPins.SELECT_TARGET));
    assertTrue(r.stopped);
  }

  static Stream<Arguments> failedOrStopped() {
    return Stream.of(
        Arguments.of(false, null),
        Arguments.of(true, null),
        Arguments.of(false, "LEGACY"),
        Arguments.of(true, "LEGACY"));
  }

  /** A failing row in a window of its own: nothing to replay, and the next rows carry on. */
  @Test
  void theFirstRowFailingLeavesNothingToReplay() throws Exception {
    Run reference = run(Sql.INSERT, null, Scenario.COMMIT_1);
    Run window = run(Sql.INSERT, Mode.DEFAULT, Scenario.COMMIT_1);

    assertTrue(window.window());
    assertEquals(reference.outcome(), window.outcome());
  }
}
