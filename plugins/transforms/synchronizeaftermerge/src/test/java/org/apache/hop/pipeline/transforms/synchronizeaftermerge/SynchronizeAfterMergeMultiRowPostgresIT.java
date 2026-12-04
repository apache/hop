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

package org.apache.hop.pipeline.transforms.synchronizeaftermerge;

import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeBatchBehaviourPostgresIT.assertPostgresMessages;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeBatchBehaviourPostgresIT.mixedTarget;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.assertRecovered;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycle;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleCounters;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleLabels;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleTable;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.DELETE;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.INSERT;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.TARGET;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.UPDATE;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.labels;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Synchronize after merge on PostgreSQL with several rows per INSERT (a VALUES list), UPDATE
 * (UPDATE ... FROM a VALUES list, its parameters cast to the column types) and DELETE (an IN list
 * for one key column, DELETE ... USING for two). PostgreSQL validates LOSES_WHOLE_BATCH: a failed
 * statement aborts the transaction, so a failed batch is rolled back and its statements before the
 * one that failed are sent again, and the rows of that one are run one by one.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class SynchronizeAfterMergeMultiRowPostgresIT {

  @BeforeAll
  static void setUpOnce() throws Exception {
    SynchronizeAfterMergeBatchBehaviourPostgresIT.setUpOnce();
  }

  @AfterAll
  static void tearDownOnce() {
    SynchronizeAfterMergeBatchBehaviourPostgresIT.tearDownOnce();
  }

  /** The PostgreSQL database with none of the tables of the scenarios. */
  static DatabaseMeta empty() throws Exception {
    DatabaseMeta db = SynchronizeAfterMergeBatchBehaviourPostgresIT.databaseMeta("POSTGRESQL");
    List<String> drops = new ArrayList<>();
    for (String table : new String[] {TARGET, "sam_a", "sam_b"}) {
      drops.add("DROP TABLE IF EXISTS " + table + "_child");
      drops.add("DROP TABLE IF EXISTS " + table);
    }
    SynchronizeAfterMergeRun.execute(db, drops.toArray(new String[0]));
    return db;
  }

  static List<String> batchClasses(Result r) {
    return SynchronizeAfterMergeMultiRowTest.batchClasses(r, TARGET);
  }

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    for (int[] sizes : new int[][] {{1, 100}, {5, 2}, {5, 3}, {100, 4}, {100, 100}}) {
      for (long[] bad : SynchronizeAfterMergeRecoveredBatchH2Test.BAD_SETS) {
        arguments.add(Arguments.of(sizes[0], sizes[1], bad));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "commit size {0}, {1} rows per statement, bad rows {2}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(int commitSize, int rowsPerStatement, long[] bad)
      throws Exception {
    DatabaseMeta db = empty();
    SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, bad);

    Result r =
        SynchronizeAfterMergeRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(commitSize)
            .rowsPerStatement(rowsPerStatement)
            .watchCommits()
            .run(cycle(bad));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(cycleLabels(false, bad), r.outputLabels());
    assertEquals(cycleLabels(true, bad), r.errorLabels());
    assertEquals(Collections.nCopies(bad.length, "SUYNC002"), r.errorCodes());
    assertEquals(cycleTable(bad), SynchronizeAfterMergeRun.table(db));
    assertEquals(cycleCounters(bad), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertRecovered(r);
    assertEquals(List.of("MultiRowBatch", "MultiRowBatch", "MultiRowBatch"), batchClasses(r));
  }

  /** The refused rows carry PostgreSQL's own message, as with one row per statement. */
  @Test
  void theRefusedRowsCarryPostgresMessages() throws Exception {
    empty();
    DatabaseMeta db = mixedTarget("POSTGRESQL");

    Result r =
        SynchronizeAfterMergeRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(100)
            .rowsPerStatement(100)
            .watchCommits()
            .run(SynchronizeAfterMergeBatchBehaviourH2Test.mixedRows());

    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_WRITTEN, r.outputLabels());
    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_FAILED, r.errorLabels());
    assertPostgresMessages(r);
    assertEquals(
        SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_DONE, SynchronizeAfterMergeRun.table(db));
    assertPassedOnAfterTheCommit(r);
    assertTrue(
        r.loggedDetailed("Writing up to 100 rows per UPDATE statement into table target"),
        String.join("\n", r.detailedLog));
  }

  /**
   * Every scenario of SynchronizeAfterMergeOneRowPathTest gives the same line at 100 rows per
   * statement as at 1, values that can't be bound included.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(SynchronizeAfterMergeScenario.class)
  void aHundredRowsPerStatementRunAsOne(SynchronizeAfterMergeScenario scenario) throws Exception {
    SynchronizeAfterMergeScenario.Outcome one =
        scenario.outcome(name -> emptyDatabase(), run -> run.rowsPerStatement(1));
    SynchronizeAfterMergeScenario.Outcome hundred =
        scenario.outcome(name -> emptyDatabase(), run -> run.rowsPerStatement(100));

    assertEquals(one.line(), hundred.line());
    if (scenario != SynchronizeAfterMergeScenario.NO_BATCH) {
      assertTrue(hundred.result().batchClasses.values().stream().allMatch("MultiRowBatch"::equals));
    }
  }

  private static DatabaseMeta emptyDatabase() {
    try {
      return empty();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  static Stream<Arguments> orderCases() {
    List<Arguments> arguments = new ArrayList<>();
    for (boolean errorHop : new boolean[] {true, false}) {
      for (int commitSize : new int[] {100, 2}) {
        for (String name :
            SynchronizeAfterMergeStatementOrderH2Test.CASES.keySet().stream().sorted().toList()) {
          arguments.add(Arguments.of(errorHop, commitSize, name));
        }
      }
    }
    return arguments.stream();
  }

  /** The statements of one key end as they would row by row. */
  @ParameterizedTest(name = "error hop {0}, commit size {1}: {2}")
  @MethodSource("orderCases")
  void operationsOnOneKeyRunInInputOrder(boolean errorHop, int commitSize, String name)
      throws Exception {
    DatabaseMeta db = empty();
    SynchronizeAfterMergeRun.createTarget(db, TARGET, 2);

    Result r =
        SynchronizeAfterMergeRun.on(db)
            .batch(true)
            .errorHop(errorHop)
            .commitSize(commitSize)
            .rowsPerStatement(100)
            .run(SynchronizeAfterMergeStatementOrderH2Test.CASES.get(name));

    List<String> expected = SynchronizeAfterMergeStatementOrderH2Test.inInputOrder(name, errorHop);
    if (expected == SynchronizeAfterMergeStatementOrderH2Test.FAILS) {
      assertEquals(1, r.errorCount);
      assertEquals(List.of("2:x"), SynchronizeAfterMergeRun.table(db));
    } else {
      assertEquals(0, r.errorCount);
      assertEquals(expected, SynchronizeAfterMergeRun.table(db));
    }
  }

  /** A key of two columns: DELETE ... USING and UPDATE ... FROM match both. */
  @Test
  void aKeyOfTwoColumns() throws Exception {
    DatabaseMeta db = empty();
    StringBuilder seed = new StringBuilder();
    for (long id = 1; id <= 12; id++) {
      if (!INSERT.equals(SynchronizeAfterMergeRecoveredBatchH2Test.operation(id)) || id == 8) {
        seed.append(seed.isEmpty() ? "" : ", ").append("(").append(id).append(", ");
        seed.append(id % 2).append(", 'x')");
      }
    }
    SynchronizeAfterMergeRun.execute(
        db,
        "CREATE TABLE "
            + TARGET
            + " (id BIGINT NOT NULL, part BIGINT NOT NULL, name VARCHAR(20) NOT NULL CHECK (name <>"
            + " 'bad'), PRIMARY KEY (id, part))",
        "INSERT INTO " + TARGET + " (id, part, name) VALUES " + seed);
    List<Object[]> rows = new ArrayList<>();
    for (Object[] row : cycle(12, new long[] {4})) {
      rows.add(SynchronizeAfterMergeMultiRowTest.composite(row));
    }

    Result r =
        SynchronizeAfterMergeRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(100)
            .rowsPerStatement(100)
            .configure(SynchronizeAfterMergeMultiRowTest::byIdAndPart)
            .run(SynchronizeAfterMergeMultiRowTest.compositeRowMeta(), rows);

    assertEquals(labels("u4", "i8"), r.errorLabels());
    assertEquals(
        List.of("1:r1", "2:r2", "4:x", "5:r5", "7:r7", "8:x", "10:r10", "11:r11"),
        SynchronizeAfterMergeRun.table(db));
    assertEquals(10, r.output.size());
    assertEquals(List.of("MultiRowBatch", "MultiRowBatch", "MultiRowBatch"), batchClasses(r));
    assertEquals(0L, r.fallbackRows.get(TARGET + DELETE));
    assertTrue(r.fallbackRows.get(TARGET + UPDATE) > 0);
  }
}
