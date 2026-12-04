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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Locale;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * How long Synchronize after merge takes on PostgreSQL with recovered batches, one row per INSERT,
 * UPDATE and DELETE against 100 rows per statement: 100,000 rows, a third each updates, inserts and
 * deletes, commit size 1,000, an error hop and ten bad rows spread over the three statements.
 *
 * <p>Not part of a build: run it with {@code -Dhop.batch.benchmark=true}, for example {@code
 * -Dit.test=SynchronizeAfterMergeMultiRowBenchmarkPostgresIT -Dhop.batch.benchmark=true}. {@code
 * -Dhop.batch.benchmark.rows=1000} runs it with fewer rows.
 */
@EnabledIfSystemProperty(named = "hop.batch.benchmark", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class SynchronizeAfterMergeMultiRowBenchmarkPostgresIT {

  private static final int ROWS = Integer.getInteger("hop.batch.benchmark.rows", 100_000);
  private static final int COMMIT_SIZE = 1_000;

  /** Ten bad rows: at the start, at the quarters and at the end. */
  private static final long[] BAD = {
    1, 2, 3, ROWS / 4, ROWS / 4 + 1L, ROWS / 2, ROWS * 3 / 4 + 1L, ROWS - 2L, ROWS - 1L, ROWS
  };

  @BeforeAll
  static void setUpOnce() throws Exception {
    SynchronizeAfterMergeBatchBehaviourPostgresIT.setUpOnce();
  }

  @AfterAll
  static void tearDownOnce() {
    SynchronizeAfterMergeBatchBehaviourPostgresIT.tearDownOnce();
  }

  /**
   * The table of SynchronizeAfterMergeRecoveredBatchH2Test.cycle(ROWS, BAD), created anew with set
   * based SQL: the updates, the deletes and the bad inserts are in it, the bad deletes have a
   * child.
   */
  static DatabaseMeta target() throws Exception {
    DatabaseMeta db = SynchronizeAfterMergeBatchBehaviourPostgresIT.databaseMeta("POSTGRESQL");
    StringBuilder badInserts = new StringBuilder("-1");
    StringBuilder badDeletes = new StringBuilder("-1");
    for (long id : BAD) {
      if (id % 3 == 2) {
        badInserts.append(", ").append(id);
      } else if (id % 3 == 0) {
        badDeletes.append(", ").append(id);
      }
    }
    SynchronizeAfterMergeRun.execute(
        db,
        "DROP TABLE IF EXISTS target_child",
        "DROP TABLE IF EXISTS target",
        SynchronizeAfterMergeRun.createTable("target"),
        SynchronizeAfterMergeRun.createChildTable("target"),
        "INSERT INTO target (id, name) SELECT g, 'x' FROM generate_series(1, "
            + ROWS
            + ") g WHERE g % 3 <> 2 OR g IN ("
            + badInserts
            + ")",
        "INSERT INTO target_child (id, parent) SELECT g, g FROM generate_series(1, "
            + ROWS
            + ") g WHERE g IN ("
            + badDeletes
            + ")");
    return db;
  }

  private static long run(int rowsPerStatement) throws Exception {
    DatabaseMeta db = target();
    List<Object[]> rows = SynchronizeAfterMergeRecoveredBatchH2Test.cycle(ROWS, BAD);
    long start = System.nanoTime();
    Result r =
        SynchronizeAfterMergeRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(COMMIT_SIZE)
            .rowsPerStatement(rowsPerStatement)
            .run(rows);
    long elapsed = (System.nanoTime() - start) / 1_000_000;
    System.out.printf(
        Locale.ROOT,
        "%d rows per statement: %,d ms (%s)%n",
        rowsPerStatement,
        elapsed,
        r.batchClasses.values());

    assertEquals(0, r.errorCount);
    assertFalse(r.stopped);
    assertTrue(r.recoveredBatches);
    assertEquals(BAD.length, r.errors.size());
    assertEquals(ROWS - BAD.length, r.output.size());
    List<String> count = SynchronizeAfterMergeRun.query(db, "SELECT COUNT(*) FROM target");
    assertEquals(
        List.of(
            Integer.toString(
                SynchronizeAfterMergeRecoveredBatchH2Test.cycleTable(ROWS, BAD).size())),
        count);
    return elapsed;
  }

  @Test
  void oneAgainstAHundredRowsPerStatement() throws Exception {
    // Warm up the JIT and the container
    run(1);
    run(100);

    long one = run(1);
    long hundred = run(100);

    System.out.printf(
        Locale.ROOT,
        "Synchronize after merge on PostgreSQL, %,d rows, commit size %,d, %d bad rows, error hop:%n"
            + "  1 row per statement:        %,9d ms  %,9.0f rows/s%n"
            + "  100 rows per statement:     %,9d ms  %,9.0f rows/s%n",
        ROWS,
        COMMIT_SIZE,
        BAD.length,
        one,
        ROWS * 1000.0 / one,
        hundred,
        ROWS * 1000.0 / hundred);
    assertTrue(one > 0 && hundred > 0);
  }
}
