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

import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputOneRowPathTest.ranges;
import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputOneRowPathTest.runLengths;
import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRowMeta;
import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.Result;
import org.junit.jupiter.params.provider.Arguments;

/**
 * Table output row by row (batch updates off) with an error hop, on a database where a failed
 * statement aborts the transaction and that has a validated batch failure contract: the path on
 * which every row runs behind a savepoint. The same runs are pinned on H2 that aborts like
 * PostgreSQL ({@link AbortingH2DatabaseMeta}) and on PostgreSQL itself, in four modes:
 *
 * <ul>
 *   <li>{@link Mode#DEFAULT}: nothing set;
 *   <li>{@link Mode#LEGACY}: {@code HOP_DATABASE_BATCH_RECOVERY=LEGACY};
 *   <li>{@link Mode#AS_BEFORE}: the connection's "When a batch fails, the driver" set to "As
 *       before" (the contract UNKNOWN);
 *   <li>{@link Mode#TRANSACTIONAL}: the connection shared by a transactional pipeline, committed by
 *       the pipeline at the end.
 * </ul>
 *
 * <p>Each run is one line with everything that can be observed: the table, the rows on the main
 * output and on the error hop in their order, the error codes, the kind of error description and
 * the key the database names in it, how many rows had left on each stream every time a row was
 * read, the counters (read, written, output, updated, rejected, errors) and whether the transform
 * stopped. A row fails because its key is already in the table (a seed).
 */
final class TableOutputRowWindowPins {

  private TableOutputRowWindowPins() {}

  static final String CREATE_TARGET =
      "CREATE TABLE target (id BIGINT PRIMARY KEY, name VARCHAR(20))";
  static final String SELECT_TARGET = "SELECT id, name FROM target ORDER BY id";

  enum Mode {
    DEFAULT,
    LEGACY,
    AS_BEFORE,
    TRANSACTIONAL
  }

  /**
   * What the transform is asked to do. The failing rows are named by their input position; a commit
   * window is the rows from one commit to the next.
   */
  enum Scenario {
    /** No row fails: the rows only leave differently. */
    CLEAN_COMMIT_3(10, 3, true),
    /** Row 1 is the first of its window, 5 the middle of the second, 9 the last of the third. */
    START_MIDDLE_END_COMMIT_3(12, 3, true, 1, 5, 9),
    /** Two failures in a row across a window boundary, and the very last row. */
    ADJACENT_AND_LAST_COMMIT_3(10, 3, true, 3, 4, 10),
    /** A commit per row. */
    COMMIT_1(6, 1, true, 1, 3, 6),
    /** One commit at the end. */
    COMMIT_LARGER_THAN_THE_ROWS(10, 100, true, 1, 5, 10),
    /** Every row fails. */
    ALL_FAIL_COMMIT_3(4, 3, true, 1, 2, 3, 4),
    /** Without an error hop a failure stops the transform. */
    NO_ERROR_HOP_COMMIT_3(10, 3, false, 5),
    /** The same with one commit at the end. */
    NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS(10, 100, false, 5);

    final int rows;
    final int commitSize;
    final boolean errorHop;
    final long[] failing;

    Scenario(int rows, int commitSize, boolean errorHop, long... failing) {
      this.rows = rows;
      this.commitSize = commitSize;
      this.errorHop = errorHop;
      this.failing = failing;
    }
  }

  /** Creates the database of one run: an empty table {@code target}, of the given connection. */
  @FunctionalInterface
  interface IDatabase {
    DatabaseMeta create() throws Exception;
  }

  static Stream<Arguments> runs() {
    List<Arguments> arguments = new ArrayList<>();
    for (Mode mode : Mode.values()) {
      for (Scenario scenario : Scenario.values()) {
        arguments.add(Arguments.of(mode, scenario));
      }
    }
    return arguments.stream();
  }

  static TableOutputRun on(DatabaseMeta databaseMeta, Mode mode, Scenario scenario) {
    if (mode == Mode.AS_BEFORE) {
      databaseMeta.setBatchFailureContractOverride(BatchFailureContract.UNKNOWN.getCode());
    }
    TableOutputRun run =
        TableOutputRun.on(databaseMeta)
            .recovery(mode == Mode.LEGACY ? "LEGACY" : null)
            .batch(false)
            .errorHop(scenario.errorHop)
            .commitSize(scenario.commitSize);
    if (mode == Mode.TRANSACTIONAL) {
      run.connectionGroup("table-output-pins-" + UUID.randomUUID());
    }
    return run;
  }

  /** Runs one scenario on a fresh database and describes it. */
  static String run(IDatabase database, Mode mode, Scenario scenario) throws Exception {
    DatabaseMeta databaseMeta = database.create();
    for (long id : scenario.failing) {
      TableOutputRun.execute(databaseMeta, "INSERT INTO target VALUES (" + id + ", 'seed')");
    }
    Result r = on(databaseMeta, mode, scenario).run(idNameRowMeta(), idNameRows(scenario.rows));
    assertTrue(r.initialized);
    return describe(TableOutputRun.query(databaseMeta, SELECT_TARGET), r);
  }

  /** One line with everything observable about a run. */
  static String describe(List<String> table, Result r) {
    List<Object> tableIds = new ArrayList<>();
    List<Object> seeds = new ArrayList<>();
    for (String line : table) {
      long id = Long.parseLong(line.substring(0, line.indexOf(':')));
      tableIds.add(id);
      if (line.endsWith(":seed")) {
        seeds.add(id);
      }
    }
    return "table="
        + ranges(tableIds)
        + " seeds="
        + ranges(seeds)
        + " out="
        + ranges(r.outputKeys())
        + " err="
        + ranges(r.errorKeys())
        + " codes="
        + runLengths(r.errorCodes())
        + " kinds="
        + runLengths(r.errorKinds())
        + " keys="
        + keys(r.errorMessageKeys())
        + " outAtRead="
        + runLengths(r.outputSizeAtRead)
        + " errAtRead="
        + runLengths(r.errorSizeAtRead)
        + " read/written/output/updated/rejected/errors="
        + r.linesRead
        + "/"
        + r.linesWritten
        + "/"
        + r.linesOutput
        + "/"
        + r.linesUpdated
        + "/"
        + r.linesRejected
        + "/"
        + r.errorCount
        + " stopped="
        + r.stopped;
  }

  /** The keys named in the error descriptions, in order; ? where a description names none. */
  static String keys(List<Long> keys) {
    StringBuilder text = new StringBuilder();
    for (Long key : keys) {
      text.append(text.length() == 0 ? "" : ",").append(key == null ? "?" : key.toString());
    }
    return text.toString();
  }

  /**
   * What every run gives, by mode and scenario, on H2 that aborts and on PostgreSQL alike. Without
   * an error hop a row is passed on before its commit, so the row the failure rolls back (4) is on
   * the main output but not in the table: that is how it is, not how it should be.
   *
   * <p>The lines were pinned before the row window existed, with a savepoint per row in every mode.
   * The LEGACY, AS_BEFORE and TRANSACTIONAL lines, and the lines without an error hop, are still
   * those: there the savepoint per row is kept. In DEFAULT mode with an error hop the rows run in a
   * row window, and only {@code outAtRead} changed, in the four lines marked: a written row is no
   * longer passed on right after its INSERT but when its window is committed, every 3 rows, or
   * earlier when a failing row makes the window replay and commit the rows before it. The table,
   * the rows on both streams in their order, their error codes and descriptions, {@code errAtRead}
   * (a failing row still goes to the error hop when it fails) and the counters are the same. With a
   * commit size of 1, or when every row fails, nothing changed at all.
   */
  static final Map<String, String> EXPECTED =
      Map.ofEntries(
          // Row window: only outAtRead changed, rows leave when their window commits
          Map.entry(
              "DEFAULT CLEAN_COMMIT_3",
              "table=1-10 seeds= out=1-10 err= codes= kinds= keys= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          // Row window: only outAtRead changed, rows leave when their window commits
          Map.entry(
              "DEFAULT START_MIDDLE_END_COMMIT_3",
              "table=1-12 seeds=1,5,9 out=2-4,6-8,10-12 err=1,5,9 codes=TOP001x3 kinds=rowx3 keys=1,5,9 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          // Row window: only outAtRead changed, rows leave when their window commits
          Map.entry(
              "DEFAULT ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 seeds=3-4,10 out=1-2,5-9 err=3-4,10 codes=TOP001x3 kinds=rowx3 keys=3,4,10 outAtRead=0x3,2x4,5x3,7x1 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "DEFAULT COMMIT_1",
              "table=1-6 seeds=1,3,6 out=2,4-5 err=1,3,6 codes=TOP001x3 kinds=rowx3 keys=1,3,6 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          // Row window: only outAtRead changed, rows leave when their window commits
          Map.entry(
              "DEFAULT COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 seeds=1,5,10 out=2-4,6-9 err=1,5,10 codes=TOP001x3 kinds=rowx3 keys=1,5,10 outAtRead=0x5,3x5,7x1 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "DEFAULT ALL_FAIL_COMMIT_3",
              "table=1-4 seeds=1-4 out= err=1-4 codes=TOP001x4 kinds=rowx4 keys=1,2,3,4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "DEFAULT NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "DEFAULT NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "LEGACY CLEAN_COMMIT_3",
              "table=1-10 seeds= out=1-10 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "LEGACY START_MIDDLE_END_COMMIT_3",
              "table=1-12 seeds=1,5,9 out=2-4,6-8,10-12 err=1,5,9 codes=TOP001x3 kinds=rowx3 keys=1,5,9 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x2,7x1,8x1,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "LEGACY ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 seeds=3-4,10 out=1-2,5-9 err=3-4,10 codes=TOP001x3 kinds=rowx3 keys=3,4,10 outAtRead=0x1,1x1,2x3,3x1,4x1,5x1,6x1,7x2 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "LEGACY COMMIT_1",
              "table=1-6 seeds=1,3,6 out=2,4-5 err=1,3,6 codes=TOP001x3 kinds=rowx3 keys=1,3,6 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "LEGACY COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 seeds=1,5,10 out=2-4,6-9 err=1,5,10 codes=TOP001x3 kinds=rowx3 keys=1,5,10 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x1,7x2 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "LEGACY ALL_FAIL_COMMIT_3",
              "table=1-4 seeds=1-4 out= err=1-4 codes=TOP001x4 kinds=rowx4 keys=1,2,3,4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "LEGACY NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "LEGACY NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "AS_BEFORE CLEAN_COMMIT_3",
              "table=1-10 seeds= out=1-10 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "AS_BEFORE START_MIDDLE_END_COMMIT_3",
              "table=1-12 seeds=1,5,9 out=2-4,6-8,10-12 err=1,5,9 codes=TOP001x3 kinds=rowx3 keys=1,5,9 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x2,7x1,8x1,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "AS_BEFORE ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 seeds=3-4,10 out=1-2,5-9 err=3-4,10 codes=TOP001x3 kinds=rowx3 keys=3,4,10 outAtRead=0x1,1x1,2x3,3x1,4x1,5x1,6x1,7x2 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "AS_BEFORE COMMIT_1",
              "table=1-6 seeds=1,3,6 out=2,4-5 err=1,3,6 codes=TOP001x3 kinds=rowx3 keys=1,3,6 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "AS_BEFORE COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 seeds=1,5,10 out=2-4,6-9 err=1,5,10 codes=TOP001x3 kinds=rowx3 keys=1,5,10 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x1,7x2 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "AS_BEFORE ALL_FAIL_COMMIT_3",
              "table=1-4 seeds=1-4 out= err=1-4 codes=TOP001x4 kinds=rowx4 keys=1,2,3,4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "AS_BEFORE NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "AS_BEFORE NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "TRANSACTIONAL CLEAN_COMMIT_3",
              "table=1-10 seeds= out=1-10 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1,5x1,6x1,7x1,8x1,9x1,10x1 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL START_MIDDLE_END_COMMIT_3",
              "table=1-12 seeds=1,5,9 out=2-4,6-8,10-12 err=1,5,9 codes=TOP001x3 kinds=rowx3 keys=1,5,9 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x2,7x1,8x1,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 seeds=3-4,10 out=1-2,5-9 err=3-4,10 codes=TOP001x3 kinds=rowx3 keys=3,4,10 outAtRead=0x1,1x1,2x3,3x1,4x1,5x1,6x1,7x2 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL COMMIT_1",
              "table=1-6 seeds=1,3,6 out=2,4-5 err=1,3,6 codes=TOP001x3 kinds=rowx3 keys=1,3,6 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 seeds=1,5,10 out=2-4,6-9 err=1,5,10 codes=TOP001x3 kinds=rowx3 keys=1,5,10 outAtRead=0x2,1x1,2x1,3x2,4x1,5x1,6x1,7x2 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL ALL_FAIL_COMMIT_3",
              "table=1-4 seeds=1-4 out= err=1-4 codes=TOP001x4 kinds=rowx4 keys=1,2,3,4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "TRANSACTIONAL NO_ERROR_HOP_COMMIT_3",
              "table=5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"),
          Map.entry(
              "TRANSACTIONAL NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 seeds=5 out=1-4 err= codes= kinds= keys= outAtRead=0x1,1x1,2x1,3x1,4x1 errAtRead=0x5 read/written/output/updated/rejected/errors=5/4/4/0/0/1 stopped=true"));
}
