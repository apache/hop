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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRun.Result;
import org.junit.jupiter.params.provider.Arguments;

/**
 * Execute SQL for each row with a commit size and an error hop, on a database where a failed
 * statement aborts the transaction and that has a validated batch failure contract: the path on
 * which every row runs behind a savepoint. The same runs are pinned on H2 that aborts like
 * PostgreSQL ({@link AbortingH2DatabaseMeta}) and on PostgreSQL itself, for a parameterised INSERT
 * and UPDATE, in four modes:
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
 * output with the insert and update counts of each, the rows on the error hop with their error
 * codes and the kind of error description, how many rows had left on each stream every time a row
 * was read, the counters (read, written, output, updated, rejected, errors) and whether the
 * transform stopped. An INSERT fails on a key that is already in the table (a seed), an UPDATE on a
 * name too long for the column. The UPDATE table lacks one id, whose row updates nothing.
 */
final class ExecSqlRowWindowPins {

  private ExecSqlRowWindowPins() {}

  static final String CREATE_TARGET =
      "CREATE TABLE target (id BIGINT PRIMARY KEY, name VARCHAR(5))";
  static final String SELECT_TARGET = "SELECT id, name FROM target ORDER BY id";

  /** A name that does not fit the column. */
  static final String TOO_LONG = "toolong";

  enum Mode {
    DEFAULT,
    LEGACY,
    AS_BEFORE,
    TRANSACTIONAL
  }

  enum Sql {
    INSERT("INSERT INTO target (id, name) VALUES (?, ?)", "id", "name"),
    UPDATE("UPDATE target SET name = ? WHERE id = ?", "name", "id");

    final String text;
    final String[] arguments;

    Sql(String text, String... arguments) {
      this.text = text;
      this.arguments = arguments;
    }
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

    boolean fails(long id) {
      for (long f : failing) {
        if (f == id) {
          return true;
        }
      }
      return false;
    }

    /** The id the UPDATE table lacks: the first that doesn't fail, or 0 when every row fails. */
    long missing() {
      for (long id = 1; id <= rows; id++) {
        if (!fails(id)) {
          return id;
        }
      }
      return 0;
    }
  }

  /** Creates the database of one run: an empty table {@code target}, of the given connection. */
  @FunctionalInterface
  interface IDatabase {
    DatabaseMeta create() throws Exception;
  }

  static Stream<Arguments> runs() {
    List<Arguments> arguments = new ArrayList<>();
    for (Sql sql : Sql.values()) {
      for (Mode mode : Mode.values()) {
        for (Scenario scenario : Scenario.values()) {
          arguments.add(Arguments.of(sql, mode, scenario));
        }
      }
    }
    return arguments.stream();
  }

  static IRowMeta idNameRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    return rowMeta;
  }

  /** The table before the run. */
  static void fill(DatabaseMeta databaseMeta, Sql sql, Scenario scenario) throws Exception {
    List<String> statements = new ArrayList<>();
    if (sql == Sql.INSERT) {
      for (long id : scenario.failing) {
        statements.add("INSERT INTO target VALUES (" + id + ", 'seed')");
      }
    } else {
      for (long id = 1; id <= scenario.rows; id++) {
        if (id != scenario.missing()) {
          statements.add("INSERT INTO target VALUES (" + id + ", 'old')");
        }
      }
    }
    ExecSqlRun.execute(databaseMeta, statements.toArray(new String[0]));
  }

  /** The input rows: rN to insert, uN to update with, a name too long on the failing UPDATEs. */
  static List<Object[]> input(Sql sql, Scenario scenario) {
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= scenario.rows; id++) {
      String name;
      if (sql == Sql.INSERT) {
        name = "r" + id;
      } else {
        name = scenario.fails(id) ? TOO_LONG : "u" + id;
      }
      rows.add(new Object[] {id, name});
    }
    return rows;
  }

  static ExecSqlRun on(DatabaseMeta databaseMeta, Sql sql, Mode mode, Scenario scenario) {
    if (mode == Mode.AS_BEFORE) {
      databaseMeta.setBatchFailureContractOverride(BatchFailureContract.UNKNOWN.getCode());
    }
    ExecSqlRun run =
        ExecSqlRun.on(databaseMeta)
            .sql(sql.text, sql.arguments)
            .recovery(mode == Mode.LEGACY ? "LEGACY" : null)
            .errorHop(scenario.errorHop)
            .commitSize(scenario.commitSize);
    if (mode == Mode.TRANSACTIONAL) {
      run.connectionGroup("execute-sql-pins-" + UUID.randomUUID());
    }
    return run;
  }

  /** Runs one scenario on a fresh database and describes it. */
  static String run(IDatabase database, Sql sql, Mode mode, Scenario scenario) throws Exception {
    DatabaseMeta databaseMeta = database.create();
    fill(databaseMeta, sql, scenario);
    Result r = on(databaseMeta, sql, mode, scenario).run(idNameRowMeta(), input(sql, scenario));
    assertTrue(r.initialized);
    return describe(ExecSqlRun.query(databaseMeta, SELECT_TARGET), r);
  }

  /** One line with everything observable about a run. */
  static String describe(List<String> table, Result r) {
    List<Object> tableIds = new ArrayList<>();
    List<Object> untouched = new ArrayList<>();
    for (String line : table) {
      long id = Long.parseLong(line.substring(0, line.indexOf(':')));
      tableIds.add(id);
      if (line.endsWith(":seed") || line.endsWith(":old")) {
        untouched.add(id);
      }
    }
    List<String> kinds = new ArrayList<>();
    for (String description : r.errorDescriptions()) {
      kinds.add(kind(description));
    }
    return "table="
        + ranges(tableIds)
        + " untouched="
        + ranges(untouched)
        + " out="
        + ranges(r.outputKeys())
        + " ins="
        + runLengths(r.output.isEmpty() ? List.of() : r.outputField(ExecSqlRun.INSERTED))
        + " upd="
        + runLengths(r.output.isEmpty() ? List.of() : r.outputField(ExecSqlRun.UPDATED))
        + " err="
        + ranges(r.errorKeys())
        + " codes="
        + runLengths(r.errorCodes())
        + " kinds="
        + runLengths(kinds)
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

  /**
   * What an error description says: {@code sql} for the transform's own "Couldn't execute SQL"
   * around the driver's exception, and why the database refused the row, the same on H2 and
   * PostgreSQL.
   */
  static String kind(String description) {
    if (description == null) {
      return null;
    }
    String source = description.contains("Couldn't execute SQL") ? "sql" : "other";
    String lower = description.toLowerCase(Locale.ROOT);
    String reason;
    if (lower.contains("duplicate key") || lower.contains("unique index or primary key")) {
      reason = "duplicate";
    } else if (lower.contains("value too long")) {
      reason = "too-long";
    } else if (lower.contains("current transaction is aborted")) {
      reason = "aborted";
    } else {
      reason = "other";
    }
    return source + ":" + reason;
  }

  /** Ids in order as ranges: 1-3,5,7-9; an id out of order starts a new range. */
  static String ranges(List<Object> ids) {
    StringBuilder text = new StringBuilder();
    int i = 0;
    while (i < ids.size()) {
      long start = ((Number) ids.get(i)).longValue();
      long end = start;
      int j = i + 1;
      while (j < ids.size() && ((Number) ids.get(j)).longValue() == end + 1) {
        end++;
        j++;
      }
      text.append(text.length() == 0 ? "" : ",").append(start);
      if (end > start) {
        text.append('-').append(end);
      }
      i = j;
    }
    return text.toString();
  }

  /** Values in order with their repeat counts: 0x11,10x10,20x3. */
  static String runLengths(List<?> values) {
    StringBuilder text = new StringBuilder();
    int i = 0;
    while (i < values.size()) {
      Object value = values.get(i);
      int j = i + 1;
      while (j < values.size() && String.valueOf(values.get(j)).equals(String.valueOf(value))) {
        j++;
      }
      text.append(text.length() == 0 ? "" : ",").append(value).append('x').append(j - i);
      i = j;
    }
    return text.toString();
  }

  /**
   * What every run gives, by statement, mode and scenario, on H2 that aborts and on PostgreSQL.
   *
   * <p>The lines were pinned before the row window existed, with a savepoint per row in every mode.
   * The LEGACY, AS_BEFORE and TRANSACTIONAL lines, and the lines without an error hop, are still
   * those: there the savepoint per row is kept. In DEFAULT mode with an error hop the rows run in a
   * row window, and only {@code outAtRead} changed, in the four lines marked: when a row fails in
   * the middle of a window, the window is rolled back and the rows before the failing one are
   * replayed and committed right away, so they are passed on at the failure instead of at the next
   * commit, and the next window starts after the failing row. Rows were already passed on only
   * after their commit, and a failing row still goes to the error hop when it fails: the table, the
   * rows on both streams in their order with their counts, their error codes and descriptions,
   * {@code errAtRead} and the counters are the same.
   */
  static final Map<String, String> EXPECTED =
      Map.ofEntries(
          Map.entry(
              "INSERT DEFAULT CLEAN_COMMIT_3",
              "table=1-10 untouched= out=1-10 ins=1x10 upd=0x10 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "INSERT DEFAULT START_MIDDLE_END_COMMIT_3",
              "table=1-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=1x9 upd=0x9 err=1,5,9 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          // Row window: only outAtRead changed, the replay commits the rows before the failure
          Map.entry(
              "INSERT DEFAULT ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 untouched=3-4,10 out=1-2,5-9 ins=1x7 upd=0x7 err=3-4,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x3,2x4,5x3,7x1 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT DEFAULT COMMIT_1",
              "table=1-6 untouched=1,3,6 out=2,4-5 ins=1x3 upd=0x3 err=1,3,6 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          // Row window: only outAtRead changed, the replay commits the rows before the failure
          Map.entry(
              "INSERT DEFAULT COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 untouched=1,5,10 out=2-4,6-9 ins=1x7 upd=0x7 err=1,5,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x5,3x5,7x1 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT DEFAULT ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:duplicatex4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "INSERT DEFAULT NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 untouched=5 out=1-3 ins=1x3 upd=0x3 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/3/0/0/1 stopped=true"),
          Map.entry(
              "INSERT DEFAULT NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 untouched=5 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "INSERT LEGACY CLEAN_COMMIT_3",
              "table=1-10 untouched= out=1-10 ins=1x10 upd=0x10 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY START_MIDDLE_END_COMMIT_3",
              "table=1-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=1x9 upd=0x9 err=1,5,9 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 untouched=3-4,10 out=1-2,5-9 ins=1x7 upd=0x7 err=3-4,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY COMMIT_1",
              "table=1-6 untouched=1,3,6 out=2,4-5 ins=1x3 upd=0x3 err=1,3,6 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 untouched=1,5,10 out=2-4,6-9 ins=1x7 upd=0x7 err=1,5,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:duplicatex4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "INSERT LEGACY NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 untouched=5 out=1-3 ins=1x3 upd=0x3 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/3/0/0/1 stopped=true"),
          Map.entry(
              "INSERT LEGACY NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 untouched=5 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "INSERT AS_BEFORE CLEAN_COMMIT_3",
              "table=1-10 untouched= out=1-10 ins=1x10 upd=0x10 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE START_MIDDLE_END_COMMIT_3",
              "table=1-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=1x9 upd=0x9 err=1,5,9 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 untouched=3-4,10 out=1-2,5-9 ins=1x7 upd=0x7 err=3-4,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE COMMIT_1",
              "table=1-6 untouched=1,3,6 out=2,4-5 ins=1x3 upd=0x3 err=1,3,6 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 untouched=1,5,10 out=2-4,6-9 ins=1x7 upd=0x7 err=1,5,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:duplicatex4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "INSERT AS_BEFORE NO_ERROR_HOP_COMMIT_3",
              "table=1-3,5 untouched=5 out=1-3 ins=1x3 upd=0x3 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/3/0/0/1 stopped=true"),
          Map.entry(
              "INSERT AS_BEFORE NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 untouched=5 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "INSERT TRANSACTIONAL CLEAN_COMMIT_3",
              "table=1-10 untouched= out=1-10 ins=1x10 upd=0x10 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/10/0/0/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL START_MIDDLE_END_COMMIT_3",
              "table=1-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=1x9 upd=0x9 err=1,5,9 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/9/0/3/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL ADJACENT_AND_LAST_COMMIT_3",
              "table=1-10 untouched=3-4,10 out=1-2,5-9 ins=1x7 upd=0x7 err=3-4,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL COMMIT_1",
              "table=1-6 untouched=1,3,6 out=2,4-5 ins=1x3 upd=0x3 err=1,3,6 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/3/0/3/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL COMMIT_LARGER_THAN_THE_ROWS",
              "table=1-10 untouched=1,5,10 out=2-4,6-9 ins=1x7 upd=0x7 err=1,5,10 codes=ExecSql001x3 kinds=sql:duplicatex3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/7/0/3/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:duplicatex4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "INSERT TRANSACTIONAL NO_ERROR_HOP_COMMIT_3",
              "table=5 untouched=5 out=1-3 ins=1x3 upd=0x3 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/3/0/0/1 stopped=true"),
          Map.entry(
              "INSERT TRANSACTIONAL NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=5 untouched=5 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "UPDATE DEFAULT CLEAN_COMMIT_3",
              "table=2-10 untouched= out=1-10 ins=0x10 upd=0x1,1x9 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/0/9/0/0 stopped=false"),
          Map.entry(
              "UPDATE DEFAULT START_MIDDLE_END_COMMIT_3",
              "table=1,3-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=0x9 upd=0x1,1x8 err=1,5,9 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/0/8/3/0 stopped=false"),
          // Row window: only outAtRead changed, the replay commits the rows before the failure
          Map.entry(
              "UPDATE DEFAULT ADJACENT_AND_LAST_COMMIT_3",
              "table=2-10 untouched=3-4,10 out=1-2,5-9 ins=0x7 upd=0x1,1x6 err=3-4,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x3,2x4,5x3,7x1 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE DEFAULT COMMIT_1",
              "table=1,3-6 untouched=1,3,6 out=2,4-5 ins=0x3 upd=0x1,1x2 err=1,3,6 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/0/2/3/0 stopped=false"),
          // Row window: only outAtRead changed, the replay commits the rows before the failure
          Map.entry(
              "UPDATE DEFAULT COMMIT_LARGER_THAN_THE_ROWS",
              "table=1,3-10 untouched=1,5,10 out=2-4,6-9 ins=0x7 upd=0x1,1x6 err=1,5,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x5,3x5,7x1 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE DEFAULT ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:too-longx4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "UPDATE DEFAULT NO_ERROR_HOP_COMMIT_3",
              "table=2-10 untouched=4-10 out=1-3 ins=0x3 upd=0x1,1x2 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/0/2/0/1 stopped=true"),
          Map.entry(
              "UPDATE DEFAULT NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=2-10 untouched=2-10 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "UPDATE LEGACY CLEAN_COMMIT_3",
              "table=2-10 untouched= out=1-10 ins=0x10 upd=0x1,1x9 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/0/9/0/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY START_MIDDLE_END_COMMIT_3",
              "table=1,3-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=0x9 upd=0x1,1x8 err=1,5,9 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/0/8/3/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY ADJACENT_AND_LAST_COMMIT_3",
              "table=2-10 untouched=3-4,10 out=1-2,5-9 ins=0x7 upd=0x1,1x6 err=3-4,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY COMMIT_1",
              "table=1,3-6 untouched=1,3,6 out=2,4-5 ins=0x3 upd=0x1,1x2 err=1,3,6 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/0/2/3/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY COMMIT_LARGER_THAN_THE_ROWS",
              "table=1,3-10 untouched=1,5,10 out=2-4,6-9 ins=0x7 upd=0x1,1x6 err=1,5,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:too-longx4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "UPDATE LEGACY NO_ERROR_HOP_COMMIT_3",
              "table=2-10 untouched=4-10 out=1-3 ins=0x3 upd=0x1,1x2 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/0/2/0/1 stopped=true"),
          Map.entry(
              "UPDATE LEGACY NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=2-10 untouched=2-10 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "UPDATE AS_BEFORE CLEAN_COMMIT_3",
              "table=2-10 untouched= out=1-10 ins=0x10 upd=0x1,1x9 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/0/9/0/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE START_MIDDLE_END_COMMIT_3",
              "table=1,3-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=0x9 upd=0x1,1x8 err=1,5,9 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/0/8/3/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE ADJACENT_AND_LAST_COMMIT_3",
              "table=2-10 untouched=3-4,10 out=1-2,5-9 ins=0x7 upd=0x1,1x6 err=3-4,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE COMMIT_1",
              "table=1,3-6 untouched=1,3,6 out=2,4-5 ins=0x3 upd=0x1,1x2 err=1,3,6 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/0/2/3/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE COMMIT_LARGER_THAN_THE_ROWS",
              "table=1,3-10 untouched=1,5,10 out=2-4,6-9 ins=0x7 upd=0x1,1x6 err=1,5,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:too-longx4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "UPDATE AS_BEFORE NO_ERROR_HOP_COMMIT_3",
              "table=2-10 untouched=4-10 out=1-3 ins=0x3 upd=0x1,1x2 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/0/2/0/1 stopped=true"),
          Map.entry(
              "UPDATE AS_BEFORE NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=2-10 untouched=2-10 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"),
          Map.entry(
              "UPDATE TRANSACTIONAL CLEAN_COMMIT_3",
              "table=2-10 untouched= out=1-10 ins=0x10 upd=0x1,1x9 err= codes= kinds= outAtRead=0x3,3x3,6x3,9x2 errAtRead=0x11 read/written/output/updated/rejected/errors=10/10/0/9/0/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL START_MIDDLE_END_COMMIT_3",
              "table=1,3-12 untouched=1,5,9 out=2-4,6-8,10-12 ins=0x9 upd=0x1,1x8 err=1,5,9 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x4,3x4,6x4,9x1 errAtRead=0x1,1x4,2x4,3x4 read/written/output/updated/rejected/errors=12/9/0/8/3/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL ADJACENT_AND_LAST_COMMIT_3",
              "table=2-10 untouched=3-4,10 out=1-2,5-9 ins=0x7 upd=0x1,1x6 err=3-4,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x5,3x3,6x3 errAtRead=0x3,1x1,2x6,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL COMMIT_1",
              "table=1,3-6 untouched=1,3,6 out=2,4-5 ins=0x3 upd=0x1,1x2 err=1,3,6 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x2,1x2,2x1,3x2 errAtRead=0x1,1x2,2x3,3x1 read/written/output/updated/rejected/errors=6/3/0/2/3/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL COMMIT_LARGER_THAN_THE_ROWS",
              "table=1,3-10 untouched=1,5,10 out=2-4,6-9 ins=0x7 upd=0x1,1x6 err=1,5,10 codes=ExecSql001x3 kinds=sql:too-longx3 outAtRead=0x11 errAtRead=0x1,1x4,2x5,3x1 read/written/output/updated/rejected/errors=10/7/0/6/3/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL ALL_FAIL_COMMIT_3",
              "table=1-4 untouched=1-4 out= ins= upd= err=1-4 codes=ExecSql001x4 kinds=sql:too-longx4 outAtRead=0x5 errAtRead=0x1,1x1,2x1,3x1,4x1 read/written/output/updated/rejected/errors=4/0/0/0/4/0 stopped=false"),
          Map.entry(
              "UPDATE TRANSACTIONAL NO_ERROR_HOP_COMMIT_3",
              "table=2-10 untouched=2-10 out=1-3 ins=0x3 upd=0x1,1x2 err= codes= kinds= outAtRead=0x3,3x2 errAtRead=0x5 read/written/output/updated/rejected/errors=5/3/0/2/0/1 stopped=true"),
          Map.entry(
              "UPDATE TRANSACTIONAL NO_ERROR_HOP_COMMIT_LARGER_THAN_THE_ROWS",
              "table=2-10 untouched=2-10 out= ins= upd= err= codes= kinds= outAtRead=0x5 errAtRead=0x5 read/written/output/updated/rejected/errors=5/0/0/0/0/1 stopped=true"));
}
