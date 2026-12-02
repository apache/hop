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

import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.bad;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.delete;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.in;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.insert;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.named;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.nothing;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.rows;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.update;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.Result;

/**
 * Runs of Synchronize after merge that exercise the recovered batches of its INSERT, UPDATE and
 * DELETE statements, and the one line that describes everything a run can be observed doing: the
 * tables, the rows on the main output and on the error hop in their order, their error codes and
 * kinds, how many rows had left on each stream every time a row was read, the counters, the errors
 * and whether the transform stopped. Two runs that do the same give the same line.
 */
enum SynchronizeAfterMergeScenario {
  /** 23 rows taking turns between update, insert and delete, commit size 10. */
  CLEAN(10, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 23, NONE);
    }

    @Override
    List<Object[]> input() {
      return SynchronizeAfterMergeRecoveredBatchH2Test.cycle(23, NONE);
    }
  },

  /**
   * The same with rows the database refuses in each statement: updates 4 and 13 set the name the
   * table refuses, inserts 2, 8 and 17 have a key that is in the table, deletes 3, 9 and 21 have a
   * child row.
   */
  ERROR_HOP(10, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 23, BAD);
    }

    @Override
    List<Object[]> input() {
      return SynchronizeAfterMergeRecoveredBatchH2Test.cycle(23, BAD);
    }
  },

  /** Without an error hop update 13, in the second commit, stops the transform. */
  FAILURE_WITHOUT_ERROR_HOP(10, false) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 25, new long[] {13});
    }

    @Override
    List<Object[]> input() {
      return SynchronizeAfterMergeRecoveredBatchH2Test.cycle(25, new long[] {13});
    }
  },

  /**
   * One key several times, within one statement and across the statements, with a refused update
   * between them.
   */
  REPEATED_KEYS(100, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRun.createTarget(db, SynchronizeAfterMergeRun.TARGET, 1, 2, 3, 4);
    }

    @Override
    List<Object[]> input() {
      return rows(
          named(update(1), "a"),
          named(update(1), "b"),
          delete(2),
          named(insert(2), "c"),
          named(update(2), "d"),
          insert(30),
          delete(30),
          named(insert(30), "e"),
          bad(update(3)),
          named(update(3), "f"),
          delete(4),
          delete(4),
          nothing(5),
          named(update(1), "g"),
          named(update(30), "h"));
    }
  },

  /** With "Perform lookup" keys 11 and 12 are not found, commit size 3. */
  LOOKUP(3, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRun.createTarget(db, SynchronizeAfterMergeRun.TARGET, 1, 2, 3, 4, 6);
    }

    @Override
    List<Object[]> input() {
      return rows(
          update(1),
          update(11),
          insert(5),
          delete(12),
          bad(update(2)),
          delete(3),
          nothing(6),
          update(4));
    }

    @Override
    SynchronizeAfterMergeRun configure(SynchronizeAfterMergeRun run) {
      return run.lookup(true);
    }
  },

  /** Two tables from a field, commit size 3. */
  TABLES_IN_FIELD(3, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRun.createTarget(db, "sam_a", 1, 2);
      SynchronizeAfterMergeRun.createTarget(db, "sam_b", 1, 2);
    }

    @Override
    List<Object[]> input() {
      return rows(
          in("sam_a", update(1)),
          in("sam_b", insert(1)),
          in("sam_a", insert(3)),
          in("sam_b", bad(update(2))),
          in("sam_a", delete(2)),
          in("sam_b", update(1)),
          in("sam_a", insert(4)),
          in("sam_b", delete(1)));
    }

    @Override
    SynchronizeAfterMergeRun configure(SynchronizeAfterMergeRun run) {
      return run.tableNameInField(true);
    }

    @Override
    List<String> tables() {
      return List.of("sam_a", "sam_b");
    }
  },

  /**
   * Text in the Integer key field can't be bound: insert 5, update 7 and delete 9 of 12 rows,
   * commit size 4.
   */
  UNBOUND(4, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 12, NONE);
    }

    @Override
    List<Object[]> input() {
      return unbound(SynchronizeAfterMergeRecoveredBatchH2Test.cycle(12, NONE), 5, 7, 9);
    }
  },

  /** Without an error hop, text in the key field of update 13 stops the transform. */
  UNBOUND_WITHOUT_ERROR_HOP(10, false) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 25, NONE);
    }

    @Override
    List<Object[]> input() {
      return unbound(SynchronizeAfterMergeRecoveredBatchH2Test.cycle(25, NONE), 13);
    }
  },

  /** Batch updates off, with an error hop: the rows run one by one. */
  NO_BATCH(5, true) {
    @Override
    void prepare(DatabaseMeta db) throws Exception {
      SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget(db, 12, new long[] {4, 5, 6});
    }

    @Override
    List<Object[]> input() {
      return SynchronizeAfterMergeRecoveredBatchH2Test.cycle(12, new long[] {4, 5, 6});
    }

    @Override
    SynchronizeAfterMergeRun configure(SynchronizeAfterMergeRun run) {
      return run.batch(false);
    }
  };

  /** The refused rows of {@link #ERROR_HOP}. */
  static final long[] BAD = {2, 3, 4, 8, 9, 13, 17, 21};

  private static final long[] NONE = {};

  final int commitSize;
  final boolean errorHop;

  SynchronizeAfterMergeScenario(int commitSize, boolean errorHop) {
    this.commitSize = commitSize;
    this.errorHop = errorHop;
  }

  /** Creates the tables of the scenario on a new database. */
  abstract void prepare(DatabaseMeta db) throws Exception;

  /** The input rows. */
  abstract List<Object[]> input();

  /** Sets what the scenario needs beyond batching, the commit size and the error hop. */
  SynchronizeAfterMergeRun configure(SynchronizeAfterMergeRun run) {
    return run;
  }

  /** The tables the scenario writes to. */
  List<String> tables() {
    return List.of(SynchronizeAfterMergeRun.TARGET);
  }

  /**
   * Runs the scenario on a new database.
   *
   * @param database makes the new database
   * @param tweak changes the run before it starts, for example to set the rows per statement
   * @return the line of the run, see {@link #line}
   */
  String run(
      Function<String, DatabaseMeta> database,
      Function<SynchronizeAfterMergeRun, SynchronizeAfterMergeRun> tweak)
      throws Exception {
    return outcome(database, tweak).line();
  }

  /** What a run did: its line and its result. */
  record Outcome(String line, Result result) {}

  /** Runs the scenario on a new database, as {@link #run}. */
  Outcome outcome(
      Function<String, DatabaseMeta> database,
      Function<SynchronizeAfterMergeRun, SynchronizeAfterMergeRun> tweak)
      throws Exception {
    DatabaseMeta db = database.apply(name());
    prepare(db);
    SynchronizeAfterMergeRun run =
        configure(
            SynchronizeAfterMergeRun.on(db).batch(true).errorHop(errorHop).commitSize(commitSize));
    Result r = tweak.apply(run).run(input());
    return new Outcome(line(db, r), r);
  }

  /** The line of a run on a database. */
  String line(DatabaseMeta db, Result r) throws Exception {
    StringBuilder line = new StringBuilder();
    for (String table : tables()) {
      line.append(table).append('=').append(SynchronizeAfterMergeRun.table(db, table)).append(' ');
    }
    line.append("out=").append(r.outputLabels());
    line.append(" err=").append(r.errorLabels());
    line.append(" codes=").append(r.errorCodes());
    line.append(" kinds=").append(kinds(r));
    line.append(" outAtRead=").append(runs(r.outputSizeAtRead));
    line.append(" errAtRead=").append(runs(r.errorSizeAtRead));
    line.append(" counters=").append(r.counters());
    line.append(" errors=").append(r.errorCount);
    line.append(" stopped=").append(r.stopped);
    return line.toString();
  }

  /** The kind of every error description, the messages Hop writes itself as "other". */
  static List<String> kinds(Result r) {
    List<String> kinds = new ArrayList<>();
    for (String kind : r.errorKinds()) {
      kinds.add(kind != null && kind.startsWith("other") ? "other" : kind);
    }
    return kinds;
  }

  /** A list of numbers as runs of equal values: 0x3,1x2 for 0, 0, 0, 1, 1. */
  static String runs(List<Integer> values) {
    StringBuilder text = new StringBuilder();
    int i = 0;
    while (i < values.size()) {
      int j = i;
      while (j < values.size() && values.get(j).equals(values.get(i))) {
        j++;
      }
      if (!text.isEmpty()) {
        text.append(',');
      }
      text.append(values.get(i)).append('x').append(j - i);
      i = j;
    }
    return text.toString();
  }

  /** The rows with text in the key field of the given ids, which can't be bound. */
  static List<Object[]> unbound(List<Object[]> rows, long... ids) {
    List<Object[]> result = new ArrayList<>();
    for (Object[] row : rows) {
      Object[] copy = row.clone();
      for (long id : ids) {
        if (Long.valueOf(id).equals(row[0])) {
          copy[0] = "x" + id;
        }
      }
      result.add(copy);
    }
    return result;
  }
}
