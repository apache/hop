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

import static org.apache.hop.pipeline.transforms.update.UpdateRecoveredBatchH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.update.UpdateRun.ids;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;

/**
 * Runs of Update in batch mode on a connection whose failed batches are recovered, each with the
 * rows on the main output and on the error hop (in order), the error codes, the table and the
 * counters it must end with. They pin what Update does today with one row per statement, and the
 * same expectations hold for any number of rows per statement.
 *
 * <p>The table {@code target} has the composite primary key (id, k2) and holds id 1 to 20 with k2 0
 * and 1, named "n" + id, with an amount of id * 10. A negative amount breaks a CHECK constraint:
 * that is the bad row. The transform updates name and amount, by id, or by (id, k2).
 */
final class UpdateRecoveredScenarios {

  private UpdateRecoveredScenarios() {}

  /** Whether every row is looked up first, or updated directly. */
  enum Mode {
    LOOKUP,
    SKIP_LOOKUP
  }

  /** Creates the connection of an empty database. */
  @FunctionalInterface
  interface IDatabaseFactory {
    DatabaseMeta create() throws Exception;
  }

  /**
   * What a scenario runs on.
   *
   * @param database a new, empty database for every run
   * @param options more options of the transform, set after the scenario's own
   * @param check more checks on every run
   */
  record Target(
      String name,
      IDatabaseFactory database,
      Consumer<UpdateMeta> options,
      Consumer<Result> check) {

    Target(String name, IDatabaseFactory database) {
      this(name, database, meta -> {}, r -> {});
    }

    @Override
    public String toString() {
      return name;
    }
  }

  static final String CREATE_TARGET =
      "CREATE TABLE target (id BIGINT NOT NULL, name VARCHAR(20), k2 BIGINT NOT NULL,"
          + " amount BIGINT CHECK (amount >= 0), PRIMARY KEY (id, k2))";

  static final String SELECT_TARGET = "SELECT id, k2, name, amount FROM target ORDER BY id, k2";

  /** id, name, k2, amount: the name second, as {@link UpdateRun#watchCommits()} reads it. */
  static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaInteger("k2"));
    rowMeta.addValueMeta(new ValueMetaInteger("amount"));
    return rowMeta;
  }

  static Object[] row(long id, String name, long k2, long amount) {
    return new Object[] {id, name, k2, amount};
  }

  /** A new database with the seeded table. */
  static DatabaseMeta seeded(Target target) throws Exception {
    DatabaseMeta databaseMeta = target.database().create();
    StringBuilder insert = new StringBuilder("INSERT INTO target (id, name, k2, amount) VALUES ");
    for (int id = 1; id <= 20; id++) {
      for (int k2 = 0; k2 <= 1; k2++) {
        if (id > 1 || k2 > 0) {
          insert.append(", ");
        }
        insert.append("(" + id + ", 'n" + id + "', " + k2 + ", " + id * 10 + ")");
      }
    }
    UpdateRun.execute(databaseMeta, CREATE_TARGET, insert.toString());
    return databaseMeta;
  }

  /** A recovered batch run of the scenarios' transform. */
  static UpdateRun run(
      Target target, DatabaseMeta db, Mode mode, int commitSize, boolean composite) {
    return run(target, db, mode, commitSize, composite, meta -> {});
  }

  /** A recovered batch run of the scenarios' transform, with more options of the scenario. */
  static UpdateRun run(
      Target target,
      DatabaseMeta db,
      Mode mode,
      int commitSize,
      boolean composite,
      Consumer<UpdateMeta> scenarioOptions) {
    return UpdateRun.on(db)
        .batch(true)
        .errorHop(true)
        .commitSize(commitSize)
        .configure(
            meta -> {
              meta.setSkipLookup(mode == Mode.SKIP_LOOKUP);
              meta.getLookupField().getLookupKeys().clear();
              meta.getLookupField().getLookupKeys().add(new UpdateKeyField("id", "id", "="));
              if (composite) {
                meta.getLookupField().getLookupKeys().add(new UpdateKeyField("k2", "k2", "="));
              }
              meta.getLookupField().getUpdateFields().clear();
              meta.getLookupField().getUpdateFields().add(new UpdateField("name", "name"));
              meta.getLookupField().getUpdateFields().add(new UpdateField("amount", "amount"));
              scenarioOptions.accept(meta);
              target.options().accept(meta);
            });
  }

  static Result run(UpdateRun run, Target target, List<Object[]> rows) throws Exception {
    Result r = run.run(inputRowMeta(), rows);
    assertTrue(r.initialized, "initialized");
    target.check().accept(r);
    return r;
  }

  /** The table as "id:k2:name:amount" lines. */
  static List<String> table(DatabaseMeta db) throws Exception {
    return UpdateRun.query(db, SELECT_TARGET);
  }

  /** The seeded table with the given lines (by "id:k2:") replaced. */
  static List<String> seededWith(List<String> changed) {
    List<String> lines = new ArrayList<>();
    for (int id = 1; id <= 20; id++) {
      for (int k2 = 0; k2 <= 1; k2++) {
        String key = id + ":" + k2 + ":";
        String line = key + "n" + id + ":" + id * 10;
        for (String change : changed) {
          if (change.startsWith(key)) {
            line = change;
          }
        }
        lines.add(line);
      }
    }
    return lines;
  }

  static List<String> seededWith(String... changed) {
    return seededWith(List.of(changed));
  }

  /** Both k2 lines of an id with this name and amount. */
  static List<String> both(long id, String name, long amount) {
    return List.of(id + ":0:" + name + ":" + amount, id + ":1:" + name + ":" + amount);
  }

  /** lines input, updated, skipped, written, rejected, output. */
  static List<Long> counters(long input, long updated, long skipped, long written, long rejected) {
    return UpdateBatchBehaviourH2Test.counters(input, updated, skipped, written, rejected);
  }

  static List<Object> range(long from, long to, long... except) {
    List<Object> list = new ArrayList<>();
    for (long id = from; id <= to; id++) {
      if (!UpdateRun.contains(except, id)) {
        list.add(id);
      }
    }
    return list;
  }

  /** Rows 1 to 17 with a new name and amount, except row 4, which is unchanged. */
  private static List<Object[]> changes() {
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 17; id++) {
      rows.add(id == 4 ? row(id, "n4", 0, 40) : row(id, "u" + id, 0, id * 10 + 1));
    }
    return rows;
  }

  /** What the table holds after {@link #changes()}. */
  private static List<String> changedTable() {
    List<String> changed = new ArrayList<>();
    for (long id = 1; id <= 17; id++) {
      if (id != 4) {
        changed.addAll(both(id, "u" + id, id * 10 + 1));
      }
    }
    return seededWith(changed);
  }

  // ------------------------------------------------------------------------------- scenarios

  /**
   * 17 rows by id. With a lookup the unchanged row is skipped, without one it is updated like the
   * others. Every row is passed on in input order, after its commit.
   */
  static void assertChangedRowsAreUpdated(Target target, Mode mode, int commitSize)
      throws Exception {
    DatabaseMeta db = seeded(target);

    Result r = run(run(target, db, mode, commitSize, false).watchCommits(), target, changes());

    assertEquals(changedTable(), table(db));
    assertEquals(range(1, 17), r.outputKeys());
    assertEquals(ids(), r.errorKeys());
    assertEquals(
        mode == Mode.LOOKUP ? counters(17, 16, 1, 17, 0) : counters(17, 17, 0, 17, 0),
        r.counters());
    assertEquals(0, r.errorCount);
    assertFalse(r.stopped);
    assertPassedOnAfterTheCommit(r);
  }

  /**
   * The same key more than once: the updates run in input order and the last one wins. A lookup
   * reads the committed table, not the updates still waiting in the batch: (7, "n7", 70) is the
   * value the table held before the batch, so with a lookup that row is skipped and the update
   * before it stays.
   */
  static void assertLastUpdateOfAKeyWins(Target target, Mode mode) throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows =
        List.of(
            row(7, "a", 0, 71),
            row(8, "c", 0, 81),
            row(7, "b", 0, 72),
            row(9, "e", 0, 91),
            row(7, "d", 0, 73),
            row(10, "f", 0, 101),
            row(10, "n10", 0, 100));

    Result r = run(run(target, db, mode, 100, false), target, rows);

    List<String> changed = new ArrayList<>();
    changed.addAll(both(8, "c", 81));
    changed.addAll(both(9, "e", 91));
    changed.addAll(both(7, "d", 73));
    if (mode == Mode.LOOKUP) {
      changed.addAll(both(10, "f", 101));
    }
    assertEquals(seededWith(changed), table(db));
    assertEquals(ids(7, 8, 7, 9, 7, 10, 10), r.outputKeys());
    assertEquals(ids(), r.errorKeys());
    assertEquals(
        mode == Mode.LOOKUP ? counters(7, 6, 1, 7, 0) : counters(7, 7, 0, 7, 0), r.counters());
  }

  /** A key of two columns updates exactly its own row, also when it comes twice. */
  static void assertCompositeKeysUpdateExactlyTheirRow(Target target, Mode mode) throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows =
        List.of(
            row(3, "a", 1, 1),
            row(5, "b", 0, 2),
            row(5, "c", 1, 3),
            row(3, "d", 1, 4),
            row(6, "e", 0, 5));

    Result r = run(run(target, db, mode, 100, true), target, rows);

    assertEquals(seededWith("3:1:d:4", "5:0:b:2", "5:1:c:3", "6:0:e:5"), table(db));
    assertEquals(ids(3, 5, 5, 3, 6), r.outputKeys());
    assertEquals(List.of(1L, 0L, 1L, 1L, 0L), r.output.stream().map(o -> o[2]).toList());
    assertEquals(ids(), r.errorKeys());
    assertEquals(counters(5, 5, 0, 5, 0), r.counters());
  }

  /**
   * Rows that break the CHECK constraint, at the start, in the middle and at the end: only those go
   * to the error hop, every other row is updated and passed on.
   */
  static void assertOnlyTheBadRowsGoToTheErrorHop(Target target, Mode mode, int commitSize)
      throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 17; id++) {
      boolean bad = id == 1 || id == 9 || id == 17;
      rows.add(row(id, "u" + id, 0, bad ? -1 : id * 10 + 1));
    }

    Result r = run(run(target, db, mode, commitSize, false).watchCommits(), target, rows);

    List<String> changed = new ArrayList<>();
    for (Object id : range(1, 17, 1, 9, 17)) {
      long n = (Long) id;
      changed.addAll(both(n, "u" + n, n * 10 + 1));
    }
    assertEquals(seededWith(changed), table(db));
    assertEquals(range(1, 17, 1, 9, 17), r.outputKeys());
    assertEquals(ids(1, 9, 17), r.errorKeys());
    assertEquals(Collections.nCopies(3, "UPD002"), r.errorCodes());
    assertEquals(Collections.nCopies(3, 1L), r.errorField(UpdateRun.NR_ERRORS));
    assertEquals(Collections.nCopies(3, null), r.errorField(UpdateRun.ERROR_FIELDS));
    assertEquals(counters(17, 14, 0, 14, 3), r.counters());
    assertEquals(0, r.errorCount);
    assertPassedOnAfterTheCommit(r);
  }

  /**
   * Without an error hop a bad row stops the transform: its batch is rolled back as a whole, and
   * only the batch committed before it was passed on.
   */
  static void assertWithoutAnErrorHopABadRowStopsTheTransform(Target target, Mode mode)
      throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 10; id++) {
      rows.add(row(id, "u" + id, 0, id == 7 ? -1 : id * 10 + 1));
    }

    Result r = run(run(target, db, mode, 4, false).errorHop(false), target, rows);

    List<String> changed = new ArrayList<>();
    for (long id = 1; id <= 4; id++) {
      changed.addAll(both(id, "u" + id, id * 10 + 1));
    }
    assertEquals(seededWith(changed), table(db));
    assertEquals(range(1, 4), r.outputKeys());
    assertEquals(1, r.errorCount);
    assertTrue(r.stopped);
    assertEquals(counters(8, 4, 0, 4, 0), r.counters());
    assertTrue(
        r.errorLog.stream()
            .anyMatch(line -> line.contains("Error updating a batch of rows in table")));
  }

  /**
   * Keys that are not in the table, a bad row and an unchanged row between the rows of the batch.
   * With a lookup a missing key goes to the error hop (UPD001) and the unchanged row to the output,
   * each in its place; without a lookup a missing key updates nothing and is passed on.
   */
  static void assertRowsOutsideTheBatchKeepTheirPlace(Target target, Mode mode, int commitSize)
      throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows =
        List.of(
            row(1, "u1", 0, 11),
            row(99, "x", 0, 1),
            row(2, "u2", 0, 21),
            row(3, "u3", 0, -1),
            row(98, "y", 0, 1),
            row(4, "n4", 0, 40),
            row(5, "u5", 0, 51));

    Result r = run(run(target, db, mode, commitSize, false), target, rows);

    List<String> changed = new ArrayList<>();
    changed.addAll(both(1, "u1", 11));
    changed.addAll(both(2, "u2", 21));
    changed.addAll(both(5, "u5", 51));
    assertEquals(seededWith(changed), table(db));
    if (mode == Mode.LOOKUP) {
      assertEquals(ids(1, 2, 4, 5), r.outputKeys());
      assertEquals(ids(99, 3, 98), r.errorKeys());
      assertEquals(List.of("UPD001", "UPD002", "UPD001"), r.errorCodes());
      assertEquals(
          List.of("id", "id"),
          List.of(
              r.errorField(UpdateRun.ERROR_FIELDS).get(0),
              r.errorField(UpdateRun.ERROR_FIELDS).get(2)));
      assertEquals(List.of("[99]", "[98]"), r.keysNotFound());
      assertEquals(counters(7, 3, 1, 4, 3), r.counters());
    } else {
      assertEquals(ids(1, 99, 2, 98, 4, 5), r.outputKeys());
      assertEquals(ids(3), r.errorKeys());
      assertEquals(List.of("UPD002"), r.errorCodes());
      assertEquals(counters(7, 6, 0, 6, 1), r.counters());
    }
  }

  /** Ignore lookup failure with a flag field: a missing key is passed on in its place, flagged. */
  static void assertFlagFieldSaysWhichKeysWereFound(Target target, int commitSize)
      throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows =
        List.of(
            row(1, "a", 0, 1),
            row(99, "x", 0, 9),
            row(2, "b", 0, 2),
            row(3, "c", 0, -1),
            row(4, "n4", 0, 40));

    Result r =
        run(
            run(
                target,
                db,
                Mode.LOOKUP,
                commitSize,
                false,
                meta -> {
                  meta.setErrorIgnored(true);
                  meta.setIgnoreFlagField("found");
                }),
            target,
            rows);

    List<String> changed = new ArrayList<>();
    changed.addAll(both(1, "a", 1));
    changed.addAll(both(2, "b", 2));
    assertEquals(seededWith(changed), table(db));
    assertEquals(ids(1, 99, 2, 4), r.outputKeys());
    assertEquals(List.of(true, false, true, true), r.output.stream().map(o -> o[4]).toList());
    assertEquals(ids(3), r.errorKeys());
    assertEquals(List.of("UPD002"), r.errorCodes());
    assertEquals(counters(5, 2, 1, 4, 1), r.counters());
  }

  /** batchComplete() runs and commits the waiting rows, and passes them on. */
  static void assertBatchCompleteFlushesTheWaitingRows(Target target, Mode mode) throws Exception {
    DatabaseMeta db = seeded(target);
    List<List<String>> tableAtBatchComplete = new ArrayList<>();
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 5; id++) {
      rows.add(row(id, "u" + id, 0, id == 2 || id == 4 ? -1 : id * 10 + 1));
    }

    Result r =
        run(
            run(target, db, mode, 100, false)
                .afterRow(
                    (processed, transform) -> {
                      if (processed == 3) {
                        transform.batchComplete();
                        tableAtBatchComplete.add(table(db));
                      }
                    }),
            target,
            rows);

    List<String> atBatchComplete = new ArrayList<>();
    atBatchComplete.addAll(both(1, "u1", 11));
    atBatchComplete.addAll(both(3, "u3", 31));
    assertEquals(List.of(seededWith(atBatchComplete)), tableAtBatchComplete);
    assertEquals(List.of(0, 0, 0, 2, 2, 2), r.outputSizeAtRead);
    assertEquals(List.of(0, 0, 0, 1, 1, 1), r.errorSizeAtRead);
    assertEquals(ids(1, 3, 5), r.outputKeys());
    assertEquals(ids(2, 4), r.errorKeys());
    List<String> changed = new ArrayList<>(atBatchComplete);
    changed.addAll(both(5, "u5", 51));
    assertEquals(seededWith(changed), table(db));
    assertEquals(counters(5, 3, 0, 3, 2), r.counters());
  }

  /** A transform that fails drops the rows waiting in its batch: none of them is committed. */
  static void assertFailedTransformDropsItsBatch(Target target, Mode mode) throws Exception {
    DatabaseMeta db = seeded(target);
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 10; id++) {
      rows.add(row(id, "u" + id, 0, id * 10 + 1));
    }

    Result r =
        run(
            run(target, db, mode, 5, false)
                .afterRow(
                    (processed, transform) -> {
                      if (processed == 7) {
                        transform.setErrors(1);
                        transform.stopAll();
                      }
                    }),
            target,
            rows);

    List<String> changed = new ArrayList<>();
    for (long id = 1; id <= 5; id++) {
      changed.addAll(both(id, "u" + id, id * 10 + 1));
    }
    assertEquals(seededWith(changed), table(db));
    assertEquals(range(1, 5), r.outputKeys());
    assertEquals(counters(7, 5, 0, 5, 0), r.counters());
    assertTrue(r.errorLog.stream().anyMatch(line -> line.startsWith("2 rows of the batch")));
  }
}
