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

package org.apache.hop.core.database.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.batch.RecoverableBatchTest.Recorder;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.junit.batch.FakeBatchDatabase;
import org.apache.hop.junit.batch.FakeBatchDatabase.Behaviour;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Drives {@link RecoverableRowWindow} against a fake driver for every measured failure behaviour:
 * what the window reports as written must be exactly what the database holds, every row is reported
 * once and in input order, and a clean row costs exactly one execution.
 */
class RecoverableRowWindowTest {

  private static final IBatchRowBinder BINDER =
      (PreparedStatement statement, Object[] row) -> {
        try {
          statement.setObject(1, row[0]);
        } catch (SQLException e) {
          throw new HopDatabaseException(e);
        }
      };

  private static final int COMMIT_SIZE = 5;

  /** Every driver behaviour paired with the contract a dialect declares for it, plus UNKNOWN. */
  static Stream<Arguments> behaviourAndContract() {
    return Stream.of(
        Arguments.of(Behaviour.MARKS_FAILED_ROWS, BatchFailureContract.MARKS_FAILED_ROWS),
        Arguments.of(Behaviour.MARKS_FAILED_ROWS, BatchFailureContract.UNKNOWN),
        Arguments.of(Behaviour.KEEPS_PREFIX, BatchFailureContract.KEEPS_PREFIX),
        Arguments.of(Behaviour.KEEPS_PREFIX, BatchFailureContract.UNKNOWN),
        Arguments.of(Behaviour.LOSES_WHOLE_BATCH, BatchFailureContract.LOSES_WHOLE_BATCH),
        Arguments.of(Behaviour.LOSES_WHOLE_BATCH, BatchFailureContract.UNKNOWN),
        Arguments.of(Behaviour.LOSES_WHOLE_BATCH, BatchFailureContract.NO_BATCH_SUPPORT),
        Arguments.of(Behaviour.PARTIAL_WITHOUT_COUNTS, BatchFailureContract.UNKNOWN));
  }

  /**
   * Two windows of five plus a partial one: the bad row first, in the middle and last of a window,
   * several in one window, next to each other, and all of them.
   */
  static Stream<Arguments> scenarios() {
    List<int[]> badPositions =
        List.of(
            new int[] {},
            new int[] {0},
            new int[] {2},
            new int[] {4},
            new int[] {5},
            new int[] {11},
            new int[] {1, 3},
            new int[] {6, 7},
            new int[] {0, 4, 5, 9, 10},
            new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11});
    return behaviourAndContract()
        .flatMap(
            pair ->
                badPositions.stream().map(bad -> Arguments.of(pair.get()[0], pair.get()[1], bad)));
  }

  @ParameterizedTest(name = "{0} declared as {1}, bad rows {2}")
  @MethodSource("scenarios")
  void everyRowGetsTheVerdictTheDatabaseAgreesWith(
      Behaviour behaviour, BatchFailureContract contract, int[] badPositions) throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(behaviour);
    Set<Object> bad = new LinkedHashSet<>();
    for (int position : badPositions) {
      bad.add(100 + position);
    }
    db.seed(bad.toArray());
    db.updateCount(103, 0).updateCount(108, 4);

    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), contract, true, COMMIT_SIZE);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    List<Object> keys = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      int key = 100 + i;
      keys.add(key);
      window.add(target, new Object[] {key}, new Object[] {key});
    }
    window.commit();

    Set<Object> inserted = new LinkedHashSet<>(db.committed());
    inserted.removeAll(bad);
    assertEquals(
        new LinkedHashSet<>(recorder.written),
        inserted,
        "rows reported as written must be exactly the rows committed");
    assertEquals(new LinkedHashSet<>(bad), new LinkedHashSet<>(recorder.rejected));
    assertEquals(keys, recorder.order, "every row reported once, in input order");
    assertEquals(0, recorder.notAttempted);
    assertEquals(bad.size(), window.getRejectedRows());
    assertEquals(0, window.size());
    assertEquals(
        RecoverableBatchTest.expectedCounts(db, recorder.written),
        recorder.counts,
        "each row with its own count, also after a replay");
  }

  /**
   * A replayed row is reported with the count of the replay that committed it, not of its first
   * execution, which was rolled back. Rows that were never replayed keep their own count.
   */
  @Test
  void aReplayedRowCarriesTheCountOfTheReplay() throws Exception {
    FakeBatchDatabase db =
        new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH)
            .failOn(4)
            .updateCount(1, 0)
            .updateCount(6, 0)
            .batchCountsWithoutInfo();
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 8; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    int noInfo = Statement.SUCCESS_NO_INFO;
    assertEquals(List.of(0, 1, 2, 3, 5, 6, 7), recorder.written);
    // 0-3 were replayed as one batch whose driver gives no per-row counts; 5-7 ran on their own.
    assertEquals(List.of(noInfo, noInfo, noInfo, noInfo, 1, 0, 1), recorder.counts);
  }

  /** On a connection that can't batch, a replay runs every row alone and reports its count. */
  @Test
  void aReplayWithoutBatchesCarriesEachRowsCount() throws Exception {
    FakeBatchDatabase db =
        new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).failOn(3).updateCount(1, 0);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.NO_BATCH_SUPPORT, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 5; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(0, 1, 2, 4), recorder.written);
    assertEquals(List.of(1, 0, 1, 1), recorder.counts);
    assertEquals(0, db.getExecuteBatchCalls());
  }

  /**
   * The point of the window: one round trip per row and one commit per window, no savepoint per
   * row.
   */
  @ParameterizedTest
  @EnumSource(Behaviour.class)
  void aCleanRunIsOneExecutionPerRowAndOneCommitPerWindow(Behaviour behaviour) throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(behaviour);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(
            db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 100);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 1000; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(1000, recorder.written.size());
    assertEquals(1000, db.getExecuteUpdateCalls());
    assertEquals(0, db.getExecuteBatchCalls());
    assertEquals(10, db.getCommits());
    assertEquals(0, db.getRollbacks());
    assertEquals(1000, window.getExecutions());
    assertEquals(0, window.getReplays());
  }

  /** Nothing is passed on before the database committed it. */
  @Test
  void rowsAreReportedOnlyOnceTheWindowIsCommitted() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 3);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);

    window.add(target, new Object[] {1}, new Object[] {1});
    window.add(target, new Object[] {2}, new Object[] {2});
    assertEquals(List.of(), recorder.order);
    assertEquals(Set.of(), db.committed());
    assertEquals(2, window.size());

    window.add(target, new Object[] {3}, new Object[] {3});
    assertEquals(List.of(1, 2, 3), recorder.written);
    assertEquals(Set.of(1, 2, 3), db.committed());
  }

  /**
   * On an aborting database a bad row costs its own failed execution plus one replay batch for the
   * rows before it in the window; the rows after it run one by one as usual.
   */
  @Test
  void aBadRowOnAnAbortingDatabaseCostsOneReplayBatch() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).failOn(150);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(
            db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 100);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 1000; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(150), recorder.rejected);
    assertEquals(999, recorder.written.size());
    assertEquals(new LinkedHashSet<>(recorder.written), db.committed());
    assertEquals(1000 + 1, db.getExecutions());
    assertEquals(1, db.getExecuteBatchCalls());
    assertEquals(1, db.getRollbacks());
    assertEquals(1, window.getReplays());
  }

  /** On a database with statement-level atomicity a bad row costs nothing but its own execution. */
  @ParameterizedTest
  @EnumSource(
      value = BatchFailureContract.class,
      names = {"MARKS_FAILED_ROWS", "KEEPS_PREFIX"})
  void aBadRowOnAStatementAtomicDatabaseIsJustRejected(BatchFailureContract contract)
      throws Exception {
    Behaviour behaviour =
        contract == BatchFailureContract.KEEPS_PREFIX
            ? Behaviour.KEEPS_PREFIX
            : Behaviour.MARKS_FAILED_ROWS;
    FakeBatchDatabase db = new FakeBatchDatabase(behaviour).failOn(10, 11, 500);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window = new RecoverableRowWindow(db.connection(), contract, true, 100);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 1000; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(10, 11, 500), recorder.rejected);
    assertEquals(new LinkedHashSet<>(recorder.written), db.committed());
    assertEquals(1000, db.getExecutions());
    assertEquals(0, db.getRollbacks());
    assertEquals(0, window.getReplays());
  }

  /** A deadlock victim loses the whole transaction even where a plain failure doesn't. */
  @Test
  void aDeadlockRollsBackTheWindowEvenOnAStatementAtomicDatabase() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.MARKS_FAILED_ROWS).deadlockOn(3);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.MARKS_FAILED_ROWS, true, 5);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 10; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(3), recorder.rejected);
    assertEquals(new LinkedHashSet<>(recorder.written), db.committed());
    assertEquals(Set.of(0, 1, 2, 4, 5, 6, 7, 8, 9), db.committed());
    assertEquals(1, window.getReplays());
  }

  /**
   * Rows on two statements are replayed in the order they were added, each on its own statement.
   */
  @ParameterizedTest
  @EnumSource(
      value = Behaviour.class,
      names = {"LOSES_WHOLE_BATCH", "MARKS_FAILED_ROWS"})
  void severalTargetsAreReplayedInOrder(Behaviour behaviour) throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(behaviour).failOn(6);
    Recorder inserts = new Recorder();
    Recorder updates = new Recorder();
    List<Object> order = new ArrayList<>();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.UNKNOWN, true, 10);
    RecoverableRowWindow.Target insert =
        window.target(prepare(db), BINDER, ordered(inserts, order));
    RecoverableRowWindow.Target update =
        window.target(prepare(db), BINDER, ordered(updates, order));
    for (int i = 0; i < 10; i++) {
      window.add(i % 3 == 0 ? update : insert, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), order);
    assertEquals(List.of(6), updates.rejected);
    assertEquals(List.of(0, 3, 9), updates.written);
    assertEquals(List.of(1, 2, 4, 5, 7, 8), inserts.written);
    assertEquals(Set.of(0, 1, 2, 3, 4, 5, 7, 8, 9), db.committed());
  }

  /** A replayed row that now fails too is rejected by the replay batch, and still reported once. */
  @Test
  void aReplayThatFailsAgainIsRecoveredByTheBatch() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).failOn(4);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 4; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    // Another session inserts key 1 before the replay: the replay batch fails on it.
    db.seed(1);
    window.add(target, new Object[] {4}, new Object[] {4});
    window.commit();

    assertEquals(List.of(0, 1, 2, 3, 4), recorder.order);
    assertEquals(List.of(1, 4), recorder.rejected);
    assertEquals(Set.of(1, 0, 2, 3), db.committed());
  }

  /** A row whose parameters can't be set never reaches the database and doesn't abort anything. */
  @Test
  void aRowThatCannotBeBoundIsRejectedWithoutARollback() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    IBatchRowBinder binder =
        (statement, row) -> {
          if ("bad".equals(row[0])) {
            throw new HopDatabaseException("conversion error");
          }
          BINDER.bind(statement, row);
        };
    RecoverableRowWindow.Target target = window.target(prepare(db), binder, recorder);
    window.add(target, new Object[] {1}, new Object[] {1});
    window.add(target, new Object[] {"bad"}, new Object[] {"bad"});
    window.add(target, new Object[] {3}, new Object[] {3});
    window.commit();

    assertEquals(List.of(1, "bad", 3), recorder.order);
    assertEquals(List.of("bad"), recorder.rejected);
    assertEquals(0, db.getRollbacks());
    assertEquals(2, db.getExecutions());
  }

  /** A failed statement outside the window, a lookup say, is handled like a failed row. */
  @Test
  void aFailureOutsideTheWindowIsRejectedInOrder() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    window.add(target, new Object[] {1}, new Object[] {1});
    window.reject(
        target,
        new Object[] {2},
        new HopDatabaseException("lookup failed", new SQLException("aborted", "25P02")));
    window.add(target, new Object[] {3}, new Object[] {3});
    window.reject(target, new Object[] {4}, new IllegalStateException("not a database error"));
    window.commit();

    assertEquals(List.of(1, 2, 3, 4), recorder.order);
    assertEquals(List.of(2, 4), recorder.rejected);
    assertEquals(Set.of(1, 3), db.committed());
    assertEquals(1, window.getReplays());
  }

  /**
   * Without an error hop: the window is rolled back, none of its rows reported, the error thrown.
   */
  @ParameterizedTest
  @EnumSource(Behaviour.class)
  void addOrFailRollsBackTheWindowAndThrows(Behaviour behaviour) throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(behaviour).failOn(7);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.UNKNOWN, true, 5);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 7; i++) {
      window.addOrFail(target, new Object[] {i}, new Object[] {i});
    }
    assertThrows(
        HopDatabaseException.class,
        () -> window.addOrFail(target, new Object[] {7}, new Object[] {7}));

    assertEquals(List.of(0, 1, 2, 3, 4), recorder.written);
    assertEquals(List.of(), recorder.rejected);
    assertEquals(Set.of(0, 1, 2, 3, 4), db.committed());
    assertEquals(0, window.size());
  }

  /** Without transactions nothing can be undone or replayed: only the failing row is rejected. */
  @Test
  void withoutTransactionsOnlyTheFailingRowIsRejected() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.PARTIAL_WITHOUT_COUNTS, false).seed(3);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.UNKNOWN, false, 4);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 6; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    assertEquals(List.of(0, 1, 2, 3, 4, 5), recorder.order);
    assertEquals(List.of(3), recorder.rejected);
    assertEquals(0, db.getRollbacks());
    assertEquals(0, db.getCommits());
  }

  @Test
  void discardRollsBackAndDropsThePendingRows() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.MARKS_FAILED_ROWS);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.MARKS_FAILED_ROWS, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    window.add(target, new Object[] {1}, new Object[] {"one"});
    window.add(target, new Object[] {2}, new Object[] {"two"});

    List<Object[]> dropped = window.discard();

    assertEquals(2, dropped.size());
    assertEquals("one", dropped.get(0)[0]);
    assertEquals(Set.of(), db.committed());
    assertEquals(1, db.getRollbacks());
    window.commit();
    assertEquals(List.of(), recorder.order);
  }

  @Test
  void outputRowsAreReportedNotBindRows() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).seed(1);
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    window.add(target, new Object[] {0}, new Object[] {"zero"});
    window.add(target, new Object[] {1}, new Object[] {"one"});
    window.add(target, new Object[] {2}, new Object[] {"two"});
    window.commit();

    assertEquals(List.of("zero", "two"), recorder.written);
    assertEquals(List.of("one"), recorder.rejected);
    assertTrue(recorder.messages.get(0).contains("key 1"), recorder.messages.get(0));
  }

  /**
   * A transactional pipeline commits or rolls back the shared connection itself: the window must
   * not roll back the other transforms' work, so it refuses such a connection.
   */
  @Test
  void ofRefusesAConnectionSharedByATransactionalPipeline() {
    Database database = mock(Database.class);
    when(database.getConnectionGroup()).thenReturn("transactional pipeline");
    BatchSupport support =
        new BatchSupport(BatchFailureContract.LOSES_WHOLE_BATCH, BatchSupport.Source.DIALECT);

    assertThrows(HopDatabaseException.class, () -> RecoverableRowWindow.of(database, support, 10));
  }

  @Test
  void ofRefusesAutoCommit() {
    Database database = mock(Database.class);
    when(database.isAutoCommit()).thenReturn(true);
    BatchSupport support =
        new BatchSupport(BatchFailureContract.LOSES_WHOLE_BATCH, BatchSupport.Source.DIALECT);

    assertThrows(HopDatabaseException.class, () -> RecoverableRowWindow.of(database, support, 10));
  }

  /**
   * Work the transaction held before the first row (the truncate of the table, say) is not undone
   * by the rollback of a replay, also when the first row of the window fails and there is nothing
   * to replay.
   */
  @ParameterizedTest
  @MethodSource("earlierWorkScenarios")
  void workFromBeforeTheWindowSurvivesItsReplays(boolean savepoints, int[] badPositions)
      throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).writeUncommitted(-1);
    if (!savepoints) {
      db.withoutSavepoints();
    }
    for (int bad : badPositions) {
      db.failOn(bad);
    }
    Recorder recorder = new Recorder();
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 5);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, recorder);
    for (int i = 0; i < 8; i++) {
      window.add(target, new Object[] {i}, new Object[] {i});
    }
    window.commit();

    Set<Object> expected = new LinkedHashSet<>(List.of(-1));
    for (int i = 0; i < 8; i++) {
      if (!contains(badPositions, i)) {
        expected.add(i);
      }
    }
    assertEquals(expected, db.committed());
    assertEquals(8 - badPositions.length, recorder.written.size());
  }

  static Stream<Arguments> earlierWorkScenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (boolean savepoints : new boolean[] {true, false}) {
      for (int[] bad : List.of(new int[] {}, new int[] {0}, new int[] {2}, new int[] {0, 6})) {
        arguments.add(Arguments.of(savepoints, bad));
      }
    }
    return arguments.stream();
  }

  /** Discarding the window keeps the work from before it: that is the caller's to settle. */
  @Test
  void discardKeepsTheWorkFromBeforeTheWindow() throws Exception {
    FakeBatchDatabase db = new FakeBatchDatabase(Behaviour.LOSES_WHOLE_BATCH).writeUncommitted(-1);
    RecoverableRowWindow window =
        new RecoverableRowWindow(db.connection(), BatchFailureContract.LOSES_WHOLE_BATCH, true, 10);
    RecoverableRowWindow.Target target = window.target(prepare(db), BINDER, new Recorder());
    window.add(target, new Object[] {1}, new Object[] {1});
    window.add(target, new Object[] {2}, new Object[] {2});

    window.discard();
    db.connection().commit();

    assertEquals(Set.of(-1), db.committed());
  }

  private static boolean contains(int[] values, int value) {
    for (int v : values) {
      if (v == value) {
        return true;
      }
    }
    return false;
  }

  private static IBatchRowListener ordered(Recorder recorder, List<Object> order) {
    return new IBatchRowListener() {
      @Override
      public void rowWritten(Object[] outputRow) {
        recorder.rowWritten(outputRow);
        order.add(outputRow[0]);
      }

      @Override
      public void rowRejected(Object[] outputRow, String message, boolean attempted) {
        recorder.rowRejected(outputRow, message, attempted);
        order.add(outputRow[0]);
      }
    };
  }

  private static PreparedStatement prepare(FakeBatchDatabase db) throws SQLException {
    return db.connection().prepareStatement("INSERT INTO T VALUES (?)");
  }
}
