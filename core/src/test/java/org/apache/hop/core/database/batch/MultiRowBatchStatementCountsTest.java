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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntBinaryOperator;
import org.apache.hop.core.exception.HopDatabaseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * The update count of every statement of several rows, as a caller that counts the rows that
 * changed something gets it with {@link MultiRowBatch#withStatementCounts()}: the statement's
 * total, never one that can't be it, with every row reported once.
 *
 * <p>The table holds keys 1 to 20 with value "old". A row with the value "old" changes nothing, a
 * row with another value changes its key, a row whose key is not in the table changes nothing.
 */
class MultiRowBatchStatementCountsTest {

  /**
   * The verdicts: "w:key=count" for a row reported on its own, "s:key,key=count" for the rows of a
   * statement reported together, "r:key" for a rejected row. Also counts the rows as a caller of
   * "compare in database" does.
   */
  private static final class Counter implements IBatchRowListener {
    final List<String> log = new ArrayList<>();
    long updated;
    long skipped;
    long unknown;

    @Override
    public void rowWritten(Object[] outputRow) {
      throw new AssertionError("the two-argument method is called");
    }

    @Override
    public void rowWritten(Object[] outputRow, int updateCount) {
      log.add("w:" + outputRow[0] + "=" + updateCount);
      if (updateCount == 0) {
        skipped++;
      } else if (updateCount > 0) {
        updated++;
      } else {
        unknown++;
      }
    }

    @Override
    public void rowsWritten(List<Object[]> outputRows, int updateCount) {
      StringBuilder keys = new StringBuilder();
      for (Object[] row : outputRows) {
        keys.append(keys.length() == 0 ? "" : ",").append(row[0]);
      }
      log.add("s:" + keys + "=" + updateCount);
      if (updateCount < 0 || updateCount > outputRows.size()) {
        unknown += outputRows.size();
      } else {
        updated += updateCount;
        skipped += outputRows.size() - updateCount;
      }
    }

    @Override
    public void rowRejected(Object[] outputRow, String message, boolean attempted) {
      log.add("r:" + outputRow[0]);
    }

    @Override
    public void rowNotBound(Object[] outputRow, HopDatabaseException error) {
      log.add("u:" + outputRow[0]);
    }
  }

  private static FakeMultiRowDatabase table(BatchFailureContract contract) {
    FakeMultiRowDatabase fake =
        new FakeMultiRowDatabase(contract, FakeMultiRowDatabase.Mode.UPDATE_CHANGED, true);
    for (int key = 1; key <= 20; key++) {
      fake.seed(key, "old");
    }
    return fake;
  }

  private static MultiRowBatch batch(
      FakeMultiRowDatabase fake, BatchFailureContract contract, int rows) {
    return new MultiRowBatch(fake.connection(), fake.statements(rows), contract, true)
        .withStatementCounts();
  }

  /** Keys 1..n: every third row unchanged, key 7 not in the table (as 107), the others changed. */
  private static int addRows(MultiRowBatch batch, int n) {
    int changed = 0;
    for (int i = 1; i <= n; i++) {
      Object key = i == 7 ? 107 : i;
      String value = i % 3 == 0 ? "old" : "new" + i;
      batch.add(new Object[] {key, value}, new Object[] {key});
      if (i != 7 && i % 3 != 0) {
        changed++;
      }
    }
    return changed;
  }

  @Test
  void everyStatementGivesItsTotal() throws Exception {
    FakeMultiRowDatabase fake = table(BatchFailureContract.MARKS_FAILED_ROWS);
    MultiRowBatch batch = batch(fake, BatchFailureContract.MARKS_FAILED_ROWS, 4);
    int changed = addRows(batch, 10);
    Counter counter = new Counter();

    batch.flush(counter);

    // 10 = 4 + 4 + 2; rows 3, 6, 9 unchanged and 7 missing.
    assertEquals(List.of("s:1,2,3,4=3", "s:5,6,107,8=2", "s:9,10=1"), counter.log);
    assertEquals(changed, counter.updated);
    assertEquals(10 - changed, counter.skipped);
    assertEquals(0, counter.unknown);
    assertFalse(batch.isStatementCountsUnknown());
    assertEquals(0, batch.getFallbackRows());
  }

  @Test
  void withoutStatementCountsTheRowsAreReportedWithoutACount() throws Exception {
    FakeMultiRowDatabase fake = table(BatchFailureContract.MARKS_FAILED_ROWS);
    MultiRowBatch batch =
        new MultiRowBatch(
            fake.connection(), fake.statements(4), BatchFailureContract.MARKS_FAILED_ROWS, true);
    addRows(batch, 4);
    List<Integer> counts = new ArrayList<>();
    IBatchRowListener listener =
        new IBatchRowListener() {
          @Override
          public void rowWritten(Object[] outputRow) {
            throw new AssertionError("the two-argument method is called");
          }

          @Override
          public void rowWritten(Object[] outputRow, int updateCount) {
            counts.add(updateCount);
          }

          @Override
          public void rowRejected(Object[] outputRow, String message, boolean attempted) {
            throw new AssertionError("no row is rejected");
          }
        };

    batch.flush(listener);

    // The default of rowsWritten: every row of the statement without a count of its own.
    assertEquals(List.of(-2, -2, -2, -2), counts);
  }

  /**
   * A count that can't be the statement's total (SUCCESS_NO_INFO, or more than its rows): the flush
   * is rolled back and its rows written again one row per statement, and so is every later flush.
   * The counters are those of a driver that counts.
   */
  @ParameterizedTest
  @EnumSource(Unreliable.class)
  void aCountThatCantBeTheTotalFallsBackToOneRowPerStatement(Unreliable unreliable)
      throws Exception {
    FakeMultiRowDatabase fake =
        table(BatchFailureContract.MARKS_FAILED_ROWS).multiRowCounts(unreliable.counts);
    MultiRowBatch batch = batch(fake, BatchFailureContract.MARKS_FAILED_ROWS, 4);
    int changed = addRows(batch, 10);
    Counter counter = new Counter();

    batch.flush(counter);

    assertTrue(batch.isStatementCountsUnknown());
    assertEquals(changed, counter.updated);
    assertEquals(10 - changed, counter.skipped);
    assertEquals(0, counter.unknown);
    assertTrue(
        counter.log.stream().allMatch(line -> line.startsWith("w:")), counter.log.toString());
    assertEquals(expectedTable(10), fake.committed());

    // The next flush goes one row per statement from the start.
    int before = fake.statementSizes.size();
    for (int key = 11; key <= 14; key++) {
      batch.add(new Object[] {key, "next"}, new Object[] {key});
    }
    batch.flush(counter);
    assertEquals(List.of(1, 1, 1, 1), fake.statementSizes.subList(before, before + 4));
    assertEquals(changed + 4, counter.updated);
  }

  /** The same without recovery, as a transform without an error hop flushes. */
  @ParameterizedTest
  @EnumSource(Unreliable.class)
  void withoutRecoveryAnUnknownCountFallsBackToo(Unreliable unreliable) throws Exception {
    FakeMultiRowDatabase fake =
        table(BatchFailureContract.MARKS_FAILED_ROWS).multiRowCounts(unreliable.counts);
    MultiRowBatch batch = batch(fake, BatchFailureContract.MARKS_FAILED_ROWS, 4);
    int changed = addRows(batch, 10);
    Counter counter = new Counter();

    batch.flushOrFail(counter);

    assertTrue(batch.isStatementCountsUnknown());
    assertEquals(changed, counter.updated);
    assertEquals(10 - changed, counter.skipped);
    assertEquals(expectedTable(10), fake.committed());
  }

  enum Unreliable {
    SUCCESS_NO_INFO((count, rows) -> Statement.SUCCESS_NO_INFO),
    MORE_THAN_THE_ROWS((count, rows) -> rows + 1);

    final IntBinaryOperator counts;

    Unreliable(IntBinaryOperator counts) {
      this.counts = counts;
    }
  }

  /**
   * A failing row in a statement: the statement is run again row by row, each row with its own
   * count, and the other statements keep their totals. Every row is counted once, whatever the
   * driver does with a failed batch.
   */
  @ParameterizedTest
  @EnumSource(
      value = BatchFailureContract.class,
      names = {"MARKS_FAILED_ROWS", "KEEPS_PREFIX", "LOSES_WHOLE_BATCH", "UNKNOWN"})
  void aFailedStatementIsCountedRowByRow(BatchFailureContract contract) throws Exception {
    FakeMultiRowDatabase fake = table(contract).failOn(10);
    MultiRowBatch batch = batch(fake, contract, 4);
    int changed = addRows(batch, 16);
    Counter counter = new Counter();

    batch.flush(counter);

    // Row 10 is refused; it would have changed its key.
    assertTrue(counter.log.contains("r:10"), counter.log.toString());
    assertEquals(changed - 1, counter.updated);
    assertEquals(16 - changed, counter.skipped);
    assertEquals(0, counter.unknown);
    assertEquals(16, counter.log.stream().mapToInt(MultiRowBatchStatementCountsTest::rows).sum());
    Map<Object, Object> expected = expectedTable(16);
    expected.put(10, "old");
    assertEquals(expected, fake.committed());
    assertFalse(batch.isStatementCountsUnknown());
  }

  private static MultiRowBatch changedRowsBatch(
      FakeMultiRowDatabase fake, BatchFailureContract contract, int rows) {
    return new MultiRowBatch(fake.connection(), fake.statements(rows), contract, true)
        .withChangedRows();
  }

  /**
   * Statements that return their changed rows: every row is reported on its own, 1 when it changed
   * its record, 0 when not; each statement of several rows is a query of its own, the statement of
   * one row an update with its count.
   */
  @Test
  void everyRowSaysWhetherItChanged() throws Exception {
    FakeMultiRowDatabase fake = table(BatchFailureContract.LOSES_WHOLE_BATCH);
    MultiRowBatch batch = changedRowsBatch(fake, BatchFailureContract.LOSES_WHOLE_BATCH, 4);
    int changed = addRows(batch, 9);
    Counter counter = new Counter();

    batch.flush(counter);

    // 9 = 4 + 4 + 1; rows 3, 6, 9 unchanged and 7 missing.
    assertEquals(
        List.of("w:1=1", "w:2=1", "w:3=0", "w:4=1", "w:5=1", "w:6=0", "w:107=0", "w:8=1", "w:9=0"),
        counter.log);
    assertEquals(changed, counter.updated);
    assertEquals(9 - changed, counter.skipped);
    assertEquals(2, fake.executeQueryCalls);
    assertEquals(1, fake.executeUpdateCalls);
    assertEquals(0, fake.executeBatchCalls);
    assertEquals(expectedTable(9), fake.committed());
  }

  /** A row that matched two records comes back twice, and still counts once. */
  @Test
  void aRowThatChangedTwoRecordsCountsOnce() throws Exception {
    FakeMultiRowDatabase fake = table(BatchFailureContract.LOSES_WHOLE_BATCH).returnEachRowTwice();
    MultiRowBatch batch = changedRowsBatch(fake, BatchFailureContract.LOSES_WHOLE_BATCH, 4);
    int changed = addRows(batch, 8);
    Counter counter = new Counter();

    batch.flush(counter);

    assertEquals(changed, counter.updated);
    assertEquals(8 - changed, counter.skipped);
    assertEquals(0, counter.unknown);
  }

  /**
   * A failing row in a statement that returns its changed rows: the statement is run again row by
   * row, the other statements keep the rows they returned, and every row is counted once.
   */
  @ParameterizedTest
  @EnumSource(
      value = BatchFailureContract.class,
      names = {"MARKS_FAILED_ROWS", "KEEPS_PREFIX", "LOSES_WHOLE_BATCH", "UNKNOWN"})
  void aFailedStatementThatReturnsItsRowsIsCountedRowByRow(BatchFailureContract contract)
      throws Exception {
    FakeMultiRowDatabase fake = table(contract).failOn(10);
    MultiRowBatch batch = changedRowsBatch(fake, contract, 4);
    int changed = addRows(batch, 16);
    Counter counter = new Counter();

    batch.flush(counter);

    assertTrue(counter.log.contains("r:10"), counter.log.toString());
    assertEquals(changed - 1, counter.updated);
    assertEquals(16 - changed, counter.skipped);
    assertEquals(0, counter.unknown);
    assertEquals(16, counter.log.size());
    Map<Object, Object> expected = expectedTable(16);
    expected.put(10, "old");
    assertEquals(expected, fake.committed());
  }

  /** The rows a verdict line covers. */
  private static int rows(String line) {
    if (line.startsWith("s:")) {
      return line.substring(2, line.indexOf('=')).split(",").length;
    }
    return 1;
  }

  /** The table after {@link #addRows} of n rows. */
  private static Map<Object, Object> expectedTable(int n) {
    Map<Object, Object> table = new LinkedHashMap<>();
    for (int key = 1; key <= 20; key++) {
      boolean changed = key <= n && key != 7 && key % 3 != 0;
      table.put(key, changed ? "new" + key : "old");
    }
    return table;
  }
}
