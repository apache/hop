/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.beam.core.fn;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMetaBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The combiner gives the results of the row-by-row aggregation, and the same results whether the
 * rows come in one part or in several merged parts.
 */
class GroupByCombineFnTest {

  private static final String[] AGGREGATIONS = {
    "SUM",
    "AVERAGE",
    "AVERAGE",
    "COUNT_ALL",
    "MIN",
    "MAX",
    "FIRST",
    "LAST",
    "FIRST_INCL_NULL",
    "LAST_INCL_NULL"
  };

  private static String subjectRowMetaJson;

  @BeforeAll
  static void setUpHop() throws Exception {
    BeamHop.init();
    IRowMeta subjects =
        new RowMetaBuilder()
            .addInteger("sum")
            .addInteger("averageInteger")
            .addNumber("averageNumber")
            .addString("count")
            .addInteger("min")
            .addInteger("max")
            .addString("first")
            .addString("last")
            .addString("firstInclNull")
            .addString("lastInclNull")
            .build();
    subjectRowMetaJson = JsonRowMeta.toJson(subjects);
  }

  /** sum, avg int, avg number, count, min, max, first, last, first incl null, last incl null. */
  private static List<HopRow> rows() {
    List<HopRow> rows = new ArrayList<>();
    rows.add(row(1L, null, null, "x", 5L, 5L, null, "a", null, "a"));
    rows.add(row(2L, 2L, 2.0, null, 3L, 3L, "b", "b", "b", "b"));
    rows.add(row(3L, 3L, 3.0, "y", 9L, 9L, "c", null, "c", null));
    rows.add(row(4L, 4L, 4.0, "z", 7L, 7L, "d", "d", "d", "d"));
    return rows;
  }

  private static HopRow row(Object... values) {
    return new HopRow(values);
  }

  private static Object[] combine(GroupByCombineFn fn, List<HopRow> rows) {
    HopRow acc = fn.createAccumulator();
    for (HopRow row : rows) {
      acc = fn.addInput(acc, row);
    }
    return fn.extractOutput(acc).getRow();
  }

  @Test
  void theResultsAreThoseOfTheRowByRowAggregation() {
    Object[] results = combine(new GroupByCombineFn(subjectRowMetaJson, AGGREGATIONS), rows());

    assertEquals(10L, results[0], "sum");
    assertEquals(3L, results[1], "integer average: 9 / 3 rows with a value, long division");
    assertEquals(3.0, (Double) results[2], 1e-12, "number average");
    assertEquals(3L, results[3], "count of the non-null values");
    assertEquals(3L, results[4], "min");
    assertEquals(9L, results[5], "max");
    assertEquals("b", results[6], "first non-null");
    assertEquals("d", results[7], "last non-null");
    assertNull(results[8], "first including null");
    assertEquals("d", results[9], "last including null");
  }

  @Test
  void mergedPartsGiveTheSameResultsAsOnePart() {
    GroupByCombineFn fn = new GroupByCombineFn(subjectRowMetaJson, AGGREGATIONS);
    List<HopRow> rows = rows();
    Object[] whole = combine(fn, rows);

    for (int split = 0; split <= rows.size(); split++) {
      HopRow first = fn.createAccumulator();
      for (HopRow row : rows.subList(0, split)) {
        first = fn.addInput(first, row);
      }
      HopRow second = fn.createAccumulator();
      for (HopRow row : rows.subList(split, rows.size())) {
        second = fn.addInput(second, row);
      }
      Object[] merged =
          fn.extractOutput(fn.mergeAccumulators(Arrays.asList(first, second))).getRow();

      assertArrayEquals(whole, merged, "split after row " + split);
    }
  }

  @Test
  void anEmptyPartChangesNothing() {
    GroupByCombineFn fn = new GroupByCombineFn(subjectRowMetaJson, AGGREGATIONS);
    HopRow all = fn.createAccumulator();
    for (HopRow row : rows()) {
      all = fn.addInput(all, row);
    }
    Object[] whole = fn.extractOutput(all).getRow();

    HopRow mergedWithEmpty =
        fn.mergeAccumulators(Arrays.asList(fn.createAccumulator(), all, fn.createAccumulator()));

    assertArrayEquals(whole, fn.extractOutput(mergedWithEmpty).getRow());
  }

  /** Every way of splitting the rows in two and merging the parts gives these results. */
  private static void assertEveryMerge(GroupByCombineFn fn, List<HopRow> rows, Object[] expected) {
    assertArrayEquals(expected, combine(fn, rows), "one part");
    for (int split = 0; split <= rows.size(); split++) {
      HopRow first = fn.createAccumulator();
      for (HopRow row : rows.subList(0, split)) {
        first = fn.addInput(first, row);
      }
      HopRow second = fn.createAccumulator();
      for (HopRow row : rows.subList(split, rows.size())) {
        second = fn.addInput(second, row);
      }
      Object[] merged =
          fn.extractOutput(fn.mergeAccumulators(Arrays.asList(first, second))).getRow();
      assertArrayEquals(expected, merged, "split after row " + split);
    }
  }

  private static GroupByCombineFn sumAverageCountMinMax() throws Exception {
    IRowMeta subjects =
        new RowMetaBuilder()
            .addInteger("sum")
            .addInteger("average")
            .addString("count")
            .addInteger("min")
            .addInteger("max")
            .build();
    return new GroupByCombineFn(
        JsonRowMeta.toJson(subjects), new String[] {"SUM", "AVERAGE", "COUNT_ALL", "MIN", "MAX"});
  }

  @Test
  void nullsAfterValuesAreSkippedAsOnTheLocalEngine() throws Exception {
    List<HopRow> rows =
        List.of(
            row(4L, 4L, "x", 4L, 4L),
            row(null, null, null, null, null),
            row(2L, 2L, "", 2L, 2L),
            row(null, null, null, null, null));

    // An empty string is null in Hop: Count all counts one value
    assertEveryMerge(sumAverageCountMinMax(), rows, new Object[] {6L, 3L, 1L, 2L, 4L});
  }

  @Test
  void aGroupOfOnlyNullsCountsZeroAndHasNoSumOrAverage() throws Exception {
    List<HopRow> rows = List.of(row(null, null, null, null, null), row(null, null, "", null, null));

    assertEveryMerge(sumAverageCountMinMax(), rows, new Object[] {null, null, 0L, null, null});
  }

  /** A runner can use one instance on several threads, which then all start with it at once. */
  @Test
  void threadsThatStartTogetherOnOneInstanceGetTheSameResults() throws Exception {
    int threads = 8;
    Object[] expected = combine(new GroupByCombineFn(subjectRowMetaJson, AGGREGATIONS), rows());
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    try {
      for (int round = 0; round < 500; round++) {
        GroupByCombineFn fn = new GroupByCombineFn(subjectRowMetaJson, AGGREGATIONS);
        CyclicBarrier start = new CyclicBarrier(threads);
        List<Future<Object[]>> results = new ArrayList<>();
        for (int thread = 0; thread < threads; thread++) {
          results.add(
              executor.submit(
                  () -> {
                    start.await();
                    return combine(fn, rows());
                  }));
        }
        for (Future<Object[]> result : results) {
          assertArrayEquals(expected, result.get(), "round " + round);
        }
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void aTextFieldIsSummedAsANumber() throws Exception {
    IRowMeta subjects = new RowMetaBuilder().addString("sum").addString("average").build();
    GroupByCombineFn fn =
        new GroupByCombineFn(JsonRowMeta.toJson(subjects), new String[] {"SUM", "AVERAGE"});

    assertEveryMerge(fn, List.of(row("1", "1"), row("2", "2")), new Object[] {3.0, 1.5});
  }
}
