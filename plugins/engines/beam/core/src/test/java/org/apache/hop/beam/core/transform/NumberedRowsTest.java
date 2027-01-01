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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.LongStream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnTester;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

/** Rows that get an index of their own while they stay spread over the workers. */
class NumberedRowsTest {

  private static final HopRowCoder CODER = new HopRowCoder();

  @Test
  void everyRowGetsAnIndexOfItsOwn() {
    Pipeline pipeline = Pipeline.create();
    PCollection<HopRow> numbered = number(rows(pipeline, 20_000), Long.MAX_VALUE);

    PAssert.that(numbered)
        .satisfies(
            check(
                rows -> {
                  Set<Object> values = new HashSet<>();
                  TreeSet<Long> indexes = new TreeSet<>();
                  rows.forEach(
                      row -> {
                        values.add(row.getRow()[0]);
                        indexes.add((Long) row.getRow()[1]);
                        assertEquals(20_000L, row.getRow()[2]);
                      });
                  assertEquals(20_000, rows.size());
                  assertEquals(20_000, values.size());
                  assertEquals(20_000, indexes.size());
                  assertEquals(0, indexes.first());
                  assertEquals(19_999, indexes.last());
                  return null;
                }));
    pipeline.run().waitUntilFinish();
  }

  @Test
  void noRows() {
    Pipeline pipeline = Pipeline.create();
    PAssert.that(number(rows(pipeline, 0), Long.MAX_VALUE)).empty();
    pipeline.run().waitUntilFinish();
  }

  /** Every index below the limit is given out once, however many rows each bundle has. */
  @Test
  void withALimitTheFirstIndexesAreComplete() {
    Pipeline pipeline = Pipeline.create();
    PCollection<HopRow> numbered = number(rows(pipeline, 20_000), 25);

    PAssert.that(numbered)
        .satisfies(
            check(
                rows -> {
                  List<Long> below =
                      rows.stream()
                          .map(row -> (Long) row.getRow()[1])
                          .filter(index -> index < 25)
                          .sorted()
                          .toList();
                  assertEquals(LongStream.range(0, 25).boxed().toList(), below);
                  return null;
                }));
    pipeline.run().waitUntilFinish();
  }

  /** A Beam Window further on puts the rows in the windows of their own timestamps. */
  @Test
  void rowsKeepTheirTimestamps() {
    Pipeline pipeline = Pipeline.create();
    PCollection<HopRow> rows =
        rows(pipeline, 500)
            .apply(
                WithTimestamps.<HopRow>of(
                        // Not in order: a block can't be passed on with a later timestamp
                        row -> Instant.ofEpochSecond(1000 - (Long) row.getRow()[0] / 3))
                    .withAllowedTimestampSkew(Duration.millis(Long.MAX_VALUE)));
    PCollection<String> wrong =
        number(rows, Long.MAX_VALUE).apply("check", ParDo.of(new WrongTimestampFn()));

    PAssert.that(wrong).empty();
    pipeline.run().waitUntilFinish();
  }

  @Test
  void theSettingsReachEveryRow() {
    Pipeline pipeline = Pipeline.create();
    PCollectionView<List<HopRow>> settings =
        pipeline
            .apply("settings", Create.of(new HopRow(new Object[] {7L})).withCoder(CODER))
            .apply(View.asList());
    PCollection<HopRow> output =
        rows(pipeline, 3000)
            .apply("rows", new NumberedRows("rows", new SettingFn(), Long.MAX_VALUE, settings));

    PAssert.that(output)
        .satisfies(
            check(
                rows -> {
                  assertEquals(3000, rows.size());
                  rows.forEach(row -> assertEquals(7L, row.getRow()[0]));
                  return null;
                }));
    pipeline.run().waitUntilFinish();
  }

  /** The rows of a bundle stay in their order, in blocks that follow on each other. */
  @Test
  void aBundleBecomesOneRunOfBlocks() throws Exception {
    List<NumberedRows.Block> blocks;
    try (DoFnTester<HopRow, NumberedRows.Block> blocksFn =
        DoFnTester.of(new NumberedRows.BlocksFn("rows", CODER, Long.MAX_VALUE))) {
      List<HopRow> rows = new ArrayList<>();
      for (long i = 0; i < 300; i++) {
        rows.add(new HopRow(new Object[] {i, "x".repeat(1000)}));
      }
      blocks = blocksFn.processBundle(rows);
    }

    assertTrue(blocks.size() > 1 && blocks.size() < 10, blocks.size() + " blocks");
    long next = 0;
    for (NumberedRows.Block block : blocks) {
      assertEquals(blocks.get(0).run(), block.run());
      assertEquals(next, block.offset());
      long first = next;
      for (HopRow row : RowBlocks.rows(List.of(block.rows()), CODER)) {
        assertEquals(next++, row.getRow()[0]);
      }
      assertEquals(next - first, block.count());
    }
    assertEquals(300, next);
  }

  /** Two bundles are two runs, also when the same function does both. */
  @Test
  void everyBundleIsARunOfItsOwn() throws Exception {
    try (DoFnTester<HopRow, NumberedRows.Block> blocksFn =
        DoFnTester.of(new NumberedRows.BlocksFn("rows", CODER, Long.MAX_VALUE))) {
      HopRow row = new HopRow(new Object[] {1L});
      NumberedRows.Block first = blocksFn.processBundle(row).get(0);
      NumberedRows.Block second = blocksFn.processBundle(row, row).get(0);

      assertTrue(!first.run().equals(second.run()));
      assertEquals(0, second.offset());
      assertEquals(2, second.count());
    }
  }

  /** Rows that were not counted never get a number: others can have it. */
  @Test
  void rowsThatWereNotCountedFailTheRun() {
    Pipeline pipeline = Pipeline.create();
    PCollectionView<Iterable<KV<String, Long>>> runs =
        pipeline.apply("runs", Create.of(KV.of("first try", 1L))).apply(View.asIterable());
    pipeline
        .apply(
            "blocks",
            Create.of(new NumberedRows.Block("second try", 0, 0, new byte[0]))
                .withCoder(new NumberedRows.BlockCoder()))
        .apply(
            "number",
            ParDo.of(new NumberedRows.NumberFn("numbers", new IndexFn(), CODER, runs, null))
                .withSideInputs(runs))
        .setCoder(CODER);

    Exception failure = assertThrows(Exception.class, () -> pipeline.run().waitUntilFinish());

    assertTrue(failure.getMessage().contains("Transform 'numbers' got rows"), failure.toString());
  }

  private static PCollection<HopRow> rows(Pipeline pipeline, int count) {
    List<HopRow> rows =
        LongStream.range(0, count).mapToObj(i -> new HopRow(new Object[] {i})).toList();
    return pipeline.apply(Create.of(rows).withCoder(CODER));
  }

  private static PCollection<HopRow> number(PCollection<HopRow> rows, long limit) {
    return rows.apply("rows", new NumberedRows("rows", new IndexFn(), limit, null));
  }

  private static SerializableFunction<Iterable<HopRow>, Void> check(
      SerializableFunction<List<HopRow>, Void> check) {
    return rows -> {
      List<HopRow> list = new ArrayList<>();
      rows.forEach(list::add);
      return check.apply(list);
    };
  }

  /** The value of a row, its index and the number of rows. */
  private static class IndexFn implements NumberedRows.RowFn {
    @Override
    public HopRow apply(HopRow row, long index, long count) {
      return new HopRow(new Object[] {row.getRow()[0], index, count});
    }
  }

  /** The one setting. */
  private static class SettingFn implements NumberedRows.RowFn {
    private transient Object setting;

    @Override
    public void start(List<HopRow> settings) {
      setting = settings.get(0).getRow()[0];
    }

    @Override
    public HopRow apply(HopRow row, long index, long count) {
      return new HopRow(new Object[] {setting});
    }
  }

  private static class WrongTimestampFn extends DoFn<HopRow, String> {
    @ProcessElement
    public void processElement(ProcessContext context) {
      long value = (Long) context.element().getRow()[0];
      if (!context.timestamp().equals(Instant.ofEpochSecond(1000 - value / 3))) {
        context.output(value + " at " + context.timestamp());
      }
    }
  }
}
