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

package org.apache.hop.beam.core.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFnTester;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

/** Every row of a collection in one element, in blocks. */
class RowBlocksTest {

  private static final HopRowCoder CODER = new HopRowCoder();

  @Test
  void allRowsAreInOneElement() {
    Pipeline pipeline = Pipeline.create();
    PAssert.that(sums(rows(pipeline, 5000).apply(new RowBlocks())))
        .containsInAnyOrder("5000 rows, total 12497500");
    pipeline.run().waitUntilFinish();
  }

  /** Detect empty stream has to run on an input without rows. */
  @Test
  void withoutRowsThereIsOneElementWithoutRows() {
    Pipeline pipeline = Pipeline.create();
    PAssert.that(sums(rows(pipeline, 0).apply(new RowBlocks())))
        .containsInAnyOrder("0 rows, total 0");
    pipeline.run().waitUntilFinish();
  }

  /** More windows than a worker fills blocks for at the same time. */
  @Test
  void everyWindowHasItsOwnRows() {
    int windows = RowBlocks.MAX_OPEN_WINDOWS + 50;
    Pipeline pipeline = Pipeline.create();
    PCollection<HopRow> windowed =
        rows(pipeline, windows * 2)
            .apply(
                WithTimestamps.of(row -> Instant.ofEpochSecond((Long) row.getRow()[0] % windows)))
            .apply(Window.into(FixedWindows.of(Duration.standardSeconds(1))));
    List<String> expected =
        LongStream.range(0, windows).mapToObj(w -> "2 rows, total " + (2 * w + windows)).toList();

    PAssert.that(sums(windowed.apply(new RowBlocks()))).containsInAnyOrder(expected);
    pipeline.run().waitUntilFinish();
  }

  /** As a combine with a default, every task of the next transform read all the rows again. */
  @Test
  void theRowsAreNotASideInput() {
    Pipeline pipeline = Pipeline.create();
    rows(pipeline, 10).apply(new RowBlocks());

    List<String> sideInputs = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (!node.getTransform().getAdditionalInputs().isEmpty()) {
              sideInputs.add(node.getFullName());
            }
          }
        });

    assertEquals(List.of(), sideInputs);
  }

  /** Small rows share blocks; a block of wide rows does not grow with their number. */
  @Test
  void aBlockIsLimitedInSize() throws Exception {
    List<HopRow> input = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      input.add(new HopRow(new Object[] {(long) i, "x".repeat(1024)}));
    }
    List<byte[]> blocks = blocks(input);

    assertTrue(blocks.size() > 1 && blocks.size() < 10, blocks.size() + " blocks for 300 kB");
    blocks.forEach(
        block -> assertTrue(block.length < RowBlocks.BLOCK_BYTES + 2048, block.length + " bytes"));
    List<Object> ids =
        StreamSupport.stream(RowBlocks.rows(blocks, CODER).spliterator(), false)
            .map(row -> row.getRow()[0])
            .toList();
    assertEquals(input.stream().map(row -> row.getRow()[0]).toList(), ids);
  }

  @Test
  void blocksWithoutRowsAreSkipped() throws Exception {
    ByteArrayOutputStream block = new ByteArrayOutputStream();
    CODER.encode(new HopRow(new Object[] {"a"}), block);

    Iterator<HopRow> rows =
        RowBlocks.rows(List.of(new byte[0], block.toByteArray(), new byte[0]), CODER).iterator();

    assertEquals("a", rows.next().getRow()[0]);
    assertFalse(rows.hasNext());
    assertThrows(NoSuchElementException.class, rows::next);
  }

  /** All rows with the same key are in one group, whatever else they hold, and no row is lost. */
  @Test
  void rowsWithTheSameKeyAreInOneGroup() {
    Pipeline pipeline = Pipeline.create();
    List<HopRow> input = new ArrayList<>();
    for (long i = 0; i < 3000; i++) {
      String key = i % 10 == 9 ? null : "key " + i % 300;
      input.add(new HopRow(new Object[] {i, key}));
    }
    PCollection<KV<Integer, Iterable<byte[]>>> groups =
        pipeline
            .apply(Create.of(input).withCoder(CODER))
            .apply(RowBlocks.inGroups(16, new int[] {1}));
    List<String> expected = new ArrayList<>(List.of("null 300"));
    LongStream.range(0, 300)
        .filter(k -> k % 10 != 9)
        .forEach(k -> expected.add("key " + k + " 10"));

    PAssert.that(groups.apply(ParDo.of(new RowsPerKeyFn()))).containsInAnyOrder(expected);
    PAssert.that(groups)
        .satisfies(
            all -> {
              int count = 0;
              for (KV<Integer, Iterable<byte[]>> group : all) {
                assertTrue(group.getKey() >= 0 && group.getKey() < 16, "group " + group.getKey());
                count++;
              }
              assertEquals(16, count);
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  void aWindowHasItsOwnGroups() {
    int windows = RowBlocks.MAX_OPEN_WINDOWS + 50;
    Pipeline pipeline = Pipeline.create();
    PCollection<HopRow> windowed =
        rows(pipeline, windows * 2)
            .apply(
                WithTimestamps.of(row -> Instant.ofEpochSecond((Long) row.getRow()[0] % windows)))
            .apply(Window.into(FixedWindows.of(Duration.standardSeconds(1))));

    PAssert.that(
            windowed
                .apply(RowBlocks.inGroups(4, new int[] {0}))
                .apply(ParDo.of(new WindowsFn()))
                .apply(Count.perElement()))
        .containsInAnyOrder(
            LongStream.range(0, windows).mapToObj(w -> KV.of(w * 1000, 2L)).toList());
    pipeline.run().waitUntilFinish();
  }

  /** Values are equal as Unique rows (HashSet) compares them: a binary value by its bytes. */
  @Test
  void equalValuesHaveTheSameGroup() {
    RowBlocks.BlocksFn fn = new RowBlocks.BlocksFn(CODER, 1024, new int[] {0, 2});

    assertEquals(
        fn.group(new Object[] {new byte[] {1, 2}, 1L, new BigDecimal("1.5")}),
        fn.group(new Object[] {new byte[] {1, 2}, 2L, new BigDecimal("1.5")}));
    assertEquals(
        fn.group(new Object[] {null, 1L, new Date(5)}),
        fn.group(new Object[] {null, 2L, new Date(5), "allocated, not in the row"}));
  }

  /** A worker fills a block per group: they are smaller, and still hold many rows. */
  @Test
  void theBlocksOfGroupsAreSmaller() throws Exception {
    List<HopRow> input = new ArrayList<>();
    for (int i = 0; i < 4000; i++) {
      input.add(new HopRow(new Object[] {(long) i, "x".repeat(100)}));
    }

    List<KV<Integer, byte[]>> blocks = blocks(input, 8);

    assertTrue(blocks.size() >= 50 && blocks.size() < 80, blocks.size() + " blocks for 440 kB");
    blocks.forEach(
        block ->
            assertTrue(
                block.getValue().length < RowBlocks.GROUP_BLOCK_BYTES + 256,
                block.getValue().length + " bytes"));
  }

  private static List<byte[]> blocks(List<HopRow> rows) throws Exception {
    return blocks(rows, 1).stream().map(KV::getValue).toList();
  }

  private static List<KV<Integer, byte[]>> blocks(List<HopRow> rows, int groups) throws Exception {
    try (DoFnTester<HopRow, KV<Integer, byte[]>> tester =
        DoFnTester.of(new RowBlocks.BlocksFn(CODER, groups, new int[] {0}))) {
      return tester.processBundle(rows);
    }
  }

  private static PCollection<HopRow> rows(Pipeline pipeline, int count) {
    return pipeline.apply(
        Create.of(LongStream.range(0, count).mapToObj(i -> new HopRow(new Object[] {i})).toList())
            .withCoder(CODER));
  }

  private static PCollection<String> sums(PCollection<KV<Integer, Iterable<byte[]>>> all) {
    return all.apply(ParDo.of(new SumFn()));
  }

  private static class SumFn extends DoFn<KV<Integer, Iterable<byte[]>>, String> {
    @ProcessElement
    public void processElement(ProcessContext context) {
      int count = 0;
      long total = 0;
      for (HopRow row : RowBlocks.rows(context.element().getValue(), CODER)) {
        count++;
        total += (Long) row.getRow()[0];
      }
      context.output(count + " rows, total " + total);
    }
  }

  /** The number of rows per key in every group. */
  private static class RowsPerKeyFn extends DoFn<KV<Integer, Iterable<byte[]>>, String> {
    @ProcessElement
    public void processElement(ProcessContext context) {
      Map<String, Integer> counts = new HashMap<>();
      for (HopRow row : RowBlocks.rows(context.element().getValue(), CODER)) {
        counts.merge(String.valueOf(row.getRow()[1]), 1, Integer::sum);
      }
      counts.forEach((key, count) -> context.output(key + " " + count));
    }
  }

  /** The start of the window of every row. */
  private static class WindowsFn extends DoFn<KV<Integer, Iterable<byte[]>>, Long> {
    @ProcessElement
    public void processElement(ProcessContext context, BoundedWindow window) {
      for (HopRow row : RowBlocks.rows(context.element().getValue(), CODER)) {
        assertTrue(window.maxTimestamp().getMillis() >= 0, row.toString());
        context.output(((IntervalWindow) window).start().getMillis());
      }
    }
  }
}
