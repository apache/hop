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

package org.apache.hop.spark.pipeline.handler;

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertInputsLeftToHop;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertReadsOnce;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.benchInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.runOnInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.sortedmerge.SortedMergeMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Sorted merge gives the rows of the local engine in its merge order. Rows with equal merge values
 * of different inputs come in the order of the inputs; Hop puts them in the order of its binary
 * search, so the tests that compare the order have no such rows.
 */
class SparkSortedMergeHandlerTest {

  private static final StructType INPUT =
      new StructType().add("k", DataTypes.StringType, true).add("v", DataTypes.LongType, true);

  private static PipelineMeta merge(
      List<SortedMergeMeta.MergeField> fields, TransformMeta... sources) {
    SortedMergeMeta meta = new SortedMergeMeta();
    meta.setMergeFields(fields);
    return pipeline(List.of(sources), transform("merge", "SortedMerge", meta));
  }

  private static SortedMergeMeta.MergeField by(String field, boolean ascending) {
    return new SortedMergeMeta.MergeField(field, ascending);
  }

  private static TransformMeta source(String name) {
    return injector(name, "k", "String", "v", "Integer");
  }

  private static TransformMeta source(String name, Consumer<IRowMeta> metadata) {
    return injector(name, metadata, "k", "String", "v", "Integer");
  }

  /** One row per key, numbered from a start, so that every row can be told apart. */
  private static Dataset<Row> keys(long start, String... keys) throws Exception {
    return rows(INPUT, keys.length, 3, i -> new Object[] {keys[(int) i], start + i});
  }

  @Test
  void stringsNullsFirst() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of(by("k", true)), source("left"), source("right")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of(
            "left", keys(0, null, "B", "a", "c", "d d", "\u00e9"),
            "right", keys(100, "A", "C", "b", "d", "z")),
        true);
  }

  @Test
  void descendingNullsLast() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of(by("k", false)), source("left"), source("right")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of(
            "left", keys(0, "z", "d", "b", "C", "A"),
            "right", keys(100, "e", "c", "a", "B", "")),
        true);
  }

  /** Every type Hop compares, with its nulls, in both directions. */
  @Test
  void theTypes() throws Exception {
    assertType("Integer", DataTypes.LongType, null, -5L, 0L, 3L, Long.MAX_VALUE);
    assertType("Number", DataTypes.DoubleType, null, -1.5, 0.0, 2.25, Double.NaN);
    assertType(
        "BigNumber",
        DataTypes.createDecimalType(38, 18),
        null,
        new BigDecimal("-2.5"),
        new BigDecimal("0.000000000000000001"),
        new BigDecimal("7"),
        new BigDecimal("12345678901234567890"));
    assertType("Boolean", DataTypes.BooleanType, null, false, true);
    assertType(
        "Date",
        DataTypes.TimestampType,
        null,
        Timestamp.valueOf("1969-12-31 23:59:59"),
        Timestamp.valueOf("2026-12-15 08:00:00.001"),
        Timestamp.valueOf("2026-12-15 08:00:00.002"));
    assertType(
        "Binary",
        DataTypes.BinaryType,
        null,
        new byte[] {1},
        new byte[] {1, 2},
        new byte[] {(byte) 0x80});
  }

  /** The even values on the left, the odd ones on the right. */
  private static void assertType(String hopType, DataType sparkType, Object... ascending)
      throws Exception {
    StructType schema =
        new StructType().add("k", sparkType, true).add("v", DataTypes.LongType, true);
    for (boolean up : new boolean[] {true, false}) {
      Object[] values = ascending.clone();
      if (!up) {
        Collections.reverse(Arrays.asList(values));
      }
      Object[][] left = new Object[(values.length + 1) / 2][];
      Object[][] right = new Object[values.length / 2][];
      for (int i = 0; i < values.length; i++) {
        (i % 2 == 0 ? left : right)[i / 2] = new Object[] {values[i], (long) i};
      }
      assertSameRowsFromInputs(
          merge(
              List.of(by("k", up)),
              injector("left", "k", hopType, "v", "Integer"),
              injector("right", "k", hopType, "v", "Integer")),
          "merge",
          new SparkSortedMergeHandler(),
          Map.of("left", rows(schema, left), "right", rows(schema, right)),
          true);
    }
  }

  @Test
  void severalFieldsInTheirOwnDirections() throws Exception {
    assertSameRowsFromInputs(
        merge(
            List.of(by("K", true), by("v", false)), source("one"), source("two"), source("three")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of(
            "one", rows(INPUT, pair("a", 9), pair("a", 3), pair("b", 5)),
            "two", rows(INPUT, pair("a", 7), pair("a", 1), pair("c", 5)),
            "three", rows(INPUT, pair(null, 4), pair("a", 2), pair("b", 8))),
        true);
  }

  private static Object[] pair(String k, long v) {
    return new Object[] {k, v};
  }

  @Test
  void anInputWithoutRowsAndFieldNamesInAnotherCase() throws Exception {
    StructType upper =
        new StructType().add("K", DataTypes.StringType, true).add("V", DataTypes.LongType, true);
    assertSameRowsFromInputs(
        merge(
            List.of(by("k", true)),
            source("left"),
            injector("right", "K", "String", "V", "Integer"),
            source("empty")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of(
            "left", keys(0, "a", "c"),
            "right", rows(upper, pair("b", 1), pair("d", 2)),
            "empty", rows(INPUT, 0, 2, i -> null)),
        true);
  }

  @Test
  void oneInput() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of(by("k", false)), source("left")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of("left", keys(0, "d", "c", "c", "a", null)),
        true);
  }

  /** The inputs come from a Sort rows without case, which marks its output fields. */
  @Test
  void withoutCase() throws Exception {
    Consumer<IRowMeta> withoutCase = fields -> fields.getValueMeta(0).setCaseInsensitive(true);
    assertSameRowsFromInputs(
        merge(List.of(by("k", true)), source("left", withoutCase), source("right", withoutCase)),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of("left", keys(0, "a", "C", "e"), "right", keys(100, "B", "d", "F")),
        true);
  }

  /** Hop compares the trimmed values of a field with a trim type. */
  @Test
  void trimmedValues() throws Exception {
    Consumer<IRowMeta> trim =
        fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_BOTH);
    assertSameRowsFromInputs(
        merge(List.of(by("k", true)), source("left", trim), source("right", trim)),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of("left", keys(0, null, " a", "c ", "  e"), "right", keys(100, "  ", "b", " d", "f")),
        true);
  }

  /** After a Text file output that pads its fields Hop compares the values padded, or cut. */
  @Test
  void paddedValues() throws Exception {
    Consumer<IRowMeta> padded =
        fields -> {
          fields.getValueMeta(0).setLength(1);
          fields.getValueMeta(0).setOutputPaddingEnabled(true);
        };
    // Cut to one character ab and ac are equal, and neither input is out of order
    assertSameRowsFromInputs(
        merge(List.of(by("k", true)), source("left", padded), source("right", padded)),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of("left", keys(0, "ac", "ab"), "right", keys(100, "b", "d")),
        true);
  }

  @Test
  void rowsWithEqualValuesInTheOrderOfTheInputs() throws Exception {
    PipelineMeta pipelineMeta = merge(List.of(by("k", true)), source("left"), source("right"));
    Map<String, Dataset<Row>> inputs =
        Map.of("left", keys(0, "a", "b", "b", "c"), "right", keys(100, "b", "b", "c", "c"));
    assertSameRowsFromInputs(pipelineMeta, "merge", new SparkSortedMergeHandler(), inputs, false);
    assertEquals(
        List.of("a | 0", "b | 1", "b | 2", "b | 100", "b | 101", "c | 3", "c | 102", "c | 103"),
        NativeTransformHarness.text(
            runOnInputs(pipelineMeta, "merge", new SparkSortedMergeHandler(), inputs)
                .collectAsList()));
  }

  /** Hop's transform stops on the b after the c, see the engine's documentation. */
  @Test
  void anInputOutOfOrderIsSorted() throws Exception {
    assertEquals(
        List.of("a | 100", "b | 1", "c | 0", "d | 101"),
        NativeTransformHarness.text(
            runOnInputs(
                    merge(List.of(by("k", true)), source("left"), source("right")),
                    "merge",
                    new SparkSortedMergeHandler(),
                    Map.of("left", keys(0, "c", "b"), "right", keys(100, "a", "d")))
                .collectAsList()));
  }

  @Test
  void aCollatorLeftToHop() throws Exception {
    Map<String, Dataset<Row>> inputs =
        Map.of("left", keys(0, "a", "c"), "right", keys(100, "B", "d"));
    Consumer<IRowMeta> collator = fields -> fields.getValueMeta(0).setCollatorDisabled(false);
    assertInputsLeftToHop(
        merge(List.of(by("k", true)), source("left", collator), source("right", collator)),
        "merge",
        new SparkSortedMergeHandler(),
        inputs,
        true);
  }

  /**
   * Spark samples the rows of a sort in a job of its own: read twice, the transforms before the
   * merge run twice, and a Table output among them writes its rows twice.
   */
  @Test
  void readsItsInputsOnce() throws Exception {
    PipelineMeta pipelineMeta = merge(List.of(by("k", true)), source("left"), source("right"));
    Dataset<Row> left = rows(INPUT, 1000, 4, i -> new Object[] {String.format("%05d", 2 * i), i});
    Dataset<Row> right =
        rows(INPUT, 1000, 4, i -> new Object[] {String.format("%05d", 2 * i + 1), i});
    assertReadsOnce(
        "left input",
        left,
        counted ->
            Map.of(
                "merge",
                runOnInputs(
                    pipelineMeta,
                    "merge",
                    new SparkSortedMergeHandler(),
                    Map.of("left", counted, "right", right))));
    assertReadsOnce(
        "right input",
        right,
        counted ->
            Map.of(
                "merge",
                runOnInputs(
                    pipelineMeta,
                    "merge",
                    new SparkSortedMergeHandler(),
                    Map.of("left", left, "right", counted))));
  }

  @Test
  void benchmark() throws Exception {
    long n = NativeTransformHarness.benchmarking() ? 2_000_000 : 1;
    benchInputs(
        "Sorted merge",
        merge(List.of(by("k", true)), source("left"), source("right")),
        "merge",
        new SparkSortedMergeHandler(),
        Map.of(
            "left", rows(INPUT, n, 4, i -> new Object[] {String.format("%09d", 2 * i), i}),
            "right", rows(INPUT, n, 4, i -> new Object[] {String.format("%09d", 2 * i + 1), i})));
  }
}
