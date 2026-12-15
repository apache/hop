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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.benchInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.append.AppendMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Append streams gives the head rows and then the tail rows, as the local engine does. */
class SparkAppendHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("name", DataTypes.StringType, true);

  private static PipelineMeta append(String head, String tail, TransformMeta... sources) {
    AppendMeta meta = new AppendMeta();
    meta.setHeadTransformName(head);
    meta.setTailTransformName(tail);
    return pipeline(List.of(sources), transform("append", "Append", meta));
  }

  private static TransformMeta source(String name) {
    return injector(name, "id", "Integer", "name", "String");
  }

  @Test
  void theHeadThenTheTail() throws Exception {
    assertSameRowsFromInputs(
        append("head", "tail", source("head"), source("tail")),
        "append",
        new SparkAppendHandler(),
        Map.of(
            "head", rows(INPUT, 30, 3, i -> new Object[] {i, "head " + i}),
            "tail", rows(INPUT, 20, 2, i -> new Object[] {i, i % 4 == 0 ? null : "tail " + i})),
        true);
  }

  @Test
  void theHeadIsTheSecondHop() throws Exception {
    assertSameRowsFromInputs(
        append("second", "first", source("first"), source("second")),
        "append",
        new SparkAppendHandler(),
        Map.of(
            "first", rows(INPUT, 5, 2, i -> new Object[] {i, ""}),
            "second", rows(INPUT, 7, 3, i -> new Object[] {null, "second " + i})),
        true);
  }

  @Test
  void anEmptyHeadOrTail() throws Exception {
    for (String empty : List.of("head", "tail")) {
      String other = "head".equals(empty) ? "tail" : "head";
      assertSameRowsFromInputs(
          append("head", "tail", source("head"), source("tail")),
          "append",
          new SparkAppendHandler(),
          Map.of(
              empty, rows(INPUT, 0, 2, i -> null),
              other, rows(INPUT, 6, 2, i -> new Object[] {i, other + i})),
          true);
    }
  }

  /** The rows get the fields of the head: its names, and a Date to the millisecond. */
  @Test
  void fieldNamesInAnotherCaseAndDatesWithMicroseconds() throws Exception {
    StructType head =
        new StructType().add("id", DataTypes.LongType).add("day", DataTypes.TimestampType);
    StructType tail =
        new StructType().add("ID", DataTypes.LongType).add("Day", DataTypes.TimestampType);
    Map<String, Dataset<Row>> inputs =
        Map.of(
            "head", rows(head, 4, 2, i -> new Object[] {i, micros(i)}),
            "tail", rows(tail, 4, 2, i -> new Object[] {i, i == 2 ? null : micros(100 + i)}));
    assertSameRowsFromInputs(
        append(
            "head",
            "tail",
            injector("head", "id", "Integer", "day", "Date"),
            injector("tail", "ID", "Integer", "Day", "Date")),
        "append",
        new SparkAppendHandler(),
        inputs,
        true);
  }

  static Timestamp micros(long i) {
    Timestamp day = new Timestamp(1_700_000_000_000L + i);
    day.setNanos(day.getNanos() + 500_000);
    return day;
  }

  /** Hop reads the head and the tail, and no other input. */
  @Test
  void oneInputTwiceLeftToHop() throws Exception {
    assertInputsLeftToHop(
        append("head", "head", source("head")),
        "append",
        new SparkAppendHandler(),
        Map.of("head", rows(INPUT, 6, 2, i -> new Object[] {i, "head " + i})),
        true);
  }

  @Test
  void benchmark() throws Exception {
    long n = NativeTransformHarness.benchmarking() ? 2_000_000 : 1;
    benchInputs(
        "Append streams",
        append("head", "tail", source("head"), source("tail")),
        "append",
        new SparkAppendHandler(),
        Map.of(
            "head", rows(INPUT, n, 4, i -> new Object[] {i, "head " + i}),
            "tail", rows(INPUT, n, 4, i -> new Object[] {i, "tail " + i})));
  }
}
