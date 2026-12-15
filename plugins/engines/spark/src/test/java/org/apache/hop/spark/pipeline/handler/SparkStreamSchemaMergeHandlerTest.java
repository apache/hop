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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.streamschemamerge.StreamSchemaMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Stream schema merge gives the rows of the local engine on the merged layout. It takes the rows of
 * its inputs in turn, so the rows are compared without their order.
 */
class SparkStreamSchemaMergeHandlerTest {

  private static final StructType A =
      new StructType().add("id", DataTypes.LongType, true).add("name", DataTypes.StringType, true);
  private static final StructType B =
      new StructType()
          .add("name", DataTypes.StringType, true)
          .add("amount", DataTypes.DoubleType, true)
          .add("id", DataTypes.LongType, true);
  private static final StructType C =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("day", DataTypes.TimestampType, true);

  private static final TransformMeta SOURCE_A = injector("a", "id", "Integer", "name", "String");
  private static final TransformMeta SOURCE_B =
      injector("b", "name", "String", "amount", "Number", "id", "Integer");
  private static final TransformMeta SOURCE_C = injector("c", "id", "Integer", "day", "Date");

  /** Merges the transforms with these names, of the sources with a hop to the merge. */
  private static PipelineMeta merge(List<String> names, TransformMeta... sources) {
    List<StreamSchemaMeta.TransformToMerge> inputs = new ArrayList<>();
    for (String name : names) {
      StreamSchemaMeta.TransformToMerge input = new StreamSchemaMeta.TransformToMerge();
      input.setName(name);
      inputs.add(input);
    }
    StreamSchemaMeta meta = new StreamSchemaMeta();
    meta.setTransformsToMerge(inputs);
    meta.resetTransformIoMeta();
    return pipeline(List.of(sources), transform("merge", "StreamSchema", meta));
  }

  private static Map<String, Dataset<Row>> inputs(long n) throws Exception {
    return Map.of(
        "a", rows(A, n, 3, i -> new Object[] {i, i % 5 == 0 ? null : "a " + i}),
        "b", rows(B, n / 2, 2, i -> new Object[] {"b " + i, i * 1.5, i}),
        "c", rows(C, n / 3, 1, i -> new Object[] {i, SparkAppendHandlerTest.micros(i)}));
  }

  @Test
  void theMergedLayout() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of("a", "b", "c"), SOURCE_A, SOURCE_B, SOURCE_C),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        inputs(60),
        false);
  }

  @Test
  void inAnotherOrderThanTheHops() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of("c", "a", "b"), SOURCE_A, SOURCE_B, SOURCE_C),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        inputs(60),
        false);
  }

  @Test
  void anInputWithoutRowsGivesItsFields() throws Exception {
    assertSameRowsFromInputs(
        merge(List.of("a", "b"), SOURCE_A, SOURCE_B),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        Map.of("a", rows(A, 5, 2, i -> new Object[] {i, "a " + i}), "b", rows(B, 0, 2, i -> null)),
        false);
  }

  /** Hop adds a NAME next to name, and puts its values in name. */
  @Test
  void aFieldNameInAnotherCase() throws Exception {
    StructType upper =
        new StructType()
            .add("NAME", DataTypes.StringType, true)
            .add("flag", DataTypes.BooleanType, true);
    assertSameRowsFromInputs(
        merge(List.of("a", "d"), SOURCE_A, injector("d", "NAME", "String", "flag", "Boolean")),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        Map.of(
            "a", rows(A, 6, 2, i -> new Object[] {i, "a " + i}),
            "d", rows(upper, 6, 2, i -> new Object[] {"d " + i, i % 2 == 0})),
        false);
  }

  @Test
  void aFieldWithTwoTypesLeftToHop() throws Exception {
    StructType text =
        new StructType()
            .add("ID", DataTypes.StringType, true)
            .add("flag", DataTypes.BooleanType, true);
    assertInputsLeftToHop(
        merge(List.of("a", "d"), SOURCE_A, injector("d", "ID", "String", "flag", "Boolean")),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        Map.of(
            "a", rows(A, 6, 2, i -> new Object[] {i, "a " + i}),
            "d", rows(text, 6, 2, i -> new Object[] {"d " + i, i % 2 == 0})),
        false);
  }

  @Test
  void benchmark() throws Exception {
    benchInputs(
        "Stream schema merge",
        merge(List.of("a", "b", "c"), SOURCE_A, SOURCE_B, SOURCE_C),
        "merge",
        new SparkStreamSchemaMergeHandler(),
        inputs(NativeTransformHarness.benchmarking() ? 2_000_000 : 3));
  }
}
