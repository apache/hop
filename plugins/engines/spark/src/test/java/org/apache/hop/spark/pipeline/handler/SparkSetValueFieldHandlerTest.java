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

package org.apache.hop.spark.pipeline.handler;

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsAndErrors;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.setvaluefield.SetField;
import org.apache.hop.pipeline.transforms.setvaluefield.SetValueFieldMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Set field value as Spark columns gives Hop's rows, copies in order. */
class SparkSetValueFieldHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("a", DataTypes.StringType, true)
          .add("b", DataTypes.StringType, true)
          .add("c", DataTypes.StringType, true)
          .add("n", DataTypes.LongType, true);

  private static PipelineMeta set(SetField... fields) {
    SetValueFieldMeta meta = new SetValueFieldMeta();
    for (SetField field : fields) {
      meta.getFields().add(field);
    }
    return pipeline(
        injector("src", "a", "String", "b", "String", "c", "String", "n", "Integer"),
        transform("set", "SetValueField", meta));
  }

  @Test
  void copiesInOrderAsHop() throws Exception {
    assertSameRows(
        set(new SetField("a", "b"), new SetField("c", "a")),
        "set",
        new SparkSetValueFieldHandler(),
        rows(INPUT, 40, 4, i -> new Object[] {"a" + i, i % 3 == 0 ? null : "b" + i, "c" + i, i}));
  }

  @Test
  void twoTypesLeaveItToHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = set(new SetField("a", "n"));
    assertFalse(
        new SparkSetValueFieldHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("set"), new Variables()));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Set field value",
        set(new SetField("a", "b")),
        "set",
        new SparkSetValueFieldHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {"a" + i, "b" + i, "c" + i, i}),
        in -> in.withColumn("a", col("b")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(set(new SetField("a", "b"), new SetField("c", "a")), "set"),
            "set",
            new SparkSetValueFieldHandler(),
            rows(
                INPUT,
                40,
                4,
                i -> new Object[] {"a" + i, i % 3 == 0 ? null : "b" + i, "c" + i, i})));
  }

  @Test
  void fieldNamesInAnotherCase() throws Exception {
    // A = b, then c = A: c gets b's value, as a gets it
    SetValueFieldMeta meta = new SetValueFieldMeta();
    meta.getFields().add(new SetField("A", "b"));
    meta.getFields().add(new SetField("c", "A"));
    assertSameRows(
        pipeline(
            injector("src", "id", "Integer", "a", "String", "b", "String", "c", "String"),
            transform("set", "SetValueField", meta)),
        "set",
        new SparkSetValueFieldHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("a", DataTypes.StringType, true)
                .add("b", DataTypes.StringType, true)
                .add("c", DataTypes.StringType, true),
            new Object[] {1L, "a1", "b1", "c1"},
            new Object[] {2L, null, "b2", "c2"}));
  }
}
