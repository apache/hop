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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.coalesce.CoalesceField;
import org.apache.hop.pipeline.transforms.coalesce.CoalesceMeta;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Coalesce as Spark's coalesce gives Hop's rows. */
class SparkCoalesceHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("a", DataTypes.StringType, true)
          .add("b", DataTypes.StringType, true)
          .add("c", DataTypes.StringType, true)
          .add("x", DataTypes.LongType, true)
          .add("y", DataTypes.LongType, true);

  private static Object[] row(long i) {
    return new Object[] {
      i % 2 == 0 ? null : i % 3 == 0 ? "" : "a" + i,
      i % 5 == 0 ? null : "b" + i,
      "c" + i,
      i % 4 == 0 ? null : i,
      i * 10
    };
  }

  private static CoalesceField field(String name, String type, String inputs, boolean remove) {
    CoalesceField field = new CoalesceField();
    field.setName(name);
    field.setType(type);
    field.setInputFields(inputs);
    field.setRemoveFields(remove);
    return field;
  }

  private static PipelineMeta coalesce(boolean emptyIsNull, CoalesceField... fields) {
    CoalesceMeta meta = new CoalesceMeta();
    meta.setTreatEmptyStringsAsNulls(emptyIsNull);
    for (CoalesceField field : fields) {
      meta.getFields().add(field);
    }
    return pipeline(
        injector(
            "src", "a", "String", "b", "String", "c", "String", "x", "Integer", "y", "Integer"),
        transform("coalesce", "Coalesce", meta));
  }

  @Test
  void stringsAndIntegersAsHop() throws Exception {
    for (boolean emptyIsNull : new boolean[] {false, true}) {
      assertSameRows(
          coalesce(
              emptyIsNull,
              field("text", "String", "a, b, c", false),
              field("number", "Integer", "x,y", true)),
          "coalesce",
          new SparkCoalesceHandler(),
          rows(INPUT, 60, 4, SparkCoalesceHandlerTest::row));
    }
  }

  @Test
  void anotherTypeLeavesItToHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = coalesce(false, field("text", "String", "a,x", false));
    assertFalse(
        new SparkCoalesceHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("coalesce"), new Variables()));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Coalesce",
        coalesce(false, field("text", "String", "a,b,c", false)),
        "coalesce",
        new SparkCoalesceHandler(),
        rows(INPUT, 2_000_000, 4, SparkCoalesceHandlerTest::row),
        in -> in.withColumn("text", functions.coalesce(col("a"), col("b"), col("c"))));
  }

  @Test
  void aTrimmedFieldLeftToHop() throws Exception {
    // Hop converts the value into the output field as its text, trimmed
    CoalesceMeta meta = new CoalesceMeta();
    meta.getFields().add(field("first", "String", "a,b", false));
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src",
                row -> row.searchValueMeta("a").setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                "id",
                "Integer",
                "a",
                "String",
                "b",
                "String"),
            transform("coalesce", "Coalesce", meta));
    assertFalse(
        new SparkCoalesceHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("coalesce"), new Variables()));
  }
}
