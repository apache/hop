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
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.sql.Timestamp;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.setvalueconstant.SetValueConstantMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Set field value to a constant as Spark literals gives Hop's values. */
class SparkSetValueConstantHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("name", DataTypes.StringType, true)
          .add("amount", DataTypes.DoubleType, true)
          .add("day", DataTypes.TimestampType, true);

  private static SetValueConstantMeta.Field field(String name, String value, String mask) {
    SetValueConstantMeta.Field field = new SetValueConstantMeta.Field();
    field.setFieldName(name);
    field.setReplaceValue(value);
    field.setReplaceMask(mask);
    return field;
  }

  private static PipelineMeta setConstants() {
    SetValueConstantMeta meta = new SetValueConstantMeta();
    meta.getFields().add(field("name", "replaced", null));
    meta.getFields().add(field("amount", "1,234.5", "#,##0.0"));
    meta.getFields().add(field("day", "14/11/2026", "dd/MM/yyyy"));
    return pipeline(
        injector("src", "id", "Integer", "name", "String", "amount", "Number", "day", "Date"),
        transform("set", "SetValueConstant", meta));
  }

  private static Object[] row(long i) {
    return new Object[] {i, "n" + i, i * 1.5, new Timestamp(1_700_000_000_000L + i)};
  }

  @Test
  void theValuesAreHops() throws Exception {
    assertSameRows(
        setConstants(),
        "set",
        new SparkSetValueConstantHandler(),
        rows(INPUT, 40, 4, SparkSetValueConstantHandlerTest::row));
  }

  @Test
  void anEmptyStringValue() throws Exception {
    SetValueConstantMeta meta = new SetValueConstantMeta();
    SetValueConstantMeta.Field empty = field("name", null, null);
    empty.setEmptyString(true);
    meta.getFields().add(empty);
    assertSameRows(
        pipeline(
            injector("src", "id", "Integer", "name", "String", "amount", "Number", "day", "Date"),
            transform("set", "SetValueConstant", meta)),
        "set",
        new SparkSetValueConstantHandler(),
        rows(INPUT, 12, 4, SparkSetValueConstantHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Set field value to a constant",
        setConstants(),
        "set",
        new SparkSetValueConstantHandler(),
        rows(INPUT, 2_000_000, 4, SparkSetValueConstantHandlerTest::row),
        in ->
            in.withColumn("name", lit("replaced"))
                .withColumn("amount", lit(1234.5))
                .withColumn("day", to_timestamp(lit("14/11/2026"), "dd/MM/yyyy")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(setConstants(), "set"),
            "set",
            new SparkSetValueConstantHandler(),
            rows(INPUT, 40, 4, SparkSetValueConstantHandlerTest::row)));
  }

  private static PipelineMeta setConstant(String field, String value, boolean usingVariables) {
    SetValueConstantMeta meta = new SetValueConstantMeta();
    meta.setUsingVariables(usingVariables);
    SetValueConstantMeta.Field constant = new SetValueConstantMeta.Field();
    constant.setFieldName(field);
    constant.setReplaceValue(value);
    meta.getFields().add(constant);
    return pipeline(
        injector("src", "id", "Integer", "amount", "Number", "name", "String"),
        transform("set", "SetValueConstant", meta));
  }

  @Test
  void aFieldNameInAnotherCase() throws Exception {
    assertSameRows(
        setConstant("AMOUNT", "5", false),
        "set",
        new SparkSetValueConstantHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("amount", DataTypes.DoubleType, true)
                .add("name", DataTypes.StringType, true),
            new Object[] {1L, 1.5, "a"},
            new Object[] {2L, null, "b"}));
  }

  @Test
  void aCopyNumberLeftToHop() throws Exception {
    // Every Spark partition is a copy of Hop's transform, with its own number
    PipelineMeta pipelineMeta = setConstant("name", "${Internal.Transform.CopyNr}", true);
    assertFalse(
        new SparkSetValueConstantHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("set"), new Variables()));
  }
}
