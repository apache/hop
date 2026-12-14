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
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.to_timestamp;

import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.constant.ConstantField;
import org.apache.hop.pipeline.transforms.constant.ConstantMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Add constants as Spark literals gives Hop's values. */
class SparkConstantHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, false).add("name", DataTypes.StringType, true);

  private static ConstantField field(String name, String type, String value, String format) {
    ConstantField field = new ConstantField();
    field.setFieldName(name);
    field.setFieldType(type);
    field.setValue(value);
    field.setFieldFormat(format);
    field.setFieldLength(-1);
    field.setFieldPrecision(-1);
    return field;
  }

  private static PipelineMeta constants() {
    ConstantMeta meta = new ConstantMeta();
    meta.getFields().add(field("an_integer", "Integer", "42", null));
    meta.getFields().add(field("a_number", "Number", "1234.5", "#,##0.00"));
    meta.getFields().add(field("a_big_number", "BigNumber", "12.50", null));
    meta.getFields().add(field("a_string", "String", "constant", null));
    meta.getFields().add(field("a_date", "Date", "2026-11-14", "yyyy-MM-dd"));
    meta.getFields().add(field("a_boolean", "Boolean", "Y", null));
    meta.getFields().add(field("no_value", "String", null, null));
    ConstantField empty = field("empty_string", "String", null, null);
    empty.setEmptyString(true);
    meta.getFields().add(empty);
    return pipeline(
        injector("src", "id", "Integer", "name", "String"),
        transform("constants", "Constant", meta));
  }

  @Test
  void theConstantsAreHops() throws Exception {
    assertSameRows(
        constants(),
        "constants",
        new SparkConstantHandler(),
        rows(INPUT, 40, 4, i -> new Object[] {i, i % 3 == 0 ? null : "n" + i}));
  }

  /**
   * Input columns Spark knows are never null, as a source or a native transform before it can give:
   * Hop's transform still works out the constants once, on a row of nulls.
   */
  @Test
  void inputColumnsThatAreNeverNull() throws Exception {
    StructType input =
        new StructType()
            .add("id", DataTypes.LongType, false)
            .add("name", DataTypes.StringType, false);
    assertSameRows(
        constants(),
        "constants",
        new SparkConstantHandler(),
        rows(input, 40, 4, i -> new Object[] {i, "n" + i}));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Add constants",
        constants(),
        "constants",
        new SparkConstantHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, "n" + i}),
        in ->
            in.withColumn("an_integer", lit(42L))
                .withColumn("a_number", lit(1234.5))
                .withColumn("a_big_number", lit(new java.math.BigDecimal("12.50")))
                .withColumn("a_string", lit("constant"))
                .withColumn("a_date", to_timestamp(lit("2026-11-14")))
                .withColumn("a_boolean", lit(true))
                .withColumn("no_value", lit(null).cast("string"))
                .withColumn("empty", lit("")));
  }
}
