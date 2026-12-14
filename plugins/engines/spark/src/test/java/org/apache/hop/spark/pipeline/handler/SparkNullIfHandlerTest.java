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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsLeftToHop;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.expr;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.math.BigDecimal;
import java.sql.Timestamp;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.pipeline.transforms.nullif.NullIfField;
import org.apache.hop.pipeline.transforms.nullif.NullIfMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Null if as Spark expressions gives Hop's rows. */
class SparkNullIfHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("name", DataTypes.StringType, true)
          .add("amount", DataTypes.DoubleType, true)
          .add("price", DataTypes.createDecimalType(38, 18), true)
          .add("flag", DataTypes.BooleanType, true)
          .add("day", DataTypes.TimestampType, true)
          .add("padded", DataTypes.StringType, true);

  private static TransformMeta source() {
    InjectorMeta meta = new InjectorMeta();
    meta.getInjectorFields().add(new InjectorField("id", "Integer", "-1", "-1"));
    meta.getInjectorFields().add(new InjectorField("name", "String", "-1", "-1"));
    meta.getInjectorFields().add(new InjectorField("amount", "Number", "-1", "-1"));
    meta.getInjectorFields().add(new InjectorField("price", "BigNumber", "-1", "-1"));
    meta.getInjectorFields().add(new InjectorField("flag", "Boolean", "-1", "-1"));
    InjectorField day = new InjectorField("day", "Date", "-1", "-1");
    meta.getInjectorFields().add(day);
    meta.getInjectorFields().add(new InjectorField("padded", "String", "-1", "-1"));
    return transform("src", "Injector", meta);
  }

  private static Object[] row(long i) {
    return new Object[] {
      i % 5,
      i % 3 == 0 ? "n/a" : i % 7 == 0 ? "" : "n" + i,
      (i % 4) * 0.5,
      new BigDecimal(i % 3).setScale(18),
      i % 2 == 0,
      new Timestamp(i % 2 == 0 ? 1_700_000_000_000L : 1_700_000_000_000L + 1000),
      i % 3 == 0 ? " x " : "x" + i
    };
  }

  private static NullIfField field(String name, String value) {
    NullIfField field = new NullIfField();
    field.setName(name);
    field.setValue(value);
    return field;
  }

  private static PipelineMeta nullIf(NullIfField... fields) {
    NullIfMeta meta = new NullIfMeta();
    for (NullIfField field : fields) {
      meta.getFields().add(field);
    }
    return pipeline(source(), transform("nullif", "NullIf", meta));
  }

  @Test
  void everyTypeAsHop() throws Exception {
    assertSameRows(
        nullIf(
            field("id", "3"),
            field("name", "n/a"),
            field("amount", "1.0"),
            field("price", "2"),
            field("flag", "Y"),
            field("day", "2023/11/14 22:13:20.000")),
        "nullif",
        new SparkNullIfHandler(),
        rows(INPUT, 60, 4, SparkNullIfHandlerTest::row));
  }

  @Test
  void anEmptyValue() throws Exception {
    assertSameRows(
        nullIf(field("name", null), field("id", "")),
        "nullif",
        new SparkNullIfHandler(),
        rows(INPUT, 30, 4, SparkNullIfHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Null if",
        nullIf(field("id", "3"), field("name", "n/a")),
        "nullif",
        new SparkNullIfHandler(),
        rows(INPUT, 2_000_000, 4, SparkNullIfHandlerTest::row),
        in ->
            in.withColumn("id", expr("nullif(id, 3)"))
                .withColumn("name", expr("nullif(name, 'n/a')")));
  }

  @Test
  void aFieldListedTwiceOrInAnotherCase() throws Exception {
    assertSameRows(
        nullIf(field("name", "n/a"), field("NAME", "n1")),
        "nullif",
        new SparkNullIfHandler(),
        rows(INPUT, 30, 4, SparkNullIfHandlerTest::row));
  }

  @Test
  void zerosAndMicroseconds() throws Exception {
    // Double.compare tells -0.0 from 0.0; Hop compares dates to the millisecond
    assertSameRows(
        nullIf(field("amount", "0"), field("day", "2023/11/14 22:13:20.000")),
        "nullif",
        new SparkNullIfHandler(),
        rows(
            INPUT,
            12,
            4,
            i -> {
              Object[] row = row(i);
              row[2] = i % 3 == 0 ? -0.0 : i % 3 == 1 ? 0.0 : Double.NaN;
              Timestamp day = new Timestamp(1_700_000_000_000L);
              day.setNanos(i % 2 == 0 ? 0 : 500_000);
              row[5] = day;
              return row;
            }));
  }

  @Test
  void aBigNumberSparkWouldRoundLeftToHop() throws Exception {
    assertSameRowsLeftToHop(
        nullIf(field("price", "0.0000000000000000001")),
        "nullif",
        new SparkNullIfHandler(),
        rows(INPUT, 12, 4, SparkNullIfHandlerTest::row));
  }

  @Test
  void aTrimmedFieldLeftToHop() throws Exception {
    // Hop compares the field's text, trimmed
    NullIfMeta meta = new NullIfMeta();
    meta.getFields().add(field("name", "n/a"));
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src",
                row -> row.searchValueMeta("name").setTrimType(IValueMeta.TRIM_TYPE_BOTH),
                "id",
                "Integer",
                "name",
                "String"),
            transform("nullif", "NullIf", meta));
    assertFalse(
        new SparkNullIfHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("nullif"), new Variables()));
  }
}
