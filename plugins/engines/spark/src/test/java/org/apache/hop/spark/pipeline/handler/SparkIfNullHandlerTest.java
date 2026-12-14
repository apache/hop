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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsLeftToHop;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.ifnull.Field;
import org.apache.hop.pipeline.transforms.ifnull.IfNullMeta;
import org.apache.hop.pipeline.transforms.ifnull.ValueType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** If null as Spark expressions gives Hop's rows in every mode. */
class SparkIfNullHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("name", DataTypes.StringType, true)
          .add("amount", DataTypes.DoubleType, true)
          .add("day", DataTypes.TimestampType, true);

  /** Every third value null, every fifth name empty. */
  private static Object[] row(long i) {
    return new Object[] {
      i % 7 == 0 ? null : i,
      i % 3 == 0 ? null : i % 5 == 0 ? "" : "n" + i,
      i % 4 == 0 ? null : i * 1.5,
      i % 6 == 0 ? null : new Timestamp(1_700_000_000_000L + i)
    };
  }

  private static PipelineMeta ifNull(IfNullMeta meta) {
    return pipeline(
        injector("src", "id", "Integer", "name", "String", "amount", "Number", "day", "Date"),
        transform("ifnull", "IfNull", meta));
  }

  private static Field field(String name, String value, String mask) {
    Field field = new Field();
    field.setName(name);
    field.setValue(value);
    field.setMask(mask);
    return field;
  }

  private static IfNullMeta perFieldMeta() {
    IfNullMeta meta = new IfNullMeta();
    meta.setSelectFields(true);
    meta.getFields().add(field("name", "unknown", null));
    meta.getFields().add(field("amount", "0", null));
    meta.getFields().add(field("day", "01/01/2000", "dd/MM/yyyy"));
    return meta;
  }

  @Test
  void perField() throws Exception {
    assertSameRows(
        ifNull(perFieldMeta()),
        "ifnull",
        new SparkIfNullHandler(),
        rows(INPUT, 60, 4, SparkIfNullHandlerTest::row));
  }

  /**
   * A column Spark knows is never null, such as the literal of an Add constants before it, that the
   * transform passes on: the probe row of nulls Hop's transform works out its values on still has a
   * null there.
   */
  @Test
  void aFieldSparkKnowsIsNeverNull() throws Exception {
    StructType input = INPUT.add("code", DataTypes.StringType, false);
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src", "id", "Integer", "name", "String", "amount", "Number", "day", "Date", "code",
                "String"),
            transform("ifnull", "IfNull", perFieldMeta()));
    assertSameRows(
        pipelineMeta,
        "ifnull",
        new SparkIfNullHandler(),
        rows(
            input,
            60,
            4,
            i -> {
              Object[] row = row(i);
              return new Object[] {row[0], row[1], row[2], row[3], "c" + i};
            }));
  }

  /**
   * A Date with microseconds, from a native source such as Lake table input: Hop's Date goes to the
   * millisecond, in a field the transform sets and in one it passes on.
   */
  @Test
  void aDateWithMicroseconds() throws Exception {
    IfNullMeta namesOnly = new IfNullMeta();
    namesOnly.setSelectFields(true);
    namesOnly.getFields().add(field("name", "unknown", null));
    for (IfNullMeta meta : new IfNullMeta[] {perFieldMeta(), namesOnly}) {
      assertSameRows(
          ifNull(meta),
          "ifnull",
          new SparkIfNullHandler(),
          rows(
              INPUT,
              12,
              4,
              i -> {
                Object[] row = row(i);
                Timestamp day = new Timestamp(1_700_000_000_000L + i);
                day.setNanos(day.getNanos() + 500_000);
                row[3] = day;
                return row;
              }));
    }
  }

  @Test
  void perType() throws Exception {
    IfNullMeta meta = new IfNullMeta();
    meta.setSelectValuesType(true);
    ValueType strings = new ValueType();
    strings.setName("String");
    strings.setValue("none");
    meta.getValueTypes().add(strings);
    ValueType integers = new ValueType();
    integers.setName("Integer");
    integers.setValue("-1");
    meta.getValueTypes().add(integers);
    assertSameRows(
        ifNull(meta),
        "ifnull",
        new SparkIfNullHandler(),
        rows(INPUT, 60, 4, SparkIfNullHandlerTest::row));
  }

  /** For all fields: "7" is no date, and Hop fails on a null id here, so those are all set. */
  @Test
  void allFields() throws Exception {
    IfNullMeta meta = new IfNullMeta();
    meta.setReplaceAllByValue("7");
    // No date is null: Hop never converts "7" to a date, and neither may the native version
    assertSameRowsLeftToHop(
        ifNull(meta),
        "ifnull",
        new SparkIfNullHandler(),
        rows(
            INPUT,
            60,
            4,
            i -> {
              Object[] row = row(i);
              row[0] = i;
              row[3] = new Timestamp(1_700_000_000_000L + i);
              return row;
            }));
  }

  /** "x" is no Integer: Hop fails on a null id only; the transform runs as Hop's own. */
  @Test
  void aValueThatDoesntConvertLeavesItToHop() throws Exception {
    IfNullMeta meta = new IfNullMeta();
    meta.setSelectFields(true);
    meta.getFields().add(field("id", "x", null));
    // No null ids: Hop never converts "x", and neither may the native version
    assertSameRowsLeftToHop(
        ifNull(meta),
        "ifnull",
        new SparkIfNullHandler(),
        rows(INPUT, 20, 4, i -> new Object[] {i, "n" + i, 1.0, null}));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "If null",
        ifNull(perFieldMeta()),
        "ifnull",
        new SparkIfNullHandler(),
        rows(INPUT, 2_000_000, 4, SparkIfNullHandlerTest::row),
        in ->
            in.withColumn("name", coalesce(col("name"), lit("unknown")))
                .withColumn("amount", coalesce(col("amount"), lit(0.0)))
                .withColumn(
                    "day", coalesce(col("day"), to_timestamp(lit("01/01/2000"), "dd/MM/yyyy"))));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(ifNull(perFieldMeta()), "ifnull"),
            "ifnull",
            new SparkIfNullHandler(),
            rows(INPUT, 60, 4, SparkIfNullHandlerTest::row)));
  }

  /** A replacement that isn't a number fails for the rows with a null: Hop's transform does it. */
  @Test
  void withAnErrorHopAReplacementThatFailsAsHop() throws Exception {
    IfNullMeta meta = new IfNullMeta();
    meta.setSelectFields(true);
    meta.getFields().add(field("amount", "not a number", null));
    assertTrue(
        assertSameRowsAndErrors(
                withErrorHop(ifNull(meta), "ifnull"),
                "ifnull",
                new SparkIfNullHandler(),
                rows(INPUT, 60, 4, SparkIfNullHandlerTest::row))
            > 0);
  }

  @Test
  void replacedByNull() throws Exception {
    // No replacement value: an empty string, which is Hop's null too, becomes null
    assertSameRows(
        pipeline(
            injector("src", "id", "Integer", "amount", "Number", "name", "String"),
            transform("ifnull", "IfNull", new IfNullMeta())),
        "ifnull",
        new SparkIfNullHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("amount", DataTypes.DoubleType, true)
                .add("name", DataTypes.StringType, true),
            new Object[] {1L, null, ""},
            new Object[] {2L, 1.0, "x"},
            new Object[] {3L, 2.0, null}));
  }
}
