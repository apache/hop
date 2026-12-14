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
import static org.apache.spark.sql.functions.when;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.sql.Timestamp;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.valuemapper.ValueMapperMeta;
import org.apache.hop.pipeline.transforms.valuemapper.Values;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Value mapper as a Spark CASE expression gives Hop's rows. */
class SparkValueMapperHandlerTest {

  private static final StructType INPUT =
      new StructType().add("code", DataTypes.StringType, true).add("n", DataTypes.LongType, true);

  private static Object[] row(long i) {
    String[] codes = {"A", "B", "C", "", null, "a"};
    return new Object[] {codes[(int) (i % codes.length)], i % 5 == 0 ? null : i % 4};
  }

  private static PipelineMeta mapper(ValueMapperMeta meta) {
    return pipeline(
        injector("src", "code", "String", "n", "Integer"), transform("map", "ValueMapper", meta));
  }

  private static ValueMapperMeta meta(
      String field, String target, String nonMatch, Values... values) {
    ValueMapperMeta meta = new ValueMapperMeta();
    meta.setFieldToUse(field);
    meta.setTargetField(target);
    meta.setNonMatchDefault(nonMatch);
    for (Values value : values) {
      meta.getValues().add(value);
    }
    return meta;
  }

  @Test
  void inPlaceKeepingTheOriginal() throws Exception {
    assertSameRows(
        mapper(
            meta(
                "code",
                null,
                null,
                new Values("A", "alpha"),
                new Values("B", "beta"),
                new Values("A", "again"))),
        "map",
        new SparkValueMapperHandler(),
        rows(INPUT, 36, 4, SparkValueMapperHandlerTest::row));
  }

  @Test
  void aNewFieldWithADefault() throws Exception {
    assertSameRows(
        mapper(meta("code", "label", "unknown", new Values("A", "alpha"), new Values("C", ""))),
        "map",
        new SparkValueMapperHandler(),
        rows(INPUT, 36, 4, SparkValueMapperHandlerTest::row));
  }

  @Test
  void integersWithAnEmptySourceMapping() throws Exception {
    assertSameRows(
        mapper(
            meta(
                "n",
                "word",
                null,
                new Values("1", "one"),
                new Values("2", "two"),
                new Values("", "none"))),
        "map",
        new SparkValueMapperHandler(),
        rows(INPUT, 36, 4, SparkValueMapperHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Value mapper",
        mapper(
            meta(
                "code",
                "label",
                "unknown",
                new Values("A", "alpha"),
                new Values("B", "beta"),
                new Values("C", "gamma"))),
        "map",
        new SparkValueMapperHandler(),
        rows(INPUT, 2_000_000, 4, SparkValueMapperHandlerTest::row),
        in ->
            in.withColumn(
                "label",
                when(col("code").equalTo("A"), "alpha")
                    .when(col("code").equalTo("B"), "beta")
                    .when(col("code").equalTo("C"), "gamma")
                    .otherwise("unknown")));
  }

  private static PipelineMeta trimmedCode(ValueMapperMeta meta) {
    return pipeline(
        injector(
            "src",
            row -> row.searchValueMeta("code").setTrimType(IValueMeta.TRIM_TYPE_BOTH),
            "id",
            "Integer",
            "code",
            "String"),
        transform("map", "ValueMapper", meta));
  }

  @Test
  void aTrimmedSourceComparesItsValues() throws Exception {
    // Hop looks the value up as it is, not as the field's trimmed text
    assertSameRows(
        trimmedCode(meta("code", "label", null, new Values(" A", "x"), new Values("B", "y"))),
        "map",
        new SparkValueMapperHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("code", DataTypes.StringType, true),
            new Object[] {1L, " A"},
            new Object[] {2L, "B"},
            new Object[] {3L, " B "},
            new Object[] {4L, "A"}));
  }

  @Test
  void keepingATrimmedOriginalLeftToHop() throws Exception {
    ValueMapperMeta meta = meta("code", "label", null, new Values("B", "y"));
    meta.setKeepOriginalValueOnNonMatch(true);
    PipelineMeta pipelineMeta = trimmedCode(meta);
    assertFalse(
        new SparkValueMapperHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("map"), new Variables()));
  }

  @Test
  void inPlaceIntoAnotherTypeLeftToHop() throws Exception {
    // The field keeps its type and Hop puts the target type's values in it
    ValueMapperMeta meta = meta("code", null, null, new Values("A", "1"));
    meta.setTargetType("Integer");
    PipelineMeta pipelineMeta =
        pipeline(
            injector("src", "id", "Integer", "code", "String"),
            transform("map", "ValueMapper", meta));
    assertFalse(
        new SparkValueMapperHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("map"), new Variables()));
  }

  @Test
  void datesToTheMillisecond() throws Exception {
    Timestamp micros = new Timestamp(1_700_000_000_000L);
    micros.setNanos(500_000);
    assertSameRows(
        pipeline(
            injector("src", "id", "Integer", "day", "Date"),
            transform(
                "map",
                "ValueMapper",
                // In place: a date passed on as it is keeps its microseconds on Spark
                meta("day", null, "other", new Values("2023/11/14 22:13:20.000", "x")))),
        "map",
        new SparkValueMapperHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("day", DataTypes.TimestampType, true),
            new Object[] {1L, micros},
            new Object[] {2L, new Timestamp(1_700_000_000_000L)},
            new Object[] {3L, new Timestamp(1_700_000_000_001L)}));
  }
}
