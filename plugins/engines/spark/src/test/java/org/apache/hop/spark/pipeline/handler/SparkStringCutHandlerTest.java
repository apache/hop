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
import static org.apache.spark.sql.functions.substring;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.stringcut.StringCutField;
import org.apache.hop.pipeline.transforms.stringcut.StringCutMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** String cut as Spark expressions gives Hop's strings for every kind of position. */
class SparkStringCutHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, false).add("text", DataTypes.StringType, true);

  private static final int[] POSITIONS = {-12, -5, -3, -1, 0, 1, 3, 5, 12};

  /** Strings of 0 to 11 characters, and nulls. */
  private static Object[] row(long i) {
    int length = (int) (i % 13) - 1;
    return new Object[] {i, length < 0 ? null : "abcdefghijk".substring(0, length)};
  }

  private static PipelineMeta cuts() {
    StringCutMeta meta = new StringCutMeta();
    for (int from : POSITIONS) {
      for (int to : POSITIONS) {
        StringCutField field = new StringCutField();
        field.setFieldInStream("text");
        field.setFieldOutStream("cut_" + from + "_" + to);
        field.setCutFrom(Integer.toString(from));
        field.setCutTo(Integer.toString(to));
        meta.getFields().add(field);
      }
    }
    StringCutField inPlace = new StringCutField();
    inPlace.setFieldInStream("text");
    inPlace.setCutFrom("1");
    inPlace.setCutTo("4");
    meta.getFields().add(inPlace);
    return pipeline(
        injector("src", "id", "Integer", "text", "String"), transform("cut", "StringCut", meta));
  }

  @Test
  void everyPositionAsHop() throws Exception {
    assertSameRows(
        cuts(),
        "cut",
        new SparkStringCutHandler(),
        rows(INPUT, 26, 2, SparkStringCutHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    StringCutMeta meta = new StringCutMeta();
    StringCutField field = new StringCutField();
    field.setFieldInStream("text");
    field.setFieldOutStream("part");
    field.setCutFrom("2");
    field.setCutTo("6");
    meta.getFields().add(field);
    bench(
        "String cut",
        pipeline(
            injector("src", "id", "Integer", "text", "String"),
            transform("cut", "StringCut", meta)),
        "cut",
        new SparkStringCutHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, "value-" + i}),
        in -> in.withColumn("part", substring(col("text"), 3, 4)));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(cuts(), "cut"),
            "cut",
            new SparkStringCutHandler(),
            rows(INPUT, 26, 2, SparkStringCutHandlerTest::row)));
  }

  @Test
  void charactersOutsideTheBasicPlane() throws Exception {
    // Hop cuts UTF-16 chars: a cut through an emoji keeps half of it
    for (String[] fromTo : new String[][] {{"0", "3"}, {"2", "3"}, {"-2", "0"}}) {
      StringCutMeta meta = new StringCutMeta();
      StringCutField field = new StringCutField();
      field.setFieldInStream("text");
      field.setFieldOutStream("out");
      field.setCutFrom(fromTo[0]);
      field.setCutTo(fromTo[1]);
      meta.getFields().add(field);
      assertSameRows(
          pipeline(
              injector("src", "id", "Integer", "text", "String"),
              transform("cut", "StringCut", meta)),
          "cut",
          new SparkStringCutHandler(),
          rows(
              new StructType()
                  .add("id", DataTypes.LongType, true)
                  .add("text", DataTypes.StringType, true),
              new Object[] {0L, "\uD83D\uDE00abcdef"},
              new Object[] {1L, "\uD83D\uDE00"},
              new Object[] {2L, "ab\uD83D\uDE00cd"},
              new Object[] {3L, "abcdef"},
              new Object[] {4L, null}));
    }
  }
}
