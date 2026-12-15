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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.sha2;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Map;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.checksum.CheckSumMeta;
import org.apache.hop.pipeline.transforms.checksum.Field;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Add a checksum with Spark's hash functions gives Hop's checksums for every type and result. */
class SparkCheckSumHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("text", DataTypes.StringType, true)
          .add("n", DataTypes.LongType, true)
          .add("flag", DataTypes.BooleanType, true);

  private static Object[] row(long i) {
    return new Object[] {
      i,
      i % 4 == 0 ? null : i % 4 == 1 ? "" : "téxt " + i,
      i % 3 == 0 ? null : i - 10,
      i % 5 == 0 ? null : i % 2 == 0
    };
  }

  private static PipelineMeta checksum(
      CheckSumMeta.CheckSumType type,
      CheckSumMeta.ResultType resultType,
      String separator,
      String prefix,
      String suffix,
      String... fields) {
    CheckSumMeta meta = new CheckSumMeta();
    meta.setCheckSumType(type);
    meta.setResultType(resultType);
    meta.setResultFieldName("sum");
    meta.setSeparator(separator);
    meta.setPrefix(prefix);
    meta.setSuffix(suffix);
    for (String field : fields) {
      meta.getFields().add(new Field(field));
    }
    return pipeline(
        injector("src", "id", "Integer", "text", "String", "n", "Integer", "flag", "Boolean"),
        transform("checksum", "CheckSum", meta));
  }

  @Test
  void everyTypeAndResultAsHop() throws Exception {
    for (CheckSumMeta.CheckSumType type :
        new CheckSumMeta.CheckSumType[] {
          CheckSumMeta.CheckSumType.CRC32,
          CheckSumMeta.CheckSumType.MD5,
          CheckSumMeta.CheckSumType.SHA1,
          CheckSumMeta.CheckSumType.SHA256,
          CheckSumMeta.CheckSumType.SHA384,
          CheckSumMeta.CheckSumType.SHA512
        }) {
      for (CheckSumMeta.ResultType resultType : CheckSumMeta.ResultType.values()) {
        assertSameRows(
            checksum(type, resultType, "|", null, null, "text", "n", "flag"),
            "checksum",
            new SparkCheckSumHandler(),
            rows(INPUT, 30, 2, SparkCheckSumHandlerTest::row));
      }
    }
  }

  @Test
  void allFieldsPrefixAndSuffixAsHop() throws Exception {
    assertSameRows(
        checksum(
            CheckSumMeta.CheckSumType.MD5, CheckSumMeta.ResultType.HEXADECIMAL, null, "<", ">"),
        "checksum",
        new SparkCheckSumHandler(),
        rows(INPUT, 30, 2, SparkCheckSumHandlerTest::row));
    assertSameRows(
        checksum(
            CheckSumMeta.CheckSumType.CRC32, CheckSumMeta.ResultType.STRING, ";", "p", null, "n"),
        "checksum",
        new SparkCheckSumHandler(),
        rows(INPUT, 30, 2, SparkCheckSumHandlerTest::row));
  }

  /** Numbers and dates hash as Java's toString of Hop's values. */
  @Test
  void numbersAndDatesAsHop() throws Exception {
    CheckSumMeta meta = new CheckSumMeta();
    meta.setCheckSumType(CheckSumMeta.CheckSumType.SHA256);
    meta.setResultType(CheckSumMeta.ResultType.HEXADECIMAL);
    meta.setResultFieldName("sum");
    meta.setSeparator(",");
    assertSameRows(
        pipeline(
            injector(
                "src", "d", "Number", "big", "BigNumber", "day", "Date", "moment", "Timestamp"),
            transform("checksum", "CheckSum", meta)),
        "checksum",
        new SparkCheckSumHandler(),
        rows(
            new StructType()
                .add("d", DataTypes.DoubleType, true)
                .add("big", DataTypes.createDecimalType(38, 18), true)
                .add("day", DataTypes.TimestampType, true)
                .add("moment", DataTypes.TimestampType, true),
            30,
            2,
            i -> {
              double[] ds = {1.5, -0.0, 1e20, 0.1 + 0.2, Double.NaN, 3};
              java.sql.Timestamp moment = new java.sql.Timestamp(1_700_000_000_123L + i * 999);
              moment.setNanos(moment.getNanos() + (int) (i * 1000));
              return new Object[] {
                i % 7 == 6 ? null : ds[(int) (i % ds.length)],
                i % 5 == 4 ? null : new java.math.BigDecimal(i - 9).movePointLeft(3).setScale(18),
                i % 4 == 3 ? null : new java.sql.Timestamp(1_600_000_000_000L - i * 86_400_000L),
                moment
              };
            }));
  }

  /** Hop hashes the trimmed value of a field with a trim type. */
  @Test
  void aFieldWithATrimTypeHashesTrimmedAsHop() throws Exception {
    String[] texts = {"a", " a", "a ", "\t a b\u00a0", "  ", "", null};
    for (int trimType :
        new int[] {
          IValueMeta.TRIM_TYPE_LEFT, IValueMeta.TRIM_TYPE_RIGHT, IValueMeta.TRIM_TYPE_BOTH
        }) {
      for (CheckSumMeta.CheckSumType type :
          new CheckSumMeta.CheckSumType[] {
            CheckSumMeta.CheckSumType.CRC32, CheckSumMeta.CheckSumType.SHA256
          }) {
        CheckSumMeta meta = new CheckSumMeta();
        meta.setCheckSumType(type);
        meta.setResultType(CheckSumMeta.ResultType.HEXADECIMAL);
        meta.setResultFieldName("sum");
        meta.setSeparator("|");
        assertSameRowsFromInputs(
            pipeline(
                injector(
                    "src",
                    fields -> fields.getValueMeta(0).setTrimType(trimType),
                    "text",
                    "String",
                    "other",
                    "String"),
                transform("checksum", "CheckSum", meta)),
            "checksum",
            new SparkCheckSumHandler(),
            Map.of(
                "src",
                rows(
                    new StructType()
                        .add("text", DataTypes.StringType, true)
                        .add("other", DataTypes.StringType, true),
                    14,
                    1,
                    i -> new Object[] {texts[(int) (i % 7)], i < 7 ? " x " : null})),
            true);
      }
    }
  }

  @Test
  void benchmarkNumbers() throws Exception {
    CheckSumMeta meta = new CheckSumMeta();
    meta.setCheckSumType(CheckSumMeta.CheckSumType.MD5);
    meta.setResultType(CheckSumMeta.ResultType.HEXADECIMAL);
    meta.setResultFieldName("sum");
    meta.setSeparator(",");
    meta.getFields().add(new Field("id"));
    meta.getFields().add(new Field("d"));
    bench(
        "Add a checksum, numbers",
        pipeline(
            injector("src", "id", "Integer", "d", "Number"),
            transform("checksum", "CheckSum", meta)),
        "checksum",
        new SparkCheckSumHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("d", DataTypes.DoubleType, true),
            2_000_000,
            4,
            i -> new Object[] {i, i * 0.37}),
        in ->
            in.withColumn(
                "sum",
                org.apache.spark.sql.functions.md5(
                    org.apache.spark.sql.functions.concat_ws(
                        ",", in.col("id").cast("string"), in.col("d").cast("string")))));
  }

  @Test
  void adlerRunsAsHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta =
        checksum(
            CheckSumMeta.CheckSumType.ADLER32,
            CheckSumMeta.ResultType.STRING,
            null,
            null,
            null,
            "n");
    assertFalse(
        new SparkCheckSumHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("checksum"), new Variables()));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Add a checksum (SHA-256)",
        checksum(
            CheckSumMeta.CheckSumType.SHA256,
            CheckSumMeta.ResultType.HEXADECIMAL,
            "|",
            null,
            null,
            "text",
            "n"),
        "checksum",
        new SparkCheckSumHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, "text " + i, i * 7, i % 2 == 0}),
        in -> in.withColumn("checksum", sha2(concat_ws("|", col("text"), col("n")), 256)));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(
                checksum(
                    CheckSumMeta.CheckSumType.SHA256,
                    CheckSumMeta.ResultType.HEXADECIMAL,
                    "|",
                    null,
                    null,
                    "text",
                    "n",
                    "flag"),
                "checksum"),
            "checksum",
            new SparkCheckSumHandler(),
            rows(INPUT, 30, 2, SparkCheckSumHandlerTest::row)));
  }
}
