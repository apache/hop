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
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.expr;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.math.BigDecimal;
import java.util.List;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.concatfields.ConcatField;
import org.apache.hop.pipeline.transforms.concatfields.ConcatFieldsMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.pipeline.transforms.selectvalues.SelectMetadataChange;
import org.apache.hop.pipeline.transforms.selectvalues.SelectValuesMeta;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Concat fields as Spark's concat_ws gives Hop's strings: null strings, trims, skips, enclosures.
 */
class SparkConcatFieldsHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("a", DataTypes.StringType, true)
          .add("b", DataTypes.StringType, true)
          .add("n", DataTypes.LongType, true);

  private static final String[] TEXTS = {null, "", "  x ", "y", " \t z\u00a0", "with;sep"};

  private static Object[] row(long i) {
    return new Object[] {
      i,
      TEXTS[(int) (i % TEXTS.length)],
      TEXTS[(int) ((i / 2) % TEXTS.length)],
      i % 7 == 0 ? null : (i - 20) * 1001
    };
  }

  private static PipelineMeta concat(ConcatFieldsMeta meta, String nType) {
    return pipeline(
        injector("src", "id", "Integer", "a", "String", "b", "String", "n", nType),
        transform("concat", "ConcatFields", meta));
  }

  private static ConcatField field(String name, String nullString, String trimType) {
    ConcatField field = new ConcatField();
    field.setName(name);
    field.setNullString(nullString);
    field.setTrimType(trimType);
    return field;
  }

  private static final StructType NUMBERS =
      new StructType()
          .add("id", DataTypes.LongType, false)
          .add("d", DataTypes.DoubleType, true)
          .add("i", DataTypes.LongType, true)
          .add("big", DataTypes.createDecimalType(38, 18), true);

  private static Object[] number(long i) {
    double[] ds = {
      0.0,
      -0.0,
      1.5,
      -2.25,
      1234567.891,
      1e-7,
      1e20,
      0.1 + 0.2,
      Double.NaN,
      Double.POSITIVE_INFINITY,
      Double.NEGATIVE_INFINITY,
      2.5,
      3.5,
      -0.125
    };
    long[] is = {0, -5, 123456, 7, -1234567, 42};
    String[] bigs = {"0", "-1.5", "12345.678901234567890123", "1E-10", "-0.000001"};
    return new Object[] {
      i,
      i % 15 == 14 ? null : ds[(int) (i % ds.length)],
      i % 11 == 10 ? null : is[(int) (i % is.length)],
      i % 13 == 12 ? null : new BigDecimal(bigs[(int) (i % bigs.length)]).setScale(18)
    };
  }

  /** src (with lengths and precisions) -> select (masks and symbols only) -> concat everything. */
  private static PipelineMeta numbers(
      int dLength, int dPrecision, int iLength, SelectMetadataChange... changes) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("id", "Integer", "-1", "-1"));
    injector
        .getInjectorFields()
        .add(new InjectorField("d", "Number", "" + dLength, "" + dPrecision));
    injector.getInjectorFields().add(new InjectorField("i", "Integer", "" + iLength, "-1"));
    injector.getInjectorFields().add(new InjectorField("big", "BigNumber", "-1", "-1"));
    TransformMeta src = transform("src", "Injector", injector);
    SelectValuesMeta select = new SelectValuesMeta();
    for (SelectMetadataChange change : changes) {
      select.getSelectOption().getMeta().add(change);
    }
    TransformMeta selectMeta = transform("select", "SelectValues", select);
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator("|");
    meta.getExtraFields().setTargetFieldName("all");
    TransformMeta concat = transform("concat", "ConcatFields", meta);
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta t : List.of(src, selectMeta, concat)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, selectMeta));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(selectMeta, concat));
    return pipelineMeta;
  }

  private static SelectMetadataChange mask(
      String name, String type, String mask, String decimal, String grouping) {
    SelectMetadataChange change = new SelectMetadataChange();
    change.setName(name);
    change.setType(type);
    change.setConversionMask(mask);
    change.setDecimalSymbol(decimal);
    change.setGroupingSymbol(grouping);
    return change;
  }

  @Test
  void numbersAsHop() throws Exception {
    // Hop's default masks
    assertSameRows(
        numbers(-1, -1, -1),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(NUMBERS, 70, 3, SparkConcatFieldsHandlerTest::number));
    // The masks Hop builds from a length and a precision
    assertSameRows(
        numbers(9, 2, 6),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(NUMBERS, 70, 3, SparkConcatFieldsHandlerTest::number));
    // Masks and symbols of the field
    assertSameRows(
        numbers(
            -1,
            -1,
            -1,
            mask("d", "Number", "#,##0.00", ",", "."),
            mask("i", "Integer", "000000;(000000)", null, null),
            mask("big", "BigNumber", "#,##0.000", null, " ")),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(NUMBERS, 70, 3, SparkConcatFieldsHandlerTest::number));
  }

  /** Masks Spark can't write: Hop's own text, as a Spark function. */
  @Test
  void masksSparkCantWriteAsHop() throws Exception {
    for (String mask : new String[] {"#,##0.00 '%'", "\u00a4#,##0.00", "0.00E0", "#0%"}) {
      assertSameRows(
          numbers(-1, -1, -1, mask("d", "Number", mask, null, null)),
          "concat",
          new SparkConcatFieldsHandler(),
          rows(NUMBERS, 42, 3, SparkConcatFieldsHandlerTest::number));
    }
  }

  @Test
  void allFieldsAsHop() throws Exception {
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator(";");
    meta.getExtraFields().setTargetFieldName("all");
    assertSameRows(
        concat(meta, "Integer"),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(INPUT, 50, 2, SparkConcatFieldsHandlerTest::row));
  }

  @Test
  void nullStringsTrimsSkipsAndEnclosuresAsHop() throws Exception {
    for (boolean skip : new boolean[] {false, true}) {
      for (boolean enclose : new boolean[] {false, true}) {
        ConcatFieldsMeta meta = new ConcatFieldsMeta();
        meta.setSeparator(" | ");
        meta.setEnclosure("'");
        meta.setForceEnclosure(enclose);
        meta.setSkipValueEmpty(skip);
        meta.getOutputFields().add(field("a", "<null>", "none"));
        meta.getOutputFields().add(field("n", null, null));
        meta.getOutputFields().add(field("b", null, null));
        meta.getOutputFields().add(field("a", null, "none"));
        meta.getExtraFields().setTargetFieldName("joined");
        meta.getExtraFields().setRemoveSelectedFields(skip);
        assertSameRows(
            concat(meta, "Integer"),
            "concat",
            new SparkConcatFieldsHandler(),
            rows(INPUT, 60, 3, SparkConcatFieldsHandlerTest::row));
      }
    }
  }

  /** Dates and trims: Hop's own text and Const.trimToType, as a Spark function. */
  @Test
  void datesAndTrimsAsHop() throws Exception {
    for (String trimType : new String[] {"both", "left", "right"}) {
      ConcatFieldsMeta trim = new ConcatFieldsMeta();
      trim.setSeparator("/");
      trim.getOutputFields().add(field("a", "-", trimType));
      trim.getOutputFields().add(field("b", null, "none"));
      trim.getOutputFields().add(field("n", null, trimType));
      trim.getExtraFields().setTargetFieldName("joined");
      assertSameRows(
          concat(trim, "Integer"),
          "concat",
          new SparkConcatFieldsHandler(),
          rows(INPUT, 36, 3, SparkConcatFieldsHandlerTest::row));
    }
    ConcatFieldsMeta date = new ConcatFieldsMeta();
    date.setSeparator(",");
    date.getOutputFields().add(field("a", null, null));
    date.getOutputFields().add(field("n", "never", null));
    date.getExtraFields().setTargetFieldName("joined");
    assertSameRows(
        concat(date, "Date"),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, false)
                .add("a", DataTypes.StringType, true)
                .add("b", DataTypes.StringType, true)
                .add("n", DataTypes.TimestampType, true),
            30,
            3,
            i ->
                new Object[] {
                  i,
                  TEXTS[(int) (i % TEXTS.length)],
                  null,
                  i % 4 == 3
                      ? null
                      : new java.sql.Timestamp(1_700_000_000_123L - i * 7_777_777_777L)
                }));
  }

  @Test
  void benchmarkTrims() throws Exception {
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator(",");
    meta.getOutputFields().add(field("a", null, "both"));
    meta.getOutputFields().add(field("n", null, null));
    meta.getOutputFields().add(field("b", null, "both"));
    meta.getExtraFields().setTargetFieldName("joined");
    bench(
        "Concat fields, trims",
        concat(meta, "Integer"),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, " a" + i + " ", "b" + (i % 100), i * 3}),
        in -> in.withColumn("joined", concat_ws(",", expr("trim(a)"), col("n"), expr("trim(b)"))));
  }

  @Test
  void benchmarkNumbers() throws Exception {
    bench(
        "Concat fields, numbers",
        numbers(-1, -1, -1, mask("d", "Number", "#,##0.00", null, null)),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(NUMBERS, 2_000_000, 4, SparkConcatFieldsHandlerTest::number),
        in ->
            in.withColumn(
                "all",
                concat_ws(
                    "|",
                    col("id").cast("string"),
                    expr("format_number(d, '#,##0.00')"),
                    col("i").cast("string"),
                    expr("format_number(big, '######0.0###################')"))));
  }

  @Test
  void benchmark() throws Exception {
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator(",");
    meta.getOutputFields().add(field("a", null, null));
    meta.getOutputFields().add(field("n", null, null));
    meta.getOutputFields().add(field("b", null, null));
    meta.getExtraFields().setTargetFieldName("joined");
    bench(
        "Concat fields",
        concat(meta, "Integer"),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(INPUT, 2_000_000, 4, i -> new Object[] {i, "a" + i, "b" + (i % 100), i * 3}),
        in -> in.withColumn("joined", concat_ws(",", col("a"), col("n"), col("b"))));
  }

  @Test
  void paddedTextLeftToHop() throws Exception {
    // After a Text file output Hop pads a field's text to its length, or cuts it
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator("|");
    meta.getExtraFields().setTargetFieldName("all");
    meta.getOutputFields().add(field("name", null, null));
    PipelineMeta pipelineMeta =
        pipeline(
            injector(
                "src",
                row -> {
                  IValueMeta name = row.searchValueMeta("name");
                  name.setLength(5);
                  name.setOutputPaddingEnabled(true);
                },
                "id",
                "Integer",
                "name",
                "String"),
            transform("concat", "ConcatFields", meta));
    assertFalse(
        new SparkConcatFieldsHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("concat"), new Variables()));
  }

  @Test
  void aTargetHopRenamesLeftToHop() throws Exception {
    // A target named as an input field becomes name_1
    ConcatFieldsMeta meta = new ConcatFieldsMeta();
    meta.setSeparator("|");
    meta.getExtraFields().setTargetFieldName("NAME");
    meta.getOutputFields().add(field("id", null, null));
    assertSameRowsLeftToHop(
        pipeline(
            injector("src", "id", "Integer", "name", "String"),
            transform("concat", "ConcatFields", meta)),
        "concat",
        new SparkConcatFieldsHandler(),
        rows(
            new StructType()
                .add("id", DataTypes.LongType, true)
                .add("name", DataTypes.StringType, true),
            new Object[] {1L, "ab"},
            new Object[] {2L, null}));
  }
}
