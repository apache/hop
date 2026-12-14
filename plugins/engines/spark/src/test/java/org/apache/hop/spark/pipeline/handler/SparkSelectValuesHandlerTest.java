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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.run;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.selectvalues.DeleteField;
import org.apache.hop.pipeline.transforms.selectvalues.SelectField;
import org.apache.hop.pipeline.transforms.selectvalues.SelectMetadataChange;
import org.apache.hop.pipeline.transforms.selectvalues.SelectValuesMeta;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Select values as a Spark select gives Hop's fields and rows. */
class SparkSelectValuesHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("name", DataTypes.StringType, true)
          .add("zone", DataTypes.StringType, true)
          .add("amount", DataTypes.DoubleType, true);

  private static Object[] row(long i) {
    return new Object[] {i, i % 3 == 0 ? null : "n" + i, "z" + (i % 4), i * 1.25};
  }

  private static SelectField select(String name, String rename) {
    SelectField field = new SelectField();
    field.setName(name);
    field.setRename(rename);
    return field;
  }

  private static PipelineMeta selectValues(SelectValuesMeta meta) {
    return pipeline(
        injector("src", "id", "Integer", "name", "String", "zone", "String", "amount", "Number"),
        transform("select", "SelectValues", meta));
  }

  @Test
  void selectRenameAndTheRestSorted() throws Exception {
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getSelectFields().add(select("name", "customer"));
    meta.getSelectOption().getSelectFields().add(select("id", null));
    meta.getSelectOption().getSelectFields().add(select("id", "id_again"));
    meta.getSelectOption().setSelectingAndSortingUnspecifiedFields(true);
    assertSameRows(
        selectValues(meta),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 30, 4, SparkSelectValuesHandlerTest::row));
  }

  @Test
  void removeOnly() throws Exception {
    SelectValuesMeta meta = new SelectValuesMeta();
    DeleteField zone = new DeleteField();
    zone.setName("zone");
    meta.getSelectOption().getDeleteName().add(zone);
    assertSameRows(
        selectValues(meta),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 30, 4, SparkSelectValuesHandlerTest::row));
  }

  private static Object[] edge(long i) {
    double[] amounts = {
      0.49999999999999994, 2.5, -2.5, -0.0, Double.NaN, 1e19, -1e19, 4503599627370497.0, 1234.5678
    };
    return new Object[] {
      i % 5 == 0 ? -i * 1_000_003 : i,
      i % 3 == 0 ? null : "n" + i,
      "z" + (i % 4),
      i % 10 == 9 ? null : amounts[(int) (i % amounts.length)]
    };
  }

  private static SelectMetadataChange change(
      String name, String rename, String type, String mask, String decimal, String grouping) {
    SelectMetadataChange change = new SelectMetadataChange();
    change.setName(name);
    change.setRename(rename);
    change.setType(type);
    change.setConversionMask(mask);
    change.setDecimalSymbol(decimal);
    change.setGroupingSymbol(grouping);
    return change;
  }

  private static SelectValuesMeta changes(SelectMetadataChange... changes) {
    SelectValuesMeta meta = new SelectValuesMeta();
    for (SelectMetadataChange change : changes) {
      meta.getSelectOption().getMeta().add(change);
    }
    return meta;
  }

  @Test
  void metadataChangesAsHop() throws Exception {
    // No type change: a rename, a mask, a length
    SelectMetadataChange length = change("zone", "area", "None", null, null, null);
    length.setLength(3);
    assertSameRows(
        selectValues(changes(length, change("amount", null, "Number", "0.00", ",", "."))),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::edge));
    // Between number types, and numbers into text
    assertSameRows(
        selectValues(
            changes(
                change("amount", "rounded", "Integer", null, null, null),
                change("id", "real", "Number", null, null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::edge));
    assertSameRows(
        selectValues(changes(change("id", "big", "BigNumber", null, null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::edge));
    assertSameRows(
        selectValues(
            changes(
                change("amount", "text", "String", "#,##0.000", ",", "."),
                change("id", "id_text", "String", null, null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::edge));
    // A change of a field the select tab renamed
    SelectValuesMeta renamed = changes(change("value", null, "Integer", null, null, null));
    renamed.getSelectOption().getSelectFields().add(select("amount", "value"));
    renamed.getSelectOption().getSelectFields().add(select("id", null));
    assertSameRows(
        selectValues(renamed),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::edge));
  }

  private static final StructType TEXTS =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("number", DataTypes.StringType, true)
          .add("moment", DataTypes.StringType, true)
          .add("day", DataTypes.TimestampType, true);

  private static Object[] text(long i) {
    String[] numbers = {"12,5", "-0,75", "1.234,5", null, "7", "0,125"};
    String[] moments = {"2024-02-29 13:45:00", "1970-01-01 00:00:00", null, "1899-12-31 23:59:59"};
    return new Object[] {
      i,
      numbers[(int) (i % numbers.length)],
      moments[(int) (i % moments.length)],
      i % 6 == 5 ? null : new java.sql.Timestamp(1_700_000_000_123L - (i % 1000) * 86_400_000_000L)
    };
  }

  private static PipelineMeta texts(SelectValuesMeta meta) {
    return pipeline(
        injector("src", "id", "Integer", "number", "String", "moment", "String", "day", "Date"),
        transform("select", "SelectValues", meta));
  }

  /** Conversions without a Spark expression run Hop's own convertData: text, dates, numbers. */
  @Test
  void textAndDateConversionsRunHopsCodeAsHop() throws Exception {
    SelectMetadataChange lenient = change("number", "n", "Number", "#,##0.0#", ",", ".");
    lenient.setLenientStringToNumber(true);
    assertSameRows(
        texts(
            changes(
                lenient,
                change("moment", "m", "Date", "yyyy-MM-dd HH:mm:ss", null, null),
                change("day", "d", "String", "dd/MM/yyyy HH:mm", null, null),
                change("id", "since", "Date", null, null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(TEXTS, 48, 4, SparkSelectValuesHandlerTest::text));
    assertSameRows(
        selectValues(
            changes(
                change("amount", "big", "BigNumber", null, null, null),
                change("id", "pct", "String", "0.0%", null, null))),
        "select",
        new SparkSelectValuesHandler(),
        // Hop can't make a BigNumber of NaN: plain numbers
        rows(INPUT, 45, 4, SparkSelectValuesHandlerTest::row));
  }

  /** A conversion that can fail with an error hop: Hop's transform makes the error rows. */
  @Test
  void hopsConversionWithAnErrorHopRunsAsHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta =
        withErrorHop(
            selectValues(changes(change("name", null, "Integer", null, null, null))), "select");
    assertFalse(
        new SparkSelectValuesHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("select"), new Variables()));
  }

  @Test
  void benchmarkHopsConversions() throws Exception {
    bench(
        "Select values, text into dates and numbers",
        texts(
            changes(
                change("number", "n", "Number", "#,##0.0#", ",", "."),
                change("moment", "m", "Date", "yyyy-MM-dd HH:mm:ss", null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(TEXTS, 2_000_000, 4, SparkSelectValuesHandlerTest::text),
        in ->
            in.withColumn(
                    "n",
                    regexp_replace(regexp_replace(col("number"), "\\.", ""), ",", ".")
                        .try_cast("double"))
                .withColumn("m", to_timestamp(col("moment"), "yyyy-MM-dd HH:mm:ss")));
  }

  @Test
  void benchmarkMetadataChanges() throws Exception {
    bench(
        "Select values, metadata changes",
        selectValues(
            changes(
                change("amount", "rounded", "Integer", null, null, null),
                change("id", "id_text", "String", null, null, null))),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 2_000_000, 4, SparkSelectValuesHandlerTest::row),
        in ->
            in.withColumn("rounded", round(col("amount")).cast("long"))
                .withColumn("id_text", col("id").cast("string"))
                .select("id_text", "name", "zone", "rounded"));
  }

  @Test
  void benchmark() throws Exception {
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getSelectFields().add(select("amount", "value"));
    meta.getSelectOption().getSelectFields().add(select("id", null));
    bench(
        "Select values",
        selectValues(meta),
        "select",
        new SparkSelectValuesHandler(),
        rows(INPUT, 2_000_000, 4, SparkSelectValuesHandlerTest::row),
        in -> in.select(col("amount").as("value"), col("id")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getSelectFields().add(select("name", "customer"));
    meta.getSelectOption().getSelectFields().add(select("id", null));
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(selectValues(meta), "select"),
            "select",
            new SparkSelectValuesHandler(),
            rows(INPUT, 30, 4, SparkSelectValuesHandlerTest::row)));
  }

  private static PipelineMeta selectOn(SelectValuesMeta meta) {
    return pipeline(
        injector("src", "id", "Integer", "amount", "Number", "flag", "Boolean"),
        transform("select", "SelectValues", meta));
  }

  private static final StructType AMOUNTS =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("amount", DataTypes.DoubleType, true)
          .add("flag", DataTypes.BooleanType, true);

  @Test
  void aTypeLeftBlankGivesHopsText() throws Exception {
    // Hop makes the field type None, holding the text getString gives. Hop's transform can't run
    // on Spark with a field of type None, so the rows are checked against Hop's text
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getMeta().add(change("amount", null, "", null, null, null));
    meta.getSelectOption().getMeta().add(change("flag", null, "", null, null, null));
    List<Row> rows =
        run(
                selectOn(meta),
                "select",
                new SparkSelectValuesHandler(),
                rows(AMOUNTS, new Object[] {1L, 1.0E7, true}, new Object[] {2L, null, false}),
                new Variables())
            .orderBy("id")
            .collectAsList();
    assertEquals(new ValueMetaNumber("amount").getString(1.0E7), rows.get(0).getString(1));
    assertEquals(new ValueMetaBoolean("flag").getString(true), rows.get(0).getString(2));
    assertNull(rows.get(1).get(1));
    assertEquals(new ValueMetaBoolean("flag").getString(false), rows.get(1).getString(2));
  }

  @Test
  void aChangeNamedInAnotherCase() throws Exception {
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getMeta().add(change("AMOUNT", null, "Integer", null, null, null));
    assertSameRows(
        selectOn(meta),
        "select",
        new SparkSelectValuesHandler(),
        rows(AMOUNTS, new Object[] {1L, 1.6, true}, new Object[] {2L, 2.4, false}));
  }

  @Test
  void aRenameHopRenamesAgainLeftToHop() throws Exception {
    // id renamed to amount, then the unspecified amount: Hop calls it amount_1
    SelectValuesMeta meta = new SelectValuesMeta();
    meta.getSelectOption().getSelectFields().add(select("id", "amount"));
    meta.getSelectOption().setSelectingAndSortingUnspecifiedFields(true);
    assertSameRowsLeftToHop(
        selectOn(meta),
        "select",
        new SparkSelectValuesHandler(),
        rows(AMOUNTS, new Object[] {1L, 1.5, true}, new Object[] {2L, 2.5, false}));
  }

  @Test
  void settingsHopStopsOnLeftToHop() throws Exception {
    SelectValuesMeta twice = new SelectValuesMeta();
    twice.getSelectOption().getMeta().add(change("amount", null, "Integer", null, null, null));
    twice.getSelectOption().getMeta().add(change("amount", null, "String", null, null, null));
    for (SelectValuesMeta meta : List.of(twice, new SelectValuesMeta())) {
      PipelineMeta pipelineMeta = selectOn(meta);
      assertFalse(
          new SparkSelectValuesHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("select"), new Variables()));
    }
  }
}
