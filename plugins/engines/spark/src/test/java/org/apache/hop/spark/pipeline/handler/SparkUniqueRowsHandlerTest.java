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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertReadsOnce;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.localRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.runAll;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.text;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Unique rows on sorted input gives Hop's rows: the first row of each set, in order, with the
 * count, an empty String equal to null, and case, blanks and padding compared as Hop's transform
 * compares them.
 */
class SparkUniqueRowsHandlerTest {

  private static final StructType INPUT =
      new StructType().add("code", DataTypes.StringType, true).add("id", DataTypes.LongType, true);

  /** Sorted as Hop sorts: null and empty first, then by Java's compareTo. */
  private static final String[] CODES = {
    null, null, "", "A", "A", "B", "a", "a", "a", "b", "c", "c"
  };

  /**
   * Sorted without case, as "case insensitive" expects: equal values of mixed case are adjacent.
   */
  private static final String[] MIXED_CASE_CODES = {
    null, "", "a", "A", "a", "B", "b", "b", "c", "D", "d", "e"
  };

  private static String[] codes(boolean caseInsensitive) {
    return caseInsensitive ? MIXED_CASE_CODES : CODES;
  }

  private static Dataset<Row> input(boolean caseInsensitive) throws Exception {
    String[] codes = codes(caseInsensitive);
    return rows(INPUT, codes.length, 1, i -> new Object[] {codes[(int) i], i});
  }

  private static PipelineMeta unique(boolean count, boolean caseInsensitive) {
    UniqueRowsMeta meta = new UniqueRowsMeta();
    meta.getCompareFields().add(new UniqueField("code", caseInsensitive));
    meta.setCountRows(count);
    meta.setCountField("n");
    return pipeline(
        injector("src", "code", "String", "id", "Integer"), transform("unique", "Unique", meta));
  }

  @Test
  void sortedInputAsHop() throws Exception {
    for (boolean count : new boolean[] {false, true}) {
      for (boolean caseInsensitive : new boolean[] {false, true}) {
        assertSameRows(
            unique(count, caseInsensitive),
            "unique",
            new SparkUniqueRowsHandler(new SparkGenericTransformHandler()),
            input(caseInsensitive));
      }
    }
  }

  /** The rows of codes that are sorted as Hop compares them, which the metadata decides. */
  private static void assertUniqueAsHop(
      Consumer<IRowMeta> metadata, List<UniqueField> compare, String... codes) throws Exception {
    UniqueRowsMeta meta = new UniqueRowsMeta();
    meta.getCompareFields().addAll(compare);
    // Comparing all fields Hop's transform also looks for the count, which these rows don't have
    meta.setCountRows(!compare.isEmpty());
    meta.setCountField("n");
    assertSameRowsFromInputs(
        pipeline(injector("src", metadata, "code", "String"), transform("unique", "Unique", meta)),
        "unique",
        new SparkUniqueRowsHandler(new SparkGenericTransformHandler()),
        Map.of(
            "src",
            rows(
                new StructType().add("code", DataTypes.StringType, true),
                codes.length,
                1,
                i -> new Object[] {codes[(int) i]})),
        true);
  }

  /** The compare field, and no compare field: all fields are compared. */
  private static final List<List<UniqueField>> COMPARED =
      List.of(List.of(new UniqueField("code", false)), List.of());

  /** Hop compares the trimmed values of a field with a trim type. */
  @Test
  void aFieldWithATrimTypeComparesTrimmedAsHop() throws Exception {
    for (List<UniqueField> compare : COMPARED) {
      assertUniqueAsHop(
          fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_LEFT),
          compare,
          null,
          "",
          "  ",
          " ",
          " a",
          "a",
          "a ",
          " a ",
          "b");
      assertUniqueAsHop(
          fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_RIGHT),
          compare,
          null,
          "",
          "  ",
          " ",
          " a",
          " a ",
          "a ",
          "a",
          "b");
      assertUniqueAsHop(
          fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
          compare,
          null,
          "",
          "  ",
          " ",
          " a",
          "a\t",
          "a",
          "\u00a0a",
          "b");
    }
    assertUniqueAsHop(
        fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_BOTH),
        List.of(new UniqueField("code", true)),
        " a",
        "A ",
        "a",
        "B",
        " b");
  }

  /** After a Text file output that pads its fields Hop compares the value padded, or cut. */
  @Test
  void aPaddedFieldComparesPaddedAsHop() throws Exception {
    for (List<UniqueField> compare : COMPARED) {
      assertUniqueAsHop(
          fields -> {
            fields.getValueMeta(0).setLength(2);
            fields.getValueMeta(0).setOutputPaddingEnabled(true);
          },
          compare,
          null,
          "",
          " ",
          "a",
          "a ",
          "abc",
          "ab",
          "abd",
          "b");
    }
  }

  /** Without a compare field the case is that of the fields, as a Sort rows left it. */
  @Test
  void allFieldsWithTheirOwnCaseAsHop() throws Exception {
    assertUniqueAsHop(
        fields -> fields.getValueMeta(0).setCaseInsensitive(true), List.of(), "a", "A", "B", "b");
  }

  private static PipelineMeta rejecting(boolean count, boolean caseInsensitive) {
    PipelineMeta pipelineMeta = unique(count, caseInsensitive);
    UniqueRowsMeta meta = (UniqueRowsMeta) pipelineMeta.findTransform("unique").getTransform();
    meta.setRejectDuplicateRow(true);
    meta.setErrorDescription("a duplicate");
    return withErrorHop(pipelineMeta, "unique");
  }

  /** The pipeline with a Dummy "out" after the transform, for the local engine's rows. */
  private static PipelineMeta withOut(PipelineMeta pipelineMeta) {
    TransformMeta out = transform("out", "Dummy", new DummyMeta());
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(pipelineMeta.findTransform("unique"), out));
    return pipelineMeta;
  }

  /**
   * The rows of Unique rows with an error hop on Spark, by this handler, equal those of Hop's local
   * engine: the output and the duplicates.
   */
  private static void assertAsTheLocalEngine(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler) throws Exception {
    UniqueRowsMeta meta = (UniqueRowsMeta) pipelineMeta.findTransform("unique").getTransform();
    boolean caseInsensitive = meta.getCompareFields().get(0).isCaseInsensitive();
    String[] codes = codes(caseInsensitive);
    List<Object[]> input = new ArrayList<>();
    for (int i = 0; i < codes.length; i++) {
      input.add(new Object[] {codes[i], (long) i});
    }
    Map<String, List<String>> local =
        localRows(withOut(pipelineMeta), input, List.of("out", "errors"));
    Map<String, Dataset<Row>> spark =
        runAll(pipelineMeta, "unique", handler, input(caseInsensitive), new Variables());
    assertEquals(6, local.get("errors").size());
    assertEquals(local.get("out"), text(spark.get("unique").collectAsList()));
    assertEquals(
        local.get("errors"),
        text(spark.get(HopSparkUtil.createTargetTupleId("unique", "errors")).collectAsList()));
  }

  @Test
  void rejectedDuplicatesGoToTheErrorHopAsHop() throws Exception {
    PipelineMeta pipelineMeta = rejecting(false, false);
    assertTrue(
        new SparkUniqueRowsHandler(new SparkGenericTransformHandler())
            .accepts(pipelineMeta, pipelineMeta.findTransform("unique"), new Variables()));
    assertAsTheLocalEngine(
        pipelineMeta, new SparkUniqueRowsHandler(new SparkGenericTransformHandler()));
  }

  /** The output and the duplicates come from one run of the transforms before this one. */
  @Test
  void readsItsInputOnce() throws Exception {
    for (boolean reject : new boolean[] {false, true}) {
      for (boolean count : new boolean[] {false, true}) {
        assertReadsOnce(
            "reject duplicates " + reject + ", count " + count,
            rows(INPUT, 1000, 4, i -> new Object[] {String.format("%03d", i / 3), i}),
            input ->
                runAll(
                    reject ? rejecting(count, false) : unique(count, false),
                    "unique",
                    new SparkUniqueRowsHandler(new SparkGenericTransformHandler()),
                    input,
                    new Variables()));
      }
    }
  }

  /** A duplicate carries the count of its set so far, after the input fields. */
  @Test
  void rejectedDuplicatesWithACountAsHop() throws Exception {
    // Hop's plugins, for the fields
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta = rejecting(true, false);
    assertTrue(
        new SparkUniqueRowsHandler(new SparkGenericTransformHandler())
            .accepts(pipelineMeta, pipelineMeta.findTransform("unique"), new Variables()));
    assertEquals(
        List.of(
            "code", "id", "n", "nr_errors", "error_descriptions", "error_fields", "error_codes"),
        List.of(
            pipelineMeta
                .getTransformFields(
                    new Variables(),
                    pipelineMeta.findTransform("unique"),
                    pipelineMeta.findTransform("errors"),
                    null)
                .getFieldNames()));
    assertAsTheLocalEngine(
        pipelineMeta, new SparkUniqueRowsHandler(new SparkGenericTransformHandler()));
  }

  /** Values that only differ in case are duplicates when the field compares case insensitive. */
  @Test
  void rejectedDuplicatesWithoutCaseAsHop() throws Exception {
    for (boolean count : new boolean[] {false, true}) {
      assertAsTheLocalEngine(
          rejecting(count, true), new SparkUniqueRowsHandler(new SparkGenericTransformHandler()));
    }
  }

  /**
   * With a limit on the number of errors Hop's own transform rejects the duplicates, after Spark
   * brought the rows of a key together. It runs in the single-threaded executor, which ends a batch
   * after every row: the transform keeps its set.
   */
  @Test
  void hopsTransformWithAnErrorLimitAsTheLocalEngine() throws Exception {
    for (boolean count : new boolean[] {false, true}) {
      for (boolean caseInsensitive : new boolean[] {false, true}) {
        PipelineMeta pipelineMeta = rejecting(count, caseInsensitive);
        pipelineMeta.findTransform("unique").getTransformErrorMeta().setMaxErrors("100");
        SparkUniqueRowsHandler handler =
            new SparkUniqueRowsHandler(new SparkGenericTransformHandler());
        assertEquals(
            SparkTransformPlan.Kind.HOP,
            handler
                .plan(pipelineMeta, pipelineMeta.findTransform("unique"), new Variables())
                .kind());
        assertAsTheLocalEngine(pipelineMeta, handler);
      }
    }
  }
}
