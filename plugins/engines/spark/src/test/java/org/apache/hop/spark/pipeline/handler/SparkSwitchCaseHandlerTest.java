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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseTarget;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Switch / case as Spark filters sends every target Hop's rows. */
class SparkSwitchCaseHandlerTest {

  private static final StructType INPUT =
      new StructType().add("code", DataTypes.StringType, true).add("n", DataTypes.LongType, true);

  private static final List<String> TARGETS = List.of("a", "b", "nulls", "other");

  private static Object[] row(long i) {
    String[] codes = {"A", "B", "C", "", null, "a"};
    return new Object[] {codes[(int) (i % codes.length)], i % 5 == 0 ? null : i % 4};
  }

  private static SwitchCaseTarget target(String value, String target) {
    SwitchCaseTarget caseTarget = new SwitchCaseTarget();
    caseTarget.setCaseValue(value);
    caseTarget.setCaseTargetTransformName(target);
    return caseTarget;
  }

  private static PipelineMeta switchCase(String field, String type, SwitchCaseTarget... targets) {
    return switchCase(fields -> {}, field, type, targets);
  }

  private static PipelineMeta switchCase(
      Consumer<IRowMeta> metadata, String field, String type, SwitchCaseTarget... targets) {
    SwitchCaseMeta meta = new SwitchCaseMeta();
    meta.setFieldName(field);
    meta.setCaseValueType(type);
    meta.setDefaultTargetTransformName("other");
    for (SwitchCaseTarget target : targets) {
      meta.getCaseTargets().add(target);
    }
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta src = injector("src", metadata, "code", "String", "n", "Integer");
    TransformMeta switcher = transform("switch", "SwitchCase", meta);
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(switcher);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, switcher));
    for (String name : TARGETS) {
      TransformMeta to = transform(name, "Dummy", new DummyMeta());
      pipelineMeta.addTransform(to);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(switcher, to));
    }
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    return pipelineMeta;
  }

  private static Map<String, Dataset<Row>> run(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler, Dataset<Row> input)
      throws Exception {
    TransformMeta switcher = pipelineMeta.findTransform("switch");
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(
            new Variables(), pipelineMeta.findTransform("src"), switcher, null);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    handler.handleTransform(
        LogChannel.GENERAL,
        new Variables(),
        "spark",
        new SparkPipelineRunConfiguration(),
        new MemoryMetadataProvider(),
        "{}",
        pipelineMeta,
        switcher,
        datasets,
        NativeTransformHarness.spark(),
        rowMeta,
        List.of(pipelineMeta.findTransform("src")),
        input);
    return datasets;
  }

  /** Every target gets the rows the local engine sends it, from the native handler. */
  private static void assertSameRows(PipelineMeta pipelineMeta) throws Exception {
    assertTrue(
        new SparkSwitchCaseHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("switch"), new Variables()));
    assertSameRows(pipelineMeta, new SparkSwitchCaseHandler());
  }

  /** Every target gets the rows the local engine sends it, from the given handler. */
  private static void assertSameRows(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler) throws Exception {
    assertSameRows(pipelineMeta, handler, SparkSwitchCaseHandlerTest::row);
  }

  private static void assertSameRows(
      PipelineMeta pipelineMeta,
      ISparkPipelineTransformHandler handler,
      NativeTransformHarness.RowMaker maker)
      throws Exception {
    List<Object[]> injected = new ArrayList<>();
    for (long i = 0; i < 60; i++) {
      injected.add(maker.row(i));
    }
    Map<String, List<String>> local =
        NativeTransformHarness.localRows(pipelineMeta, injected, TARGETS);
    Map<String, Dataset<Row>> spark = run(pipelineMeta, handler, rows(INPUT, 60, 4, maker));
    for (String target : TARGETS) {
      Dataset<Row> rows = spark.get(HopSparkUtil.createTargetTupleId("switch", target));
      List<String> expected = new ArrayList<>(local.get(target));
      List<String> actual =
          rows == null
              ? new ArrayList<>()
              : new ArrayList<>(NativeTransformHarness.text(rows.collectAsList()));
      Collections.sort(expected);
      Collections.sort(actual);
      assertEquals(expected, actual, "rows to " + target);
    }
  }

  /** Every target reads the input: the transforms before the switch still run once. */
  @Test
  void readsItsInputOnceForAllTargets() throws Exception {
    PipelineMeta pipelineMeta =
        switchCase("code", "String", target("A", "a"), target("B", "b"), target("", "nulls"));
    assertReadsOnce(
        "every target",
        rows(INPUT, 1000, 4, SparkSwitchCaseHandlerTest::row),
        input -> {
          Map<String, Dataset<Row>> targets = new HashMap<>();
          run(pipelineMeta, new SparkSwitchCaseHandler(), input)
              .forEach(
                  (id, rows) -> {
                    if (!"switch".equals(id)) {
                      targets.put(id, rows);
                    }
                  });
          assertEquals(TARGETS.size(), targets.size(), "targets");
          return targets;
        });
  }

  /**
   * Hop's own transform on Spark, as it runs with "Use contains" or a case value that needs a
   * conversion: a target with several case values gets all their rows.
   */
  @Test
  void hopTransformSendsATargetWithSeveralValuesAllItsRows() throws Exception {
    NativeTransformHarness.spark();
    assertSameRows(
        switchCase("n", "Integer", target("1", "a"), target("2", "b"), target("3", "b")),
        new SparkGenericTransformHandler());
    assertSameRows(
        switchCase(
            "code",
            "String",
            target("A", "a"),
            target("B", "b"),
            target("A", "b"),
            target("", "nulls")),
        new SparkGenericTransformHandler());
  }

  @Test
  void stringsWithAValueToTwoTargetsAndANullCase() throws Exception {
    NativeTransformHarness.spark();
    assertSameRows(
        switchCase(
            "code",
            "String",
            target("A", "a"),
            target("B", "b"),
            target("A", "b"),
            target("", "nulls")));
  }

  @Test
  void integersWithoutANullCase() throws Exception {
    NativeTransformHarness.spark();
    assertSameRows(
        switchCase("n", "Integer", target("1", "a"), target("2", "b"), target("3", "b")));
  }

  /** "A" and "B" with blanks around them, and values that are empty once they are trimmed. */
  private static Object[] blanks(long i) {
    String[] codes = {"A", " A", "A ", "\tB", "B\u00a0", "  ", "", null, " A B ", "AB"};
    return new Object[] {codes[(int) (i % codes.length)], i};
  }

  /** Hop looks up the trimmed value of a field with a trim type: blanks are null then. */
  @Test
  void aFieldWithATrimTypeIsLookedUpTrimmedAsHop() throws Exception {
    NativeTransformHarness.spark();
    for (int trimType :
        new int[] {
          IValueMeta.TRIM_TYPE_LEFT, IValueMeta.TRIM_TYPE_RIGHT, IValueMeta.TRIM_TYPE_BOTH
        }) {
      PipelineMeta pipelineMeta =
          switchCase(
              fields -> fields.getValueMeta(0).setTrimType(trimType),
              "code",
              "String",
              target("A", "a"),
              target("B", "b"),
              target("", "nulls"));
      assertTrue(
          new SparkSwitchCaseHandler()
              .accepts(pipelineMeta, pipelineMeta.findTransform("switch"), new Variables()));
      assertSameRows(
          pipelineMeta, new SparkSwitchCaseHandler(), SparkSwitchCaseHandlerTest::blanks);
    }
  }

  /** After a Text file output that pads its fields Hop's transform looks up the padded value. */
  @Test
  void aPaddedFieldRunsAsHop() throws Exception {
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta =
        switchCase(
            fields -> {
              fields.getValueMeta(0).setLength(2);
              fields.getValueMeta(0).setOutputPaddingEnabled(true);
            },
            "code",
            "String",
            target("A ", "a"),
            target("AB", "b"),
            target("", "nulls"));
    assertFalse(
        new SparkSwitchCaseHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("switch"), new Variables()));
    assertSameRows(
        pipelineMeta, new SparkGenericTransformHandler(), SparkSwitchCaseHandlerTest::blanks);
  }

  @Test
  void benchmark() throws Exception {
    if (!NativeTransformHarness.benchmarking()) {
      return;
    }
    NativeTransformHarness.spark();
    PipelineMeta pipelineMeta =
        switchCase("code", "String", target("A", "a"), target("B", "b"), target("", "nulls"));
    Dataset<Row> input =
        rows(INPUT, 2_000_000, 4, SparkSwitchCaseHandlerTest::row)
            .persist(org.apache.spark.storage.StorageLevel.MEMORY_ONLY());
    input.count();
    long[] median = new long[2];
    ISparkPipelineTransformHandler[] handlers = {
      new SparkGenericTransformHandler(), new SparkSwitchCaseHandler()
    };
    for (int h = 0; h < 2; h++) {
      List<Long> times = new ArrayList<>();
      for (int r = 0; r < 4; r++) {
        long t0 = System.nanoTime();
        Map<String, Dataset<Row>> out = run(pipelineMeta, handlers[h], input);
        // As the converter does: the output several hops read is computed once
        Dataset<Row> shared = out.get(HopSparkUtil.createSharedOutputId("switch"));
        if (shared != null) {
          shared.persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK());
        }
        for (String target : TARGETS) {
          Dataset<Row> rows = out.get(HopSparkUtil.createTargetTupleId("switch", target));
          if (rows != null) {
            rows.write().format("noop").mode("overwrite").save();
          }
        }
        if (shared != null) {
          shared.unpersist();
        }
        if (r > 0) {
          times.add((System.nanoTime() - t0) / 1_000_000);
        }
      }
      Collections.sort(times);
      median[h] = times.get(1);
    }
    System.out.printf(
        "BENCH %-28s 2,000,000 rows  Hop %6d ms  native %6d ms  (%.1fx)%n",
        "Switch / case", median[0], median[1], (double) median[0] / median[1]);
  }
}
