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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.pipeline.transforms.uniquerowsbyhashset.UniqueRowsByHashSetMeta;
import org.apache.hop.pipeline.transforms.uniquerowsbyhashset.UniqueRowsByHashSetMeta.CompareField;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Unique Rows By Hashset over several partitions gives the local engine's rows. */
class SparkUniqueRowsByHashSetHandlerTest {

  private static final int KEYS = 50;
  private static final int ROWS = 400;

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    spark =
        SparkSession.builder()
            .appName("hop-spark-unique-rows-by-hash-set-test")
            .master("local[4]")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.host", "localhost")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.adaptive.enabled", "false")
            .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    if (spark != null) {
      spark.stop();
    }
  }

  /** src -> unique -> out, and unique -(error hop)-> duplicates when rejecting. */
  private static PipelineMeta pipeline(boolean reject) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("key", "String", "-1", "-1"));
    injector.getInjectorFields().add(new InjectorField("n", "Integer", "-1", "-1"));
    TransformMeta src = new TransformMeta("src", injector);
    src.setTransformPluginId("Injector");

    UniqueRowsByHashSetMeta meta = new UniqueRowsByHashSetMeta();
    meta.setCompareFields(new ArrayList<>(List.of(new CompareField("key"))));
    meta.setStoreValues(true);
    meta.setRejectDuplicateRow(reject);
    meta.setErrorDescription("duplicate");
    TransformMeta unique = new TransformMeta("unique", meta);
    unique.setTransformPluginId("UniqueRowsByHashSet");

    TransformMeta out = new TransformMeta("out", new DummyMeta());
    out.setTransformPluginId("Dummy");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(unique);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, unique));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, out));
    if (reject) {
      TransformMeta duplicates = new TransformMeta("duplicates", new DummyMeta());
      duplicates.setTransformPluginId("Dummy");
      pipelineMeta.addTransform(duplicates);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, duplicates));
      TransformErrorMeta errorMeta =
          new TransformErrorMeta(unique, duplicates, "nr_errors", "error_description", null, null);
      errorMeta.setEnabled(true);
      unique.setTransformErrorMeta(errorMeta);
    }
    return pipelineMeta;
  }

  /** key k0..k49 repeating, n = the row number; in that order over 4 partitions. */
  private static Dataset<Row> rows() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("key", DataTypes.StringType, false),
              DataTypes.createStructField("n", DataTypes.LongType, false)
            });
    List<Row> rows = new ArrayList<>();
    for (long n = 0; n < ROWS; n++) {
      rows.add(RowFactory.create("k" + (n % KEYS), n));
    }
    Dataset<Row> dataset = spark.createDataFrame(rows, schema);
    assertTrue(dataset.toJavaRDD().getNumPartitions() > 1);
    return dataset;
  }

  private static Map<String, Dataset<Row>> run(boolean reject) throws Exception {
    PipelineMeta pipelineMeta = pipeline(reject);
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("key"));
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    new SparkUniqueRowsByHashSetHandler(new SparkGenericTransformHandler())
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            new SparkPipelineRunConfiguration(),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            pipelineMeta.findTransform("unique"),
            datasets,
            spark,
            rowMeta,
            List.of(pipelineMeta.findTransform("src")),
            rows());
    return datasets;
  }

  @Test
  void everyKeyOnceTheFirstOfItsRows() throws Exception {
    List<Row> unique = run(false).get("unique").orderBy("n").collectAsList();

    assertEquals(KEYS, unique.size());
    for (int i = 0; i < KEYS; i++) {
      // The first row of key k<i> is row i, as on the local engine
      assertEquals("k" + i, unique.get(i).getString(0));
      assertEquals(i, unique.get(i).getLong(1));
    }
  }

  @Test
  void rejectedDuplicatesGoToTheErrorHop() throws Exception {
    Map<String, Dataset<Row>> datasets = run(true);

    assertEquals(KEYS, datasets.get("unique").count());
    List<Row> duplicates =
        datasets
            .get(HopSparkUtil.createTargetTupleId("unique", "duplicates"))
            .orderBy("n")
            .collectAsList();
    assertEquals(ROWS - KEYS, duplicates.size());
    for (int i = 0; i < duplicates.size(); i++) {
      Row row = duplicates.get(i);
      // Every row after the first of its key, in the order they came in
      assertEquals(KEYS + i, row.getLong(1));
      assertEquals("k" + (row.getLong(1) % KEYS), row.getString(0));
      assertEquals(1L, row.getLong(2));
      assertEquals("duplicate", row.getString(3));
    }
  }

  private static final StructType EDGES =
      new StructType()
          .add("s", DataTypes.StringType, true)
          .add("d", DataTypes.DoubleType, true)
          .add("n", DataTypes.LongType, true);

  /** Keys Hop's equals() keeps apart or together: null and "", -0.0 and 0.0, NaN, case. */
  private static Object[] edge(long i) {
    String[] ss = {null, "", "A", "a", "A", null, ""};
    double[] ds = {0.0, -0.0, Double.NaN, 1.5, Double.NaN, 0.0};
    return new Object[] {
      ss[(int) (i % ss.length)], i % 9 == 8 ? null : ds[(int) (i % ds.length)], i
    };
  }

  /** The rows Unique Rows By Hashset keeps with these compare fields, on Spark and locally. */
  private static void assertAsTheLocalEngine(String... compareFields) throws Exception {
    NativeTransformHarness.spark();
    UniqueRowsByHashSetMeta meta = new UniqueRowsByHashSetMeta();
    List<CompareField> fields = new ArrayList<>();
    for (String name : compareFields) {
      fields.add(new CompareField(name));
    }
    meta.setCompareFields(fields);
    meta.setStoreValues(true);
    PipelineMeta pipelineMeta =
        NativeTransformHarness.pipeline(
            NativeTransformHarness.injector("src", "s", "String", "d", "Number", "n", "Integer"),
            NativeTransformHarness.transform("unique", "UniqueRowsByHashSet", meta));
    TransformMeta out = NativeTransformHarness.transform("out", "Dummy", new DummyMeta());
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(pipelineMeta.findTransform("unique"), out));
    List<Object[]> input = new ArrayList<>();
    for (long i = 0; i < 60; i++) {
      input.add(edge(i));
    }
    List<String> local =
        NativeTransformHarness.localRows(pipelineMeta, input, List.of("out")).get("out");
    List<String> spark =
        NativeTransformHarness.text(
            NativeTransformHarness.runAll(
                    pipelineMeta,
                    "unique",
                    new SparkUniqueRowsByHashSetHandler(new SparkGenericTransformHandler()),
                    NativeTransformHarness.rows(
                        EDGES, 60, 4, SparkUniqueRowsByHashSetHandlerTest::edge),
                    new Variables())
                .get("unique")
                .collectAsList());
    // The kept rows; Spark gives them in the order of the partitions the shuffle made
    assertEquals(
        local.stream().sorted().toList(),
        spark.stream().sorted().toList(),
        String.join(",", compareFields));
  }

  @Test
  void theFirstRowOfEveryKeyAsTheLocalEngine() throws Exception {
    assertAsTheLocalEngine("s");
    assertAsTheLocalEngine("d");
    assertAsTheLocalEngine("s", "d");
    // No compare fields: the whole row
    assertAsTheLocalEngine();
  }
}
