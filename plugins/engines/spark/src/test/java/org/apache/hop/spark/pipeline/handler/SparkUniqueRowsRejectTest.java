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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Unique rows that rejects its duplicates to an error hop, over several partitions: the first row
 * of every key is the output, every other row of it goes to the error hop, as on the local engine.
 */
class SparkUniqueRowsRejectTest {

  private static final int KEYS = 50;
  private static final int ROWS_PER_KEY = 8;

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    spark =
        SparkSession.builder()
            .appName("hop-spark-unique-rows-reject-test")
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

  /** src -> unique -> out, and unique -(error hop)-> duplicates. */
  private static PipelineMeta pipeline(boolean errorLimit) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("key", "String", "-1", "-1"));
    injector.getInjectorFields().add(new InjectorField("n", "Integer", "-1", "-1"));
    TransformMeta src = new TransformMeta("src", injector);
    src.setTransformPluginId("Injector");

    UniqueRowsMeta meta = new UniqueRowsMeta();
    meta.getCompareFields().add(new UniqueField("key", false));
    meta.setRejectDuplicateRow(true);
    meta.setErrorDescription("duplicate");
    TransformMeta unique = new TransformMeta("unique", meta);
    unique.setTransformPluginId("Unique");

    TransformMeta out = new TransformMeta("out", new DummyMeta());
    out.setTransformPluginId("Dummy");
    TransformMeta duplicates = new TransformMeta("duplicates", new DummyMeta());
    duplicates.setTransformPluginId("Dummy");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(unique);
    pipelineMeta.addTransform(out);
    pipelineMeta.addTransform(duplicates);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, unique));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, out));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(unique, duplicates));
    TransformErrorMeta errorMeta =
        new TransformErrorMeta(
            unique, duplicates, "nr_errors", "error_description", "error_fields", "error_codes");
    errorMeta.setEnabled(true);
    if (errorLimit) {
      // Spark can't stop at the Nth error: Hop's transform rejects the duplicates
      errorMeta.setMaxErrors("10000");
    }
    unique.setTransformErrorMeta(errorMeta);
    return pipelineMeta;
  }

  /**
   * Sorted on key, as Unique rows wants its input: k00 eight times, k01 eight times, ...; n = the
   * row number. Spread over 4 partitions, so the rows of a key can start on one partition and end
   * on the next.
   */
  private static Dataset<Row> rows() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("key", DataTypes.StringType, false),
              DataTypes.createStructField("n", DataTypes.LongType, false)
            });
    List<Row> rows = new ArrayList<>();
    for (long n = 0; n < KEYS * ROWS_PER_KEY; n++) {
      rows.add(RowFactory.create(String.format("k%02d", n / ROWS_PER_KEY), n));
    }
    // 100 rows per partition in their order: k12 starts on the first partition, ends on the second
    Dataset<Row> dataset = spark.createDataFrame(rows, schema);
    dataset = dataset.repartitionByRange(4, dataset.col("n"));
    assertEquals(4, dataset.toJavaRDD().getNumPartitions());
    return dataset;
  }

  private static Map<String, Dataset<Row>> run(boolean errorLimit) throws Exception {
    PipelineMeta pipelineMeta = pipeline(errorLimit);
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("key"));
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    new SparkUniqueRowsHandler(new SparkGenericTransformHandler())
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

  /** Natively, and with an error limit as Hop's transform after a shuffle on the key. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void firstRowOfEveryKeyOutTheOthersToTheErrorHop(boolean errorLimit) throws Exception {
    Map<String, Dataset<Row>> datasets = run(errorLimit);

    List<Row> unique = datasets.get("unique").orderBy("n").collectAsList();
    assertEquals(KEYS, unique.size());
    for (int i = 0; i < KEYS; i++) {
      assertEquals(String.format("k%02d", i), unique.get(i).getString(0));
      assertEquals((long) i * ROWS_PER_KEY, unique.get(i).getLong(1));
    }

    Dataset<Row> errors =
        datasets.get(HopSparkUtil.createTargetTupleId("unique", "duplicates")).orderBy("n");
    assertArrayEquals(
        new String[] {"key", "n", "nr_errors", "error_description", "error_fields", "error_codes"},
        errors.columns());
    List<Row> errorRows = errors.collectAsList();
    assertEquals(KEYS * (ROWS_PER_KEY - 1), errorRows.size());
    for (Row row : errorRows) {
      long n = row.getLong(1);
      assertTrue(n % ROWS_PER_KEY != 0, "the first row of a key is a duplicate: " + row);
      assertEquals(String.format("k%02d", n / ROWS_PER_KEY), row.getString(0));
      assertEquals(1L, row.getLong(2));
      assertEquals("duplicate", row.getString(3));
      assertEquals("key", row.getString(4));
      assertEquals("UNR001", row.getString(5));
    }
  }
}
