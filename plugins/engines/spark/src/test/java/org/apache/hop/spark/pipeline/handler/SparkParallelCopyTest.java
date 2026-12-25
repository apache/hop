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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.spark.core.BundleRecordingTransformMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.util.SparkRunMode;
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

/**
 * Native Spark runs a transform on every partition as a parallel copy, so its writers add the
 * partition to their file names. A transform it runs once (a source, one ordered stream, the
 * driver) keeps its file names. Every transform runs in bundles: batchComplete() ends the
 * partition's rows, not the input.
 */
class SparkParallelCopyTest {

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            BundleRecordingTransformMeta.class.getName(),
            TransformPluginType.class,
            Transform.class);
    spark =
        SparkSession.builder()
            .appName("hop-spark-parallel-copy-test")
            .master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.host", "localhost")
            .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    if (spark != null) {
      spark.stop();
    }
  }

  private static TransformMeta recording() {
    TransformMeta recording = new TransformMeta("record", new BundleRecordingTransformMeta());
    recording.setTransformPluginId(BundleRecordingTransformMeta.ID);
    return recording;
  }

  /** src (Injector, field n) -> record */
  private static PipelineMeta afterAnInput(TransformMeta recording) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("n", "Integer", "-1", "-1"));
    TransformMeta src = new TransformMeta("src", injector);
    src.setTransformPluginId("Injector");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(recording);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, recording));
    return pipelineMeta;
  }

  private static Dataset<Row> numbers() {
    StructType schema =
        new StructType(
            new StructField[] {DataTypes.createStructField("n", DataTypes.LongType, false)});
    List<Row> rows = new ArrayList<>();
    for (long i = 0; i < 20; i++) {
      rows.add(RowFactory.create(i));
    }
    return spark.createDataFrame(rows, schema).repartition(4);
  }

  private static IRowMeta numbersRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    return rowMeta;
  }

  private static List<Row> runAfterAnInput(TransformMeta recording) throws Exception {
    PipelineMeta pipelineMeta = afterAnInput(recording);
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            new SparkPipelineRunConfiguration(),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            recording,
            map,
            spark,
            numbersRowMeta(),
            List.of(pipelineMeta.findTransform("src")),
            numbers());
    return map.get("record").collectAsList();
  }

  @Test
  void aTransformOnEveryPartitionIsAParallelCopy() throws Exception {
    List<Row> rows = runAfterAnInput(recording());
    assertEquals(20, rows.size());
    for (Row row : rows) {
      assertTrue(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.PARALLEL_COPY)));
      assertTrue(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.BUNDLED)));
    }
  }

  @Test
  void aTransformOnTheDriverIsNoParallelCopy() throws Exception {
    TransformMeta recording = recording();
    SparkRunMode.setOverride(recording, SparkRunMode.OVERRIDE_FORCE_DRIVER_ONLY);
    List<Row> rows = runAfterAnInput(recording);
    assertEquals(20, rows.size());
    for (Row row : rows) {
      assertFalse(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.PARALLEL_COPY)));
      assertTrue(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.BUNDLED)));
    }
  }

  @Test
  void aSourceIsNoParallelCopy() throws Exception {
    TransformMeta recording = recording();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(recording);
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            new SparkPipelineRunConfiguration(),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            recording,
            map,
            spark,
            new RowMeta(),
            List.of(),
            null);
    List<Row> rows = map.get("record").collectAsList();
    assertEquals(1, rows.size());
    Row row = rows.get(0);
    assertFalse(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.PARALLEL_COPY)));
    assertTrue(row.getBoolean(row.fieldIndex(BundleRecordingTransformMeta.BUNDLED)));
  }

  @Test
  void onlyATransformOnEveryPartitionIsAParallelCopy() {
    assertTrue(SparkGenericTransformHandler.isParallelCopy(false, false, SparkRunMode.DISTRIBUTED));
    // A source runs once, on one partition
    assertFalse(SparkGenericTransformHandler.isParallelCopy(true, false, SparkRunMode.DISTRIBUTED));
    // All rows in one ordered stream: one partition
    assertFalse(SparkGenericTransformHandler.isParallelCopy(false, true, SparkRunMode.DISTRIBUTED));
    assertFalse(
        SparkGenericTransformHandler.isParallelCopy(false, false, SparkRunMode.DRIVER_ONLY));
  }
}
