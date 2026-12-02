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

package org.apache.hop.spark.pipeline;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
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
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.spark.core.ErrorRoutingTransformMeta;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.handler.SparkGenericTransformHandler;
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
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A generic transform with an error hop: its output rows and its rows with errors leave it as two
 * streams, each with its own layout, over all partitions.
 */
class SparkErrorHopTest {

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            ErrorRoutingTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    spark =
        SparkSession.builder()
            .appName("hop-spark-error-hop-test")
            .master("local[4]")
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

  /** src -> route -> ok, and route -(error hop)-> errors. */
  private static PipelineMeta pipeline(boolean errorRowsWithOutputFields) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("n", "Integer", "-1", "-1"));
    TransformMeta src = new TransformMeta("src", injector);
    src.setTransformPluginId("Injector");
    ErrorRoutingTransformMeta routeMeta = new ErrorRoutingTransformMeta();
    routeMeta.setErrorRowsWithOutputFields(errorRowsWithOutputFields);
    TransformMeta route = new TransformMeta("route", routeMeta);
    route.setTransformPluginId(ErrorRoutingTransformMeta.ID);
    TransformMeta ok = new TransformMeta("ok", new DummyMeta());
    ok.setTransformPluginId("Dummy");
    TransformMeta errors = new TransformMeta("errors", new DummyMeta());
    errors.setTransformPluginId("Dummy");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(route);
    pipelineMeta.addTransform(ok);
    pipelineMeta.addTransform(errors);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, route));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(route, ok));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(route, errors));
    TransformErrorMeta errorMeta =
        new TransformErrorMeta(
            route, errors, "nr_errors", "error_description", "error_fields", "error_codes");
    errorMeta.setEnabled(true);
    route.setTransformErrorMeta(errorMeta);
    return pipelineMeta;
  }

  /**
   * With {@code errorRowsWithOutputFields} the transform passes its output fields with a row with
   * errors, so the error fields come after "doubled": they are still found by name.
   */
  @ParameterizedTest
  @CsvSource({"true,false", "false,false", "true,true", "false,true"})
  void outputAndErrorRowsLeaveAsTwoStreams(boolean internalRows, boolean errorRowsWithOutputFields)
      throws Exception {
    PipelineMeta pipelineMeta = pipeline(errorRowsWithOutputFields);
    TransformMeta route = pipelineMeta.findTransform("route");
    StructType schema =
        new StructType(
            new StructField[] {DataTypes.createStructField("n", DataTypes.LongType, false)});
    List<Row> rows = new ArrayList<>();
    for (long i = 0; i < 40; i++) {
      rows.add(RowFactory.create(i));
    }
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setInternalRowConversion(internalRows);
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            runConfiguration,
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            route,
            map,
            spark,
            rowMeta,
            List.of(pipelineMeta.findTransform("src")),
            spark.createDataFrame(rows, schema).repartition(4));

    Dataset<Row> ok = map.get("route");
    assertArrayEquals(new String[] {"n", "doubled"}, ok.columns());
    List<Row> okRows = ok.collectAsList();
    assertEquals(32, okRows.size());
    for (Row row : okRows) {
      assertTrue(row.getLong(0) % 5 != 0, "an error row in the output: " + row);
      assertEquals(row.getLong(0) * 2, row.getLong(1));
    }

    Dataset<Row> errors = map.get(HopSparkUtil.createTargetTupleId("route", "errors"));
    assertArrayEquals(
        new String[] {"n", "nr_errors", "error_description", "error_fields", "error_codes"},
        errors.columns());
    List<Row> errorRows = errors.orderBy("n").collectAsList();
    assertEquals(8, errorRows.size());
    for (int i = 0; i < errorRows.size(); i++) {
      Row row = errorRows.get(i);
      assertEquals(5L * i, row.getLong(0));
      assertEquals(1L, row.getLong(1));
      assertEquals("multiple of five: " + 5 * i, row.getString(2));
      assertEquals("n", row.getString(3));
      assertEquals("FIVE", row.getString(4));
    }
  }
}
