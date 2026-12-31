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
 *
 */

package org.apache.hop.spark.pipeline;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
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
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.core.PassThroughTransformMeta;
import org.apache.hop.spark.core.TwoTargetsTransformMeta;
import org.apache.hop.spark.core.WrittenLayoutTransformMeta;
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
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Native Spark puts the rows a Hop transform writes into the layout the transform declares: by name
 * when the transform writes its fields in another order, and with an error naming the fields when
 * it writes a row without a declared field. The local engine passes every row with the layout it
 * was written with, so there such a transform works.
 */
class SparkWrittenLayoutTest {

  private static final int ROWS = 20;

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        WrittenLayoutTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        PassThroughTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        TwoTargetsTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
    spark =
        SparkSession.builder()
            .appName("hop-spark-written-layout-test")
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

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fieldsWrittenInAnotherOrderAreTakenByName(boolean internalRows) throws Exception {
    PipelineMeta pipelineMeta = pipeline(WrittenLayoutTransformMeta.MODE_TAG_FIRST, false, false);
    Map<String, Dataset<Row>> map = run(pipelineMeta, internalRows);
    assertTagged(map.get("layout"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theNextTransformOfAFusedChainReadsTheDeclaredLayout(boolean internalRows) throws Exception {
    PipelineMeta pipelineMeta = pipeline(WrittenLayoutTransformMeta.MODE_TAG_FIRST, true, false);
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleFusedTransforms(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            runConfiguration(internalRows),
            "{}",
            pipelineMeta,
            pipelineMeta.findTransform("layout"),
            List.of(pipelineMeta.findTransform("pass")),
            map,
            spark,
            inputRowMeta(),
            input());
    assertTagged(map.get("pass"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aTransformWithAnErrorHopPassesItsRowsInTheDeclaredLayout(boolean internalRows)
      throws Exception {
    PipelineMeta pipelineMeta = pipeline(WrittenLayoutTransformMeta.MODE_TAG_FIRST, false, true);
    Map<String, Dataset<Row>> map = run(pipelineMeta, internalRows);
    assertTagged(map.get("layout"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSourceThatWritesItsFieldsInAnotherOrderIsTakenByName(boolean internalRows)
      throws Exception {
    WrittenLayoutTransformMeta meta = new WrittenLayoutTransformMeta();
    meta.setMode(WrittenLayoutTransformMeta.MODE_SOURCE);
    TransformMeta source = new TransformMeta("layout", meta);
    source.setTransformPluginId(WrittenLayoutTransformMeta.ID);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(source);
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            runConfiguration(internalRows),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            source,
            map,
            spark,
            new RowMeta(),
            List.of(),
            null);
    Dataset<Row> rows = map.get("layout");
    assertArrayEquals(new String[] {"n", "tag"}, rows.columns());
    List<Row> sorted = rows.orderBy("n").collectAsList();
    assertEquals(WrittenLayoutTransformMeta.SOURCE_ROWS, sorted.size());
    for (int i = 0; i < sorted.size(); i++) {
      assertEquals(i, sorted.get(i).getLong(0));
      assertEquals("T", sorted.get(i).getString(1));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDeclaredFieldThatIsNotWrittenFails(boolean internalRows) throws Exception {
    PipelineMeta pipelineMeta = pipeline(WrittenLayoutTransformMeta.MODE_NO_TAG, false, false);
    Map<String, Dataset<Row>> map = run(pipelineMeta, internalRows);
    Exception e = assertThrows(Exception.class, () -> map.get("layout").collectAsList());
    String message = ExceptionUtils.getStackTrace(e);
    assertTrue(message.contains("where it declares"), message);
    assertTrue(message.contains("[tag]"), message);
  }

  /**
   * A transform with other fields for each target, as Pipeline executor writes them: every target
   * gets its own fields, also when it has more of them than the first, or of other types.
   */
  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void everyTargetGetsItsOwnFields(boolean internalRows, boolean errorHop) throws Exception {
    TwoTargetsTransformMeta meta = new TwoTargetsTransformMeta();
    meta.setFirstTarget("first");
    meta.setSecondTarget("second");
    PipelineMeta pipelineMeta =
        pipeline(WrittenLayoutTransformMeta.MODE_TAG_FIRST, false, errorHop);
    TransformMeta targets = pipelineMeta.findTransform("layout");
    targets.setTransform(meta);
    targets.setTransformPluginId(TwoTargetsTransformMeta.ID);
    for (String name : List.of("first", "second")) {
      TransformMeta target = new TransformMeta(name, new DummyMeta());
      target.setTransformPluginId("Dummy");
      pipelineMeta.addTransform(target);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(targets, target));
    }

    Map<String, Dataset<Row>> map = run(pipelineMeta, internalRows);

    // With an error hop the row with n = 0 goes there
    int from = errorHop ? 1 : 0;
    Dataset<Row> first = map.get(HopSparkUtil.createTargetTupleId("layout", "first"));
    assertArrayEquals(new String[] {"even"}, first.columns());
    assertEquals(ROWS - from, first.count());
    assertEquals(ROWS / 2 - from, first.filter("even").count());
    Dataset<Row> second = map.get(HopSparkUtil.createTargetTupleId("layout", "second"));
    assertArrayEquals(new String[] {"name", "n"}, second.columns());
    List<Row> sorted = second.orderBy("n").collectAsList();
    assertEquals(ROWS - from, sorted.size());
    for (int i = 0; i < sorted.size(); i++) {
      assertEquals("name" + (i + from), sorted.get(i).getString(0));
      assertEquals(i + from, sorted.get(i).getLong(1));
    }
    if (errorHop) {
      List<Row> errors =
          map.get(HopSparkUtil.createTargetTupleId("layout", "errors")).collectAsList();
      assertEquals(1, errors.size(), errors.toString());
      assertEquals("name0", errors.get(0).getAs("name"));
      assertEquals("zero", errors.get(0).getAs("error_description"));
    }
  }

  /** The 20 rows with 'n', 'name' and 'tag', in the declared order. */
  private static void assertTagged(Dataset<Row> rows) {
    assertArrayEquals(new String[] {"n", "name", "tag"}, rows.columns());
    List<Row> sorted = rows.orderBy("n").collectAsList();
    assertEquals(ROWS, sorted.size());
    for (int i = 0; i < ROWS; i++) {
      Row row = sorted.get(i);
      assertEquals(i, row.getLong(0), row.toString());
      assertEquals("name" + i, row.getString(1), row.toString());
      assertEquals("T", row.getString(2), row.toString());
    }
  }

  private static Map<String, Dataset<Row>> run(PipelineMeta pipelineMeta, boolean internalRows)
      throws Exception {
    Map<String, Dataset<Row>> map = new HashMap<>();
    new SparkGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            runConfiguration(internalRows),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            pipelineMeta.findTransform("layout"),
            map,
            spark,
            inputRowMeta(),
            List.of(pipelineMeta.findTransform("src")),
            input());
    return map;
  }

  private static SparkPipelineRunConfiguration runConfiguration(boolean internalRows) {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setInternalRowConversion(internalRows);
    return runConfiguration;
  }

  /**
   * src (Injector: n, name) -> layout, optionally followed by a pass-through transform, or with an
   * error hop to a Dummy.
   */
  private static PipelineMeta pipeline(String mode, boolean passThrough, boolean errorHop) {
    InjectorMeta injector = new InjectorMeta();
    injector.getInjectorFields().add(new InjectorField("n", "Integer", "-1", "-1"));
    injector.getInjectorFields().add(new InjectorField("name", "String", "-1", "-1"));
    TransformMeta src = new TransformMeta("src", injector);
    src.setTransformPluginId("Injector");
    WrittenLayoutTransformMeta layoutMeta = new WrittenLayoutTransformMeta();
    layoutMeta.setMode(mode);
    TransformMeta layout = new TransformMeta("layout", layoutMeta);
    layout.setTransformPluginId(WrittenLayoutTransformMeta.ID);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(layout);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, layout));
    if (passThrough) {
      TransformMeta pass = new TransformMeta("pass", new PassThroughTransformMeta());
      pass.setTransformPluginId(PassThroughTransformMeta.ID);
      pipelineMeta.addTransform(pass);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(layout, pass));
    }
    if (errorHop) {
      TransformMeta ok = new TransformMeta("ok", new DummyMeta());
      ok.setTransformPluginId("Dummy");
      TransformMeta errors = new TransformMeta("errors", new DummyMeta());
      errors.setTransformPluginId("Dummy");
      pipelineMeta.addTransform(ok);
      pipelineMeta.addTransform(errors);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(layout, ok));
      pipelineMeta.addPipelineHop(new PipelineHopMeta(layout, errors));
      TransformErrorMeta errorMeta =
          new TransformErrorMeta(
              layout, errors, "nr_errors", "error_description", "error_fields", "error_codes");
      errorMeta.setEnabled(true);
      layout.setTransformErrorMeta(errorMeta);
    }
    return pipelineMeta;
  }

  private static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("n"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    return rowMeta;
  }

  private static Dataset<Row> input() {
    StructType schema =
        new StructType(
            new StructField[] {
              DataTypes.createStructField("n", DataTypes.LongType, false),
              DataTypes.createStructField("name", DataTypes.StringType, false)
            });
    List<Row> rows = new ArrayList<>();
    for (long i = 0; i < ROWS; i++) {
      rows.add(RowFactory.create(i, "name" + i));
    }
    return spark.createDataFrame(rows, schema).repartition(4);
  }
}
