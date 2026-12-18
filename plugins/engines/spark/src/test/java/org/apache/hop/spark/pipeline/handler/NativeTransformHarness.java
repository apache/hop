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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.Injector;
import org.apache.hop.pipeline.transforms.injector.InjectorData;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.apache.spark.util.LongAccumulator;

/**
 * Runs a transform as Hop's own transform and as its native Spark version on the same input, and
 * checks they give the same rows; with -Dhop.bench=true it also times both.
 */
public final class NativeTransformHarness {

  private static SparkSession spark;

  private NativeTransformHarness() {}

  public static synchronized SparkSession spark() throws Exception {
    // Other test classes in the same JVM stop their session, which may be this one
    if (spark == null || spark.sparkContext().isStopped()) {
      HopEnvironment.init();
      HopLogStore.init();
      spark =
          SparkSession.builder()
              .appName("hop-native-transform-harness")
              .master("local[4]")
              .config("spark.ui.enabled", "false")
              .config("spark.ui.showConsoleProgress", "false")
              .config("spark.driver.host", "localhost")
              .config("spark.sql.shuffle.partitions", "4")
              .getOrCreate();
    }
    return spark;
  }

  public static boolean benchmarking() {
    return Boolean.getBoolean("hop.bench");
  }

  /** A source that declares its fields: name, Hop type, name, Hop type ... */
  public static TransformMeta injector(String name, String... fieldsAndTypes) {
    InjectorMeta meta = new InjectorMeta();
    for (int i = 0; i < fieldsAndTypes.length; i += 2) {
      meta.getInjectorFields()
          .add(new InjectorField(fieldsAndTypes[i], fieldsAndTypes[i + 1], "-1", "-1"));
    }
    TransformMeta transformMeta = new TransformMeta(name, meta);
    transformMeta.setTransformPluginId("Injector");
    return transformMeta;
  }

  /**
   * A source whose fields carry the metadata an upstream transform leaves on them: a trim type, or
   * the padding of a Text file output.
   */
  public static TransformMeta injector(
      String name, Consumer<IRowMeta> metadata, String... fieldsAndTypes) {
    InjectorMeta meta = new MetadataInjectorMeta(metadata);
    for (int i = 0; i < fieldsAndTypes.length; i += 2) {
      meta.getInjectorFields()
          .add(new InjectorField(fieldsAndTypes[i], fieldsAndTypes[i + 1], "-1", "-1"));
    }
    return new TransformMeta("Injector", name, meta);
  }

  private static final class MetadataInjectorMeta extends InjectorMeta {
    private final transient Consumer<IRowMeta> metadata;

    MetadataInjectorMeta(Consumer<IRowMeta> metadata) {
      this.metadata = metadata;
    }

    @Override
    public void getFields(
        IRowMeta rowMeta,
        String origin,
        IRowMeta[] info,
        TransformMeta nextTransform,
        IVariables variables,
        IHopMetadataProvider metadataProvider)
        throws HopTransformException {
      super.getFields(rowMeta, origin, info, nextTransform, variables, metadataProvider);
      metadata.accept(rowMeta);
    }

    /** Hop looks for a constructor with this class, the Injector has one with its parent. */
    @Override
    public ITransform createTransform(
        TransformMeta transformMeta,
        ITransformData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      return new Injector(transformMeta, this, (InjectorData) data, copyNr, pipelineMeta, pipeline);
    }
  }

  public static TransformMeta transform(String name, String pluginId, ITransformMeta meta) {
    TransformMeta transformMeta = new TransformMeta(name, meta);
    transformMeta.setTransformPluginId(pluginId);
    return transformMeta;
  }

  /** source -> transform */
  public static PipelineMeta pipeline(TransformMeta source, TransformMeta transform) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(source);
    pipelineMeta.addTransform(transform);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, transform));
    return pipelineMeta;
  }

  /** Several sources -> transform, with the hops in the order of the sources. */
  public static PipelineMeta pipeline(List<TransformMeta> sources, TransformMeta transform) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    sources.forEach(pipelineMeta::addTransform);
    pipelineMeta.addTransform(transform);
    for (TransformMeta source : sources) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(source, transform));
    }
    return pipelineMeta;
  }

  /** The pipeline's metadata, such as a schema definition a transform reads, or none. */
  static IHopMetadataProvider metadata(PipelineMeta pipelineMeta) {
    return pipelineMeta.getMetadataProvider() != null
        ? pipelineMeta.getMetadataProvider()
        : new MemoryMetadataProvider();
  }

  /** The pipeline's metadata as the executors get it. */
  static String metadataJson(PipelineMeta pipelineMeta) throws HopException {
    return pipelineMeta.getMetadataProvider() == null
        ? "{}"
        : new SerializableMetadataProvider(pipelineMeta.getMetadataProvider()).toJson();
  }

  /** Makes row i of a generated input. */
  public interface RowMaker extends Serializable {
    Object[] row(long i);
  }

  /** These rows, over two partitions. */
  public static Dataset<Row> rows(StructType schema, Object[]... rows) throws Exception {
    return rows(schema, rows.length, 2, i -> rows[(int) i]);
  }

  /** Rows 0 .. n-1 over the partitions, made on the executors. */
  public static Dataset<Row> rows(StructType schema, long n, int partitions, RowMaker maker)
      throws Exception {
    List<Integer> slices = new ArrayList<>();
    for (int p = 0; p < partitions; p++) {
      slices.add(p);
    }
    JavaRDD<Row> rdd =
        new JavaSparkContext(spark().sparkContext())
            .parallelize(slices, partitions)
            .mapPartitionsWithIndex((index, ignored) -> slice(index, n, partitions, maker), true);
    return spark().createDataFrame(rdd, schema);
  }

  static Iterator<Row> slice(int index, long n, int partitions, RowMaker maker) {
    long first = n * index / partitions;
    long last = n * (index + 1) / partitions;
    return new Iterator<>() {
      long i = first;

      @Override
      public boolean hasNext() {
        return i < last;
      }

      @Override
      public Row next() {
        return RowFactory.create(maker.row(i++));
      }
    };
  }

  /**
   * Checks that a run reads every row of the input once. Read twice, the transforms before this one
   * run twice on Spark, and a Table output among them writes its rows twice.
   *
   * @param outputs gives the Datasets of the transform, from the input that is counted
   */
  static void assertReadsOnce(String message, Dataset<Row> input, Outputs outputs)
      throws Exception {
    LongAccumulator read = spark().sparkContext().longAccumulator("rows read");
    JavaRDD<Row> counted =
        input
            .toJavaRDD()
            .map(
                row -> {
                  read.add(1L);
                  return row;
                });
    for (Dataset<Row> output :
        outputs.of(spark().createDataFrame(counted, input.schema())).values()) {
      output.collectAsList();
    }
    assertEquals(input.count(), read.sum(), "rows read from the input: " + message);
  }

  /** Runs a transform on an input. */
  interface Outputs {
    Map<String, Dataset<Row>> of(Dataset<Row> input) throws Exception;
  }

  /** The output of the transform, as Hop's own transform or as the native one. */
  public static Dataset<Row> run(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler handler,
      Dataset<Row> input,
      IVariables variables)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    List<TransformMeta> previous = pipelineMeta.findPreviousTransforms(transformMeta, false);
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(variables, previous.get(0), transformMeta, null);
    LogChannel log = new LogChannel("native-transform-harness");
    log.setLogLevel(LogLevel.MINIMAL);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    handler.handleTransform(
        log,
        variables,
        "spark",
        new SparkPipelineRunConfiguration(),
        metadata(pipelineMeta),
        metadataJson(pipelineMeta),
        pipelineMeta,
        transformMeta,
        datasets,
        spark(),
        rowMeta,
        previous,
        input);
    return datasets.get(transformName);
  }

  /** The native version accepts the transform and gives Hop's rows, field types and order. */
  public static void assertSameRows(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input)
      throws Exception {
    assertSameRows(pipelineMeta, transformName, nativeHandler, input, new Variables());
  }

  public static void assertSameRows(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input,
      IVariables variables)
      throws Exception {
    assertSameRows(pipelineMeta, transformName, nativeHandler, input, variables, true);
  }

  /**
   * The output of a transform with several inputs, by the names of the transforms they come from,
   * called as the converter calls it: a handler that keeps its inputs apart takes them itself.
   */
  public static Dataset<Row> runOnInputs(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler handler,
      Map<String, Dataset<Row>> inputs)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    transformMeta.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    List<TransformMeta> previous = pipelineMeta.findPreviousTransforms(transformMeta, false);
    Dataset<Row> input = null;
    IRowMeta rowMeta = new RowMeta();
    if (!previous.isEmpty()
        && !SparkGenericTransformHandler.takesInputsItself(handler, transformMeta, previous)) {
      assertEquals(
          1,
          previous.size(),
          "the converter would put the inputs together before '" + transformName + "'");
      input = inputs.get(previous.get(0).getName());
      rowMeta =
          pipelineMeta.getTransformFields(new Variables(), previous.get(0), transformMeta, null);
    }
    LogChannel log = new LogChannel("native-transform-harness");
    log.setLogLevel(LogLevel.MINIMAL);
    Map<String, Dataset<Row>> datasets = new HashMap<>(inputs);
    handler.handleTransform(
        log,
        new Variables(),
        "spark",
        new SparkPipelineRunConfiguration(),
        metadata(pipelineMeta),
        metadataJson(pipelineMeta),
        pipelineMeta,
        transformMeta,
        datasets,
        spark(),
        rowMeta,
        previous,
        input);
    return datasets.get(transformName);
  }

  /**
   * The native version of a transform with several inputs accepts it and gives the rows and the
   * fields of the local engine, as Hop's own transform does on Spark. The local engine gets its
   * rows from Injectors with the names of the inputs.
   *
   * @param ordered whether the rows have a fixed order, the order is left out otherwise
   */
  public static void assertSameRowsFromInputs(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Map<String, Dataset<Row>> inputs,
      boolean ordered)
      throws Exception {
    spark();
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    transformMeta.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    assertTrue(
        nativeHandler.accepts(pipelineMeta, transformMeta, new Variables()),
        "the native handler should accept " + transformName);
    Dataset<Row> hop = leftToHop(pipelineMeta, transformName, inputs, ordered);
    Dataset<Row> spark = runOnInputs(pipelineMeta, transformName, nativeHandler, inputs);
    assertEquals(fields(hop.schema()), fields(spark.schema()), "field names and types");
    assertEquals(
        lines(localRows(pipelineMeta, transformName, inputs), ordered),
        lines(text(spark.collectAsList()), ordered),
        "native rows");
  }

  /**
   * The native version of a transform with several inputs doesn't accept it, and Hop's own
   * transform on Spark gives the rows of the local engine.
   */
  public static void assertInputsLeftToHop(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Map<String, Dataset<Row>> inputs,
      boolean ordered)
      throws Exception {
    spark();
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    transformMeta.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    assertFalse(
        nativeHandler.accepts(pipelineMeta, transformMeta, new Variables()),
        "the native handler should leave " + transformName + " to Hop");
    leftToHop(pipelineMeta, transformName, inputs, ordered);
  }

  private static Dataset<Row> leftToHop(
      PipelineMeta pipelineMeta,
      String transformName,
      Map<String, Dataset<Row>> inputs,
      boolean ordered)
      throws Exception {
    Dataset<Row> hop =
        runOnInputs(pipelineMeta, transformName, new SparkGenericTransformHandler(), inputs);
    assertEquals(
        lines(localRows(pipelineMeta, transformName, inputs), ordered),
        lines(text(hop.collectAsList()), ordered),
        "rows of Hop's transform on Spark");
    return hop;
  }

  /**
   * The row metadata without the settings that only change how a value is written as text. The rows
   * of a Dataset have the value itself, the metadata next to it has those settings.
   */
  private static IRowMeta asStored(IRowMeta rowMeta) {
    IRowMeta stored = rowMeta.clone();
    for (IValueMeta valueMeta : stored.getValueMetaList()) {
      valueMeta.setTrimType(IValueMeta.TRIM_TYPE_NONE);
      valueMeta.setOutputPaddingEnabled(false);
    }
    return stored;
  }

  /** One row per line, to see in a failed comparison which rows differ. */
  private static String lines(List<String> rows, boolean ordered) {
    return String.join("\n", ordered ? rows : rows.stream().sorted().toList());
  }

  /**
   * The rows the transform gives on Hop's local engine, as Spark values in text. Every input is an
   * Injector with the name of the Dataset, which gets its rows.
   */
  static List<String> localRows(
      PipelineMeta pipelineMeta, String transformName, Map<String, Dataset<Row>> inputs)
      throws Exception {
    LocalPipelineEngine pipeline =
        new LocalPipelineEngine(
            pipelineMeta, new Variables(), new LoggingObject("local-reference"));
    pipeline.setMetadataProvider(metadata(pipelineMeta));
    pipeline.prepareExecution();
    List<Row> received = Collections.synchronizedList(new ArrayList<>());
    pipeline
        .getTransform(transformName, 0)
        .addRowListener(
            new RowAdapter() {
              @Override
              public void rowWrittenEvent(IRowMeta rowMeta, Object[] row)
                  throws HopTransformException {
                try {
                  received.add(HopSparkRowConverter.toSparkRow(asStored(rowMeta), row));
                } catch (HopException e) {
                  throw new HopTransformException(e);
                }
              }
            });
    Map<String, RowProducer> producers = new HashMap<>();
    for (String input : inputs.keySet()) {
      producers.put(input, pipeline.addRowProducer(input, 0));
    }
    pipeline.startThreads();
    for (Map.Entry<String, Dataset<Row>> input : inputs.entrySet()) {
      IRowMeta fields =
          pipelineMeta.getTransformFields(
              new Variables(), pipelineMeta.findTransform(input.getKey()));
      RowProducer producer = producers.get(input.getKey());
      for (Row row : input.getValue().collectAsList()) {
        producer.putRow(fields, HopSparkRowConverter.toHopRow(fields, row));
      }
      producer.finished();
    }
    pipeline.waitUntilFinished();
    assertEquals(0, pipeline.getErrors(), "errors on the local engine");
    return text(received);
  }

  /**
   * As {@link #assertSameRows}, for a column operation that accepts the transform but then leaves
   * it to Hop's transform, as it finds out while it runs.
   */
  public static void assertSameRowsLeftToHop(
      PipelineMeta pipelineMeta,
      String transformName,
      SparkColumnTransformHandler nativeHandler,
      Dataset<Row> input)
      throws Exception {
    assertSameRows(pipelineMeta, transformName, nativeHandler, input, new Variables(), false);
  }

  private static void assertSameRows(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input,
      IVariables variables,
      boolean natively)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    assertTrue(
        nativeHandler.accepts(pipelineMeta, transformMeta, variables),
        "the native handler should accept " + transformName);
    Dataset<Row> hop =
        run(pipelineMeta, transformName, new SparkGenericTransformHandler(), input, variables);
    // A column operation can still leave the transform to Hop while it runs, with Hop's rows
    RecordingFallback fallback = new RecordingFallback();
    if (nativeHandler instanceof SparkColumnTransformHandler column) {
      column.setFallback(fallback);
    }
    Dataset<Row> spark = run(pipelineMeta, transformName, nativeHandler, input, variables);
    assertEquals(
        !natively,
        fallback.used,
        natively
            ? "'" + transformName + "' ran as Hop's transform, not natively"
            : "'" + transformName + "' ran natively, not as Hop's transform");
    // Names and types; Spark knows some native columns can't be null, Hop fields always can
    assertEquals(fields(hop.schema()), fields(spark.schema()), "field names and types");
    List<String> hopRows = text(hop.collectAsList());
    List<String> sparkRows = text(spark.collectAsList());
    assertEquals(hopRows.size(), sparkRows.size(), "row count");
    for (int i = 0; i < hopRows.size(); i++) {
      assertEquals(hopRows.get(i), sparkRows.get(i), "row " + i);
    }
  }

  /** As {@link #assertSameRows}, for a source whose rows can come in any order. */
  public static void assertSameRowsInAnyOrder(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    Variables variables = new Variables();
    assertTrue(
        nativeHandler.accepts(pipelineMeta, transformMeta, variables),
        "the native handler should accept " + transformName);
    Dataset<Row> hop =
        run(pipelineMeta, transformName, new SparkGenericTransformHandler(), input, variables);
    Dataset<Row> spark = run(pipelineMeta, transformName, nativeHandler, input, variables);
    assertEquals(fields(hop.schema()), fields(spark.schema()), "field names and types");
    List<String> hopRows = new ArrayList<>(text(hop.collectAsList()));
    List<String> sparkRows = new ArrayList<>(text(spark.collectAsList()));
    Collections.sort(hopRows);
    Collections.sort(sparkRows);
    assertEquals(hopRows, sparkRows);
  }

  /** The fallback of a column operation: Hop's transform, noting that it ran. */
  private static final class RecordingFallback extends SparkGenericTransformHandler {
    private boolean used;

    @Override
    public void handleTransform(
        ILogChannel log,
        IVariables variables,
        String runConfigurationName,
        ISparkPipelineEngineRunConfiguration runConfiguration,
        IHopMetadataProvider metadataProvider,
        String metastoreJson,
        PipelineMeta pipelineMeta,
        TransformMeta transformMeta,
        Map<String, Dataset<Row>> transformDatasetMap,
        SparkSession spark,
        IRowMeta rowMeta,
        List<TransformMeta> previousTransforms,
        Dataset<Row> input)
        throws HopException {
      used = true;
      super.handleTransform(
          log,
          variables,
          runConfigurationName,
          runConfiguration,
          metadataProvider,
          metastoreJson,
          pipelineMeta,
          transformMeta,
          transformDatasetMap,
          spark,
          rowMeta,
          previousTransforms,
          input);
    }
  }

  /**
   * Gives the transform an error hop to a Dummy named "errors", with all four error fields:
   * nr_errors, error_descriptions, error_fields and error_codes.
   */
  public static PipelineMeta withErrorHop(PipelineMeta pipelineMeta, String transformName) {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    TransformMeta errors = transform("errors", "Dummy", new DummyMeta());
    pipelineMeta.addTransform(errors);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(transformMeta, errors));
    TransformErrorMeta errorMeta =
        new TransformErrorMeta(
            transformMeta,
            errors,
            "nr_errors",
            "error_descriptions",
            "error_fields",
            "error_codes");
    errorMeta.setEnabled(true);
    transformMeta.setTransformErrorMeta(errorMeta);
    return pipelineMeta;
  }

  /** The output rows and the error rows of a transform with an error hop to "errors". */
  public static Map<String, Dataset<Row>> runAll(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler handler,
      Dataset<Row> input,
      IVariables variables)
      throws Exception {
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    List<TransformMeta> previous = pipelineMeta.findPreviousTransforms(transformMeta, false);
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(variables, previous.get(0), transformMeta, null);
    LogChannel log = new LogChannel("native-transform-harness");
    log.setLogLevel(LogLevel.MINIMAL);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    handler.handleTransform(
        log,
        variables,
        "spark",
        new SparkPipelineRunConfiguration(),
        metadata(pipelineMeta),
        metadataJson(pipelineMeta),
        pipelineMeta,
        transformMeta,
        datasets,
        spark(),
        rowMeta,
        previous,
        input);
    return datasets;
  }

  /**
   * With an error hop: the native handler takes the transform and gives the rows and the error rows
   * Hop's own transform gives, in the same layouts.
   *
   * @return the number of error rows
   */
  public static long assertSameRowsAndErrors(
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input)
      throws Exception {
    Variables variables = new Variables();
    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
    assertTrue(transformMeta.isDoingErrorHandling(), "the transform should have an error hop");
    assertTrue(
        nativeHandler.accepts(pipelineMeta, transformMeta, variables),
        "the native handler should accept " + transformName + " with an error hop");
    String errorsKey = HopSparkUtil.createTargetTupleId(transformName, "errors");
    Map<String, Dataset<Row>> hop =
        runAll(pipelineMeta, transformName, new SparkGenericTransformHandler(), input, variables);
    Map<String, Dataset<Row>> spark =
        runAll(pipelineMeta, transformName, nativeHandler, input, variables);
    for (String key : List.of(transformName, errorsKey)) {
      assertNotNull(spark.get(key), "native " + key);
      assertEquals(
          fields(hop.get(key).schema()), fields(spark.get(key).schema()), "fields of " + key);
      List<String> hopRows = text(hop.get(key).collectAsList());
      List<String> sparkRows = text(spark.get(key).collectAsList());
      assertEquals(hopRows.size(), sparkRows.size(), "rows of " + key);
      for (int i = 0; i < hopRows.size(); i++) {
        assertEquals(hopRows.get(i), sparkRows.get(i), key + " row " + i);
      }
    }
    return hop.get(errorsKey).count();
  }

  static List<String> fields(StructType schema) {
    List<String> fields = new ArrayList<>();
    for (StructField field : schema.fields()) {
      fields.add(field.name() + " " + field.dataType().simpleString());
    }
    return fields;
  }

  static List<String> text(List<Row> rows) {
    List<String> text = new ArrayList<>();
    for (Row row : rows) {
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < row.length(); i++) {
        Object v = row.get(i);
        sb.append(i == 0 ? "" : " | ")
            .append(v instanceof byte[] bytes ? Arrays.toString(bytes) : String.valueOf(v));
      }
      text.add(sb.toString());
    }
    return text;
  }

  /** Dataset code written by hand for Spark, the comparison for Hop's and the native version. */
  public interface PlainSpark {
    Dataset<Row> apply(Dataset<Row> input);
  }

  /** Something that builds the Dataset to time. */
  private interface Job {
    Dataset<Row> build() throws Exception;
  }

  /**
   * With -Dhop.bench=true: the median of 5 runs (after one warm-up) of the transform as Hop's own
   * transform and as the native one, over a cached input; printed as a BENCH line.
   */
  public static void bench(
      String name,
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input)
      throws Exception {
    bench(name, pipelineMeta, transformName, nativeHandler, input, new Variables(), null);
  }

  public static void bench(
      String name,
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input,
      IVariables variables)
      throws Exception {
    bench(name, pipelineMeta, transformName, nativeHandler, input, variables, null);
  }

  public static void bench(
      String name,
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input,
      PlainSpark plainSpark)
      throws Exception {
    bench(name, pipelineMeta, transformName, nativeHandler, input, new Variables(), plainSpark);
  }

  /**
   * As above, and when plainSpark is given also the same work written by hand as Spark Dataset
   * code: the cost of running a Hop pipeline over writing the Spark job yourself.
   */
  public static void bench(
      String name,
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Dataset<Row> input,
      IVariables variables,
      PlainSpark plainSpark)
      throws Exception {
    if (!benchmarking()) {
      return;
    }
    Dataset<Row> cached = input.persist(StorageLevel.MEMORY_ONLY());
    long rows = cached.count();
    long hop =
        median(
            () ->
                run(
                    pipelineMeta,
                    transformName,
                    new SparkGenericTransformHandler(),
                    cached,
                    variables));
    long nat = median(() -> run(pipelineMeta, transformName, nativeHandler, cached, variables));
    if (plainSpark == null) {
      System.out.printf(
          "BENCH %-28s %,d rows  Hop %6d ms  native %6d ms  (%.1fx)%n",
          name, rows, hop, nat, nat == 0 ? 0.0 : (double) hop / nat);
    } else {
      long plain = median(() -> plainSpark.apply(cached));
      System.out.printf(
          "BENCH3 %-28s %,d rows  Hop %6d ms  native %6d ms  plain Spark %6d ms%n",
          name, rows, hop, nat, plain);
    }
    cached.unpersist();
  }

  /** With -Dhop.bench=true: as {@link #bench}, for a transform with several inputs. */
  public static void benchInputs(
      String name,
      PipelineMeta pipelineMeta,
      String transformName,
      ISparkPipelineTransformHandler nativeHandler,
      Map<String, Dataset<Row>> inputs)
      throws Exception {
    if (!benchmarking()) {
      return;
    }
    long rows = 0;
    for (Dataset<Row> input : inputs.values()) {
      rows += input.persist(StorageLevel.MEMORY_ONLY()).count();
    }
    long hop =
        median(
            () ->
                runOnInputs(
                    pipelineMeta, transformName, new SparkGenericTransformHandler(), inputs));
    long nat = median(() -> runOnInputs(pipelineMeta, transformName, nativeHandler, inputs));
    System.out.printf(
        "BENCH %-28s %,d rows  Hop %6d ms  native %6d ms  (%.1fx)%n",
        name, rows, hop, nat, nat == 0 ? 0.0 : (double) hop / nat);
    inputs.values().forEach(Dataset::unpersist);
  }

  private static long median(Job job) throws Exception {
    List<Long> times = new ArrayList<>();
    for (int r = 0; r < 6; r++) {
      long t0 = System.nanoTime();
      job.build().write().format("noop").mode("overwrite").save();
      if (r > 0) {
        times.add((System.nanoTime() - t0) / 1_000_000);
      }
    }
    times.sort(Long::compare);
    return times.get(2);
  }

  /**
   * The rows each of the given transforms receives when the pipeline runs on Hop's local engine
   * with these rows injected into its source "src": the reference for transforms that route rows.
   */
  public static Map<String, List<String>> localRows(
      PipelineMeta pipelineMeta, List<Object[]> rows, List<String> receivers) throws Exception {
    spark();
    org.apache.hop.pipeline.engines.local.LocalPipelineEngine pipeline =
        new org.apache.hop.pipeline.engines.local.LocalPipelineEngine(
            pipelineMeta,
            new Variables(),
            new org.apache.hop.core.logging.LoggingObject("local-reference"));
    pipeline.setMetadataProvider(metadata(pipelineMeta));
    pipeline.prepareExecution();
    Map<String, List<String>> received = new HashMap<>();
    for (String receiver : receivers) {
      List<String> list = java.util.Collections.synchronizedList(new ArrayList<>());
      received.put(receiver, list);
      pipeline
          .getTransform(receiver, 0)
          .addRowListener(
              new org.apache.hop.pipeline.transform.RowAdapter() {
                @Override
                public void rowReadEvent(IRowMeta rowMeta, Object[] row) {
                  StringBuilder sb = new StringBuilder();
                  for (int f = 0; f < rowMeta.size(); f++) {
                    sb.append(f == 0 ? "" : " | ").append(row[f]);
                  }
                  list.add(sb.toString());
                }
              });
    }
    org.apache.hop.pipeline.RowProducer producer = pipeline.addRowProducer("src", 0);
    pipeline.startThreads();
    IRowMeta srcFields =
        pipelineMeta.getTransformFields(new Variables(), pipelineMeta.findTransform("src"));
    for (Object[] row : rows) {
      producer.putRow(srcFields, row);
    }
    producer.finished();
    pipeline.waitUntilFinished();
    return received;
  }
}
