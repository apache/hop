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

import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.HopSparkRowConverter;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.core.SparkNativeMetricsListener;
import org.apache.hop.spark.core.SparkTransformMetricsAccumulator;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.hop.spark.pipeline.SparkPersistedDatasets;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;

public abstract class SparkBaseTransformHandler implements ISparkPipelineTransformHandler {

  /** Column that keeps the order the rows came in while {@link #keysTogetherInOrder} shuffles. */
  private static final String KEYS_TOGETHER_ROW_NR = "__hop_keys_together_row_nr";

  private SparkTransformMetricsAccumulator metricsAccumulator;
  private SparkNativeMetricsListener metricsListener;
  private SparkPersistedDatasets persistedDatasets = new SparkPersistedDatasets();

  public void setMetricsAccumulator(SparkTransformMetricsAccumulator metricsAccumulator) {
    this.metricsAccumulator = metricsAccumulator;
  }

  protected SparkTransformMetricsAccumulator getMetricsAccumulator() {
    return metricsAccumulator;
  }

  public void setMetricsListener(SparkNativeMetricsListener metricsListener) {
    this.metricsListener = metricsListener;
  }

  /** The Datasets of the run, released when it ends: a handler keeps rows through it only. */
  public void setPersistedDatasets(SparkPersistedDatasets persistedDatasets) {
    this.persistedDatasets = persistedDatasets;
  }

  /**
   * The Datasets of the run. A handler that has Spark read its input more than once keeps it here
   * first: {@code orderBy} and {@code repartitionByRange} read it twice, to sample the rows and for
   * the result. Otherwise the transforms before it run again for every read, so a Table output
   * among them writes its rows twice.
   */
  protected SparkPersistedDatasets getPersistedDatasets() {
    return persistedDatasets;
  }

  /**
   * Hop's own transform, for a handler that leaves a transform to it or asks it for a row: the
   * generic handler, whose kept rows the run releases with its own. A probe counts no rows.
   */
  protected SparkGenericTransformHandler hopTransformHandler(boolean countRows) {
    SparkGenericTransformHandler handler = new SparkGenericTransformHandler();
    handler.setPersistedDatasets(persistedDatasets);
    if (countRows) {
      handler.setMetricsAccumulator(metricsAccumulator);
    }
    return handler;
  }

  /**
   * Attach native row tracking for this transform when a metrics accumulator is registered. Returns
   * {@code dataset} unchanged when metrics are disabled.
   */
  protected Dataset<Row> trackMetrics(
      Dataset<Row> dataset, TransformMeta transformMeta, SparkNativeMetrics.Role role) {
    if (dataset == null || transformMeta == null) {
      return dataset;
    }
    return SparkNativeMetrics.track(dataset, transformMeta.getName(), metricsListener, role);
  }

  @Override
  public boolean isInput() {
    return false;
  }

  @Override
  public boolean isOutput() {
    return false;
  }

  /**
   * What the handler does with each setting of its transform. Every handler of a transform gives
   * this: a test fails when the transform has a setting the handler doesn't take into account.
   */
  public SparkTransformSettings settings() {
    return null;
  }

  /**
   * The transform's settings as its own metadata class, to read and not to change. That is the
   * pipeline's object when this engine sees the same class (one class path: the fat jar, the
   * tests). Otherwise Hop's plugin class loaders give the engine its own copy of the class, and the
   * object is loaded from the transform's XML by that class, so the metadata class reads its own
   * settings.
   */
  public static <M extends ITransformMeta> M transformMeta(
      Class<M> metaClass, TransformMeta transformMeta, PipelineMeta pipelineMeta)
      throws HopException {
    return transformMeta(
        metaClass,
        transformMeta,
        pipelineMeta,
        pipelineMeta == null ? null : pipelineMeta.getMetadataProvider());
  }

  /** As {@link #transformMeta(Class, TransformMeta, PipelineMeta)}, with this metadata. */
  @SuppressWarnings("javabugs:S2259") // handlers only get transforms of the pipeline: never null
  public static <M extends ITransformMeta> M transformMeta(
      Class<M> metaClass,
      TransformMeta transformMeta,
      PipelineMeta pipelineMeta,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    ITransformMeta live = transformMeta.getTransform();
    if (metaClass.isInstance(live)) {
      return metaClass.cast(live);
    }
    M meta;
    try {
      meta = metaClass.getDeclaredConstructor().newInstance();
    } catch (ReflectiveOperationException e) {
      throw new HopException("Can't create the metadata of " + metaClass.getName(), e);
    }
    meta.loadXml(
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG),
        metadataProvider);
    if (pipelineMeta != null) {
      meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    }
    return meta;
  }

  /**
   * Loads a detached copy of this transform's metadata from its XML snapshot (never mutating the
   * live pipeline instance) and resolves info/target transforms against the pipeline.
   *
   * @see HopSparkUtil#loadTransformMetadata(ITransformMeta, TransformMeta, IHopMetadataProvider,
   *     PipelineMeta)
   */
  protected void loadTransformMetadata(
      ITransformMeta meta,
      TransformMeta transformMeta,
      IHopMetadataProvider metadataProvider,
      PipelineMeta pipelineMeta)
      throws HopException {
    HopSparkUtil.loadTransformMetadata(meta, transformMeta, metadataProvider, pipelineMeta);
  }

  /**
   * Whether the error handling of the transform stops a run after a number or a share of error
   * rows: Spark can't stop a distributed run at the Nth error row the way Hop's transform does.
   */
  protected static boolean hasErrorLimits(TransformMeta transformMeta, IVariables variables) {
    TransformErrorMeta errorMeta = transformMeta.getTransformErrorMeta();
    if (errorMeta == null) {
      return false;
    }
    return Const.toLong(variables.resolve(errorMeta.getMaxErrors()), -1L) > 0
        || Const.toInt(variables.resolve(errorMeta.getMaxPercentErrors()), -1) > 0;
  }

  /**
   * Hands the error rows of a transform with an error hop to the transform the hop leads to, as the
   * converter expects them: the input fields followed by the error fields. Does nothing without an
   * error hop.
   *
   * @param errorRows the rows in that layout, or null when no row can fail: an empty Dataset
   */
  protected static void putErrorRows(
      Map<String, Dataset<Row>> transformDatasetMap,
      IVariables variables,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      SparkSession spark,
      Dataset<Row> errorRows)
      throws HopException {
    TransformMeta target = SparkGenericTransformHandler.errorTarget(transformMeta);
    if (target == null) {
      return;
    }
    Dataset<Row> rows = errorRows;
    if (rows == null) {
      StructType schema =
          HopSparkRowConverter.toStructType(
              pipelineMeta.getTransformFields(variables, transformMeta, target, null));
      rows = spark.createDataFrame(List.<Row>of(), schema);
    }
    transformDatasetMap.put(
        HopSparkUtil.createTargetTupleId(transformMeta.getName(), target.getName()), rows);
  }

  /**
   * The rows with equal keys on one partition, in the order they came in: for a Hop transform that
   * compares a row with the ones before it, run on every partition.
   */
  protected static Dataset<Row> keysTogetherInOrder(Dataset<Row> input, List<Column> keys) {
    return input
        .withColumn(KEYS_TOGETHER_ROW_NR, functions.monotonically_increasing_id())
        .repartition(keys.toArray(new Column[0]))
        .sortWithinPartitions(functions.col(KEYS_TOGETHER_ROW_NR))
        .drop(KEYS_TOGETHER_ROW_NR);
  }
}
