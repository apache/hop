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

import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public interface ISparkPipelineTransformHandler {

  boolean isInput();

  boolean isOutput();

  /**
   * Whether the handler gets the rows of several input hops one hop at a time, from {@code
   * transformDatasetMap}, or reads no rows at all. It then gets no {@code input}. Any other handler
   * gets the rows of all input hops as one {@code input}, as a transform does on the Local engine.
   */
  default boolean keepsInputsApart(TransformMeta transformMeta) {
    return isInput();
  }

  void handleTransform(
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
      throws HopException;

  /**
   * Whether the handler hands the rows with errors of a transform with an error hop on, as the
   * transform the hop leads to expects them. Without, a transform with an error hop that this
   * handler runs is refused.
   */
  default boolean supportsErrorHops() {
    return false;
  }

  /**
   * How this handler will run the transform, for the canvas: Spark code, unless the handler hands
   * the rows to Hop's transform. A handler that does decides here as it does in {@link
   * #handleTransform}, with the design-time settings and no Spark session.
   */
  default SparkTransformPlan plan(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    return SparkTransformPlan.SPARK_CODE;
  }

  /**
   * Whether this handler runs the transform with these settings. When it doesn't, the transform
   * runs as Hop's own transform, with its error hop if it has one.
   */
  default boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    return true;
  }
}
