/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.spark.pipeline.handler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.append.AppendMeta;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Append streams as Spark's union: the head rows, then the tail rows, without bringing them to one
 * partition: the partitions of the head come before those of the tail, so reading the partitions in
 * turn gives the transform's order. The output has the fields of the head. Head and tail with
 * another layout run as Hop's transform, which stops on them.
 */
public class SparkAppendHandler extends SparkBaseTransformHandler {

  private static List<TransformMeta> headAndTail(
      PipelineMeta pipelineMeta, TransformMeta transformMeta) throws HopException {
    AppendMeta meta = transformMeta(AppendMeta.class, transformMeta, pipelineMeta);
    List<TransformMeta> inputs = new ArrayList<>();
    inputs.add(pipelineMeta.findTransform(meta.getHeadTransformName()));
    inputs.add(pipelineMeta.findTransform(meta.getTailTransformName()));
    return inputs;
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    List<TransformMeta> inputs = headAndTail(pipelineMeta, transformMeta);
    return !transformMeta.isDoingErrorHandling()
        && SparkInputStreams.areItsHops(pipelineMeta, transformMeta, inputs)
        && SparkInputStreams.sameLayout(
            pipelineMeta.getTransformFields(variables, inputs.get(0)),
            pipelineMeta.getTransformFields(variables, inputs.get(1)));
  }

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
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    Dataset<Row> appended = null;
    for (TransformMeta from : headAndTail(pipelineMeta, transformMeta)) {
      Dataset<Row> rows = SparkInputStreams.rows(transformDatasetMap, from, transformMeta, log);
      rows = rows.select(SparkInputStreams.byPosition(rows, output).toArray(new Column[0]));
      appended = appended == null ? rows : appended.union(rows);
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(appended, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: head then tail with Spark's union");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(AppendMeta.class)
        .read("headTransformName", "tailTransformName");
  }
}
