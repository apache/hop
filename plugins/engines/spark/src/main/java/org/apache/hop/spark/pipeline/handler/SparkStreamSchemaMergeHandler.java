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
import java.util.TreeMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.streamschemamerge.StreamSchemaMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/**
 * Stream schema merge as Spark's union: every input mapped onto the merged layout (the fields of
 * the first input, then the new fields of the others), the fields an input doesn't have null. The
 * transform takes the rows of its inputs in turn, so neither engine has a fixed order. A field with
 * two types in two inputs (the transform makes it a String and keeps the values) runs as Hop's
 * transform.
 */
public class SparkStreamSchemaMergeHandler extends SparkBaseTransformHandler {

  private static List<TransformMeta> inputs(PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    List<TransformMeta> inputs = new ArrayList<>();
    for (StreamSchemaMeta.TransformToMerge transform :
        transformMeta(StreamSchemaMeta.class, transformMeta, pipelineMeta).getTransformsToMerge()) {
      inputs.add(pipelineMeta.findTransform(transform.getName()));
    }
    return inputs;
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    List<TransformMeta> inputs = inputs(pipelineMeta, transformMeta);
    if (transformMeta.isDoingErrorHandling()
        || !SparkInputStreams.areItsHops(pipelineMeta, transformMeta, inputs)) {
      return false;
    }
    // Hop puts a field in the place of the first field of its name, in any case
    Map<String, Integer> types = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (TransformMeta from : inputs) {
      for (IValueMeta field : pipelineMeta.getTransformFields(variables, from).getValueMetaList()) {
        Integer type = types.putIfAbsent(field.getName(), field.getType());
        if (type != null && type != field.getType()) {
          return false;
        }
      }
    }
    return true;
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
    Dataset<Row> merged = null;
    for (TransformMeta from : inputs(pipelineMeta, transformMeta)) {
      IRowMeta fields = pipelineMeta.getTransformFields(variables, from);
      List<Column> select = new ArrayList<>();
      for (IValueMeta field : output.getValueMetaList()) {
        int index = fields.indexOfValue(field.getName());
        Column column =
            index >= 0
                ? SparkHopColumns.col(fields.getValueMeta(index).getName())
                : functions.lit(null);
        select.add(SparkHopColumns.carried(column, field).as(field.getName()));
      }
      Dataset<Row> rows =
          SparkInputStreams.rows(transformDatasetMap, from, transformMeta, log)
              .select(select.toArray(new Column[0]));
      merged = merged == null ? rows : merged.union(rows);
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(merged, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: inputs merged with Spark's union");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(StreamSchemaMeta.class).read("transformsToMerge.name");
  }
}
