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
import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.core.SparkConditions;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkRowLevelHandler;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/**
 * Filter rows as a Spark filter: the condition becomes a column that is true or false as Hop
 * evaluates it ({@link SparkConditions}). Without targets the rows that match go on; with a true
 * and a false target each gets its rows, and other hops none, as in the transform. A condition
 * without an exact Spark equivalent, or a field it uses that isn't there, leaves the transform to
 * Hop.
 */
public class SparkFilterRowsHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()) {
      return false;
    }
    try {
      IRowMeta input =
          SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
      Condition condition =
          condition(transformMeta(FilterRowsMeta.class, transformMeta, pipelineMeta));
      for (String field : condition.getUsedFields()) {
        if (input.searchValueMeta(field) == null) {
          return false;
        }
      }
      SparkConditions.toColumn(condition, input);
      return true;
    } catch (SparkConditions.NotTranslatable e) {
      return false;
    }
  }

  private static Condition condition(FilterRowsMeta meta) throws HopException {
    Condition condition = meta.getCompare() == null ? null : meta.getCompare().getCondition();
    if (condition == null) {
      throw new SparkConditions.NotTranslatable("no condition");
    }
    return condition;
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
    if (input == null) {
      throw new HopException("Filter rows '" + transformMeta.getName() + "' has no input");
    }
    FilterRowsMeta meta = transformMeta(FilterRowsMeta.class, transformMeta, pipelineMeta);
    Column keep = SparkConditions.toColumn(condition(meta), rowMeta);
    String name = transformMeta.getName();
    String trueTarget = meta.getTrueTransformName();
    String falseTarget = meta.getFalseTransformName();
    if (Utils.isEmpty(trueTarget) && Utils.isEmpty(falseTarget)) {
      transformDatasetMap.put(
          name, trackMetrics(input.filter(keep), transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    } else {
      if (!Utils.isEmpty(trueTarget) && !Utils.isEmpty(falseTarget)) {
        // Kept, because both targets read it: the transforms before the filter run once
        input = getPersistedDatasets().persist(input);
      }
      putTarget(transformDatasetMap, pipelineMeta, transformMeta, trueTarget, input.filter(keep));
      putTarget(
          transformDatasetMap,
          pipelineMeta,
          transformMeta,
          falseTarget,
          input.filter(functions.not(keep)));
      // Rows only go to the targets
      transformDatasetMap.put(name, input.filter(functions.lit(false)));
    }
    log.logBasic("Handled transform '" + name + "' natively: rows filtered with a Spark filter");
  }

  private void putTarget(
      Map<String, Dataset<Row>> transformDatasetMap,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      String target,
      Dataset<Row> rows)
      throws HopException {
    if (Utils.isEmpty(target)) {
      return;
    }
    TransformMeta to = pipelineMeta.findTransform(target);
    if (to == null) {
      // As Hop's transform: its rows would silently be lost
      throw new HopException(
          "Filter rows '"
              + transformMeta.getName()
              + "' sends rows to a transform that doesn't exist in this pipeline: "
              + target);
    }
    PipelineHopMeta hop = pipelineMeta.findPipelineHop(transformMeta, to);
    if (hop == null || !hop.isEnabled()) {
      return;
    }
    transformDatasetMap.put(
        HopSparkUtil.createTargetTupleId(transformMeta.getName(), target),
        trackMetrics(rows, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(FilterRowsMeta.class)
        .read("compare.condition", "falseTransformName", "trueTransformName");
  }
}
