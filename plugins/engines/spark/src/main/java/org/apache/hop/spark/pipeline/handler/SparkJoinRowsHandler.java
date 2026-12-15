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
import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.joinrows.JoinRowsMeta;
import org.apache.hop.spark.core.SparkConditions;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/**
 * Join rows (cartesian product) as Spark's cross join: the main input joined with every other
 * input, broadcast, and filtered with the transform's condition as a Spark expression. The fields
 * are those of the main input, then those of the others in hop order, as the transform lists them.
 * The combinations come main row by main row, as the transform writes them; when the condition
 * compares two inputs for equality, Spark looks the rows up by that value and the ones that go with
 * one main row can come in another order.
 */
public class SparkJoinRowsHandler extends SparkBaseTransformHandler {

  @Override
  public boolean keepsInputsApart(TransformMeta transformMeta) {
    return true;
  }

  /** The inputs in the transform's order: the main input first, then the others in hop order. */
  private static List<TransformMeta> inputs(PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    String main =
        transformMeta(JoinRowsMeta.class, transformMeta, pipelineMeta).getMainTransformName();
    List<TransformMeta> inputs = new ArrayList<>();
    TransformMeta mainTransform = Utils.isEmpty(main) ? null : pipelineMeta.findTransform(main);
    if (mainTransform != null) {
      inputs.add(mainTransform);
    }
    for (TransformMeta previous : pipelineMeta.getPrevTransforms(transformMeta)) {
      if (!previous.equals(mainTransform)) {
        inputs.add(previous);
      }
    }
    return inputs;
  }

  /** The condition on the joined rows, or null without one. */
  private static Column condition(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IRowMeta output) throws HopException {
    JoinRowsMeta.JRCompare compare =
        transformMeta(JoinRowsMeta.class, transformMeta, pipelineMeta).getCompare();
    Condition condition = compare == null ? null : compare.getCondition();
    return condition == null || condition.isEmpty()
        ? null
        : SparkConditions.toColumn(condition, output);
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || !SparkInputStreams.areItsHops(
            pipelineMeta, transformMeta, inputs(pipelineMeta, transformMeta))) {
      return false;
    }
    try {
      condition(
          pipelineMeta, transformMeta, pipelineMeta.getTransformFields(variables, transformMeta));
      return true;
    } catch (SparkConditions.NotTranslatable e) {
      // A field that isn't in the rows, or one a Sort rows set other compare rules for
      return false;
    }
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
    Dataset<Row> joined = null;
    int position = 0;
    for (TransformMeta from : inputs(pipelineMeta, transformMeta)) {
      // By position: the inputs may have fields of the same name, which the output renames
      IRowMeta fields = new RowMeta();
      int size = pipelineMeta.getTransformFields(variables, from).size();
      for (int i = 0; i < size; i++) {
        fields.addValueMeta(output.getValueMeta(position++));
      }
      Dataset<Row> rows = SparkInputStreams.rows(transformDatasetMap, from, transformMeta, log);
      rows = rows.select(SparkInputStreams.byPosition(rows, fields).toArray(new Column[0]));
      joined = joined == null ? rows : joined.crossJoin(functions.broadcast(rows));
    }
    Column condition = condition(pipelineMeta, transformMeta, output);
    if (condition != null) {
      joined = joined.filter(condition);
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(joined, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: rows joined with Spark's cross join");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(JoinRowsMeta.class)
        .read("compare.condition", "mainTransformName")
        // The cache and temporary files of Hop's transform
        .noEffect("cacheSize", "directory", "prefix");
  }
}
