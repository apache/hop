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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.rowgenerator.RowGeneratorMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/**
 * Row generator as Spark's range: the rows are made in parallel on the source partitions instead of
 * in one task. Every row is the same, so Hop's own transform makes one of them, on the driver, and
 * its values become literals. A generator that never ends runs as Hop's transform.
 */
public class SparkRowGeneratorHandler extends SparkBaseTransformHandler {

  @Override
  public boolean isInput() {
    return true;
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    RowGeneratorMeta meta = transformMeta(RowGeneratorMeta.class, transformMeta, pipelineMeta);
    // The row time fields are only added to a generator that never ends
    return !meta.isNeverEnding()
        && !SparkColumnTransformHandler.usesPartitionVariables(variables, transformMeta)
        && limit(meta, variables) >= 0
        && pipelineMeta.findPreviousTransforms(transformMeta, true).isEmpty();
  }

  private static long limit(RowGeneratorMeta meta, IVariables variables) {
    return Const.toLongExpanded(variables.resolve(meta.getRowLimit()), -1L);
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
    long rows =
        limit(transformMeta(RowGeneratorMeta.class, transformMeta, pipelineMeta), variables);
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);

    // One row from Hop's own transform: a copy of its metadata that makes one row, without metrics
    RowGeneratorMeta oneRow =
        (RowGeneratorMeta)
            transformMeta(RowGeneratorMeta.class, transformMeta, pipelineMeta, metadataProvider)
                .clone();
    oneRow.setRowLimit("1");
    TransformMeta probeMeta =
        new TransformMeta(transformMeta.getTransformPluginId(), transformMeta.getName(), oneRow);
    // The probe has the transform's name and so its hops: it hands them its row as the transform
    probeMeta.setDistributes(transformMeta.isDistributes());
    Map<String, Dataset<Row>> probe = new HashMap<>();
    hopTransformHandler(false)
        .handleTransform(
            log,
            variables,
            runConfigurationName,
            runConfiguration,
            metadataProvider,
            metastoreJson,
            pipelineMeta,
            probeMeta,
            probe,
            spark,
            rowMeta,
            List.of(),
            null);
    List<Row> made = probe.get(probeMeta.getName()).collectAsList();
    if (made.size() != 1) {
      throw new HopException(
          "Row generator '" + transformMeta.getName() + "' made " + made.size() + " rows for one");
    }
    Row row = made.get(0);
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < output.size(); i++) {
      select.add(
          SparkHopColumns.as(functions.lit(row.get(i)), output.getValueMeta(i))
              .as(output.getValueMeta(i).getName()));
    }
    int partitions = SparkGenericTransformHandler.sourcePartitions(variables, runConfiguration);
    Dataset<Row> generated =
        spark.range(0, rows, 1, partitions).select(select.toArray(new Column[0]));
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(generated, transformMeta, SparkNativeMetrics.Role.INPUT));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: "
            + rows
            + " rows made by Spark over "
            + partitions
            + " partitions");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(RowGeneratorMeta.class)
        .read("neverEnding", "rowLimit")
        // Hop's transform makes the one row every generated row copies
        .byHop(
            "fields.currency",
            "fields.decimal",
            "fields.format",
            "fields.group",
            "fields.length",
            "fields.name",
            "fields.precision",
            "fields.setEmptyString",
            "fields.type",
            "fields.value")
        // Only for a generator that never ends, which runs as Hop's transform
        .declined("intervalInMs", "lastTimeField", "rowTimeField");
  }
}
