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
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.clonerow.CloneRowMeta;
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
 * Clone row as Spark's explode: every row, then its clones, the clone flag false for the row and
 * true for the clones, the clone number 0 for the row and 1 to n for the clones. The number of
 * clones is the setting (as Const.toIntExpanded reads it) or an Integer field, whose null fails the
 * run as it does in the transform. A number in a field of another type runs as Hop's transform.
 */
public class SparkCloneRowHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  private static final String CLONE = "__hop_clone";

  private static final int MAX_CLONES = 1_000_000;

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || SparkColumnTransformHandler.usesPartitionVariables(variables, transformMeta)) {
      return false;
    }
    CloneRowMeta meta = transformMeta(CloneRowMeta.class, transformMeta, pipelineMeta);
    if (meta.isAddCloneFlag() && Utils.isEmpty(variables.resolve(meta.getCloneFlagField()))
        || meta.isAddCloneNum() && Utils.isEmpty(variables.resolve(meta.getCloneNumField()))) {
      // The transform refuses this
      return false;
    }
    if (meta.isNrCloneInField()) {
      IRowMeta input =
          SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
      IValueMeta field = input.searchValueMeta(meta.getNrCloneField());
      return field != null && field.isInteger();
    }
    // Spark holds the clones of a row in memory, Hop's transform writes them one by one
    return Const.toIntExpanded(variables.resolve(meta.getNrClones()), 0) <= MAX_CLONES;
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
      throw new HopException("Clone row '" + transformMeta.getName() + "' has no input");
    }
    CloneRowMeta meta = transformMeta(CloneRowMeta.class, transformMeta, pipelineMeta);
    Column clones;
    if (meta.isNrCloneInField()) {
      Column field = SparkHopColumns.col(meta.getNrCloneField());
      clones =
          functions
              .when(
                  field.isNull(),
                  functions.raise_error(
                      functions.lit(
                          "Clone row '"
                              + transformMeta.getName()
                              + "': the number of clones is null")))
              .otherwise(field);
    } else {
      clones = functions.lit((long) Const.toIntExpanded(variables.resolve(meta.getNrClones()), 0));
    }
    // 0 is the row itself, 1 to n its clones; a negative number gives none
    Column numbers =
        functions.sequence(
            functions.lit(0L), functions.greatest(clones.cast("long"), functions.lit(0L)));
    Dataset<Row> exploded = input.withColumn(CLONE, functions.explode(numbers));

    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < rowMeta.size(); i++) {
      String name = rowMeta.getValueMeta(i).getName();
      select.add(
          SparkHopColumns.carried(SparkHopColumns.col(name), output.getValueMeta(i)).as(name));
    }
    int next = rowMeta.size();
    if (meta.isAddCloneFlag()) {
      IValueMeta flagMeta = output.getValueMeta(next++);
      select.add(SparkHopColumns.as(functions.col(CLONE).gt(0), flagMeta).as(flagMeta.getName()));
    }
    if (meta.isAddCloneNum()) {
      IValueMeta numMeta = output.getValueMeta(next);
      select.add(SparkHopColumns.as(functions.col(CLONE), numMeta).as(numMeta.getName()));
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(
            exploded.select(select.toArray(new Column[0])),
            transformMeta,
            SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: rows cloned with Spark's explode");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(CloneRowMeta.class)
        .read(
            "addCloneFlag",
            "addCloneNum",
            "cloneFlagField",
            "cloneNumField",
            "nrCloneField",
            "nrCloneInField",
            "nrClones");
  }
}
