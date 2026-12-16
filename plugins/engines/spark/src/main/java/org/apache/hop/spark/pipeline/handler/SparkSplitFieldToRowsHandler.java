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
import java.util.regex.Pattern;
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
import org.apache.hop.pipeline.transforms.splitfieldtorows.SplitFieldToRowsMeta;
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
 * Split field to rows as Spark's split and posexplode: Pattern.split(value, -1) as the transform
 * splits (the delimiter quoted, or a regular expression), a null split as an empty string, one row
 * per part with its number counted per input row. An enclosure (the transform's own parser), a row
 * number counted over the whole stream and a split field that isn't a plain String run as Hop's
 * transform.
 */
public class SparkSplitFieldToRowsHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  private static final String PART = "__hop_part";
  private static final String POSITION = "__hop_position";

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || SparkColumnTransformHandler.usesPartitionVariables(variables, transformMeta)) {
      return false;
    }
    SplitFieldToRowsMeta meta =
        transformMeta(SplitFieldToRowsMeta.class, transformMeta, pipelineMeta);
    String enclosure = variables.resolve(Const.NVL(meta.getEnclosure(), ""));
    if (!Utils.isEmpty(enclosure) && !meta.isIsDelimiterRegex()) {
      return false;
    }
    if (meta.isIncludeRowNumber()
        && (!meta.isResetRowNumber()
            || Utils.isEmpty(variables.resolve(meta.getRowNumberField())))) {
      return false;
    }
    if (meta.isIsDelimiterRegex() && pattern(meta, variables).isEmpty()) {
      // Between all characters: Spark leaves out the empty part at the end
      return false;
    }
    if (Utils.isEmpty(meta.getNewFieldname())) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IValueMeta field = input.searchValueMeta(variables.resolve(meta.getSplitField()));
    if (field == null || !field.isString() || !SparkHopColumns.isReadAsIs(field)) {
      return false;
    }
    try {
      Pattern.compile(pattern(meta, variables));
    } catch (RuntimeException e) {
      return false;
    }
    return true;
  }

  private static String pattern(SplitFieldToRowsMeta meta, IVariables variables) {
    String delimiter = variables.resolve(Const.nullToEmpty(meta.getDelimiter()));
    return meta.isIsDelimiterRegex() ? delimiter : Pattern.quote(delimiter);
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
      throw new HopException("Split field to rows '" + transformMeta.getName() + "' has no input");
    }
    SplitFieldToRowsMeta meta =
        transformMeta(SplitFieldToRowsMeta.class, transformMeta, pipelineMeta);
    String splitField = variables.resolve(meta.getSplitField());
    Column value = functions.coalesce(SparkHopColumns.col(splitField), functions.lit(""));
    Dataset<Row> exploded =
        input.select(
            functions.col("*"),
            functions
                .posexplode(functions.split(value, pattern(meta, variables), -1))
                .as(new String[] {POSITION, PART}));

    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    boolean rowNumber = meta.isIncludeRowNumber();
    int newIndex = output.size() - (rowNumber ? 2 : 1);
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < newIndex; i++) {
      String name = output.getValueMeta(i).getName();
      select.add(
          SparkHopColumns.carried(SparkHopColumns.col(name), output.getValueMeta(i)).as(name));
    }
    IValueMeta newField = output.getValueMeta(newIndex);
    select.add(SparkHopColumns.as(functions.col(PART), newField).as(newField.getName()));
    if (rowNumber) {
      IValueMeta number = output.getValueMeta(newIndex + 1);
      select.add(SparkHopColumns.as(functions.col(POSITION).plus(1), number).as(number.getName()));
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
            + "' natively: split with Spark's split and posexplode");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SplitFieldToRowsMeta.class)
        .read(
            "delimiter",
            "enclosure",
            "includeRowNumber",
            "isDelimiterRegex",
            "newFieldname",
            "resetRowNumber",
            "splitField")
        .outputFields("excludeSplitField", "rowNumberField");
  }
}
