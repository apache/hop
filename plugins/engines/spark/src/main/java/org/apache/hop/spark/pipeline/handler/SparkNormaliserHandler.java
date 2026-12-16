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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.normaliser.NormaliserField;
import org.apache.hop.pipeline.transforms.normaliser.NormaliserMeta;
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
 * Row normaliser as Spark's explode: per input row one row per type, in the order the types first
 * appear, with the fields that aren't normalised, the type and the normalised fields; a normalised
 * field without an input field of that type is null. A normalised field of mixed types holds the
 * text Hop writes for each value: as a Spark expression where there is one, Hop's own conversion as
 * a Spark function otherwise (dates, booleans).
 */
public class SparkNormaliserHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  private static final String NORMALISED = "__hop_normalised";

  /**
   * The normalisation: the copied fields and the exploded rows, then the output fields from them.
   */
  record Plan(List<Column> explode, List<Column> select) {
    Dataset<Row> apply(Dataset<Row> input) {
      return input.select(explode.toArray(new Column[0])).select(select.toArray(new Column[0]));
    }
  }

  /** The plan, or null where the transform fails or Spark can't write a value as Hop does. */
  static Plan plan(NormaliserMeta meta, IRowMeta input, IRowMeta output, IVariables variables)
      throws HopException {
    List<NormaliserField> fields = meta.getFieldsToNormalise(input, variables);
    if (fields.isEmpty() || NormaliserMeta.getDuplicateMapping(fields) != null) {
      return null;
    }
    if (meta.isNormalisingAllFields()
        && meta.getKeyFieldNames(variables).stream().anyMatch(k -> input.indexOfValue(k) < 0)) {
      // Hop's transform stops on a key field that isn't there
      return null;
    }
    List<String> normNames = NormaliserMeta.getNormalisedFieldNames(fields);
    int firstNorm = output.size() - normNames.size();
    // Per type, in the order it first appears, the value of each normalised field
    Map<String, Column[]> types = new LinkedHashMap<>();
    boolean[] normalised = new boolean[input.size()];
    for (NormaliserField field : fields) {
      int index = input.indexOfValue(field.getName());
      if (index < 0) {
        return null;
      }
      normalised[index] = true;
      int norm = normNames.indexOf(field.getNorm());
      IValueMeta source = input.getValueMeta(index);
      IValueMeta target = output.getValueMeta(firstNorm + norm);
      Column value = SparkHopColumns.col(field.getName());
      if (source.getType() != target.getType()) {
        // Mixed types: the text of each value, target.convertData as Hop does it
        if (!target.isString() || !SparkHopColumns.isReadAsIs(source)) {
          return null;
        }
        Column text = SparkHopColumns.text(value, source);
        value = text != null ? text : SparkHopConversion.column(value, source, target);
      }
      types.computeIfAbsent(field.getValue(), t -> new Column[normNames.size()])[norm] = value;
    }
    List<Column> explode = new ArrayList<>();
    List<Column> select = new ArrayList<>();
    int next = 0;
    for (int i = 0; i < input.size(); i++) {
      if (!normalised[i]) {
        String name = input.getValueMeta(i).getName();
        IValueMeta valueMeta = output.getValueMeta(next++);
        explode.add(SparkHopColumns.col(name).as("c" + i));
        select.add(
            SparkHopColumns.carried(functions.col("c" + i), valueMeta).as(valueMeta.getName()));
      }
    }
    if (next + 1 != firstNorm) {
      return null;
    }
    List<Column> rows = new ArrayList<>();
    for (Map.Entry<String, Column[]> type : types.entrySet()) {
      List<Column> values = new ArrayList<>();
      values.add(functions.lit(type.getKey()).cast("string").as("t"));
      for (int n = 0; n < normNames.size(); n++) {
        Column value = type.getValue()[n] == null ? functions.lit(null) : type.getValue()[n];
        values.add(SparkHopColumns.carried(value, output.getValueMeta(firstNorm + n)).as("n" + n));
      }
      rows.add(functions.struct(values.toArray(new Column[0])));
    }
    explode.add(functions.explode(functions.array(rows.toArray(new Column[0]))).as(NORMALISED));
    IValueMeta typeMeta = output.getValueMeta(next);
    select.add(
        SparkHopColumns.as(functions.col(NORMALISED + ".t"), typeMeta).as(typeMeta.getName()));
    for (int n = 0; n < normNames.size(); n++) {
      IValueMeta normMeta = output.getValueMeta(firstNorm + n);
      select.add(functions.col(NORMALISED + ".n" + n).as(normMeta.getName()));
    }
    return new Plan(explode, select);
  }

  private static Plan plan(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    return plan(
        transformMeta(NormaliserMeta.class, transformMeta, pipelineMeta),
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta)),
        pipelineMeta.getTransformFields(variables, transformMeta),
        variables);
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || SparkColumnTransformHandler.usesPartitionVariables(variables, transformMeta)) {
      return false;
    }
    try {
      return plan(variables, pipelineMeta, transformMeta) != null;
    } catch (HopTransformException e) {
      // A field to normalise isn't there: Hop's transform fails on it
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
    if (input == null) {
      throw new HopException("Row normaliser '" + transformMeta.getName() + "' has no input");
    }
    Plan plan =
        plan(
            transformMeta(NormaliserMeta.class, transformMeta, pipelineMeta),
            SparkHopColumns.normal(rowMeta),
            pipelineMeta.getTransformFields(variables, transformMeta),
            variables);
    if (plan == null) {
      throw new HopException(
          "Row normaliser '" + transformMeta.getName() + "' has no Spark expression");
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(plan.apply(input), transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: rows normalised with Spark's explode");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(NormaliserMeta.class)
        .read(
            "typeField",
            "valueField",
            "normaliserFields.name",
            "normaliserFields.value",
            "normaliserFields.norm",
            // Kept on every row when every other field is normalised, see getFieldsToNormalise
            "keyFields.name");
  }
}
