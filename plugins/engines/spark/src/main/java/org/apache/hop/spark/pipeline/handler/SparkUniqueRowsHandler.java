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
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * Unique rows over all partitions: the first row of each set of equal compare values (all fields
 * when none are set), in the order the rows came in, with the size of the set as the count field.
 * Hop's transform compares a row with the one before it, on input sorted on the compare fields:
 * there the equal rows are next to each other and both give the same rows. As Hop's transform
 * compares, an empty String is null, two nulls are equal and a String compares without case when
 * its compare field says so. Rejected duplicates go to the error hop, in the order they came in,
 * with the count of their set so far when the transform counts. With a limit on the number of
 * errors Hop's transform rejects them, as Spark can't stop a run at the Nth error: Spark first puts
 * the rows with the same compare values on one partition, in the order they came in.
 */
public class SparkUniqueRowsHandler extends SparkBaseTransformHandler {

  private static final String ORDER = "__hop_unique_order";
  private static final String RANK = "__hop_unique_rank";
  private static final String COUNT = "__hop_unique_count";

  private final SparkGenericTransformHandler genericHandler;

  public SparkUniqueRowsHandler(SparkGenericTransformHandler genericHandler) {
    this.genericHandler = genericHandler;
  }

  /** The duplicates, when the transform rejects them: the rows after the first of each set. */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  public SparkTransformPlan plan(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    UniqueRowsMeta meta = transformMeta(UniqueRowsMeta.class, transformMeta, pipelineMeta);
    return rejectsWithLimits(meta, transformMeta, variables)
        ? SparkTransformPlan.of(SparkTransformPlan.Kind.HOP, "SparkTransformPlan.UniqueRows.Reject")
        : SparkTransformPlan.SPARK_CODE;
  }

  /** Hop's transform stops after a number of duplicates, which Spark can't do. */
  private static boolean rejectsWithLimits(
      UniqueRowsMeta meta, TransformMeta transformMeta, IVariables variables) {
    return meta.isRejectDuplicateRow()
        && transformMeta.isDoingErrorHandling()
        && hasErrorLimits(transformMeta, variables);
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
      throw new HopException(
          "Unique Rows transform '" + transformMeta.getName() + "' has no input Dataset");
    }

    UniqueRowsMeta meta =
        transformMeta(UniqueRowsMeta.class, transformMeta, pipelineMeta, metadataProvider);

    if (rejectsWithLimits(meta, transformMeta, variables)) {
      log.logBasic(
          "Unique Rows '"
              + transformMeta.getName()
              + "' rejects duplicates with a limit on the errors: Hop's transform on every"
              + " partition, the rows shuffled on the compare fields");
      genericHandler.handleArrangedTransform(
          log,
          variables,
          runConfigurationName,
          runConfiguration,
          metastoreJson,
          pipelineMeta,
          transformMeta,
          transformDatasetMap,
          spark,
          rowMeta,
          previousTransforms,
          keysTogetherInOrder(input, compareKeys(transformMeta, meta, rowMeta)));
      return;
    }

    IRowMeta fields = SparkHopColumns.normal(rowMeta);
    List<Column> keys = compareKeys(transformMeta, meta, fields);
    WindowSpec equal = Window.partitionBy(keys.toArray(new Column[0]));
    Dataset<Row> numbered =
        input
            .withColumn(ORDER, functions.monotonically_increasing_id())
            .withColumn(RANK, functions.row_number().over(equal.orderBy(functions.col(ORDER))));
    if (meta.isCountRows()) {
      numbered = numbered.withColumn(COUNT, functions.count(functions.lit(1)).over(equal));
    }
    if (transformMeta.isDoingErrorHandling() && meta.isRejectDuplicateRow()) {
      // The output and the error hop both read the rows: kept, so the transforms before this one
      // run once
      numbered = getPersistedDatasets().persist(numbered);
    }
    Dataset<Row> first =
        numbered.filter(functions.col(RANK).equalTo(1)).orderBy(functions.col(ORDER));

    IRowMeta output = fields.clone();
    meta.getFields(output, transformMeta.getName(), null, null, variables, metadataProvider);
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < fields.size(); i++) {
      String name = fields.getValueMeta(i).getName();
      select.add(SparkHopColumns.as(SparkHopColumns.col(name), output.getValueMeta(i)).as(name));
    }
    if (meta.isCountRows()) {
      IValueMeta countMeta = output.getValueMeta(fields.size());
      select.add(SparkHopColumns.as(functions.col(COUNT), countMeta).as(countMeta.getName()));
    }
    Dataset<Row> result = first.select(select.toArray(new Column[0]));

    result = trackMetrics(result, transformMeta, SparkNativeMetrics.Role.TRANSFORM);
    transformDatasetMap.put(transformMeta.getName(), result);
    if (transformMeta.isDoingErrorHandling()) {
      putErrorRows(
          transformDatasetMap,
          variables,
          pipelineMeta,
          transformMeta,
          spark,
          meta.isRejectDuplicateRow()
              ? duplicates(variables, meta, pipelineMeta, transformMeta, fields, numbered)
              : null);
    }
    log.logBasic(
        "Handled Unique Rows (native Spark) : "
            + transformMeta.getName()
            + " keys="
            + keys
            + " countRows="
            + meta.isCountRows());
  }

  /**
   * The compare fields (all fields when none are set) as Hop compares them: rows Hop finds equal
   * have equal keys. A String compares without case when the field says so, and an empty String
   * equals null.
   */
  private static List<Column> compareKeys(
      TransformMeta transformMeta, UniqueRowsMeta meta, IRowMeta rowMeta) throws HopException {
    List<UniqueField> fields = new ArrayList<>();
    if (meta.getCompareFields() != null) {
      for (UniqueField field : meta.getCompareFields()) {
        if (StringUtils.isNotEmpty(field.getName())) {
          fields.add(field);
        }
      }
    }
    if (fields.isEmpty()) {
      for (String name : rowMeta.getFieldNames()) {
        fields.add(new UniqueField(name, false));
      }
    }
    List<Column> keys = new ArrayList<>();
    for (UniqueField field : fields) {
      IValueMeta valueMeta = rowMeta.searchValueMeta(field.getName());
      if (valueMeta == null) {
        throw new HopException(
            "Unique Rows '"
                + transformMeta.getName()
                + "': compare field '"
                + field.getName()
                + "' is not in the input");
      }
      Column key = SparkHopColumns.col(field.getName());
      if (valueMeta.isString()) {
        if (field.isCaseInsensitive()) {
          // As compareToIgnoreCase: the upper case, then the lower case of each character
          key = functions.lower(functions.upper(key));
        }
        if (SparkHopColumns.emptyStringIsNull()) {
          key = functions.when(key.equalTo(""), functions.lit(null).cast("string")).otherwise(key);
        }
      }
      keys.add(key);
    }
    return keys;
  }

  /**
   * The duplicates as Hop's transform rejects them: in the order they came in, each with the count
   * of its set so far when the transform counts, one error, the description of the transform, the
   * compare fields that were set and code UNR001.
   */
  private static Dataset<Row> duplicates(
      IVariables variables,
      UniqueRowsMeta meta,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta fields,
      Dataset<Row> numbered)
      throws HopException {
    List<String> compared = new ArrayList<>();
    if (meta.getCompareFields() != null) {
      for (UniqueField field : meta.getCompareFields()) {
        compared.add(field.getName());
      }
    }
    String description =
        StringUtils.isEmpty(meta.getErrorDescription())
            ? null
            : variables.resolve(meta.getErrorDescription());
    TransformErrorMeta errorMeta = transformMeta.getTransformErrorMeta();
    Map<String, Column> errorValues = new HashMap<>();
    errorValues.put(variables.resolve(errorMeta.getNrErrorsValueName()), functions.lit(1L));
    errorValues.put(
        variables.resolve(errorMeta.getErrorDescriptionsValueName()),
        functions.lit(description).cast(DataTypes.StringType));
    errorValues.put(
        variables.resolve(errorMeta.getErrorFieldsValueName()),
        functions
            .lit(compared.isEmpty() ? null : String.join(",", compared))
            .cast(DataTypes.StringType));
    errorValues.put(variables.resolve(errorMeta.getErrorCodesValueName()), functions.lit("UNR001"));

    // The layout Hop gives the error hop: the input fields, the count, the error fields
    IRowMeta errorRowMeta =
        pipelineMeta.getTransformFields(
            variables, transformMeta, errorMeta.getTargetTransform(), null);
    int errorFieldsStart = errorRowMeta.size() - errorMeta.getErrorRowMeta(variables).size();
    List<Column> select = new ArrayList<>();
    for (int i = 0; i < errorRowMeta.size(); i++) {
      IValueMeta valueMeta = errorRowMeta.getValueMeta(i);
      String name = valueMeta.getName();
      Column value;
      if (i >= errorFieldsStart) {
        value = errorValues.get(name);
      } else if (i < fields.size()) {
        value = SparkHopColumns.col(name);
      } else {
        // Hop's transform counts the set on after it sent the duplicate
        value = functions.col(RANK).minus(1).cast(DataTypes.LongType);
      }
      select.add(SparkHopColumns.as(value, valueMeta).as(name));
    }
    return numbered
        .filter(functions.col(RANK).gt(1))
        .orderBy(functions.col(ORDER))
        .select(select.toArray(new Column[0]));
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(UniqueRowsMeta.class)
        .read("compareFields.caseInsensitive", "compareFields.name", "countField", "countRows")
        .read("errorDescription", "rejectDuplicateRow");
  }
}
