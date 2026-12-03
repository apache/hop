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

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.lower;
import static org.apache.spark.sql.functions.when;

import java.util.ArrayList;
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
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Native Spark distinct / dropDuplicates for Unique Rows. Count of duplicates is supported via
 * groupBy. A transform that rejects its duplicates runs as Hop's own transform: Spark puts the rows
 * with the same compare values on one partition, in the order they came in, so with sorted input,
 * as the transform expects, the duplicates Hop's transform finds, and sends to the error hop, are
 * the ones the local engine finds. Unsorted input differs: the local engine only compares a row
 * with the one before it, Spark brings all equal rows together first.
 */
public class SparkUniqueRowsHandler extends SparkBaseTransformHandler {

  private final SparkGenericTransformHandler genericHandler;

  public SparkUniqueRowsHandler(SparkGenericTransformHandler genericHandler) {
    this.genericHandler = genericHandler;
  }

  /** The rejected duplicates are rows of Hop's own transform: they can go to an error hop. */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  public SparkTransformPlan plan(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    UniqueRowsMeta meta = transformMeta(UniqueRowsMeta.class, transformMeta, pipelineMeta);
    return meta.isRejectDuplicateRow()
        ? SparkTransformPlan.of(SparkTransformPlan.Kind.HOP, "SparkTransformPlan.UniqueRows.Reject")
        : SparkTransformPlan.SPARK_CODE;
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

    UniqueRowsMeta meta = new UniqueRowsMeta();
    loadTransformMetadata(meta, transformMeta, metadataProvider, pipelineMeta);

    List<UniqueField> compareFields = meta.getCompareFields();
    List<String> keyNames = new ArrayList<>();
    if (compareFields != null) {
      for (UniqueField field : compareFields) {
        if (StringUtils.isNotEmpty(field.getName())) {
          keyNames.add(field.getName());
        }
      }
    }

    if (meta.isRejectDuplicateRow()) {
      Dataset<Row> placed = keysTogetherInOrder(input, rejectKeys(transformMeta, meta, rowMeta));
      log.logBasic(
          "Unique Rows '"
              + transformMeta.getName()
              + "' rejects duplicates: rows shuffled on "
              + (keyNames.isEmpty() ? "(all columns)" : keyNames)
              + ", Hop's transform on every partition");
      genericHandler.handleTransform(
          log,
          variables,
          runConfigurationName,
          runConfiguration,
          metadataProvider,
          metastoreJson,
          pipelineMeta,
          transformMeta,
          transformDatasetMap,
          spark,
          rowMeta,
          previousTransforms,
          placed);
      return;
    }

    Dataset<Row> output;
    if (meta.isCountRows()) {
      output = distinctWithCount(input, meta, keyNames, rowMeta);
    } else if (keyNames.isEmpty()) {
      output = input.dropDuplicates();
    } else if (hasCaseInsensitive(compareFields)) {
      output = dropDuplicatesCaseInsensitive(input, compareFields, keyNames);
    } else {
      output = input.dropDuplicates(keyNames.toArray(new String[0]));
    }

    output = trackMetrics(output, transformMeta, SparkNativeMetrics.Role.TRANSFORM);
    transformDatasetMap.put(transformMeta.getName(), output);
    log.logBasic(
        "Handled Unique Rows (native Spark) : "
            + transformMeta.getName()
            + " keys="
            + (keyNames.isEmpty() ? "(all columns)" : keyNames)
            + " countRows="
            + meta.isCountRows());
  }

  /**
   * What the rows are shuffled on when Hop's transform rejects the duplicates: the compare fields
   * (all fields when none are set), as Hop compares them. A String compares without case when the
   * field says so, and an empty String equals null: rows Hop finds equal land on one partition.
   */
  private static List<Column> rejectKeys(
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
      Column key = col("`" + field.getName().replace("`", "``") + "`");
      if (valueMeta.isString()) {
        if (field.isCaseInsensitive()) {
          key = lower(key);
        }
        key = when(key.equalTo(""), lit(null).cast("string")).otherwise(key);
      }
      keys.add(key);
    }
    return keys;
  }

  private static boolean hasCaseInsensitive(List<UniqueField> fields) {
    if (fields == null) {
      return false;
    }
    for (UniqueField f : fields) {
      if (f.isCaseInsensitive()) {
        return true;
      }
    }
    return false;
  }

  private static Dataset<Row> dropDuplicatesCaseInsensitive(
      Dataset<Row> input, List<UniqueField> compareFields, List<String> keyNames) {
    // Normalize case-insensitive keys into temp columns, dropDuplicates, drop temps
    Dataset<Row> work = input;
    List<String> dedupeKeys = new ArrayList<>();
    List<String> tempCols = new ArrayList<>();
    for (UniqueField field : compareFields) {
      if (StringUtils.isEmpty(field.getName())) {
        continue;
      }
      if (field.isCaseInsensitive()) {
        String temp = "__ci__" + field.getName();
        work = work.withColumn(temp, lower(col(field.getName())));
        dedupeKeys.add(temp);
        tempCols.add(temp);
      } else {
        dedupeKeys.add(field.getName());
      }
    }
    work = work.dropDuplicates(dedupeKeys.toArray(new String[0]));
    for (String temp : tempCols) {
      work = work.drop(temp);
    }
    return work;
  }

  private static Dataset<Row> distinctWithCount(
      Dataset<Row> input, UniqueRowsMeta meta, List<String> keyNames, IRowMeta rowMeta)
      throws HopException {
    String countField =
        StringUtils.isNotEmpty(meta.getCountField()) ? meta.getCountField() : "count";

    if (keyNames.isEmpty()) {
      // Count duplicates across entire row
      if (rowMeta == null || rowMeta.size() == 0) {
        throw new HopException("Unique Rows with count requires known input fields");
      }
      for (int i = 0; i < rowMeta.size(); i++) {
        keyNames.add(rowMeta.getValueMeta(i).getName());
      }
    }

    Column[] groupCols = keyNames.stream().map(f -> col(f)).toArray(Column[]::new);
    // Hop unique with count keeps one full row + the number of occurrences.
    Dataset<Row> counts =
        input
            .groupBy(groupCols)
            .agg(count(org.apache.spark.sql.functions.lit(1)).alias(countField));
    Dataset<Row> uniqueRows = input.dropDuplicates(keyNames.toArray(new String[0]));
    // A join on column names puts those columns first: back to Hop's layout, the input fields in
    // their order and then the count, or a later transform reads a String where it expects a
    // number
    Column[] layout = new Column[input.columns().length + 1];
    for (int i = 0; i < input.columns().length; i++) {
      layout[i] = col(input.columns()[i]);
    }
    layout[layout.length - 1] = col(countField);
    return uniqueRows.join(counts, keyNames.toArray(new String[0]), "inner").select(layout);
  }
}
