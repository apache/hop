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
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.functions;

/**
 * Sort rows as one Spark sort over all partitions. Rows with the same sort values keep their order,
 * as in Hop's sort; the input order of a Spark dataset is the order of its partitions. Nulls come
 * first ascending and last descending, as Hop compares them; a String sorted without case compares
 * as Java's compareToIgnoreCase does for the letters a case change keeps one character. "Only pass
 * unique rows" keeps the first row of each set of equal sort values. A field sorted with a collator
 * runs as Hop's transform, on one partition with all rows.
 */
public class SparkSortRowsHandler extends SparkBaseTransformHandler {

  private static final String ORDER = "__hop_sort_order";

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    SortRowsMeta meta = transformMeta(SortRowsMeta.class, transformMeta, pipelineMeta);
    for (SortRowsField field : meta.getSortFields()) {
      if (StringUtils.isNotEmpty(field.getFieldName()) && field.isCollatorEnabled()) {
        // A java.text.Collator of the default locale: Spark has no equivalent
        return false;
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

    if (input == null) {
      throw new HopException(
          "Sort Rows transform '" + transformMeta.getName() + "' has no input Dataset");
    }

    SortRowsMeta meta =
        transformMeta(SortRowsMeta.class, transformMeta, pipelineMeta, metadataProvider);

    List<SortRowsField> sortFields = meta.getSortFields();
    if (sortFields == null || sortFields.isEmpty()) {
      throw new HopException(
          "Sort Rows '" + transformMeta.getName() + "' has no sort fields configured");
    }

    IRowMeta fields = SparkHopColumns.normal(rowMeta);
    List<Column> keys = new ArrayList<>();
    List<Column> orderCols = new ArrayList<>();
    for (SortRowsField field : sortFields) {
      if (StringUtils.isEmpty(field.getFieldName())) {
        continue;
      }
      Column key = SparkHopColumns.col(field.getFieldName());
      IValueMeta valueMeta = fields.searchValueMeta(field.getFieldName());
      if (valueMeta != null && valueMeta.isString() && SparkHopColumns.emptyStringIsNull()) {
        // Hop compares an empty String as null
        key = functions.when(key.equalTo(""), functions.lit(null).cast("string")).otherwise(key);
      }
      if (!field.isCaseSensitive() && valueMeta != null && valueMeta.isString()) {
        // As compareToIgnoreCase: the upper case, then the lower case of each character
        key = functions.lower(functions.upper(key));
      }
      keys.add(key);
      // Hop: ascending=true means ASC; false means DESC
      orderCols.add(field.isAscending() ? key.asc() : key.desc());
    }
    if (orderCols.isEmpty()) {
      throw new HopException(
          "Sort Rows '" + transformMeta.getName() + "' has no valid sort field names");
    }
    // Equal sort values keep their input order
    orderCols.add(functions.col(ORDER).asc());

    // Kept, because Spark samples the rows first, in a job of its own: the transforms before the
    // sort run once, and every row keeps the number it got
    Dataset<Row> numbered =
        getPersistedDatasets()
            .persist(input.withColumn(ORDER, functions.monotonically_increasing_id()));
    if (meta.isOnlyPassingUniqueRows()) {
      // The first row of each set of equal sort values, as the sorted rows give it
      numbered =
          numbered
              .withColumn(
                  ORDER + "_rank",
                  functions
                      .row_number()
                      .over(
                          Window.partitionBy(keys.toArray(new Column[0]))
                              .orderBy(functions.col(ORDER))))
              .filter(functions.col(ORDER + "_rank").equalTo(1))
              .drop(ORDER + "_rank");
    }
    Dataset<Row> output = numbered.orderBy(orderCols.toArray(new Column[0])).drop(ORDER);

    output = trackMetrics(output, transformMeta, SparkNativeMetrics.Role.TRANSFORM);
    transformDatasetMap.put(transformMeta.getName(), output);
    log.logBasic(
        "Handled Sort Rows (native Spark) : "
            + transformMeta.getName()
            + " fields="
            + sortFields.size()
            + " unique="
            + meta.isOnlyPassingUniqueRows());
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SortRowsMeta.class)
        .read(
            "onlyPassingUniqueRows",
            "sortFields.ascending",
            "sortFields.caseSensitive",
            "sortFields.fieldName")
        .declined("sortFields.collatorEnabled", "sortFields.collatorStrength")
        // Memory and temporary files of Hop's sort
        .noEffect(
            "compressFiles",
            "compressFilesVariable",
            "compressionLevel",
            "directory",
            "freeMemoryLimit",
            "prefix",
            "sortSize")
        .differs(
            "Hop sorts the rows of each set of equal pre-sorted values, here all rows are sorted:"
                + " the same when the input is sorted on them",
            "sortFields.preSortedField");
  }
}
