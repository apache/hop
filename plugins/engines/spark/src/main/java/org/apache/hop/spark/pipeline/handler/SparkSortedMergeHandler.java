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
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.sortedmerge.SortedMergeMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

/**
 * Sorted merge as one Spark sort of the union of its inputs: the rows of all inputs in the order of
 * the merge fields, ascending or descending, as Hop's transform merges inputs sorted on them.
 * Values compare as Hop compares them: nulls first ascending and last descending, an empty String
 * as null. Rows with equal merge values come in the order of their inputs, then in the order they
 * came in; Hop's transform puts them in the order its binary search into the rows it holds gives.
 * An input that isn't sorted on the merge fields is sorted here, where Hop's transform stops.
 */
public class SparkSortedMergeHandler extends SparkBaseTransformHandler {

  private static final String INPUT_COLUMN = "__hop_sorted_merge_input";
  private static final String ORDER_COLUMN = "__hop_sorted_merge_order";
  private static final String KEY_COLUMN = "__hop_sorted_merge_key_";

  @Override
  public boolean keepsInputsApart(TransformMeta transformMeta) {
    // Rows with equal merge values come in the order of their inputs
    return true;
  }

  private static List<IRowMeta> layouts(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    List<IRowMeta> layouts = new ArrayList<>();
    for (TransformMeta input : pipelineMeta.findPreviousTransforms(transformMeta, false)) {
      layouts.add(
          SparkHopColumns.normal(
              pipelineMeta.getTransformFields(variables, input, transformMeta, null)));
    }
    return layouts;
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    List<IRowMeta> layouts = layouts(variables, pipelineMeta, transformMeta);
    if (transformMeta.isDoingErrorHandling() || layouts.isEmpty()) {
      return false;
    }
    for (IRowMeta layout : layouts) {
      if (!SparkInputStreams.sameLayout(layouts.get(0), layout)) {
        return false;
      }
    }
    SortedMergeMeta meta = transformMeta(SortedMergeMeta.class, transformMeta, pipelineMeta);
    for (SortedMergeMeta.MergeField field : meta.getMergeFields()) {
      if (!isComparable(layouts.get(layouts.size() - 1).searchValueMeta(field.getFieldName()))) {
        return false;
      }
    }
    return true;
  }

  /** Whether Spark sorts the field as Hop compares it; a field that isn't there is Hop's error. */
  private static boolean isComparable(IValueMeta valueMeta) {
    if (valueMeta == null) {
      return false;
    }
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_STRING ->
          valueMeta.isCollatorDisabled() && !valueMeta.isIgnoreWhitespace();
      case IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE,
          IValueMeta.TYPE_TIMESTAMP,
          IValueMeta.TYPE_BINARY ->
          true;
      default -> false;
    };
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
    SortedMergeMeta meta =
        transformMeta(SortedMergeMeta.class, transformMeta, pipelineMeta, metadataProvider);
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    List<TransformMeta> inputs = pipelineMeta.findPreviousTransforms(transformMeta, false);
    Dataset<Row> merged = null;
    for (int i = 0; i < inputs.size(); i++) {
      Dataset<Row> rows =
          SparkInputStreams.rows(transformDatasetMap, inputs.get(i), transformMeta, log);
      List<Column> select = SparkInputStreams.byPosition(rows, output);
      select.add(functions.lit(i).as(INPUT_COLUMN));
      select.add(functions.monotonically_increasing_id().as(ORDER_COLUMN));
      Dataset<Row> numbered = rows.select(select.toArray(new Column[0]));
      merged = merged == null ? numbered : merged.union(numbered);
    }

    // Hop compares with the metadata of one input, the last one that has rows: without case, for
    // example, when a Sort rows before it sorted without case
    List<IRowMeta> layouts = layouts(variables, pipelineMeta, transformMeta);
    IRowMeta compared = layouts.get(layouts.size() - 1);
    SparkSortKeys sortKeys = new SparkSortKeys(KEY_COLUMN);
    List<Column> order = new ArrayList<>();
    for (SortedMergeMeta.MergeField field : meta.getMergeFields()) {
      int index = compared.indexOfValue(field.getFieldName());
      Column key =
          sortKeys.key(
              SparkHopColumns.col(output.getValueMeta(index).getName()),
              compared.getValueMeta(index));
      order.add(field.isAscending() ? key.asc() : key.desc());
    }
    order.add(functions.col(INPUT_COLUMN).asc());
    order.add(functions.col(ORDER_COLUMN).asc());
    // Kept, because Spark samples the rows first, in a job of its own: the transforms before the
    // merge run once, and every row keeps the number it got
    merged = getPersistedDatasets().persist(sortKeys.addTo(merged));
    Dataset<Row> sorted =
        sortKeys.dropFrom(
            merged.orderBy(order.toArray(new Column[0])).drop(INPUT_COLUMN, ORDER_COLUMN));

    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(sorted, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: inputs merged with one Spark sort");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SortedMergeMeta.class)
        .read("mergeFields.ascending")
        .differs(
            "Rows with equal merge values from different inputs come in the order of the inputs;"
                + " Hop's transform puts them in the order of its binary search. An input out of"
                + " the merge order is sorted; Hop's transform stops",
            "mergeFields.fieldName");
  }
}
