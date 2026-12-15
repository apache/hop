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

import static org.apache.spark.sql.functions.array_position;
import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.call_function;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.collect_list;
import static org.apache.spark.sql.functions.collect_set;
import static org.apache.spark.sql.functions.concat_ws;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.last;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.max_by;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.min_by;
import static org.apache.spark.sql.functions.percentile_approx;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.slice;
import static org.apache.spark.sql.functions.sort_array;
import static org.apache.spark.sql.functions.stddev_pop;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.GGroup;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta.GroupType;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Native Spark implementation of Memory Group By using Dataset groupBy + aggregate (global
 * shuffle). Spark aggregates the values as Hop reads them, and the results get the types the
 * transform declares. Median and Percentile are the exception: Spark's percentile_approx scales to
 * large groups, but takes a value from the data where Hop calculates between two.
 */
public class SparkMemoryGroupByHandler extends SparkBaseTransformHandler {

  /** The start of the names of the columns in between, which no field has. */
  private static final String PREFIX = "__hop_group_";

  /** How many rows came in, next to the aggregates: an aggregate of no rows isn't a row for Hop. */
  private static final String INPUT_ROWS = PREFIX + "input_rows";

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
          "Memory Group By transform '" + transformMeta.getName() + "' has no input Dataset");
    }

    MemoryGroupByMeta meta =
        transformMeta(MemoryGroupByMeta.class, transformMeta, pipelineMeta, metadataProvider);
    IRowMeta fields = SparkHopColumns.normal(rowMeta);

    List<Column> groups = new ArrayList<>();
    List<String> groupFields = new ArrayList<>();
    for (GGroup group : meta.getGroups()) {
      if (StringUtils.isNotEmpty(group.getField())) {
        IValueMeta field = field(fields, group.getField(), transformMeta);
        // An empty String and null are one group
        groups.add(
            nullWhenEmpty(
                    SparkHopColumns.carried(SparkHopColumns.col(group.getField()), field), field)
                .as(PREFIX + "key_" + groups.size()));
        groupFields.add(group.getField());
      }
    }
    if (groups.isEmpty() && meta.getAggregates().isEmpty()) {
      throw new HopException(
          "Memory Group By '" + transformMeta.getName() + "' has no group or aggregate fields");
    }

    // The fields of the output: the groups, then the aggregates
    IRowMeta outputMeta = fields.clone();
    meta.getFields(outputMeta, transformMeta.getName(), null, null, variables, metadataProvider);
    if (outputMeta.size() != groups.size() + meta.getAggregates().size()) {
      throw new HopException(
          "Memory Group By '"
              + transformMeta.getName()
              + "': not every group and aggregate has a name, a type and a field of the input");
    }

    Aggregation aggregation = new Aggregation(variables);
    List<Column> results = new ArrayList<>();
    for (int i = 0; i < groups.size(); i++) {
      results.add(col(PREFIX + "key_" + i).as(outputMeta.getValueMeta(i).getName()));
    }
    for (GAggregate aggregate : meta.getAggregates()) {
      IValueMeta subject =
          aggregate.getType() == GroupType.CountAny
              ? null
              : field(fields, aggregate.getSubject(), transformMeta);
      IValueMeta target = outputMeta.getValueMeta(results.size());
      results.add(aggregation.result(aggregate, subject, target).as(target.getName()));
    }

    Dataset<Row> output;
    if (meta.getAggregates().isEmpty()) {
      // Distinct groups only
      output = input.select(groups.toArray(new Column[0])).distinct();
    } else {
      Column[] aggs = aggregation.columns.toArray(new Column[0]);
      output =
          input
              .groupBy(groups.toArray(new Column[0]))
              .agg(aggs[0], Arrays.copyOfRange(aggs, 1, aggs.length));
      if (groups.isEmpty() && !meta.isAlwaysGivingBackOneRow()) {
        // Spark's aggregate without group fields gives one row for no input
        output = output.filter(col(INPUT_ROWS).gt(0));
      }
    }
    output = output.select(results.toArray(new Column[0]));
    if (!groups.isEmpty() && meta.isAlwaysGivingBackOneRow()) {
      output = orOneRow(output, groups.size(), meta, outputMeta, transformMeta, spark);
    }

    output = trackMetrics(output, transformMeta, SparkNativeMetrics.Role.TRANSFORM);
    transformDatasetMap.put(transformMeta.getName(), output);
    log.logBasic(
        "Handled Memory Group By (native Spark) : "
            + transformMeta.getName()
            + " groups="
            + groupFields
            + " aggregates="
            + meta.getAggregates().size());
  }

  private static IValueMeta field(IRowMeta fields, String name, TransformMeta transformMeta)
      throws HopException {
    IValueMeta field = fields.searchValueMeta(name);
    if (field == null) {
      throw new HopException(
          "Memory Group By '"
              + transformMeta.getName()
              + "': field '"
              + name
              + "' is not in the input");
    }
    return field;
  }

  private static Column nullWhenEmpty(Column value, IValueMeta field) {
    return field.isString() && SparkHopColumns.emptyStringIsNull()
        ? when(value.notEqual(""), value)
        : value;
  }

  /**
   * With group fields and "always give back one row", no input gives a single row of null group
   * values, 0 for the counts and null for the other aggregates.
   *
   * <p>Never reads the input again to find out: that runs the transforms before this one a second
   * time, and a Table output among them writes its rows twice.
   */
  private Dataset<Row> orOneRow(
      Dataset<Row> output,
      int groupCount,
      MemoryGroupByMeta meta,
      IRowMeta outputMeta,
      TransformMeta transformMeta,
      SparkSession spark) {
    List<Column> values = new ArrayList<>();
    for (int i = 0; i < outputMeta.size(); i++) {
      boolean counts = i >= groupCount && counts(meta.getAggregates().get(i - groupCount));
      values.add(
          lit(counts ? 0L : null)
              .cast(output.schema().fields()[i].dataType())
              .as(outputMeta.getValueMeta(i).getName()));
    }
    Dataset<Row> one = spark.range(1).select(values.toArray(new Column[0]));
    // Only when there is no output row. The groups are read twice, so they are kept
    Dataset<Row> groups = getPersistedDatasets().persist(output);
    // Counted here: the row metrics can't be read from a union
    return trackMetrics(groups, transformMeta, SparkNativeMetrics.Role.TRANSFORM)
        .unionByName(one.join(groups.select(lit(1)).limit(1), lit(true), "left_anti"));
  }

  private static boolean counts(GAggregate aggregate) {
    return aggregate.getType() == GroupType.CountAll
        || aggregate.getType() == GroupType.CountAny
        || aggregate.getType() == GroupType.CountDistinct;
  }

  /**
   * The aggregates in two steps: the columns Spark aggregates, and for every aggregate of the
   * transform its result from those columns.
   */
  private static final class Aggregation {
    private final IVariables variables;
    private final boolean allNullsAreZero;
    private final boolean minNullIsValued;
    private final List<Column> columns = new ArrayList<>();

    Aggregation(IVariables variables) {
      this.variables = variables;
      allNullsAreZero = isSet(Const.HOP_AGGREGATION_ALL_NULLS_ARE_ZERO);
      minNullIsValued = isSet(Const.HOP_AGGREGATION_MIN_NULL_IS_VALUED);
      columns.add(count(lit(1)).as(INPUT_ROWS));
    }

    private boolean isSet(String variable) {
      return ValueMetaBase.convertStringToBoolean(variables.getVariable(variable, "N"));
    }

    /** Has Spark aggregate this, and gives the column it comes in. */
    private Column add(Column aggregate) {
      String name = PREFIX + columns.size();
      columns.add(aggregate.as(name));
      return col(name);
    }

    /** The result in the type the transform declares for it. */
    Column result(GAggregate aggregate, IValueMeta subject, IValueMeta target) throws HopException {
      GroupType type = aggregate.getType();
      if (type == null || type == GroupType.None) {
        throw new HopException(
            "Aggregate type is not set for field '" + aggregate.getField() + "'");
      }
      Column result = SparkHopColumns.carried(value(aggregate, subject), target);
      if (allNullsAreZero && (target.isNumeric() || target.isString())) {
        Column zero =
            SparkHopColumns.literal(target, ValueDataUtil.getZeroForValueMetaType(target));
        // No input at all keeps its nulls
        result = coalesce(result, when(col(INPUT_ROWS).gt(0), zero));
      }
      return result;
    }

    private Column value(GAggregate aggregate, IValueMeta field) throws HopException {
      if (aggregate.getType() == GroupType.CountAny) {
        return col(INPUT_ROWS);
      }
      Column raw = SparkHopColumns.carried(SparkHopColumns.col(aggregate.getSubject()), field);
      Column value = nullWhenEmpty(raw, field);

      return switch (aggregate.getType()) {
        case Sum -> add(sum(field.isNumeric() ? value : SparkHopNumber.column(value, field)));
        case Average -> average(value, field);
        case Median -> percentile(value, field, 0.5);
        case Percentile -> percentile(value, field, fraction(aggregate));
        case StandardDeviation -> add(stddev_pop(SparkHopNumber.column(value, field)));
        case Minimum -> {
          Column smallest = add(comparesAsIs(field) ? min(value) : min_by(value, key(raw, field)));
          yield minNullIsValued
              ? when(add(count(value)).equalTo(col(INPUT_ROWS)), smallest)
              : smallest;
        }
        case Maximum -> add(comparesAsIs(field) ? max(value) : max_by(value, key(raw, field)));
        case CountAll -> add(count(value));
        case CountDistinct -> add(countDistinct(value));
        case First -> {
          Column firstValue = add(first(value, true));
          // Hop starts from the first row, and keeps an empty String it finds there
          yield field.isString()
              ? coalesce(when(add(first(raw, false)).equalTo(""), lit("")), firstValue)
              : firstValue;
        }
        case FirstIncludingNull -> add(first(raw, false));
        case Last -> add(last(value, true));
        case LastIncludingNull -> add(last(raw, false));
        case ConcatComma -> orNull(joined(raw, field, ", "));
        case ConcatString -> orNull(joined(raw, field, separator(aggregate)));
        case ConcatDistinct -> orNull(joinedDistinct(raw, field, separator(aggregate)));
        default ->
            throw new HopException(
                "Aggregate type '"
                    + aggregate.getType().getCode()
                    + "' is not supported by the native Spark Memory Group By handler");
      };
    }

    /** An Integer stays one: the fraction is cut. */
    private Column average(Column value, IValueMeta field) throws HopException {
      if (!field.isInteger()) {
        return add(avg(field.isNumeric() ? value : SparkHopNumber.column(value, field)));
      }
      Column values = add(count(value));
      return call_function("div", add(sum(value)), when(values.gt(0), values));
    }

    private Column percentile(Column value, IValueMeta field, double fraction) throws HopException {
      return add(percentile_approx(SparkHopNumber.column(value, field), lit(fraction), lit(10000)));
    }

    private static double fraction(GAggregate aggregate) throws HopException {
      String percentile = aggregate.getValueField();
      if (StringUtils.isEmpty(percentile)) {
        return 0.5;
      }
      try {
        return Double.parseDouble(percentile) / 100.0;
      } catch (NumberFormatException e) {
        throw new HopException(
            "Invalid percentile value '" + percentile + "' for aggregate " + aggregate.getField(),
            e);
      }
    }

    private static boolean comparesAsIs(IValueMeta field) {
      return !field.isString() || !field.isCaseInsensitive() && SparkHopColumns.isReadAsIs(field);
    }

    private static Column key(Column raw, IValueMeta field) {
      return SparkHopColumns.sortKey(raw, field, !field.isCaseInsensitive());
    }

    private String separator(GAggregate aggregate) {
      return Const.NVL(variables.resolve(aggregate.getValueField()), "");
    }

    /** The text Hop writes for a value. */
    private static Column text(Column raw, IValueMeta field) throws HopException {
      if (field.isString()) {
        return SparkHopColumns.asRead(raw, field);
      }
      Column text = SparkHopColumns.text(raw, field);
      return text != null ? text : SparkHopText.column(raw, field, IValueMeta.TRIM_TYPE_NONE);
    }

    /** The text of no values is empty, that of no input null. */
    private static Column orNull(Column joined) {
      return when(col(INPUT_ROWS).gt(0), joined);
    }

    /** Hop only writes a separator once it has text: not after empty values at the start. */
    private Column joined(Column raw, IValueMeta field, String separator) throws HopException {
      Column texts = add(collect_list(text(raw, field)));
      if (!field.isString() || separator.isEmpty()) {
        return concat_ws(separator, texts);
      }
      Column start = array_position(transform(texts, text -> text.notEqual("")), true);
      return when(start.equalTo(0), lit(""))
          .otherwise(concat_ws(separator, slice(texts, start.cast("int"), size(texts))));
    }

    /** The distinct values in their own order, not that of their text. */
    private Column joinedDistinct(Column raw, IValueMeta field, String separator)
        throws HopException {
      if (field.isString() && SparkHopColumns.isReadAsIs(field)) {
        return concat_ws(separator, sort_array(add(collect_set(raw))));
      }
      Column valueAndText = struct(raw.as("value"), text(raw, field).as("text"));
      Column values = sort_array(add(collect_set(when(raw.isNotNull(), valueAndText))));
      return concat_ws(separator, values.getField("text"));
    }
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(MemoryGroupByMeta.class)
        .read(
            "aggregates.field",
            "aggregates.subject",
            "aggregates.valueField",
            "alwaysGivingBackOneRow",
            "groups.field")
        .differs(
            "Median and Percentile are Spark's percentile_approx, not Hop's exact value, and null"
                + " instead of NaN when all values are null",
            "aggregates.type");
  }
}
