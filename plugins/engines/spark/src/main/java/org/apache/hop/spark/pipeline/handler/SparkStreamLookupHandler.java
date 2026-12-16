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

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.MatchKey;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.ReturnValue;
import org.apache.hop.spark.core.SparkConditions;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.hop.spark.pipeline.handler.SparkColumnTransformHandler.NotNativeException;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.functions;

/**
 * Stream lookup as a Spark left join with the lookup side broadcast, so every main row keeps its
 * partition and order. As the transform's cache: the last lookup row of a key wins, a null key
 * finds a null key, a main row without a match gets the default values; with the hash map or the
 * sorted list an empty string is a null key too, with the default memory-preserving index (which
 * compares serialized bytes) it isn't. String, Integer, Boolean and Date keys of the same type on
 * both sides, and defaults of the return field's type; the integer pair index, Number and BigNumber
 * keys and other defaults run as Hop's transform.
 */
public class SparkStreamLookupHandler extends SparkBaseTransformHandler {

  private static final String PREFIX = "__hop_lookup_";

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()
        || SparkColumnTransformHandler.usesPartitionVariables(variables, transformMeta)) {
      return false;
    }
    StreamLookupMeta meta = transformMeta(StreamLookupMeta.class, transformMeta, pipelineMeta);
    if (meta.isMemoryPreservationActive() && meta.isUsingIntegerPair()) {
      return false;
    }
    TransformMeta info = pipelineMeta.findTransform(meta.getSourceTransformName());
    if (info == null || pipelineMeta.findPreviousTransforms(transformMeta, false).size() != 1) {
      return false;
    }
    IRowMeta main =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IRowMeta lookup = SparkHopColumns.normal(pipelineMeta.getTransformFields(variables, info));
    List<MatchKey> keys = keys(meta);
    if (keys.isEmpty()) {
      return false;
    }
    for (MatchKey key : keys) {
      IValueMeta mainKey = main.searchValueMeta(key.getKeyStream());
      IValueMeta lookupKey = lookup.searchValueMeta(key.getKeyLookup());
      if (mainKey == null || lookupKey == null || mainKey.getType() != lookupKey.getType()) {
        return false;
      }
      switch (lookupKey.getType()) {
        case IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_BOOLEAN, IValueMeta.TYPE_DATE -> {
          // Java's equality and hash code are Spark's equality
        }
        case IValueMeta.TYPE_STRING -> {
          if (!SparkConditions.exactlyComparable(lookupKey)) {
            return false;
          }
        }
        // Doubles and BigDecimals compare equal with another hash code or bytes (-0.0, scale)
        default -> {
          return false;
        }
      }
    }
    for (ReturnValue value : values(meta)) {
      IValueMeta field = lookup.searchValueMeta(value.getValue());
      if (field == null) {
        return false;
      }
      try {
        defaultValue(field, value, variables);
      } catch (NotNativeException e) {
        return false;
      }
    }
    return true;
  }

  private static List<MatchKey> keys(StreamLookupMeta meta) {
    return meta.getLookup() == null || meta.getLookup().getMatchKeys() == null
        ? List.of()
        : meta.getLookup().getMatchKeys();
  }

  private static List<ReturnValue> values(StreamLookupMeta meta) {
    return meta.getLookup() == null || meta.getLookup().getReturnValues() == null
        ? List.of()
        : meta.getLookup().getReturnValues();
  }

  /**
   * The value for a row without a match, as StreamLookup.handleNullIf: null for a text that is no
   * number, false for a Boolean without a default. Hop's transform does it when it would put a
   * value of another type in the field, and for dates, which it reads in the locale of the JVM.
   */
  private static Object defaultValue(IValueMeta field, ReturnValue value, IVariables variables)
      throws NotNativeException {
    String text = variables.resolve(value.getValueDefault());
    int type =
        value.getValueDefaultType() < 0 ? IValueMeta.TYPE_STRING : value.getValueDefaultType();
    Object result =
        switch (type) {
          case IValueMeta.TYPE_STRING -> Utils.isEmpty(text) ? null : text;
          case IValueMeta.TYPE_NUMBER -> parsed(text, Double::valueOf);
          case IValueMeta.TYPE_INTEGER -> parsed(text, Long::valueOf);
          case IValueMeta.TYPE_BIGNUMBER -> parsed(text, BigDecimal::new);
          case IValueMeta.TYPE_BOOLEAN ->
              "TRUE".equalsIgnoreCase(text) || "Y".equalsIgnoreCase(text);
          default -> {
            if (text != null && !text.isBlank()) {
              throw new NotNativeException("the default of '" + value.getValue() + "'", null);
            }
            yield null;
          }
        };
    if (result != null && type != field.getType()) {
      throw new NotNativeException("the type of the default of '" + value.getValue() + "'", null);
    }
    return result;
  }

  private static Object parsed(String text, Function<String, Object> parser) {
    try {
      return text == null ? null : parser.apply(text);
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * Whether keys compare with Hop's nulls (an empty string is null): the hash map and the sorted
   * list use Hop's comparison; the default memory-preserving index compares the serialized bytes,
   * where only a Java null is null.
   */
  private static boolean hopNulls(StreamLookupMeta meta) {
    return !meta.isMemoryPreservationActive() || meta.isUsingSortedList();
  }

  /** The key as the transform's cache compares it. */
  private static Column key(Column column, IValueMeta valueMeta, boolean hopNulls)
      throws HopException {
    Column value = SparkHopColumns.carried(column, valueMeta);
    return hopNulls
        ? functions.when(SparkHopColumns.isNull(value, valueMeta), null).otherwise(value)
        : value;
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
      throw new HopException("Stream lookup '" + transformMeta.getName() + "' has no input");
    }
    StreamLookupMeta meta = transformMeta(StreamLookupMeta.class, transformMeta, pipelineMeta);
    TransformMeta info = pipelineMeta.findTransform(meta.getSourceTransformName());
    Dataset<Row> lookupRows =
        HopPipelineMetaToSparkConverter.lookupPreviousDataset(
            transformDatasetMap, info, transformMeta, log);
    if (lookupRows == null) {
      throw new HopException(
          "Stream lookup '" + transformMeta.getName() + "': no rows of '" + info.getName() + "'");
    }
    IRowMeta main = SparkHopColumns.normal(rowMeta);
    IRowMeta lookup = SparkHopColumns.normal(pipelineMeta.getTransformFields(variables, info));
    IRowMeta output = pipelineMeta.getTransformFields(variables, transformMeta);
    List<MatchKey> keys = keys(meta);
    List<ReturnValue> values = values(meta);
    boolean hopNulls = hopNulls(meta);

    // The lookup side: one row per key, the last of them as the hash map keeps it
    List<Column> lookupColumns = new ArrayList<>();
    List<Column> keyColumns = new ArrayList<>();
    for (int k = 0; k < keys.size(); k++) {
      String field = keys.get(k).getKeyLookup();
      lookupColumns.add(
          key(SparkHopColumns.col(field), lookup.searchValueMeta(field), hopNulls)
              .as(PREFIX + "k" + k));
      keyColumns.add(functions.col(PREFIX + "k" + k));
    }
    for (int v = 0; v < values.size(); v++) {
      lookupColumns.add(SparkHopColumns.col(values.get(v).getValue()).as(PREFIX + "v" + v));
    }
    lookupColumns.add(functions.monotonically_increasing_id().as(PREFIX + "order"));
    Dataset<Row> last =
        lookupRows
            .select(lookupColumns.toArray(new Column[0]))
            .withColumn(
                PREFIX + "rank",
                functions
                    .row_number()
                    .over(
                        Window.partitionBy(keyColumns.toArray(new Column[0]))
                            .orderBy(functions.col(PREFIX + "order").desc())))
            .filter(functions.col(PREFIX + "rank").equalTo(1))
            .drop(PREFIX + "rank", PREFIX + "order")
            .withColumn(PREFIX + "found", functions.lit(true));

    // The main side, and a match on every key, nulls equal
    Dataset<Row> mainRows = input;
    Column match = functions.lit(true);
    for (int k = 0; k < keys.size(); k++) {
      String name = keys.get(k).getKeyStream();
      mainRows =
          mainRows.withColumn(
              PREFIX + "m" + k,
              key(SparkHopColumns.col(name), main.searchValueMeta(name), hopNulls));
      match =
          match.and(functions.col(PREFIX + "m" + k).eqNullSafe(functions.col(PREFIX + "k" + k)));
    }
    Dataset<Row> joined = mainRows.join(functions.broadcast(last), match, "left_outer");

    List<Column> select = new ArrayList<>();
    for (int i = 0; i < main.size(); i++) {
      String name = main.getValueMeta(i).getName();
      select.add(
          SparkHopColumns.carried(SparkHopColumns.col(name), output.getValueMeta(i)).as(name));
    }
    for (int v = 0; v < values.size(); v++) {
      IValueMeta field = lookup.searchValueMeta(values.get(v).getValue());
      IValueMeta out = output.getValueMeta(main.size() + v);
      Object fallback = defaultValue(field, values.get(v), variables);
      select.add(
          functions
              .when(
                  functions.col(PREFIX + "found").isNotNull(),
                  SparkHopColumns.carried(functions.col(PREFIX + "v" + v), out))
              .otherwise(SparkHopColumns.literal(out, fallback))
              .as(out.getName()));
    }
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(
            joined.select(select.toArray(new Column[0])),
            transformMeta,
            SparkNativeMetrics.Role.TRANSFORM));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: a Spark left join with '"
            + info.getName()
            + "' broadcast");
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(StreamLookupMeta.class)
        .read(
            "lookup.matchKeys.keyLookup",
            "lookup.matchKeys.keyStream",
            "lookup.returnValues.value",
            "lookup.returnValues.valueDefault",
            "lookup.returnValues.valueDefaultType",
            "memoryPreservationActive",
            "sourceTransformName",
            "usingIntegerPair",
            "usingSortedList")
        .outputFields("lookup.returnValues.valueName")
        // How Hop's transform keeps the lookup rows
        .noEffect("inputSorted");
  }
}
