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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.HopMapPartitionsFn;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.core.SparkHopPartitioning;
import org.apache.hop.spark.core.SparkNativeMetrics;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkRowLevelHandler;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * A transform that works row by row and maps onto Spark column expressions: Add constants, If null,
 * String cut ... The output has the fields the transform's own metadata gives, in that order, with
 * the Spark types the converter gives them, so the next transform can't tell it from the Hop
 * transform. Settings without a Spark equivalent leave the transform to run as Hop's own transform,
 * and so does an error hop, unless the handler says it supports one ({@link #supportsErrorHops}):
 * then none of the settings it takes can make a row fail, and the error hop gets no rows.
 */
public abstract class SparkColumnTransformHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  /** Thrown while building the columns when the transform has to run as Hop's own after all. */
  public static final class NotNativeException extends HopException {
    public NotNativeException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** The handler of Hop transforms, with the engine's metrics: set by the converter. */
  private SparkGenericTransformHandler fallback;

  public void setFallback(SparkGenericTransformHandler fallback) {
    this.fallback = fallback;
  }

  /** What a transform's columns are built from. */
  public record Context(
      Dataset<Row> input,
      IRowMeta inputRowMeta,
      IRowMeta outputRowMeta,
      IVariables variables,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      ILogChannel log,
      String runConfigurationName,
      ISparkPipelineEngineRunConfiguration runConfiguration,
      IHopMetadataProvider metadataProvider,
      String metastoreJson,
      SparkSession spark,
      List<TransformMeta> previousTransforms) {

    /** The transform's settings as its own metadata class, to read and not to change. */
    public <M extends ITransformMeta> M meta(Class<M> metaClass) throws HopException {
      return SparkBaseTransformHandler.transformMeta(metaClass, transformMeta, pipelineMeta);
    }

    /** The column of an input field. */
    public Column col(String name) {
      return SparkHopColumns.col(name);
    }
  }

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling() && !supportsErrorHops()) {
      // The error rows come from Hop's transform
      return false;
    }
    for (IValueMeta valueMeta :
        pipelineMeta.getPrevTransformFields(variables, transformMeta).getValueMetaList()) {
      if (valueMeta.isOutputPaddingEnabled() && valueMeta.getLength() > 0) {
        // Hop's transform reads the text padded to the field's length, or cut (after a Text file
        // output)
        return false;
      }
    }
    if (usesPartitionVariables(variables, transformMeta)) {
      return false;
    }
    return acceptsSettings(variables, pipelineMeta, transformMeta);
  }

  /**
   * Whether a setting of the transform resolves differently where Hop's transform runs: each Spark
   * partition gives it its own copy number and ids (Internal.Transform.CopyNr and others), which
   * the driver doesn't have, so a value worked out once there would be wrong.
   */
  static boolean usesPartitionVariables(IVariables variables, TransformMeta transformMeta)
      throws HopException {
    String xml = transformMeta.getXml();
    String driver = variables.resolve(xml);
    for (int partition = 0; partition < 2; partition++) {
      IVariables partitionVariables = new Variables();
      partitionVariables.copyFrom(variables);
      HopMapPartitionsFn.applyPartitionInternalVariables(
          partitionVariables, transformMeta.getName(), partition);
      SparkHopPartitioning.applyPartitionVariables(partitionVariables, partition);
      if (!driver.equals(partitionVariables.resolve(xml))) {
        return true;
      }
    }
    return false;
  }

  /** Whether every setting of the transform has a Spark expression. */
  protected abstract boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException;

  /**
   * The columns of the fields the transform adds or changes, by field name. Every other output
   * field is the input field of that name.
   */
  protected abstract Map<String, Column> columns(Context context) throws HopException;

  /** What the log says the transform did natively. */
  protected abstract String describe();

  /**
   * Columns worked out once before the transform's columns, by name, which those can use: for a
   * value that several output fields need, so Spark computes it once. They are not in the output.
   */
  protected Map<String, Column> intermediates(Context context) throws HopException {
    return Map.of();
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
      throw new HopException("Transform '" + transformMeta.getName() + "' has no input");
    }
    IRowMeta outputRowMeta = pipelineMeta.getTransformFields(variables, transformMeta);
    Context context =
        new Context(
            input,
            SparkHopColumns.normal(rowMeta),
            outputRowMeta,
            variables,
            pipelineMeta,
            transformMeta,
            log,
            runConfigurationName,
            runConfiguration,
            metadataProvider,
            metastoreJson,
            spark,
            previousTransforms);
    List<Column> select;
    Map<String, Column> intermediates;
    try {
      select = select(context);
      intermediates = intermediates(context);
    } catch (NotNativeException e) {
      log.logBasic(
          "Transform '" + transformMeta.getName() + "' runs as a Hop transform: " + e.getMessage());
      (fallback != null ? fallback : hopTransformHandler(true))
          .handleTransform(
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
              input);
      return;
    }

    Dataset<Row> source = input;
    for (Map.Entry<String, Column> intermediate : intermediates.entrySet()) {
      source = source.withColumn(intermediate.getKey(), intermediate.getValue());
    }
    Dataset<Row> output = source.select(select.toArray(new Column[0]));
    transformDatasetMap.put(
        transformMeta.getName(),
        trackMetrics(output, transformMeta, SparkNativeMetrics.Role.TRANSFORM));
    // A handler that supports error hops only takes settings where no row can fail
    putErrorRows(transformDatasetMap, variables, pipelineMeta, transformMeta, spark, null);
    log.logBasic("Handled transform '" + transformMeta.getName() + "' natively: " + describe());
  }

  /** The output fields: the transform's columns, the other fields as they come in. */
  private List<Column> select(Context context) throws HopException {
    String transformName = context.transformMeta().getName();
    // As Hop finds a field: its name in any case
    Map<String, Column> produced = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (Map.Entry<String, Column> column : columns(context).entrySet()) {
      if (produced.put(column.getKey(), column.getValue()) != null) {
        throw new NotNativeException("it changes field '" + column.getKey() + "' twice", null);
      }
    }
    List<Column> select = new ArrayList<>();
    Set<String> names = new HashSet<>();
    for (IValueMeta valueMeta : context.outputRowMeta().getValueMetaList()) {
      String name = valueMeta.getName();
      if (!names.add(name)) {
        throw new HopException(
            "Transform '" + transformName + "' gives field '" + name + "' twice");
      }
      Column column = produced.get(name);
      if (column == null) {
        if (context.inputRowMeta().indexOfValue(name) < 0) {
          // Hop renamed a field the row has already, x to x_1
          throw new NotNativeException(
              "its output field '" + name + "' is not in its input and has no Spark expression",
              null);
        }
        column = SparkHopColumns.col(name);
      }
      if (valueMeta.getType() == IValueMeta.TYPE_DATE) {
        // Hop's Date goes to the millisecond: a native source can give microseconds, which Hop's
        // transform would have cut, also in the fields it passes on
        column = functions.date_trunc("millisecond", column);
      }
      select.add(SparkHopColumns.as(column, valueMeta).as(name));
    }
    return select;
  }

  /**
   * The values Hop's own transform gives the fields for one input row of nulls, as Spark literals:
   * for fields whose value doesn't depend on the row (Add constants, Get variables). Hop computes
   * them once, on the driver, with its own conversion rules; a handler without metrics runs it, so
   * the probe row isn't counted.
   */
  protected Map<String, Column> constants(Context context, List<String> fields)
      throws HopException {
    Map<String, Object> values = probeValues(context, fields);
    Map<String, Column> columns = new HashMap<>();
    for (String field : fields) {
      IValueMeta valueMeta = context.outputRowMeta().searchValueMeta(field);
      columns.put(field, SparkHopColumns.as(functions.lit(values.get(field)), valueMeta));
    }
    return columns;
  }

  /**
   * The Spark values Hop's own transform gives the fields for one input row of nulls, computed once
   * on the driver; see {@link #constants}.
   */
  protected Map<String, Object> probeValues(Context context, List<String> fields)
      throws HopException {
    // A row of nulls, also in the columns Spark knows are never null (literals, a source)
    StructField[] columns = context.input().schema().fields();
    StructField[] nullable = new StructField[columns.length];
    for (int i = 0; i < columns.length; i++) {
      StructField column = columns[i];
      nullable[i] = column.copy(column.name(), column.dataType(), true, column.metadata());
    }
    Dataset<Row> probe =
        context
            .spark()
            .createDataFrame(
                List.of(RowFactory.create(new Object[columns.length])), new StructType(nullable));
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    List<Row> rows;
    try {
      hopTransformHandler(false)
          .handleTransform(
              context.log(),
              context.variables(),
              context.runConfigurationName(),
              context.runConfiguration(),
              context.metadataProvider(),
              context.metastoreJson(),
              context.pipelineMeta(),
              context.transformMeta(),
              datasets,
              context.spark(),
              context.inputRowMeta(),
              context.previousTransforms(),
              probe);
      rows = datasets.get(context.transformMeta().getName()).collectAsList();
    } catch (Exception e) {
      // Hop's transform fails on this row; it may never see one: let it decide row by row
      throw new NotNativeException("its values could not be computed once for every row", e);
    }
    if (rows.isEmpty()) {
      // The probe row went to the error hop: Hop's transform can't give these values
      throw new NotNativeException("its values could not be computed once for every row", null);
    }
    if (rows.size() != 1) {
      throw new HopException(
          "Transform '"
              + context.transformMeta().getName()
              + "' gave "
              + rows.size()
              + " rows for one probe row");
    }
    Row row = rows.get(0);
    Map<String, Object> values = new HashMap<>();
    for (String field : fields) {
      values.put(field, row.get(context.outputRowMeta().indexOfValue(field)));
    }
    return values;
  }
}
