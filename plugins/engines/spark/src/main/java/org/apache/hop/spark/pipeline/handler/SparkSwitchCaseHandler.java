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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseMeta;
import org.apache.hop.pipeline.transforms.switchcase.SwitchCaseTarget;
import org.apache.hop.spark.core.HopSparkUtil;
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
 * Switch / case as one Spark filter per target. The case values are converted once, on the driver,
 * as the transform converts them (the case value type, format, decimal and grouping symbol); a row
 * goes to every target its value maps to, a null (Hop's null) to the null cases or else the
 * default, any other value to the default. Only when the field already has the case value type with
 * Java's equality (String, Integer, Boolean, Date) and "use contains" is off: otherwise the
 * transform runs as Hop's own.
 */
public class SparkSwitchCaseHandler extends SparkBaseTransformHandler
    implements ISparkRowLevelHandler {

  /** Case values per target, the targets of null, and the default target. */
  private record Cases(
      Map<String, List<Object>> valuesPerTarget, Set<String> nullTargets, String defaultTarget) {}

  @Override
  public boolean accepts(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    if (transformMeta.isDoingErrorHandling()) {
      return false;
    }
    SwitchCaseMeta meta = transformMeta(SwitchCaseMeta.class, transformMeta, pipelineMeta);
    if (meta.isUsingContains()) {
      return false;
    }
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    IValueMeta field = input.searchValueMeta(meta.getFieldName());
    IValueMeta caseMeta = caseMeta(meta);
    if (field == null || caseMeta == null || field.getType() != caseMeta.getType()) {
      return false;
    }
    if (field.isOutputPaddingEnabled() && field.getLength() > 0) {
      // Hop compares the value padded, or cut, to the field's length, null as blanks
      return false;
    }
    switch (field.getType()) {
      case IValueMeta.TYPE_STRING,
          IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE -> {
        // Java equality is Spark's
      }
      default -> {
        return false;
      }
    }
    try {
      cases(meta, caseMeta);
    } catch (HopException e) {
      // The transform fails on its first row: let it
      return false;
    }
    return true;
  }

  /** As SwitchCase.init. */
  private static IValueMeta caseMeta(SwitchCaseMeta switchCase) {
    try {
      IValueMeta meta =
          ValueMetaFactory.createValueMeta(
              switchCase.getFieldName(),
              ValueMetaFactory.getIdForValueMeta(switchCase.getCaseValueType()));
      meta.setConversionMask(switchCase.getCaseValueFormat());
      meta.setGroupingSymbol(switchCase.getCaseValueGroup());
      meta.setDecimalSymbol(switchCase.getCaseValueDecimal());
      return meta;
    } catch (HopException e) {
      return null;
    }
  }

  /** As SwitchCase.createOutputValueMapping. */
  private static Cases cases(SwitchCaseMeta meta, IValueMeta caseMeta) throws HopException {
    IValueMeta parse = ValueMetaFactory.createParseMeta(caseMeta);
    Map<String, List<Object>> valuesPerTarget = new LinkedHashMap<>();
    Set<String> nullTargets = new LinkedHashSet<>();
    for (SwitchCaseTarget c : meta.getCaseTargets()) {
      String target = c.getCaseTargetTransformName();
      if (Utils.isEmpty(target)) {
        throw new HopException("a case without a target");
      }
      Object value =
          caseMeta.convertDataFromString(
              c.getCaseValue(), parse, null, null, IValueMeta.TRIM_TYPE_NONE);
      if (caseMeta.isNull(value)) {
        nullTargets.add(target);
      } else {
        valuesPerTarget.computeIfAbsent(target, t -> new ArrayList<>()).add(value);
      }
    }
    String defaultTarget = meta.getDefaultTargetTransformName();
    if (!Utils.isEmpty(defaultTarget) && nullTargets.isEmpty()) {
      nullTargets.add(defaultTarget);
    }
    return new Cases(
        valuesPerTarget, nullTargets, Utils.isEmpty(defaultTarget) ? null : defaultTarget);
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
      throw new HopException("Switch / case '" + transformMeta.getName() + "' has no input");
    }
    SwitchCaseMeta meta = transformMeta(SwitchCaseMeta.class, transformMeta, pipelineMeta);
    String fieldName = meta.getFieldName();
    IValueMeta field = SparkHopColumns.normal(rowMeta).searchValueMeta(fieldName);
    Cases cases = cases(meta, caseMeta(meta));
    // Hop looks up a String as it reads it, trimmed when the field has a trim type
    Column key = SparkHopColumns.asRead(SparkHopColumns.col(fieldName), field);
    Column isNull = SparkHopColumns.isNull(key, field);

    // A value that matches no case goes to the default
    List<Object> allValues = new ArrayList<>();
    cases.valuesPerTarget().values().forEach(allValues::addAll);
    Set<String> targets = new LinkedHashSet<>(cases.valuesPerTarget().keySet());
    targets.addAll(cases.nullTargets());
    if (cases.defaultTarget() != null) {
      targets.add(cases.defaultTarget());
    }
    if (targets.size() > 1) {
      // Kept, because every target reads it: the transforms before the switch run once
      input = getPersistedDatasets().persist(input);
    }
    for (String target : targets) {
      Column goes = functions.lit(false);
      List<Object> values = cases.valuesPerTarget().get(target);
      if (values != null) {
        goes = goes.or(functions.not(isNull).and(in(key, field, values)));
      }
      if (cases.nullTargets().contains(target)) {
        goes = goes.or(isNull);
      }
      if (target.equals(cases.defaultTarget())) {
        goes =
            goes.or(
                functions
                    .not(isNull)
                    .and(
                        allValues.isEmpty()
                            ? functions.lit(true)
                            : functions.not(in(key, field, allValues))));
      }
      transformDatasetMap.put(
          HopSparkUtil.createTargetTupleId(transformMeta.getName(), target),
          trackMetrics(
              input.filter(functions.coalesce(goes, functions.lit(false))),
              transformMeta,
              SparkNativeMetrics.Role.TRANSFORM));
    }
    // Rows only go to the targets
    transformDatasetMap.put(transformMeta.getName(), input.filter(functions.lit(false)));
    log.logBasic(
        "Handled transform '"
            + transformMeta.getName()
            + "' natively: rows routed to "
            + targets.size()
            + " targets with Spark filters");
  }

  private static Column in(Column key, IValueMeta field, List<Object> values) throws HopException {
    List<Column> literals = new ArrayList<>();
    for (Object value : values) {
      literals.add(SparkHopColumns.literal(field, value));
    }
    return functions.coalesce(key.isin(literals.toArray()), functions.lit(false));
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SwitchCaseMeta.class)
        .read(
            "caseTargets.caseTargetTransformName",
            "caseTargets.caseValue",
            "caseValueDecimal",
            "caseValueFormat",
            "caseValueGroup",
            "caseValueType",
            "defaultTargetTransformName",
            "fieldName",
            "usingContains");
  }
}
