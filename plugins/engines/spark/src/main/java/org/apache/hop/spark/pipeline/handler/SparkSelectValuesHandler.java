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

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.selectvalues.SelectField;
import org.apache.hop.pipeline.transforms.selectvalues.SelectMetadataChange;
import org.apache.hop.pipeline.transforms.selectvalues.SelectOptions;
import org.apache.hop.pipeline.transforms.selectvalues.SelectValuesMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * Select values as a Spark select: the select tab (renames, a field selected twice, the other
 * fields sorted after them) and the remove tab. The transform's own row layout gives the names and
 * order; a renamed field is its input column. The metadata tab as {@link #metadataChanges}: a
 * change of a date, a boolean or text into another type runs as Hop's transform.
 */
public class SparkSelectValuesHandler extends SparkColumnTransformHandler {

  private static final String NONE = ValueMetaFactory.getValueMetaName(IValueMeta.TYPE_NONE);

  private static List<SelectField> selectFields(SelectOptions options) {
    return options.getSelectFields() == null ? List.of() : options.getSelectFields();
  }

  /**
   * With an error hop no row goes to it: Hop's transform only fails converting a field to another
   * type, which this handler then declines where it would run Hop's conversion.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    SelectOptions options =
        transformMeta(SelectValuesMeta.class, transformMeta, pipelineMeta).getSelectOption();
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    Changes changes =
        metadataChanges(
            transformMeta(SelectValuesMeta.class, transformMeta, pipelineMeta),
            input,
            pipelineMeta.getTransformFields(variables, transformMeta),
            transformMeta.getName(),
            variables);
    if (changes == null || changes.hopCode() && transformMeta.isDoingErrorHandling()) {
      return false;
    }
    if (selectFields(options).isEmpty()
        && (options.getDeleteName() == null || options.getDeleteName().isEmpty())
        && (options.getMeta() == null || options.getMeta().isEmpty())) {
      // Hop's transform doesn't start without a field on one of its tabs
      return false;
    }
    for (SelectField field : selectFields(options)) {
      if (input.searchValueMeta(field.getName()) == null) {
        return false;
      }
    }
    Set<String> names = new HashSet<>();
    for (IValueMeta valueMeta :
        pipelineMeta.getTransformFields(variables, transformMeta).getValueMetaList()) {
      if (!names.add(valueMeta.getName())) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    SelectValuesMeta meta = context.meta(SelectValuesMeta.class);
    // A change after the select tab replaces that tab's column, in any case
    Map<String, Column> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (SelectField field : selectFields(meta.getSelectOption())) {
      String rename = field.getRename();
      if (!Utils.isEmpty(rename)) {
        columns.put(rename, SparkHopColumns.col(field.getName()));
      }
    }
    Changes changed =
        metadataChanges(
            meta,
            context.inputRowMeta(),
            context.outputRowMeta(),
            context.transformMeta().getName(),
            context.variables());
    if (changed == null) {
      throw new NotNativeException("a metadata change has no Spark expression", null);
    }
    columns.putAll(changed.columns());
    return columns;
  }

  /**
   * The columns of the metadata tab, by output name, or null when a change has no Spark expression.
   * As the transform: a change names a field after the select and remove tabs; its mask and symbols
   * go on that field first, and a value only changes with its type. Kept as Spark expressions: no
   * type change, an Integer to a Number or BigNumber, a BigNumber to a Number (the cast to the
   * output type), a Number to an Integer (Math.round) and a number to a String (its text with the
   * new mask, see SparkHopColumns#text). Other conversions run Hop's own convertData into the
   * output field as a Spark function.
   */
  static Changes metadataChanges(
      SelectValuesMeta meta,
      IRowMeta input,
      IRowMeta output,
      String transformName,
      IVariables variables)
      throws HopException {
    SelectOptions options = meta.getSelectOption();
    Map<String, Column> columns = new HashMap<>();
    if (options.getMeta() == null || options.getMeta().isEmpty()) {
      return new Changes(columns, false);
    }
    boolean hopCode = false;
    IRowMeta selected = input.clone();
    meta.getSelectFields(selected, transformName);
    IRowMeta deselected = selected.clone();
    meta.getDeleteFields(deselected);
    // The input column of a field after the select tab, by its name in any case
    Map<String, String> sources = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (SelectField field : selectFields(options)) {
      sources.put(
          Utils.isEmpty(field.getRename()) ? field.getName() : field.getRename(), field.getName());
    }
    Set<String> changed = new HashSet<>();
    for (SelectMetadataChange change : options.getMeta()) {
      IValueMeta field = deselected.searchValueMeta(change.getName());
      if (field == null || !changed.add(change.getName())) {
        // Hop's transform stops on a missing field, or a field changed twice
        return null;
      }
      IValueMeta from = withChange(field.clone(), change);
      String typeName = change.getType();
      int toType =
          Utils.isEmpty(typeName)
              ? IValueMeta.TYPE_NONE
              : ValueMetaFactory.getIdForValueMeta(typeName);
      Column source = SparkHopColumns.col(sources.getOrDefault(change.getName(), change.getName()));
      String name = Utils.isEmpty(change.getRename()) ? change.getName() : change.getRename();
      if (toType == IValueMeta.TYPE_NONE && !NONE.equals(typeName)) {
        // A type left blank or unknown: Hop makes it a field of type None, holding the field's
        // text
        Column text =
            from.getTrimType() == IValueMeta.TRIM_TYPE_NONE
                ? SparkHopColumns.text(source, from)
                : null;
        if (text == null) {
          text = SparkHopText.column(source, from, from.getTrimType());
          hopCode = true;
        }
        columns.put(name, text);
        continue;
      }
      Column value =
          toType == IValueMeta.TYPE_NONE || toType == from.getType()
              ? source
              : converted(source, from, toType);
      if (value == null) {
        IValueMeta to = output.searchValueMeta(name);
        if (to == null || to.getType() != toType) {
          return null;
        }
        value = SparkHopConversion.column(source, from, to);
        hopCode = true;
      }
      columns.put(name, value);
    }
    return new Changes(columns, hopCode);
  }

  /** The changed fields, and whether one of them converts with Hop's code, which can fail. */
  record Changes(Map<String, Column> columns, boolean hopCode) {}

  /** The settings of a change that SelectValues puts on the field before it converts. */
  private static IValueMeta withChange(IValueMeta valueMeta, SelectMetadataChange change) {
    if (!Utils.isEmpty(change.getConversionMask())) {
      valueMeta.setConversionMask(change.getConversionMask());
    }
    valueMeta.setDateFormatLenient(change.isDateFormatLenient());
    valueMeta.setDateFormatLocale(EnvUtil.createLocale(change.getDateFormatLocale()));
    valueMeta.setDateFormatTimeZone(EnvUtil.createTimeZone(change.getDateFormatTimeZone()));
    valueMeta.setLenientStringToNumber(change.isLenientStringToNumber());
    if (!Utils.isEmpty(change.getEncoding())) {
      valueMeta.setStringEncoding(change.getEncoding());
    }
    if (!Utils.isEmpty(change.getDecimalSymbol())) {
      valueMeta.setDecimalSymbol(change.getDecimalSymbol());
    }
    if (!Utils.isEmpty(change.getGroupingSymbol())) {
      valueMeta.setGroupingSymbol(change.getGroupingSymbol());
    }
    if (!Utils.isEmpty(change.getCurrencySymbol())) {
      valueMeta.setCurrencySymbol(change.getCurrencySymbol());
    }
    if (!Utils.isEmpty(change.getRoundingType())) {
      valueMeta.setRoundingType(change.getRoundingType());
    }
    return valueMeta;
  }

  /** IValueMeta.convertData from the field to another type, or null without a Spark expression. */
  static Column converted(Column value, IValueMeta from, int toType) {
    int fromType = from.getType();
    if (toType == IValueMeta.TYPE_STRING) {
      return from.isNumeric() ? SparkHopColumns.text(value, from) : null;
    }
    if (fromType == IValueMeta.TYPE_INTEGER
        && (toType == IValueMeta.TYPE_NUMBER || toType == IValueMeta.TYPE_BIGNUMBER)) {
      return value;
    }
    if (fromType == IValueMeta.TYPE_BIGNUMBER && toType == IValueMeta.TYPE_NUMBER) {
      return value;
    }
    if (fromType == IValueMeta.TYPE_NUMBER && toType == IValueMeta.TYPE_INTEGER) {
      return mathRound(value);
    }
    return null;
  }

  /**
   * Math.round of a double into a long: half up, NaN 0, beyond the long range its smallest or
   * largest value. floor(x + 0.5) would round 0.49999999999999994 and odd values above 2^52 one up.
   */
  static Column mathRound(Column x) {
    Column floor = functions.floor(x);
    Column rounded =
        functions
            .when(x.minus(floor).geq(0.5), floor.plus(1))
            .otherwise(floor)
            .cast(DataTypes.LongType);
    return functions
        .when(x.isNull(), functions.lit(null).cast(DataTypes.LongType))
        .when(x.isNaN(), functions.lit(0L))
        .when(x.geq(9.223372036854775807E18), functions.lit(Long.MAX_VALUE))
        .when(x.leq(-9.223372036854775808E18), functions.lit(Long.MIN_VALUE))
        .otherwise(rounded);
  }

  @Override
  protected String describe() {
    return "fields selected, renamed and removed with a Spark select";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(SelectValuesMeta.class)
        .read("selectOption.selectFields.name", "selectOption.selectFields.rename")
        .read(
            "selectOption.meta.conversionMask",
            "selectOption.meta.currencySymbol",
            "selectOption.meta.decimalSymbol",
            "selectOption.meta.groupingSymbol",
            "selectOption.meta.name",
            "selectOption.meta.rename",
            "selectOption.meta.roundingType",
            "selectOption.meta.type")
        // Settings for dates and text into other types, which run as Hop's transform, and the
        // layout of the output
        .noEffect(
            "selectOption.meta.dateFormatLenient",
            "selectOption.meta.dateFormatLocale",
            "selectOption.meta.dateFormatTimeZone",
            "selectOption.meta.encoding",
            "selectOption.meta.lenientStringToNumber",
            "selectOption.meta.storageType")
        .outputFields("selectOption.meta.length", "selectOption.meta.precision")
        .outputFields(
            "selectOption.deleteName.name",
            "selectOption.selectFields.length",
            "selectOption.selectFields.precision",
            "selectOption.selectingAndSortingUnspecifiedFields");
  }
}
