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

import static org.apache.spark.sql.functions.abs;
import static org.apache.spark.sql.functions.call_function;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.date_trunc;
import static org.apache.spark.sql.functions.dayofmonth;
import static org.apache.spark.sql.functions.dayofweek;
import static org.apache.spark.sql.functions.dayofyear;
import static org.apache.spark.sql.functions.encode;
import static org.apache.spark.sql.functions.floor;
import static org.apache.spark.sql.functions.hour;
import static org.apache.spark.sql.functions.last_day;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.make_interval;
import static org.apache.spark.sql.functions.minute;
import static org.apache.spark.sql.functions.month;
import static org.apache.spark.sql.functions.negate;
import static org.apache.spark.sql.functions.octet_length;
import static org.apache.spark.sql.functions.quarter;
import static org.apache.spark.sql.functions.regexp_replace;
import static org.apache.spark.sql.functions.second;
import static org.apache.spark.sql.functions.sqrt;
import static org.apache.spark.sql.functions.timestamp_diff;
import static org.apache.spark.sql.functions.timestamp_millis;
import static org.apache.spark.sql.functions.translate;
import static org.apache.spark.sql.functions.udf;
import static org.apache.spark.sql.functions.unix_millis;
import static org.apache.spark.sql.functions.weekofyear;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.year;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.calculator.CalculationType;
import org.apache.hop.pipeline.transforms.calculator.CalculatorMeta;
import org.apache.hop.pipeline.transforms.calculator.CalculatorMetaFunction;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.DataTypes;

/**
 * Calculator as Spark expressions, a column per calculation. As in the transform, the type of field
 * A decides how a calculation works, the other fields are converted to it, and the result is then
 * converted to the value type of the new field. A calculation another one uses is worked out once,
 * in a column of its own.
 *
 * <p>A calculation without a Spark expression that gives Hop's value for the types of its fields
 * runs Hop's own code in a Spark function, see {@link SparkHopCode}. The whole transform runs as
 * Hop's when that can't give Hop's value either.
 */
public class SparkCalculatorHandler extends SparkColumnTransformHandler {

  /** The start of the names of the columns in between, which no field has. */
  private static final String PREFIX = "__hop_calculation_";

  /** The start of the names of the columns with the results of Hop's own code. */
  private static final String CODE = "__hop_code_";

  /** Calculations that open a file, or need more than their fields. */
  private static final Set<CalculationType> ONLY_IN_HOP =
      EnumSet.of(
          CalculationType.NONE,
          CalculationType.SUBSTITUTE_VARIABLE,
          CalculationType.ROUND_CUSTOM_1,
          CalculationType.ROUND_CUSTOM_2,
          CalculationType.CRC32,
          CalculationType.ADLER32,
          CalculationType.MD5,
          CalculationType.SHA1,
          CalculationType.SHA256,
          CalculationType.SHA384,
          CalculationType.SHA512,
          CalculationType.LOAD_FILE_CONTENT_BINARY,
          CalculationType.CHECK_XML_FILE_WELL_FORMED,
          CalculationType.GET_FILE_ENCODING);

  /** Doubles from here on have no fraction. */
  private static final double WHOLE = 4503599627370496.0;

  /** Java's case mapping in the executor's default locale, as Hop's transform. */
  private static final UserDefinedFunction LOWER =
      udf(
          (UDF1<String, String>) text -> text == null ? null : text.toLowerCase(),
          DataTypes.StringType);

  private static final UserDefinedFunction UPPER =
      udf(
          (UDF1<String, String>) text -> text == null ? null : text.toUpperCase(),
          DataTypes.StringType);

  private static final UserDefinedFunction INIT_CAP =
      udf((UDF1<String, String>) ValueDataUtil::initCap, DataTypes.StringType);

  /** Where a value comes from: that decides whether a BigNumber has the digits Hop would have. */
  private enum Source {
    INPUT,
    CONSTANT,
    CALCULATION,
    /** A BigNumber of which Hop can have more than the 18 decimals of Spark. */
    ROUNDED
  }

  /** A field a calculation can use. */
  private record Field(Column column, IValueMeta meta, Source source) {
    int type() {
      return meta.getType();
    }
  }

  /** The value of a calculation and the type Hop's calculation gives it. */
  private record Result(Column column, int type) {}

  /** The new fields, the columns in between they use, and whether a date is worked with. */
  private record Calculations(
      Map<String, Column> columns, Map<String, Column> intermediates, boolean dates) {}

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    try {
      calculations(
          transformMeta(CalculatorMeta.class, transformMeta, pipelineMeta),
          SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta)));
      return true;
    } catch (NotNativeException e) {
      return false;
    }
  }

  /**
   * Spark code. With a date the run still checks the time zone of the Spark session, which the
   * cluster decides: with other rules than Hop's, Hop's transform runs.
   */
  @Override
  public SparkTransformPlan plan(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables)
      throws HopException {
    boolean dates =
        calculations(
                transformMeta(CalculatorMeta.class, transformMeta, pipelineMeta),
                SparkHopColumns.normal(
                    pipelineMeta.getPrevTransformFields(variables, transformMeta)))
            .dates();
    return dates
        ? SparkTransformPlan.of(
            SparkTransformPlan.Kind.NATIVE, "SparkTransformPlan.Calculator.TimeZone")
        : SparkTransformPlan.SPARK_CODE;
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Calculations calculations =
        calculations(context.meta(CalculatorMeta.class), context.inputRowMeta());
    if (calculations.dates()
        && !TimeZone.getTimeZone(context.spark().conf().get("spark.sql.session.timeZone"))
            .hasSameRules(TimeZone.getDefault())) {
      throw new NotNativeException("Spark's session time zone is not that of Hop", null);
    }
    return calculations.columns();
  }

  @Override
  protected Map<String, Column> intermediates(Context context) throws HopException {
    return calculations(context.meta(CalculatorMeta.class), context.inputRowMeta()).intermediates();
  }

  private static NotNativeException notNative(CalculatorMetaFunction function) {
    return new NotNativeException(
        "calculation "
            + function.getCalcType()
            + " of field '"
            + function.getFieldName()
            + "' has no Spark expression for these fields",
        null);
  }

  private static Calculations calculations(CalculatorMeta meta, IRowMeta input)
      throws HopException {
    // As Hop finds a field: its name in any case
    Map<String, Field> fields = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (IValueMeta valueMeta : input.getValueMetaList()) {
      fields.put(
          valueMeta.getName(),
          new Field(SparkHopColumns.col(valueMeta.getName()), valueMeta, Source.INPUT));
    }
    List<CalculatorMetaFunction> functions = meta.getFunctions();
    Set<String> used = new HashSet<>();
    for (CalculatorMetaFunction function : functions) {
      if (function.getCalcType() != CalculationType.CONSTANT) {
        for (String name :
            new String[] {function.getFieldA(), function.getFieldB(), function.getFieldC()}) {
          if (!Utils.isEmpty(name)) {
            used.add(name.toLowerCase());
          }
        }
      }
    }

    Map<String, Column> columns = new HashMap<>();
    Map<String, Column> intermediates = new LinkedHashMap<>();
    // Hop's own code: in the function being filled, unless it needs a value worked out after that
    List<SparkHopCode> codes = new ArrayList<>();
    Set<String> after = new HashSet<>();
    boolean dates = false;
    for (int i = 0; i < functions.size(); i++) {
      CalculatorMetaFunction function = functions.get(i);
      String name = function.getFieldName();
      if (function.getCalcType() == null || Utils.isEmpty(name) || fields.containsKey(name)) {
        // Hop stops, or gives the new field another name
        throw new NotNativeException("a new field has no name, or that of another field", null);
      }
      IValueMeta target = target(function);
      List<Field> operands = operands(function, fields);
      dates |= target.getType() == IValueMeta.TYPE_DATE;
      for (Field operand : operands) {
        dates |= operand.type() == IValueMeta.TYPE_DATE;
      }
      Column value = expression(function, operands, target);
      boolean code = value == null;
      if (code) {
        if (codes.isEmpty()
            || operands.stream().anyMatch(f -> after.contains(f.meta().getName().toLowerCase()))) {
          codes.add(new SparkHopCode());
          after.clear();
          // Its place among the columns in between; made when all its calculations are known
          intermediates.put(CODE + codes.size(), null);
        }
        String result =
            codes
                .get(codes.size() - 1)
                .add(
                    function.getCalcType(),
                    operands.stream().map(Field::column).toList(),
                    operands.stream().map(Field::meta).toList(),
                    target);
        value =
            SparkHopColumns.as(SparkHopColumns.col(CODE + codes.size()).getField(result), target);
      } else {
        value = SparkHopColumns.as(value, target);
        after.add(name.toLowerCase());
      }
      if (!code && used.contains(name.toLowerCase())) {
        intermediates.put(PREFIX + i, value);
        value = SparkHopColumns.col(PREFIX + i);
      }
      fields.put(name, new Field(value, target, source(function.getCalcType(), operands, target)));
      if (!function.isRemovedFromResult()) {
        columns.put(name, value);
      }
    }
    for (int i = 0; i < codes.size(); i++) {
      intermediates.put(CODE + (i + 1), codes.get(i).column());
    }
    return new Calculations(columns, intermediates, dates);
  }

  /** The calculation as a Spark expression; null when Hop's own code has to do it. */
  private static Column expression(
      CalculatorMetaFunction function, List<Field> operands, IValueMeta target)
      throws HopException {
    if (function.getCalcType() == CalculationType.CONSTANT) {
      return constant(function, target);
    }
    try {
      return converted(result(function, operands, target), function, target);
    } catch (NotNativeException e) {
      if (ONLY_IN_HOP.contains(function.getCalcType())
          || operands.isEmpty()
          || operands.size() < operandCount(function.getCalcType())
          || !sameDigits(function.getCalcType(), operands)) {
        throw e;
      }
      return null;
    }
  }

  /**
   * Whether Hop's code gets the BigNumbers it has in the transform. A field has 18 decimals in
   * both. A constant or the result of a calculation has 18 here, but can have fewer in the
   * transform: that shows in its text, and in the number of digits Hop rounds to when no field has
   * more.
   */
  private static boolean sameDigits(CalculationType type, List<Field> operands) {
    List<Source> sources =
        operands.stream()
            .filter(f -> f.type() == IValueMeta.TYPE_BIGNUMBER)
            .map(Field::source)
            .toList();
    boolean field = sources.contains(Source.INPUT);
    return switch (type) {
      case MULTIPLY,
          DIVIDE,
          SQUARE,
          SQUARE_ROOT,
          PERCENT_1,
          PERCENT_2,
          PERCENT_3,
          COMBINATION_1,
          ROUND_1,
          ROUND_2,
          ROUND_STD_1,
          ROUND_STD_2 ->
          !sources.contains(Source.CALCULATION)
              && (field || operands.get(0).type() != IValueMeta.TYPE_BIGNUMBER);
      default -> sources.stream().allMatch(source -> source == Source.INPUT);
    };
  }

  private static Source source(CalculationType type, List<Field> operands, IValueMeta target) {
    if (type == CalculationType.CONSTANT) {
      return Source.CONSTANT;
    }
    boolean exact =
        switch (type) {
          case COPY_OF_FIELD, NVL, ADD, ADD3, SUBTRACT, CEIL, FLOOR, ABS ->
              operands.stream()
                  .allMatch(
                      f ->
                          f.type() == IValueMeta.TYPE_BIGNUMBER
                              || f.type() == IValueMeta.TYPE_INTEGER);
          default -> false;
        };
    return target.getType() != IValueMeta.TYPE_BIGNUMBER || exact
        ? Source.CALCULATION
        : Source.ROUNDED;
  }

  /** The new field, as CalculatorMeta declares it. */
  private static IValueMeta target(CalculatorMetaFunction function) throws HopException {
    int type = ValueMetaFactory.getIdForValueMeta(function.getValueType());
    if (type == IValueMeta.TYPE_NONE) {
      type = function.getCalcType().calculation.getDefaultResultType();
    }
    if (type == IValueMeta.TYPE_NONE) {
      throw notNative(function);
    }
    IValueMeta target = valueMeta(function.getFieldName(), type, function);
    target.setLength(function.getValueLength(), function.getValuePrecision());
    return target;
  }

  /** A value with the mask and symbols of the calculation. */
  private static IValueMeta valueMeta(String name, int type, CalculatorMetaFunction function)
      throws HopException {
    IValueMeta valueMeta = ValueMetaFactory.createValueMeta(name, type);
    valueMeta.setConversionMask(function.getConversionMask());
    valueMeta.setDecimalSymbol(function.getDecimalSymbol());
    valueMeta.setGroupingSymbol(function.getGroupingSymbol());
    valueMeta.setCurrencySymbol(function.getCurrencySymbol());
    return valueMeta;
  }

  private static List<Field> operands(CalculatorMetaFunction function, Map<String, Field> fields)
      throws HopException {
    List<Field> operands = new ArrayList<>();
    boolean constant = function.getCalcType() == CalculationType.CONSTANT;
    boolean last = constant;
    for (String name :
        new String[] {
          constant ? null : function.getFieldA(), function.getFieldB(), function.getFieldC()
        }) {
      if (Utils.isEmpty(name)) {
        last = true;
        continue;
      }
      Field field = fields.get(name);
      if (field == null) {
        // Not there, or a field of a later calculation
        throw notNative(function);
      }
      if (field.source() == Source.ROUNDED) {
        // Hop goes on with the decimals Spark doesn't have
        throw notNative(function);
      }
      if (last) {
        // Hop looks the field up, but doesn't use it
        continue;
      }
      if (field.type() == IValueMeta.TYPE_DATE && field.source() == Source.INPUT) {
        // Hop's Date goes to the millisecond, a native source can give microseconds
        field = new Field(date_trunc("millisecond", field.column()), field.meta(), field.source());
      }
      operands.add(field);
    }
    return operands;
  }

  /** The text of field A as the new field: worked out once by Hop's own conversion. */
  private static Column constant(CalculatorMetaFunction function, IValueMeta target)
      throws HopException {
    if (Utils.isEmpty(function.getFieldA())) {
      throw notNative(function);
    }
    try {
      IValueMeta text = valueMeta("constant", IValueMeta.TYPE_STRING, function);
      Object value =
          target.isString() ? function.getFieldA() : target.convertData(text, function.getFieldA());
      if (value instanceof BigDecimal big && big.scale() > 18) {
        throw notNative(function);
      }
      return SparkHopColumns.literal(target, value);
    } catch (Exception e) {
      throw new NotNativeException(
          "the constant of field '" + function.getFieldName() + "' could not be converted", e);
    }
  }

  /** The result in the type of the new field, converted with the mask of the calculation. */
  private static Column converted(Result result, CalculatorMetaFunction function, IValueMeta target)
      throws HopException {
    if (result.type() == target.getType()) {
      return result.column();
    }
    IValueMeta from = valueMeta("result", result.type(), function);
    Column converted = SparkSelectValuesHandler.converted(result.column(), from, target.getType());
    return converted != null
        ? converted
        : SparkHopConversion.column(SparkHopColumns.as(result.column(), from), from, target);
  }

  private static Result result(
      CalculatorMetaFunction function, List<Field> operands, IValueMeta target)
      throws HopException {
    if (operands.size() < operandCount(function.getCalcType())) {
      // Hop fails on the missing field, or takes it for null
      throw notNative(function);
    }
    Result result =
        switch (function.getCalcType()) {
          case COPY_OF_FIELD -> new Result(operands.get(0).column(), operands.get(0).type());
          case NVL -> nvl(operands.get(0), operands.get(1));
          case ADD, ADD3 -> add(operands.subList(0, operandCount(function.getCalcType())));
          case REMAINDER -> remainder(operands.get(0), operands.get(1), target);
          case SUBTRACT,
              MULTIPLY,
              DIVIDE,
              SQUARE,
              SQUARE_ROOT,
              PERCENT_1,
              PERCENT_2,
              PERCENT_3,
              COMBINATION_1,
              COMBINATION_2,
              ROUND_1,
              ROUND_2,
              ROUND_STD_1,
              ROUND_STD_2,
              CEIL,
              FLOOR,
              ABS ->
              arithmetic(function.getCalcType(), operands);
          case UPPER_CASE,
              LOWER_CASE,
              INIT_CAP,
              REMOVE_CR,
              REMOVE_LF,
              REMOVE_CRLF,
              REMOVE_TAB,
              GET_ONLY_DIGITS,
              REMOVE_DIGITS,
              STRING_LEN ->
              text(function.getCalcType(), operands.get(0));
          default -> date(function.getCalcType(), operands);
        };
    if (result == null
        || result.type() == IValueMeta.TYPE_BIGNUMBER
            && target.getType() != IValueMeta.TYPE_BIGNUMBER
            && operands.stream().anyMatch(f -> f.type() == IValueMeta.TYPE_NUMBER)) {
      // The last: Hop's BigNumber can have more decimals of the Number than Spark's
      throw notNative(function);
    }
    return result;
  }

  /** The fields a calculation can't do without. */
  static int operandCount(CalculationType type) {
    return switch (type) {
      case ADD3, COMBINATION_1 -> 3;
      case ADD,
          SUBTRACT,
          MULTIPLY,
          DIVIDE,
          PERCENT_1,
          PERCENT_2,
          PERCENT_3,
          COMBINATION_2,
          ROUND_2,
          ROUND_STD_2,
          NVL,
          REMAINDER,
          ADD_DAYS,
          ADD_HOURS,
          ADD_MINUTES,
          ADD_SECONDS,
          ADD_MONTHS,
          DATE_DIFF,
          DATE_DIFF_MSEC,
          DATE_DIFF_SEC,
          DATE_DIFF_MN,
          DATE_DIFF_HR,
          DATE_WORKING_DIFF,
          ADD_TIME_TO_DATE,
          LEVENSHTEIN_DISTANCE,
          DAMERAU_LEVENSHTEIN,
          NEEDLEMAN_WUNSCH,
          JARO,
          JARO_WINKLER ->
          2;
      default -> 1;
    };
  }

  /** IValueMeta.getNumber, getInteger or getBigNumber, or null without a Spark expression. */
  private static Column as(Field field, int type) {
    int from = field.type();
    if (from != IValueMeta.TYPE_INTEGER
        && from != IValueMeta.TYPE_NUMBER
        && from != IValueMeta.TYPE_BIGNUMBER) {
      return null;
    }
    Column value =
        from == type
            ? field.column()
            : SparkSelectValuesHandler.converted(field.column(), field.meta(), type);
    if (value == null) {
      return null;
    }
    return switch (type) {
      case IValueMeta.TYPE_INTEGER -> value.cast(DataTypes.LongType);
      case IValueMeta.TYPE_NUMBER -> value.cast(DataTypes.DoubleType);
      default -> value.cast(DataTypes.createDecimalType(38, 18));
    };
  }

  /** IValueMeta.getString: trimmed by the trim type of the field, with its mask. */
  private static Column asText(Field field) throws HopException {
    IValueMeta meta = field.meta();
    if (meta.isString()) {
      return SparkHopColumns.asRead(field.column(), meta);
    }
    Column text =
        meta.getTrimType() == IValueMeta.TRIM_TYPE_NONE
            ? SparkHopColumns.text(field.column(), meta)
            : null;
    return text != null ? text : SparkHopText.column(field.column(), meta, meta.getTrimType());
  }

  private static Result nvl(Field a, Field b) throws HopException {
    if (a.meta().isString()) {
      return new Result(coalesce(asText(a), asText(b)), IValueMeta.TYPE_STRING);
    }
    Column other = a.type() == b.type() ? b.column() : as(b, a.type());
    return other == null || a.type() != b.type() && !a.meta().isNumeric()
        ? null
        : new Result(
            coalesce(SparkHopColumns.as(a.column(), a.meta()), SparkHopColumns.as(other, a.meta())),
            a.type());
  }

  private static Result add(List<Field> operands) throws HopException {
    int type = operands.get(0).type();
    Column sum = null;
    for (int i = 0; i < operands.size(); i++) {
      Field operand = operands.get(i);
      Column value = type == IValueMeta.TYPE_STRING ? asText(operand) : as(operand, type);
      if (value == null || type != IValueMeta.TYPE_STRING && !operands.get(0).meta().isNumeric()) {
        return null;
      }
      if (type == IValueMeta.TYPE_BIGNUMBER) {
        // Room for the carry: Spark would take it from the decimals otherwise
        value = value.cast(DataTypes.createDecimalType(operands.size() == 2 ? 37 : 36, 18));
      }
      if (sum == null) {
        sum = value;
      } else {
        sum = type == IValueMeta.TYPE_STRING ? concat(sum, value) : sum.plus(value);
      }
    }
    return new Result(sum, type);
  }

  /** In the type of the new field, not that of A. */
  private static Result remainder(Field a, Field b, IValueMeta target) {
    int type = target.getType();
    if (type != IValueMeta.TYPE_INTEGER && type != IValueMeta.TYPE_NUMBER) {
      return null;
    }
    Column x = as(a, type);
    Column y = as(b, type);
    if (x == null || y == null) {
      return null;
    }
    return new Result(
        type == IValueMeta.TYPE_INTEGER
            ? x.mod(y)
            : when(x.isNotNull().and(y.equalTo(0.0)), lit(Double.NaN)).otherwise(x.mod(y)),
        type);
  }

  private static Result arithmetic(CalculationType calculation, List<Field> operands) {
    Field a = operands.get(0);
    int type = a.type();
    if (calculation == CalculationType.SUBTRACT
        && type == IValueMeta.TYPE_DATE
        && operands.get(1).type() == IValueMeta.TYPE_DATE) {
      return new Result(
          unix_millis(a.column()).minus(unix_millis(operands.get(1).column())),
          IValueMeta.TYPE_INTEGER);
    }
    int count = operandCount(calculation);
    Column[] v = new Column[count];
    for (int i = 0; i < count; i++) {
      v[i] = as(operands.get(i), type);
      if (v[i] == null) {
        return null;
      }
    }
    Column value =
        switch (type) {
          case IValueMeta.TYPE_NUMBER -> numbers(calculation, v);
          case IValueMeta.TYPE_INTEGER -> integers(calculation, v);
          default -> bigNumbers(calculation, v);
        };
    return value == null ? null : new Result(value, type);
  }

  private static Column numbers(CalculationType calculation, Column[] v) {
    Column a = v[0];
    return switch (calculation) {
      case SUBTRACT -> a.minus(v[1]);
      case MULTIPLY -> a.multiply(v[1]);
      case DIVIDE -> divided(a, v[1]);
      case SQUARE -> a.multiply(a);
      case SQUARE_ROOT -> sqrt(a);
      case PERCENT_1 -> divided(lit(100.0).multiply(a), v[1]);
      case PERCENT_2 -> a.minus(a.multiply(v[1]).divide(lit(100.0)));
      case PERCENT_3 -> a.plus(a.multiply(v[1]).divide(lit(100.0)));
      case COMBINATION_1 -> a.plus(v[1].multiply(v[2]));
      case COMBINATION_2 -> sqrt(a.multiply(a).plus(v[1].multiply(v[1])));
      case ROUND_1 -> SparkSelectValuesHandler.mathRound(a).cast(DataTypes.DoubleType);
      case ROUND_STD_1 -> functionsRound(a);
      // Spark's give a long, and lose a large number and the sign of -0.0
      case CEIL -> when(isWhole(a), a).otherwise(negate(floor(negate(a)).cast("double")));
      case FLOOR -> when(isWhole(a), a).otherwise(floor(a).cast("double"));
      case ABS -> abs(a);
      default -> null;
    };
  }

  private static Column functionsRound(Column a) {
    return org.apache.spark.sql.functions.round(a, 0);
  }

  private static Column isWhole(Column a) {
    return a.equalTo(0.0).or(abs(a).geq(WHOLE));
  }

  /** As Java divides doubles: Spark stops on a division by zero. */
  private static Column divided(Column a, Column b) {
    Column negativeZero = b.cast(DataTypes.StringType).equalTo("-0.0");
    return when(
            a.isNotNull().and(b.equalTo(0.0)),
            when(a.isNaN().or(a.equalTo(0.0)), lit(Double.NaN))
                .when(a.gt(0.0).equalTo(negativeZero), lit(Double.NEGATIVE_INFINITY))
                .otherwise(lit(Double.POSITIVE_INFINITY)))
        .otherwise(a.divide(b));
  }

  /** Integers stay Integers: the fraction of a division is cut. */
  private static Column integers(CalculationType calculation, Column[] v) {
    Column a = v[0];
    return switch (calculation) {
      case SUBTRACT -> a.minus(v[1]);
      case MULTIPLY -> a.multiply(v[1]);
      case DIVIDE -> div(a, v[1]);
      case SQUARE -> a.multiply(a);
      case SQUARE_ROOT -> SparkSelectValuesHandler.mathRound(sqrt(a.cast("double")));
      case PERCENT_1 -> div(a.multiply(lit(100L)), v[1]);
      case PERCENT_2 -> a.minus(div(a.multiply(v[1]), lit(100L)));
      case PERCENT_3 -> a.plus(div(a.multiply(v[1]), lit(100L)));
      case COMBINATION_1 -> a.plus(v[1].multiply(v[2]));
      case ROUND_1, ROUND_STD_1, CEIL, FLOOR -> a;
      case ABS -> abs(a);
      default -> null;
    };
  }

  private static Column div(Column a, Column b) {
    return call_function("div", a, b);
  }

  /** What Spark's decimals give exactly; Hop rounds the others its own way. */
  private static Column bigNumbers(CalculationType calculation, Column[] v) {
    return switch (calculation) {
      // Room for the carry: Spark would take it from the decimals otherwise
      case SUBTRACT ->
          v[0].cast(DataTypes.createDecimalType(37, 18))
              .minus(v[1].cast(DataTypes.createDecimalType(37, 18)));
      case CEIL -> org.apache.spark.sql.functions.ceil(v[0]);
      case FLOOR -> floor(v[0]);
      case ABS -> abs(v[0]);
      default -> null;
    };
  }

  /** On the value of a String field as it is; Hop has Java's own text of any other type. */
  private static Result text(CalculationType calculation, Field a) {
    if (a.type() != IValueMeta.TYPE_STRING) {
      return null;
    }
    Column value = a.column();
    if (calculation == CalculationType.STRING_LEN) {
      // Java's length, where some characters count for two; no text has length 0
      return new Result(
          coalesce(
              org.apache
                  .spark
                  .sql
                  .functions
                  .shiftright(octet_length(encode(value, "UTF-16BE")), 1)
                  .cast(DataTypes.LongType),
              lit(0L)),
          IValueMeta.TYPE_INTEGER);
    }
    Column text =
        switch (calculation) {
          case UPPER_CASE -> UPPER.apply(value);
          case LOWER_CASE -> LOWER.apply(value);
          case INIT_CAP -> INIT_CAP.apply(value);
          case REMOVE_CR -> translate(value, "\r", "");
          case REMOVE_LF -> translate(value, "\n", "");
          case REMOVE_CRLF -> translate(value, "\r\n", "");
          case REMOVE_TAB -> translate(value, "\t", "");
          // Character.isDigit of each UTF-16 unit: decimal digits of the basic plane. An empty
          // text becomes null
          case GET_ONLY_DIGITS ->
              when(value.notEqual(""), regexp_replace(value, "[^\\x{0}-\\x{FFFF}]|[^\\p{Nd}]", ""));
          case REMOVE_DIGITS ->
              when(value.notEqual(""), regexp_replace(value, "[\\p{Nd}&&[\\x{0}-\\x{FFFF}]]", ""));
          default -> null;
        };
    return text == null ? null : new Result(text, IValueMeta.TYPE_STRING);
  }

  private static Result date(CalculationType calculation, List<Field> operands) {
    Field a = operands.get(0);
    if (a.type() != IValueMeta.TYPE_DATE) {
      return null;
    }
    Column date = a.column();
    Column part =
        switch (calculation) {
          case YEAR_OF_DATE -> year(date);
          case MONTH_OF_DATE -> month(date);
          case QUARTER_OF_DATE -> quarter(date);
          case DAY_OF_YEAR -> dayofyear(date);
          case DAY_OF_MONTH -> dayofmonth(date);
          case DAY_OF_WEEK -> dayofweek(date);
          case WEEK_OF_YEAR_ISO8601 -> weekofyear(date);
          case YEAR_OF_DATE_ISO8601 ->
              org.apache.spark.sql.functions.extract(lit("YEAROFWEEK"), date);
          // Hop takes the time zone of the field here
          case HOUR_OF_DAY ->
              a.meta().getDateFormatTimeZone() == null
                      || a.meta().getDateFormatTimeZone().hasSameRules(TimeZone.getDefault())
                  ? hour(date)
                  : null;
          case MINUTE_OF_HOUR -> minute(date);
          case SECOND_OF_MINUTE -> second(date);
          default -> null;
        };
    if (part != null) {
      return new Result(part.cast(DataTypes.LongType), IValueMeta.TYPE_INTEGER);
    }
    Column moved =
        switch (calculation) {
          case REMOVE_TIME_FROM_DATE -> date_trunc("day", date);
          // These keep the time of the day
          case FIRST_DAY_OF_MONTH -> plusDays(date, lit(1).minus(dayofmonth(date)));
          case LAST_DAY_OF_MONTH ->
              plusDays(date, dayofmonth(last_day(date)).minus(dayofmonth(date)));
          default -> null;
        };
    if (moved != null) {
      return new Result(moved, IValueMeta.TYPE_DATE);
    }
    if (operandCount(calculation) < 2) {
      return null;
    }
    Field b = operands.get(1);
    long millis =
        switch (calculation) {
          case DATE_DIFF -> 86_400_000L;
          case DATE_DIFF_HR -> 3_600_000L;
          case DATE_DIFF_MN -> 60_000L;
          case DATE_DIFF_SEC -> 1000L;
          case DATE_DIFF_MSEC -> 1L;
          default -> 0L;
        };
    if (millis > 0) {
      if (b.type() != IValueMeta.TYPE_DATE) {
        return null;
      }
      // Between the times on the clock: a day with a change to summer time is a whole day
      Column diff =
          timestamp_diff(
              "MILLISECOND", b.column().cast("timestamp_ntz"), date.cast("timestamp_ntz"));
      return new Result(millis == 1 ? diff : div(diff, lit(millis)), IValueMeta.TYPE_INTEGER);
    }
    Column amount = as(b, IValueMeta.TYPE_INTEGER);
    if (amount == null) {
      return null;
    }
    Column added =
        switch (calculation) {
          case ADD_DAYS -> plusDays(date, amount.cast("int"));
          case ADD_MONTHS -> date.plus(make_interval(lit(0), amount.cast("int")));
          case ADD_HOURS -> plusMillis(date, amount, 3_600_000L);
          case ADD_MINUTES -> plusMillis(date, amount, 60_000L);
          case ADD_SECONDS -> plusMillis(date, amount, 1000L);
          default -> null;
        };
    return added == null ? null : new Result(added, IValueMeta.TYPE_DATE);
  }

  /** Days of the calendar: the time on the clock stays the same. */
  private static Column plusDays(Column date, Column days) {
    return date.plus(make_interval(lit(0), lit(0), lit(0), days));
  }

  private static Column plusMillis(Column date, Column amount, long millis) {
    return timestamp_millis(unix_millis(date).plus(amount.multiply(lit(millis))));
  }

  @Override
  protected String describe() {
    return "calculations with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(CalculatorMeta.class)
        .read(
            "functions.calcType",
            "functions.conversionMask",
            "functions.currencySymbol",
            "functions.decimalSymbol",
            "functions.fieldA",
            "functions.fieldB",
            "functions.fieldC",
            "functions.fieldName",
            "functions.groupingSymbol",
            "functions.removedFromResult",
            "functions.valueType")
        .outputFields("functions.valueLength", "functions.valuePrecision")
        // The calculations with files run as Hop's transform
        .noEffect("failIfNoFile");
  }
}
