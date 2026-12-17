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
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Digits;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.InitCap;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.LowerUpper;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.MaskXml;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Padding;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.RemoveSpecialChars;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.StringOperation;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimCharacters;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimType;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * String operations as Spark expressions, in the transform's order: trim (by default every
 * character Const.isSpace takes: Java whitespace and Unicode spaces), lower or upper case, padding
 * with one character, init cap, CDATA, digits only or without digits, and removing CR, LF, tabs or
 * spaces. Each step leaves an empty value as it is, as the transform does. Init cap, the escapes
 * and a filler of more than one character (Hop keeps the end of the repeated filler) run Hop's own
 * code as Spark functions. Fields that aren't plain untrimmed Strings run as Hop's transform.
 */
public class SparkStringOperationsHandler extends SparkColumnTransformHandler {

  static final String SPACE = "[\\p{javaWhitespace}\\p{Z}]";

  /** {@link #SPACE} without the control characters, as {@link Character#isISOControl(int)}. */
  static final String SPACE_NO_CONTROL = "[\\p{javaWhitespace}\\p{Z}&&[^\\p{Cc}]]";

  /**
   * With an error hop no row goes to it: Hop's transform only reads its fields as text, which can't
   * fail.
   */
  @Override
  public boolean supportsErrorHops() {
    return true;
  }

  @Override
  protected boolean acceptsSettings(
      IVariables variables, PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopException {
    IRowMeta input =
        SparkHopColumns.normal(pipelineMeta.getPrevTransformFields(variables, transformMeta));
    for (StringOperation field :
        operations(transformMeta(StringOperationsMeta.class, transformMeta, pipelineMeta))) {
      IValueMeta valueMeta = input.searchValueMeta(field.getFieldInStream());
      if (valueMeta == null
          || !valueMeta.isString()
          || valueMeta.getTrimType() != IValueMeta.TRIM_TYPE_NONE) {
        return false;
      }
    }
    return true;
  }

  private static List<StringOperation> operations(StringOperationsMeta meta) {
    return meta.getOperations() == null ? List.of() : meta.getOperations();
  }

  @Override
  protected Map<String, Column> columns(Context context) throws HopException {
    Map<String, Column> columns = new HashMap<>();
    for (StringOperation field : operations(context.meta(StringOperationsMeta.class))) {
      String in = field.getFieldInStream();
      String out = context.variables().resolve(field.getFieldOutStream());
      Column value = SparkHopColumns.col(in);
      String trimmed =
          trimmedCharacters(
              field.getTrimCharacters(),
              context.variables().resolve(field.getTrimCustomCharacters()));
      value = step(value, trim(value, field.getTrimType(), trimmed));
      LowerUpper lowerUpper =
          field.getLowerUpper() == null ? LowerUpper.NONE : field.getLowerUpper();
      value =
          step(
              value,
              switch (lowerUpper) {
                case LOWER -> LOWER.apply(value);
                case UPPER -> UPPER.apply(value);
                case NONE -> value;
              });
      String padChar = context.variables().resolve(field.getPadChar());
      int padLen = Const.toInt(context.variables().resolve(field.getPadLen()), -1);
      value = step(value, pad(value, field.getPaddingType(), padChar, padLen));
      if (field.getInitCap() == InitCap.YES) {
        // Hop's own loop: Spark's initcap() is twice as slow, and has other delimiters
        value = step(value, INIT_CAP.apply(value));
      }
      value = step(value, mask(value, field.getMaskXml()));
      Digits digits = field.getDigits() == null ? Digits.NONE : field.getDigits();
      value =
          step(
              value,
              switch (digits) {
                // Character.isDigit of each UTF-16 unit: decimal digits of the basic plane
                case DIGITS_ONLY ->
                    functions.regexp_replace(value, "[^\\x{0}-\\x{FFFF}]|[^\\p{Nd}]", "");
                case DIGITS_REMOVE ->
                    functions.regexp_replace(value, "[\\p{Nd}&&[\\x{0}-\\x{FFFF}]]", "");
                case NONE -> value;
              });
      RemoveSpecialChars remove =
          field.getRemoveSpecialChars() == null
              ? RemoveSpecialChars.NONE
              : field.getRemoveSpecialChars();
      value =
          step(
              value,
              switch (remove) {
                case CR -> functions.regexp_replace(value, "\r", "");
                case LF -> functions.regexp_replace(value, "\n", "");
                case CRLF -> functions.regexp_replace(value, "[\r\n]", "");
                case TAB -> functions.regexp_replace(value, "\t", "");
                case SPACE -> functions.regexp_replace(value, " ", "");
                case NONE -> value;
              });
      columns.put(Utils.isEmpty(out) ? in : out, value);
    }
    return columns;
  }

  /**
   * Java's case mapping in the executor's default locale, as Hop's transform: Spark's upper and
   * lower use their own Unicode tables and ignore the locale.
   */
  private static final UserDefinedFunction LOWER =
      functions.udf((UDF1<String, String>) String::toLowerCase, DataTypes.StringType);

  private static final UserDefinedFunction UPPER =
      functions.udf((UDF1<String, String>) String::toUpperCase, DataTypes.StringType);

  /** ValueDataUtil.initCap, in the executor's default locale as Hop's transform runs it. */
  private static final UserDefinedFunction INIT_CAP =
      functions.udf((UDF1<String, String>) ValueDataUtil::initCap, DataTypes.StringType);

  /**
   * The transform skips a step for a null or empty value. A step that does nothing adds nothing:
   * the value appears three times in a step, and Spark evaluates a function in it per use.
   */
  private static Column step(Column value, Column processed) {
    if (processed == value) {
      return value;
    }
    return functions.when(value.isNull().or(value.equalTo("")), value).otherwise(processed);
  }

  /**
   * The characters a trim removes as a regular expression class: one code point of them. Null when
   * it removes none, with custom characters but none listed.
   */
  static String trimmedCharacters(TrimCharacters characters, String custom) {
    if (characters == null) {
      return SPACE;
    }
    return switch (characters) {
      case WHITESPACE -> SPACE;
      case SPACES -> " ";
      case WHITESPACE_NO_CONTROL -> SPACE_NO_CONTROL;
      case CUSTOM -> {
        if (Utils.isEmpty(custom)) {
          yield null;
        }
        StringBuilder regex = new StringBuilder("[");
        custom
            .codePoints()
            .forEach(c -> regex.append("\\x{").append(Integer.toHexString(c)).append('}'));
        yield regex.append(']').toString();
      }
    };
  }

  private static Column trim(Column value, TrimType type, String characters) {
    if (type == null || characters == null) {
      return value;
    }
    return switch (type) {
      case LEFT -> functions.regexp_replace(value, "\\A" + characters + "+", "");
      case RIGHT -> functions.regexp_replace(value, characters + "+\\z", "");
      case BOTH ->
          functions.regexp_replace(
              functions.regexp_replace(value, "\\A" + characters + "+", ""),
              characters + "+\\z",
              "");
      default -> value;
    };
  }

  /**
   * As Const.lpad and rpad with one filler character: a longer value stays as it is. Java counts
   * UTF-16 units, so a character outside the basic plane takes two places of the length.
   */
  /** The escapes as Hop's own Const methods; CDATA as a Spark expression. */
  private static Column mask(Column value, MaskXml maskXml) {
    if (maskXml == null) {
      return value;
    }
    UDF1<String, String> escape =
        switch (maskXml) {
          case NONE, CDATA -> null;
          case ESCAPE_XML -> Const::escapeXml;
          case UNESCAPE_XML -> Const::unEscapeXml;
          case ESCAPE_HTML -> Const::escapeHtml;
          case UNESCAPE_HTML -> Const::unEscapeHtml;
          case ESCAPE_SQL -> Const::escapeSql;
        };
    if (maskXml == MaskXml.CDATA) {
      return functions.concat(functions.lit("<![CDATA["), value, functions.lit("]]>"));
    }
    return escape == null ? value : functions.udf(escape, DataTypes.StringType).apply(value);
  }

  private static Column pad(Column value, Padding type, String padChar, int padLen) {
    if (type == null || type == Padding.NONE || padLen == 0 || Utils.isEmpty(padChar)) {
      return value;
    }
    if (padChar.length() > 1) {
      // Hop repeats the filler and keeps its end: its own Const.lpad and rpad
      boolean left = type == Padding.LEFT;
      return functions
          .udf(
              (UDF1<String, String>)
                  text ->
                      left ? Const.lpad(text, padChar, padLen) : Const.rpad(text, padChar, padLen),
              DataTypes.StringType)
          .apply(value);
    }
    Column javaLength =
        functions.octet_length(functions.encode(value, "UTF-16BE")).divide(2).cast("int");
    // The places those characters take beyond one each
    Column target = functions.lit(padLen).minus(javaLength.minus(functions.length(value)));
    Column padded =
        functions.call_function(
            type == Padding.LEFT ? "lpad" : "rpad", value, target, functions.lit(padChar));
    return functions.when(javaLength.geq(padLen), value).otherwise(padded);
  }

  @Override
  protected String describe() {
    return "string operations with Spark expressions";
  }

  @Override
  public SparkTransformSettings settings() {
    return SparkTransformSettings.of(StringOperationsMeta.class)
        .read(
            "operations.digits",
            "operations.fieldInStream",
            "operations.fieldOutStream",
            "operations.initCap",
            "operations.lowerUpper",
            "operations.maskXml",
            "operations.padChar",
            "operations.padLen",
            "operations.paddingType",
            "operations.removeSpecialChars",
            "operations.trimCharacters",
            "operations.trimCustomCharacters",
            "operations.trimType");
  }
}
