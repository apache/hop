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

package org.apache.hop.spark.core;

import java.math.RoundingMode;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

/**
 * Spark column expressions that follow Hop's value rules, for the transforms that run as Spark
 * expressions instead of Hop transforms: Hop's idea of null, literals converted the way Hop
 * converts them, and the Spark type a Hop field travels as.
 */
public final class SparkHopColumns {

  /** Every character Hop trims, tabs, line ends and the spaces of Unicode among them. */
  private static final String TRIMMED = trimmedCharacters();

  private SparkHopColumns() {}

  private static String trimmedCharacters() {
    StringBuilder characters = new StringBuilder();
    for (int c = 0; c <= Character.MAX_VALUE; c++) {
      if (Const.isSpace((char) c)) {
        characters.append((char) c);
      }
    }
    return characters.toString();
  }

  /** The column of a field, whatever characters its name has. */
  public static Column col(String name) {
    return functions.col("`" + name.replace("`", "``") + "`");
  }

  /** Whether an empty string is null, as Hop has it unless HOP_EMPTY_STRING_DIFFERS_FROM_NULL. */
  public static boolean emptyStringIsNull() {
    return !"Y"
        .equalsIgnoreCase(
            Const.NVL(System.getProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "N"), "N"));
  }

  /** Hop's null test: for a String field an empty string is null too. */
  public static Column isNull(Column column, IValueMeta valueMeta) {
    if (valueMeta.isString() && emptyStringIsNull()) {
      return column.isNull().or(column.equalTo(""));
    }
    return column.isNull();
  }

  /** The column as the Spark type the field travels as. */
  public static Column as(Column column, IValueMeta valueMeta) throws HopException {
    return column.cast(HopSparkRowConverter.toDataType(valueMeta));
  }

  /**
   * A field a transform passes on, as Hop's row carries it: in the field's Spark type, and a Date
   * to the millisecond. A native source can give microseconds, which Hop's transform would have
   * cut.
   */
  public static Column carried(Column column, IValueMeta valueMeta) throws HopException {
    return as(
        valueMeta.getType() == IValueMeta.TYPE_DATE
            ? functions.date_trunc("millisecond", column)
            : column,
        valueMeta);
  }

  /**
   * A String as Hop reads it, IValueMeta.getString: trimmed by the trim type of the field, then
   * padded or cut to its length when the field pads its output. Null stays null, and a String of
   * blanks that are trimmed becomes empty. The column as it is for any other type.
   */
  public static Column asRead(Column column, IValueMeta valueMeta) {
    if (valueMeta == null || !valueMeta.isString()) {
      return column;
    }
    Column read =
        switch (valueMeta.getTrimType()) {
          case IValueMeta.TRIM_TYPE_LEFT -> functions.ltrim(column, TRIMMED);
          case IValueMeta.TRIM_TYPE_RIGHT -> functions.rtrim(column, TRIMMED);
          case IValueMeta.TRIM_TYPE_BOTH -> functions.trim(column, TRIMMED);
          default -> column;
        };
    if (valueMeta.isOutputPaddingEnabled() && valueMeta.getLength() > 0) {
      read = functions.udf(new Padding(valueMeta.getLength()), DataTypes.StringType).apply(read);
    }
    return read;
  }

  /** Whether Hop reads a String of the field as it is, not trimmed and not padded. */
  public static boolean isReadAsIs(IValueMeta valueMeta) {
    return valueMeta.getTrimType() == IValueMeta.TRIM_TYPE_NONE
        && !(valueMeta.isOutputPaddingEnabled() && valueMeta.getLength() > 0);
  }

  /** Pads or cuts a String as Hop does: Spark's rpad counts some characters differently. */
  private record Padding(int length) implements UDF1<String, String> {
    @Override
    public String call(String value) {
      return value == null ? null : Const.rightPad(value, length);
    }
  }

  /**
   * What Hop compares a field by when it sorts, merges or groups: an empty String is null, other
   * Strings compare as Hop reads them, trimmed and padded by the rules of the field, and without
   * case as compareToIgnoreCase does, by the upper, then the lower case of each character.
   */
  public static Column sortKey(Column column, IValueMeta valueMeta, boolean caseSensitive) {
    if (valueMeta == null || !valueMeta.isString()) {
      return column;
    }
    Column key = column;
    if (emptyStringIsNull()) {
      // Before the trimming: a String of blanks is empty then, not null
      key = functions.when(key.equalTo(""), functions.lit(null).cast("string")).otherwise(key);
    }
    key = asRead(key, valueMeta);
    return caseSensitive ? key : functions.lower(functions.upper(key));
  }

  /** A Hop value of the field as a Spark literal of the field's Spark type; null stays null. */
  public static Column literal(IValueMeta valueMeta, Object hopValue) throws HopException {
    Object sparkValue =
        hopValue == null ? null : HopSparkRowConverter.toSparkValue(valueMeta, hopValue);
    return as(functions.lit(sparkValue), valueMeta);
  }

  /**
   * The row layout with every field in normal storage: on Spark every value travels in normal
   * storage, whatever a lazily converting source (CSV input with lazy conversion) declares, and
   * Hop's own value methods (isNull, convertData) would read a String as bytes otherwise.
   */
  public static IRowMeta normal(IRowMeta rowMeta) {
    IRowMeta normal = rowMeta.clone();
    for (IValueMeta valueMeta : normal.getValueMetaList()) {
      valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
    }
    return normal;
  }

  /**
   * The field's values as the text Hop writes for them (IValueMeta.getString), or null when Spark
   * can't write that text. A String as it is; a number with the mask Hop uses for it (its own, or
   * the default for its length and precision) through the same java.text.DecimalFormat, Spark's US
   * symbols swapped for Hop's. Masks with quoted text, a currency, percent, per mille or an
   * exponent, rounding other than half-even and other types (dates, booleans) are left to Hop.
   */
  public static Column text(Column column, IValueMeta valueMeta) {
    if (valueMeta == null || valueMeta.isOutputPaddingEnabled() && valueMeta.getLength() > 0) {
      // Hop pads the text to the field's length, or cuts it
      return null;
    }
    if (valueMeta.isString()) {
      return column.cast("string");
    }
    if (!valueMeta.isNumeric()) {
      return null;
    }
    String mask = valueMeta.getFormatMask();
    DecimalFormat format = valueMeta.getDecimalFormat(valueMeta.isBigNumber());
    DecimalFormatSymbols symbols = format.getDecimalFormatSymbols();
    if (Utils.isEmpty(mask)
        || mask.chars().anyMatch(c -> "'\u00a4%\u2030E".indexOf(c) >= 0)
        || format.getRoundingMode() != RoundingMode.HALF_EVEN
        || symbols.getZeroDigit() != '0'
        || !"NaN".equals(symbols.getNaN())
        || !"\u221e".equals(symbols.getInfinity())) {
      return null;
    }
    if (valueMeta.getType() == IValueMeta.TYPE_INTEGER
        && "####0;-####0".equals(mask)
        && symbols.getMinusSign() == '-') {
      // Hop's default mask, digits and a minus sign: Spark's own text of a long. A default set
      // with HOP_DEFAULT_INTEGER_FORMAT is another mask, for format_number
      return column.cast("string");
    }
    Column formatted = functions.call_function("format_number", column, functions.lit(mask));
    String to =
        ""
            + symbols.getDecimalSeparator()
            + symbols.getGroupingSeparator()
            + symbols.getMinusSign();
    return ".,-".equals(to) ? formatted : functions.translate(formatted, ".,-", to);
  }
}
