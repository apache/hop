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

package org.apache.hop.core.database;

import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.text.NumberFormat;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.TimeZone;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;

/**
 * Converts text to an Integer, Number or Date without going through {@link DecimalFormat} or {@link
 * SimpleDateFormat}, for the common text where the result is provably the same as {@link
 * IValueMeta#convertDataFromString(String, IValueMeta, String, String, int)} gives without a null
 * or default value. The counterpart of {@link FastValueFormatter}.
 *
 * <p>The parser is worked out once from the target and source (String) metadata, after which {@link
 * #parse(String)} either returns exactly the value the slow path would return, or null, and the
 * caller converts the text the usual way. The slow path also raises the errors. Only text without
 * spaces is converted:
 *
 * <ul>
 *   <li>Integer: an optional minus sign and up to 18 ASCII digits.
 *   <li>Number: an optional minus sign and up to 18 ASCII digits, of which some may follow the
 *       decimal separator of the format; not a negative zero.
 *   <li>Date: text that has exactly the digits of a conversion mask built from {@code yyyy}, {@code
 *       MM}, {@code dd}, {@code HH}, {@code mm}, {@code ss}, {@code SSS} and literal ASCII
 *       punctuation, on a Gregorian calendar with ASCII digits. Valid dates from the year 1600 to
 *       9999, away from a change of the time zone offset.
 * </ul>
 *
 * <p>The decision is made from the metadata as it is when the parser is created. Create a new one
 * when the metadata changes. Instances are immutable and may be shared between threads.
 */
public abstract class FastValueParser {

  /** Longer digit strings may not fit a long. */
  private static final int MAX_DIGITS = 18;

  FastValueParser() {}

  /**
   * Converts text.
   *
   * @param text the text, not null
   * @return the value, or null when the text needs the slow path
   */
  public abstract Object parse(String text);

  /**
   * @param target the metadata of the value to convert to
   * @param source the String metadata the text comes with, holding the conversion mask
   * @return a parser that gives what {@code target.convertDataFromString(text, source, null, null,
   *     trimType)} gives for any trim type, or null when the metadata needs the slow path
   */
  public static FastValueParser forConversion(IValueMeta target, IValueMeta source) {
    if (target == null
        || source == null
        || source.getClass() != ValueMetaString.class
        || source.getStorageType() != IValueMeta.STORAGE_TYPE_NORMAL
        || target.getStorageType() != IValueMeta.STORAGE_TYPE_NORMAL
        || source.getConversionMetadata() != null) {
      return null;
    }
    try {
      Class<?> clazz = target.getClass();
      if (clazz == ValueMetaInteger.class) {
        DecimalFormat format = source.getDecimalFormat(false);
        return isPlain(format) ? new IntegerParser(isMinus(format)) : null;
      }
      if (clazz == ValueMetaNumber.class) {
        DecimalFormat format = source.getDecimalFormat(false);
        if (!isPlain(format)) {
          return null;
        }
        char decimal = format.getDecimalFormatSymbols().getDecimalSeparator();
        if (decimal == '-' || (decimal >= '0' && decimal <= '9')) {
          return null;
        }
        return new NumberParser(isMinus(format), decimal);
      }
      // Without a mask the String metadata builds a different date format for conversions.
      if (clazz == ValueMetaDate.class && !Utils.isEmpty(source.getConversionMask())) {
        SimpleDateFormat format = source.getDateFormat();
        if (format == null || !source.getConversionMask().equals(format.toPattern())) {
          return null;
        }
        return forDateFormat(format);
      }
    } catch (Exception e) {
      // Whatever the metadata cannot do, the slow path will report.
      return null;
    }
    return null;
  }

  /**
   * @param dateFormat a date format
   * @return a parser that gives what {@code dateFormat.parse(text, new ParsePosition(0))} gives, or
   *     null when the pattern or the calendar needs the slow path
   */
  public static FastValueParser forDateFormat(SimpleDateFormat dateFormat) {
    if (dateFormat == null) {
      return null;
    }
    // A subclass (BuddhistCalendar) counts its years differently.
    if (dateFormat.getCalendar().getClass() != GregorianCalendar.class) {
      return null;
    }
    GregorianCalendar calendar = (GregorianCalendar) dateFormat.getCalendar();
    if (calendar.getGregorianChange().getTime()
        != new GregorianCalendar().getGregorianChange().getTime()) {
      return null;
    }
    NumberFormat numberFormat = dateFormat.getNumberFormat();
    if (!(numberFormat instanceof DecimalFormat decimalFormat)
        || decimalFormat.getDecimalFormatSymbols().getZeroDigit() != '0') {
      return null;
    }
    return DateParser.compile(dateFormat.toPattern(), dateFormat.getTimeZone());
  }

  /**
   * True when the format reads ASCII digits without a prefix, suffix or multiplier. A negative
   * prefix is checked apart, by {@link #isMinus(DecimalFormat)}.
   */
  private static boolean isPlain(DecimalFormat format) {
    if (format == null) {
      return false;
    }
    DecimalFormatSymbols symbols = format.getDecimalFormatSymbols();
    return symbols.getZeroDigit() == '0'
        && format.getPositivePrefix().isEmpty()
        && format.getPositiveSuffix().isEmpty()
        && format.getNegativeSuffix().isEmpty()
        && format.getMultiplier() == 1
        && !format.isParseIntegerOnly();
  }

  /** True when negative values carry a plain minus sign. */
  private static boolean isMinus(DecimalFormat format) {
    return "-".equals(format.getNegativePrefix());
  }

  /** An optional minus sign and digits. */
  private static final class IntegerParser extends FastValueParser {
    private final boolean minus;

    IntegerParser(boolean minus) {
      this.minus = minus;
    }

    @Override
    public Object parse(String text) {
      int length = text.length();
      int start = minus && length > 0 && text.charAt(0) == '-' ? 1 : 0;
      int digits = length - start;
      if (digits < 1 || digits > MAX_DIGITS) {
        return null;
      }
      long value = 0;
      for (int i = start; i < length; i++) {
        char c = text.charAt(i);
        if (c < '0' || c > '9') {
          return null;
        }
        value = value * 10 + (c - '0');
      }
      return start == 1 ? -value : value;
    }
  }

  /**
   * An optional minus sign and digits, some of which may follow the decimal separator.
   * DecimalFormat reads the digits and converts them with {@link Double#parseDouble(String)}, which
   * rounds correctly, as it does here: both give the double nearest to the decimal.
   */
  private static final class NumberParser extends FastValueParser {
    private final boolean minus;
    private final char decimal;

    NumberParser(boolean minus, char decimal) {
      this.minus = minus;
      this.decimal = decimal;
    }

    @Override
    public Object parse(String text) {
      int length = text.length();
      int start = minus && length > 0 && text.charAt(0) == '-' ? 1 : 0;
      int digits = 0;
      int point = -1;
      boolean zero = true;
      for (int i = start; i < length; i++) {
        char c = text.charAt(i);
        if (c >= '0' && c <= '9') {
          digits++;
          zero &= c == '0';
        } else if (c == decimal && point < 0) {
          point = i;
        } else {
          return null;
        }
      }
      // DecimalFormat reads "5." and "-0" in ways of its own: leave those to the slow path.
      if (digits < 1 || digits > MAX_DIGITS || point == length - 1 || (start == 1 && zero)) {
        return null;
      }
      if (point < 0 || decimal == '.') {
        return Double.parseDouble(text);
      }
      return Double.parseDouble(text.replace(decimal, '.'));
    }
  }

  /** A date pattern of fixed-width numeric fields and literal punctuation. */
  private static final class DateParser extends FastValueParser {
    private static final char LITERAL = 0;
    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final int MIN_YEAR = 1600;
    private static final int MAX_YEAR = 9999;

    /** Per step: the field letter, or {@link #LITERAL}. */
    private final char[] fields;

    /** Per step: the number of digits, or the literal character. */
    private final int[] widths;

    /** The length of the text that matches. */
    private final int length;

    private final TimeZone timeZone;

    private DateParser(char[] fields, int[] widths, int length, TimeZone timeZone) {
      this.fields = fields;
      this.widths = widths;
      this.length = length;
      this.timeZone = timeZone;
    }

    static DateParser compile(String pattern, TimeZone timeZone) {
      if (pattern == null || pattern.isEmpty() || timeZone == null) {
        return null;
      }
      char[] fields = new char[pattern.length()];
      int[] widths = new int[pattern.length()];
      int steps = 0;
      int length = 0;
      int i = 0;
      while (i < pattern.length()) {
        char c = pattern.charAt(i);
        int count = 1;
        while (i + count < pattern.length() && pattern.charAt(i + count) == c) {
          count++;
        }
        int width =
            switch (c) {
              case 'y' -> 4;
              case 'M', 'd', 'H', 'm', 's' -> 2;
              case 'S' -> 3;
              default -> 0;
            };
        if (width > 0) {
          // M is a month without padding, MMM a name, yy two digits of a century: slow path
          if (count != width) {
            return null;
          }
          fields[steps] = c;
          widths[steps++] = width;
          length += width;
        } else {
          // quoted text, letters and anything outside printable ASCII: slow path. Digits too: the
          // format reads a digit after a field as part of that field
          if (c < 0x20 || c > 0x7e || c == '\'' || Character.isLetterOrDigit(c)) {
            return null;
          }
          for (int k = 0; k < count; k++) {
            fields[steps] = LITERAL;
            widths[steps++] = c;
          }
          length += count;
        }
        i += count;
      }
      return new DateParser(
          Arrays.copyOf(fields, steps),
          Arrays.copyOf(widths, steps),
          length,
          (TimeZone) timeZone.clone());
    }

    @Override
    public Object parse(String text) {
      if (text.length() != length) {
        return null;
      }
      // The fields a pattern leaves out are those of 1970-01-01 00:00:00.000
      int year = 1970;
      int month = 1;
      int day = 1;
      int hour = 0;
      int minute = 0;
      int second = 0;
      int millis = 0;
      int pos = 0;
      for (int k = 0; k < fields.length; k++) {
        char field = fields[k];
        if (field == LITERAL) {
          if (text.charAt(pos++) != widths[k]) {
            return null;
          }
          continue;
        }
        int v = 0;
        for (int end = pos + widths[k]; pos < end; pos++) {
          char c = text.charAt(pos);
          if (c < '0' || c > '9') {
            return null;
          }
          v = v * 10 + (c - '0');
        }
        switch (field) {
          case 'y' -> year = v;
          case 'M' -> month = v;
          case 'd' -> day = v;
          case 'H' -> hour = v;
          case 'm' -> minute = v;
          case 's' -> second = v;
          default -> millis = v;
        }
      }
      // A lenient format rolls invalid fields over, a strict one fails: both are the slow path's
      if (year < MIN_YEAR
          || year > MAX_YEAR
          || month < 1
          || month > 12
          || day < 1
          || day > lengthOfMonth(year, month)
          || hour > 23
          || minute > 59
          || second > 59) {
        return null;
      }
      long local =
          epochDay(year, month, day) * MILLIS_PER_DAY
              + hour * 3_600_000L
              + minute * 60_000L
              + second * 1000L
              + millis;
      // Near a change of offset the calendar decides which one applies (a gap or an overlap of
      // local time): leave that to the slow path.
      long guess = local - timeZone.getRawOffset();
      int offset = timeZone.getOffset(guess);
      if (timeZone.getOffset(guess - MILLIS_PER_DAY) != offset
          || timeZone.getOffset(guess + MILLIS_PER_DAY) != offset) {
        return null;
      }
      long utc = local - offset;
      if (timeZone.getOffset(utc) != offset) {
        return null;
      }
      return new Date(utc);
    }

    private static int lengthOfMonth(int year, int month) {
      return switch (month) {
        case 2 -> (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)) ? 29 : 28;
        case 4, 6, 9, 11 -> 30;
        default -> 31;
      };
    }

    /** Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's algorithm). */
    private static long epochDay(int year, int month, int day) {
      long y = month <= 2 ? year - 1L : year;
      long era = Math.floorDiv(y, 400);
      long yoe = y - era * 400;
      long mp = month > 2 ? month - 3L : month + 9L;
      long doy = (153 * mp + 2) / 5 + day - 1;
      long doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
      return era * 146_097 + doe - 719_468;
    }
  }
}
