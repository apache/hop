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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.Locale;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.i18n.BaseMessages;
import org.duckdb.DuckDBAppender;

/**
 * Writes one value into one column through the DuckDB appender.
 *
 * <p>The appender does not convert: it takes a value only through the method that matches the
 * column's own type, a {@code long} for a BIGINT, an {@code int} for an INTEGER and so on, and a
 * DECIMAL only at exactly the column's scale. Hop has one integer type, a {@code Long}, and one
 * decimal type. So the conversion is chosen by the type of the target column, not by the type of
 * the Hop value, once per column before the first row.
 */
public final class DuckDbColumnWriter {
  private static final Class<?> PKG = DuckDbBulkLoaderMeta.class;

  private static final Pattern DECIMAL = Pattern.compile("DECIMAL\\((\\d+),\\s*(\\d+)\\)");

  /** A list, {@code FLOAT[]}, or a fixed size array, {@code FLOAT[768]}, of floats: a vector. */
  private static final Pattern FLOAT_COLLECTION = Pattern.compile("FLOAT\\[\\d*\\]");

  private static final BigInteger UNSIGNED_BIGINT_MAX =
      BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

  /** How a value of one column is converted and appended. */
  @FunctionalInterface
  interface Append {
    void append(DuckDBAppender appender, IValueMeta valueMeta, Object value)
        throws HopValueException, SQLException;
  }

  private final String columnName;
  private final String columnType;
  private final int fieldIndex;
  private final IValueMeta valueMeta;
  private final Append append;

  /** The scale of a DECIMAL column, -1 for other types. */
  private final int decimalScale;

  /** Told about the first value of a DECIMAL column that is rounded to the column's scale. */
  private Consumer<BigDecimal> onFirstRounding;

  private boolean roundingReported;

  private DuckDbColumnWriter(
      String columnName, String columnType, int fieldIndex, IValueMeta valueMeta, Append append) {
    this.columnName = columnName;
    this.columnType = columnType;
    this.fieldIndex = fieldIndex;
    this.valueMeta = valueMeta;
    this.append = append;
    Matcher decimal = DECIMAL.matcher(columnType.trim().toUpperCase(Locale.ROOT));
    this.decimalScale = decimal.matches() ? Integer.parseInt(decimal.group(2)) : -1;
  }

  /** A column no field is mapped to: it gets its default, or null when it has none. */
  public static DuckDbColumnWriter unmapped(String columnName, String columnType) {
    return new DuckDbColumnWriter(columnName, columnType, -1, null, null);
  }

  /**
   * A column a field is mapped to.
   *
   * @param columnType the type as DuckDB names it in {@code duckdb_columns()}, like {@code
   *     DECIMAL(18,2)} or {@code TIMESTAMP WITH TIME ZONE}
   * @throws HopException when the bulk loader cannot write that type
   */
  public static DuckDbColumnWriter mapped(
      String columnName, String columnType, int fieldIndex, IValueMeta valueMeta)
      throws HopException {
    Append append = appendFor(columnType);
    if (append == null) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.UnsupportedColumnType", columnName, columnType));
    }
    return new DuckDbColumnWriter(columnName, columnType, fieldIndex, valueMeta, append);
  }

  public String getColumnName() {
    return columnName;
  }

  public String getColumnType() {
    return columnType;
  }

  /**
   * @param onFirstRounding told about the first value of a DECIMAL column that has more decimals
   *     than the column, once per column
   */
  public void setOnFirstRounding(Consumer<BigDecimal> onFirstRounding) {
    this.onFirstRounding = onFirstRounding;
  }

  public boolean isMapped() {
    return append != null;
  }

  /** Appends the value of this column from the row. */
  public void write(DuckDBAppender appender, Object[] row) throws HopException {
    if (append == null) {
      try {
        appender.appendDefault();
      } catch (SQLException e) {
        throw new HopException(e.getMessage(), e);
      }
      return;
    }
    Object value = row[fieldIndex];
    try {
      if (valueMeta.isNull(value)) {
        appender.appendNull();
      } else if (decimalScale >= 0) {
        appender.append(scaled(valueMeta.getBigNumber(value)));
      } else {
        append.append(appender, valueMeta, value);
      }
    } catch (HopValueException | SQLException | ArithmeticException | IllegalArgumentException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "DuckDbBulkLoader.Error.WriteValue",
              valueMeta.getName(),
              safeString(value),
              columnName,
              columnType,
              e.getMessage()),
          e);
    }
  }

  /** The appender takes a DECIMAL only at the column's scale: round half up to it. */
  private BigDecimal scaled(BigDecimal number) {
    BigDecimal scaled = number.setScale(decimalScale, RoundingMode.HALF_UP);
    if (!roundingReported && scaled.compareTo(number) != 0) {
      roundingReported = true;
      if (onFirstRounding != null) {
        onFirstRounding.accept(number);
      }
    }
    return scaled;
  }

  private String safeString(Object value) {
    try {
      return valueMeta.getString(value);
    } catch (HopValueException e) {
      return String.valueOf(value);
    }
  }

  /**
   * The conversion for a column type, or null when the bulk loader cannot write it.
   *
   * @param columnType the type as DuckDB names it
   */
  static Append appendFor(String columnType) {
    String type = columnType.trim().toUpperCase(Locale.ROOT);
    Matcher decimal = DECIMAL.matcher(type);
    if (decimal.matches()) {
      int scale = Integer.parseInt(decimal.group(2));
      return (a, m, v) -> a.append(m.getBigNumber(v).setScale(scale, RoundingMode.HALF_UP));
    }
    if (FLOAT_COLLECTION.matcher(type).matches()) {
      return (a, m, v) -> a.append(floats(m, v));
    }
    if (type.startsWith("ENUM(")) {
      return (a, m, v) -> a.append(m.getString(v));
    }
    return switch (type) {
      case "BOOLEAN" -> (a, m, v) -> a.append(m.getBoolean(v).booleanValue());
      case "TINYINT" -> (a, m, v) -> a.append((byte) inRange(m.getInteger(v), -128, 127));
      case "UTINYINT" -> (a, m, v) -> a.append((byte) inRange(m.getInteger(v), 0, 255));
      case "SMALLINT" -> (a, m, v) -> a.append((short) inRange(m.getInteger(v), -32_768, 32_767));
      case "USMALLINT" -> (a, m, v) -> a.append((short) inRange(m.getInteger(v), 0, 65_535));
      case "INTEGER" ->
          (a, m, v) ->
              a.append((int) inRange(m.getInteger(v), Integer.MIN_VALUE, Integer.MAX_VALUE));
      case "UINTEGER" -> (a, m, v) -> a.append((int) inRange(m.getInteger(v), 0, 4_294_967_295L));
      case "BIGINT" -> (a, m, v) -> a.append(m.getInteger(v).longValue());
      case "UBIGINT" -> (a, m, v) -> a.append(unsignedBigint(m, v));
      case "HUGEINT", "UHUGEINT" -> (a, m, v) -> a.append(m.getBigNumber(v).toBigIntegerExact());
      case "FLOAT" -> (a, m, v) -> a.append(m.getNumber(v).floatValue());
      case "DOUBLE" -> (a, m, v) -> a.append(m.getNumber(v).doubleValue());
      case "VARCHAR", "JSON" -> (a, m, v) -> a.append(m.getString(v));
      case "BLOB" -> (a, m, v) -> a.append(m.getBinary(v));
      case "UUID" -> (a, m, v) -> a.append(uuid(m, v));
      case "DATE" -> (a, m, v) -> a.append(local(m, v).toLocalDate());
      case "TIME" -> (a, m, v) -> a.append(local(m, v).toLocalTime());
      case "TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS" ->
          (a, m, v) -> a.append(local(m, v));
      case "TIMESTAMP WITH TIME ZONE" ->
          (a, m, v) -> a.append(OffsetDateTime.ofInstant(instant(m, v), ZoneId.systemDefault()));
      default -> null;
    };
  }

  private static long inRange(Long value, long min, long max) {
    long number = value;
    if (number < min || number > max) {
      throw new ArithmeticException(number + " is outside " + min + " .. " + max);
    }
    return number;
  }

  /** The appender takes the 64 bits of an unsigned BIGINT as a long. */
  private static long unsignedBigint(IValueMeta valueMeta, Object value) throws HopValueException {
    BigInteger number = valueMeta.getBigNumber(value).toBigIntegerExact();
    if (number.signum() < 0 || number.compareTo(UNSIGNED_BIGINT_MAX) > 0) {
      throw new ArithmeticException(number + " is outside 0 .. " + UNSIGNED_BIGINT_MAX);
    }
    return number.longValue();
  }

  private static UUID uuid(IValueMeta valueMeta, Object value) throws HopValueException {
    Object nativeValue = valueMeta.convertToNormalStorageType(value);
    if (nativeValue instanceof UUID uuid) {
      return uuid;
    }
    return UUID.fromString(valueMeta.getString(value).trim());
  }

  /** A vector, or the text of one, for a list or array of floats. */
  private static float[] floats(IValueMeta valueMeta, Object value) throws HopValueException {
    Object nativeValue = valueMeta.convertToNormalStorageType(value);
    if (nativeValue instanceof float[] vector) {
      return vector;
    }
    String text = valueMeta.getString(value).trim();
    if (text.startsWith("[")) {
      text = text.substring(1);
    }
    if (text.endsWith("]")) {
      text = text.substring(0, text.length() - 1);
    }
    if (text.isBlank()) {
      return new float[0];
    }
    String[] parts = text.split(",");
    float[] vector = new float[parts.length];
    for (int i = 0; i < parts.length; i++) {
      vector[i] = Float.parseFloat(parts[i].trim());
    }
    return vector;
  }

  /**
   * The date and time a Hop date stands for in this JVM's time zone, which is how the DuckDB driver
   * reads and writes a {@code java.sql.Timestamp} too. A timestamp keeps its nanoseconds.
   */
  private static LocalDateTime local(IValueMeta valueMeta, Object value) throws HopValueException {
    Date date = valueMeta.getDate(value);
    if (date instanceof Timestamp timestamp) {
      return timestamp.toLocalDateTime();
    }
    return LocalDateTime.ofInstant(date.toInstant(), ZoneId.systemDefault());
  }

  private static Instant instant(IValueMeta valueMeta, Object value) throws HopValueException {
    Date date = valueMeta.getDate(value);
    if (date instanceof Timestamp timestamp) {
      return timestamp.toInstant();
    }
    return date.toInstant();
  }

  /**
   * Whether the bulk loader can write a column of this type at all. Used by the transform's check,
   * before a run.
   */
  public static boolean isSupported(String columnType) {
    return appendFor(columnType) != null;
  }
}
