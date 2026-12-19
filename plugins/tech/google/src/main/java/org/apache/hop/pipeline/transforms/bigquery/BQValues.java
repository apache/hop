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

package org.apache.hop.pipeline.transforms.bigquery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;

/**
 * Converts values between BigQuery and Hop. The local engine and the Beam engines both go through
 * this class, so a BigQuery column gives the same Hop value, and a Hop value gives the same
 * BigQuery value, whichever engine runs the pipeline.
 *
 * <p>Values from BigQuery arrive in the shape of its JSON API: integers, NUMERIC, DATE, DATETIME,
 * TIME and TIMESTAMP as strings, FLOAT64 as a number, BYTES as base64, RECORD as a map and REPEATED
 * as a collection. A TIMESTAMP may also arrive as an {@link Instant}.
 *
 * <p>Hop's JSON values go to a JSON column, and a Vector to a REPEATED FLOAT64 column (an {@code
 * ARRAY<FLOAT64>}, the way BigQuery keeps embeddings). An Avro record goes to a JSON column as its
 * JSON text. A UUID and an Internet Address go to a STRING column: BigQuery has no type for them.
 */
public final class BQValues {

  private static final ObjectMapper JSON = new ObjectMapper();

  /** Reads JSON text into plain Java values, keeping every digit of a decimal number. */
  private static final ObjectMapper JSON_VALUES =
      new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

  private static final String DATE_TIME_PATTERN = "yyyy-MM-dd HH:mm:ss.SSSSSS";

  /** The text of a TIMESTAMP value, in UTC, without a time zone suffix. */
  private static final DateTimeFormatter UTC_DATE_TIME =
      DateTimeFormatter.ofPattern(DATE_TIME_PATTERN, Locale.ROOT).withZone(ZoneOffset.UTC);

  /** The text of a DATETIME value: the local time, without a time zone. */
  private static final DateTimeFormatter LOCAL_DATE_TIME =
      DateTimeFormatter.ofPattern(DATE_TIME_PATTERN, Locale.ROOT);

  /** The text of a TIME value: the local time of day. */
  private static final DateTimeFormatter LOCAL_TIME =
      DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSS", Locale.ROOT);

  private BQValues() {}

  /**
   * The Hop value of a BigQuery value.
   *
   * @param hopType the Hop type the transform asks for, one of the {@code IValueMeta.TYPE_*}
   * @param value the BigQuery value, null for NULL
   * @param fieldName the BigQuery column, for the error message
   * @return the Hop value
   * @throws HopException when the value can't become the requested Hop type
   */
  public static Object toHop(int hopType, Object value, String fieldName) throws HopException {
    if (value == null) {
      return null;
    }
    try {
      return switch (hopType) {
        case IValueMeta.TYPE_STRING -> toHopString(value);
        case IValueMeta.TYPE_INTEGER ->
            value instanceof Number n ? n.longValue() : Long.parseLong(text(value));
        case IValueMeta.TYPE_NUMBER ->
            value instanceof Number n ? n.doubleValue() : Double.parseDouble(text(value));
        case IValueMeta.TYPE_BIGNUMBER -> new BigDecimal(text(value));
        case IValueMeta.TYPE_BOOLEAN -> toHopBoolean(value);
        case IValueMeta.TYPE_DATE -> Date.from(toInstant(value));
        case IValueMeta.TYPE_TIMESTAMP -> Timestamp.from(toInstant(value));
        case IValueMeta.TYPE_BINARY -> toHopBinary(value);
        case IValueMeta.TYPE_JSON -> toHopJson(value);
        case IValueMeta.TYPE_VECTOR -> toHopVector(value);
        case IValueMeta.TYPE_UUID -> UUID.fromString(text(value).trim());
        default ->
            throw new HopException(
                "BigQuery values can't be converted to Hop type " + hopTypeName(hopType) + " yet");
      };
    } catch (HopException e) {
      throw new HopException("BigQuery column '" + fieldName + "': " + e.getMessage(), e);
    } catch (RuntimeException e) {
      throw new HopException(
          "BigQuery column '"
              + fieldName
              + "': unable to convert '"
              + value
              + "' to Hop type "
              + hopTypeName(hopType),
          e);
    }
  }

  /**
   * The point in time of a BigQuery DATE, DATETIME, TIME or TIMESTAMP value. A TIMESTAMP is a point
   * in time in UTC. DATE, DATETIME and TIME have no time zone: they are read as local time, the way
   * Hop shows a date. A TIME falls on 1970-01-01.
   */
  public static Instant toInstant(Object value) throws HopException {
    if (value instanceof Instant instant) {
      return instant;
    }
    if (value instanceof Date date) {
      return date.toInstant();
    }
    String s = text(value).trim();
    ZoneId local = ZoneId.systemDefault();
    try {
      if (s.endsWith(" UTC")) {
        return LocalDateTime.parse(isoDateTime(s.substring(0, s.length() - 4)))
            .toInstant(ZoneOffset.UTC);
      }
      if (s.length() == 10 && s.charAt(4) == '-') {
        return LocalDate.parse(s).atStartOfDay(local).toInstant();
      }
      if (s.length() >= 8 && s.charAt(2) == ':') {
        return LocalTime.parse(s).atDate(LocalDate.EPOCH).atZone(local).toInstant();
      }
      if (s.length() > 10 && s.charAt(4) == '-') {
        String iso = isoDateTime(s);
        if (iso.endsWith("Z") || iso.lastIndexOf('+') > 10 || iso.lastIndexOf('-') > 10) {
          return OffsetDateTime.parse(iso).toInstant();
        }
        return LocalDateTime.parse(iso).atZone(local).toInstant();
      }
      // The JSON API sends a TIMESTAMP as seconds since the epoch, with a fraction
      BigDecimal seconds = new BigDecimal(s);
      return Instant.ofEpochSecond(0, seconds.movePointRight(9).longValueExact());
    } catch (DateTimeParseException | NumberFormatException | ArithmeticException e) {
      throw new HopException("'" + s + "' is not a BigQuery date, time or timestamp", e);
    }
  }

  /**
   * The value to send to BigQuery for a Hop value, for the column that a new table gets for it (see
   * {@link #toBigQueryType(IValueMeta)}).
   *
   * @return the BigQuery value, null for a null Hop value
   */
  public static Object toBigQuery(IValueMeta valueMeta, Object value) throws HopException {
    return toBigQuery(valueMeta, value, toBigQueryType(valueMeta));
  }

  /**
   * The value to send to BigQuery for a Hop value, in the shape of its JSON API. A Date or
   * Timestamp follows the column it goes to: UTC text for a TIMESTAMP column, and the local time
   * for a DATETIME, DATE or TIME column, the way those are read back. Neither text has a time zone
   * suffix.
   *
   * @param columnType the standard SQL type of the target column, such as {@code DATETIME}
   * @return the BigQuery value, null for a null Hop value
   */
  public static Object toBigQuery(IValueMeta valueMeta, Object value, String columnType)
      throws HopException {
    if (valueMeta.isNull(value)) {
      return null;
    }
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_STRING -> valueMeta.getString(value);
      case IValueMeta.TYPE_INTEGER -> valueMeta.getInteger(value);
      case IValueMeta.TYPE_NUMBER -> toBigQueryNumber(valueMeta.getNumber(value));
      case IValueMeta.TYPE_BOOLEAN -> valueMeta.getBoolean(value);
      case IValueMeta.TYPE_DATE, IValueMeta.TYPE_TIMESTAMP -> {
        Date date = valueMeta.getDate(value);
        Instant instant =
            date instanceof Timestamp timestamp ? timestamp.toInstant() : date.toInstant();
        yield toBigQueryDateTime(instant, columnType);
      }
      case IValueMeta.TYPE_BIGNUMBER -> valueMeta.getBigNumber(value).toPlainString();
      case IValueMeta.TYPE_BINARY -> Base64.getEncoder().encodeToString(valueMeta.getBinary(value));
      case IValueMeta.TYPE_JSON -> toBigQueryJson(valueMeta, value);
      case IValueMeta.TYPE_VECTOR -> toBigQueryVector(valueMeta, value);
      default -> valueMeta.getString(value);
    };
  }

  /**
   * The value to put in a row that a load job writes, the way a Beam engine writes a bounded
   * pipeline. A load job stores a string in a JSON column as a JSON string, so a JSON value goes in
   * as the object, array or scalar its text describes. Other values are those of {@link
   * #toBigQuery(IValueMeta, Object)}.
   */
  public static Object toBigQueryForLoadJob(IValueMeta valueMeta, Object value)
      throws HopException {
    Object bigQueryValue = toBigQuery(valueMeta, value);
    if (bigQueryValue instanceof String text && "JSON".equals(toBigQueryType(valueMeta))) {
      try {
        return JSON_VALUES.readValue(text, Object.class);
      } catch (JsonProcessingException e) {
        throw new HopException(
            "Field '" + valueMeta.getName() + "': '" + text + "' is not JSON", e);
      }
    }
    return bigQueryValue;
  }

  /**
   * The text of a point in time for a column of the given type. A TIMESTAMP column reads text
   * without a time zone as UTC. DATETIME, DATE and TIME have no time zone and get the local time.
   */
  private static String toBigQueryDateTime(Instant instant, String columnType) {
    ZoneId local = ZoneId.systemDefault();
    return switch (StringUtils.defaultString(columnType).toUpperCase(Locale.ROOT)) {
      case "TIMESTAMP" -> UTC_DATE_TIME.format(instant);
      case "DATE" -> LocalDate.ofInstant(instant, local).toString();
      case "TIME" -> LOCAL_TIME.format(LocalTime.ofInstant(instant, local));
      default -> LOCAL_DATE_TIME.format(LocalDateTime.ofInstant(instant, local));
    };
  }

  /**
   * The type of the BigQuery column that a new table gets for a Hop value. A Date becomes a
   * DATETIME and a Timestamp a TIMESTAMP, the column types that the Beam engines have always
   * created.
   */
  public static String toBigQueryType(IValueMeta valueMeta) {
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_INTEGER -> "INT64";
      case IValueMeta.TYPE_NUMBER -> "FLOAT64";
      case IValueMeta.TYPE_BOOLEAN -> "BOOL";
      case IValueMeta.TYPE_DATE -> "DATETIME";
      case IValueMeta.TYPE_TIMESTAMP -> "TIMESTAMP";
      case IValueMeta.TYPE_BIGNUMBER -> "NUMERIC";
      case IValueMeta.TYPE_BINARY -> "BYTES";
      case IValueMeta.TYPE_JSON, IValueMeta.TYPE_AVRO -> "JSON";
      case IValueMeta.TYPE_VECTOR -> "FLOAT64";
      default -> "STRING";
    };
  }

  /**
   * Whether the BigQuery column of a Hop value is REPEATED: a Vector is an {@code ARRAY<FLOAT64>}.
   */
  public static boolean isRepeated(IValueMeta valueMeta) {
    return valueMeta.getType() == IValueMeta.TYPE_VECTOR;
  }

  /**
   * A column name must contain only letters (a-z, A-Z), numbers (0-9), or underscores (_), and it
   * must start with a letter or underscore. The maximum column name length is 300 characters. A
   * column name cannot use any of the following prefixes: _TABLE_, _FILE_, _PARTITION_.
   *
   * @param name The BigQuery column name to validate
   * @throws HopException In case validation fails
   */
  public static void validateFieldName(String name) throws HopException {
    if (StringUtils.isEmpty(name)) {
      throw new HopException("A BigQuery field name can not be empty");
    }
    if (name.length() > 300) {
      throw new HopException(
          "A BigQuery field name can not be longer than 300 characters: '" + name + "'");
    }
    String lowerName = name.toLowerCase(Locale.ROOT);
    char first = lowerName.charAt(0);
    if (!((first >= 'a' && first <= 'z') || (first == '_'))) {
      throw new HopException(
          "A BigQuery field name must start with a letter or an underscore: '" + name + "'");
    }
    for (String prefix : new String[] {"_table_", "_file_", "_partition_"}) {
      if (lowerName.startsWith(prefix)) {
        throw new HopException(
            "A BigQuery field name can not start with : "
                + (prefix.toUpperCase(Locale.ROOT))
                + " for name: '"
                + name
                + "'");
      }
    }
    for (char c : lowerName.substring(1).toCharArray()) {
      if (!((c >= 'a' && c <= 'z') || (c == '_') || (c >= '0' && c <= '9'))) {
        throw new HopException(
            "A BigQuery field name can only contain letters, digits or an underscore: '"
                + name
                + "'");
      }
    }
  }

  /** The text of a TIMESTAMP value, the way BigQuery writes it: UTC, with a " UTC" suffix. */
  public static String formatTimestamp(Instant instant) {
    return UTC_DATE_TIME.format(instant) + " UTC";
  }

  /** A name between backticks, for a table or column name in BigQuery SQL. */
  public static String quote(String name) {
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`";
  }

  /** The BigQuery SQL name of a table, with the project when there is one. */
  public static String tableName(String project, String dataset, String table) {
    return StringUtils.isEmpty(project)
        ? quote(dataset + "." + table)
        : quote(project + "." + dataset + "." + table);
  }

  private static Object toHopString(Object value) throws HopException {
    if (value instanceof Map || value instanceof Collection) {
      // #5064: a RECORD or REPEATED column has no Hop type, so it is handed back as JSON
      try {
        return JSON.writeValueAsString(value);
      } catch (JsonProcessingException e) {
        throw new HopException("unable to write a RECORD or REPEATED value as JSON", e);
      }
    }
    if (value instanceof byte[] bytes) {
      return Base64.getEncoder().encodeToString(bytes);
    }
    if (value instanceof Instant instant) {
      return formatTimestamp(instant);
    }
    return value.toString();
  }

  /** A JSON column arrives as its JSON text, a RECORD or REPEATED column as a map or list. */
  private static JsonNode toHopJson(Object value) throws HopException {
    if (value instanceof Map || value instanceof Collection) {
      return JSON.valueToTree(value);
    }
    try {
      return JSON.readTree(text(value));
    } catch (JsonProcessingException e) {
      throw new HopException("'" + value + "' is not JSON", e);
    }
  }

  /**
   * An {@code ARRAY<FLOAT64>} arrives as a list of numbers or of their text. A STRING column with
   * the JSON text of an array, such as {@code [0.1, 0.2]}, works too.
   */
  private static float[] toHopVector(Object value) throws HopException {
    Collection<?> elements;
    if (value instanceof Collection<?> collection) {
      elements = collection;
    } else {
      JsonNode node = toHopJson(value);
      if (!node.isArray()) {
        throw new HopException("'" + value + "' is not an array of numbers");
      }
      List<Object> list = new ArrayList<>();
      node.forEach(
          element -> list.add(element.isNumber() ? element.numberValue() : element.asText()));
      elements = list;
    }
    float[] vector = new float[elements.size()];
    int i = 0;
    for (Object element : elements) {
      if (element == null) {
        throw new HopException("a vector can't hold a NULL element");
      }
      vector[i++] =
          element instanceof Number n ? n.floatValue() : Float.parseFloat(text(element).trim());
    }
    return vector;
  }

  /** A JSON column takes the JSON text of the value. */
  private static String toBigQueryJson(IValueMeta valueMeta, Object value) throws HopException {
    Object json = valueMeta.getNativeDataType(value);
    if (!(json instanceof JsonNode)) {
      return valueMeta.getString(value);
    }
    try {
      return JSON.writeValueAsString(json);
    } catch (JsonProcessingException e) {
      throw new HopException("unable to write a JSON value as text", e);
    }
  }

  /**
   * A REPEATED FLOAT64 column takes a list of numbers. Each float goes through its shortest text,
   * so 0.1f is sent as 0.1 and not as 0.10000000149011612.
   */
  private static List<Object> toBigQueryVector(IValueMeta valueMeta, Object value)
      throws HopException {
    Object nativeValue = valueMeta.getNativeDataType(value);
    float[] vector =
        nativeValue instanceof float[] floats ? floats : toHopVector(valueMeta.getString(value));
    List<Object> list = new ArrayList<>(vector.length);
    for (float element : vector) {
      list.add(toBigQueryNumber(Double.parseDouble(Float.toString(element))));
    }
    return list;
  }

  private static Boolean toHopBoolean(Object value) throws HopException {
    if (value instanceof Boolean b) {
      return b;
    }
    String s = text(value).trim();
    if ("true".equalsIgnoreCase(s)) {
      return Boolean.TRUE;
    }
    if ("false".equalsIgnoreCase(s)) {
      return Boolean.FALSE;
    }
    throw new HopException("'" + s + "' is not a BigQuery boolean");
  }

  private static byte[] toHopBinary(Object value) throws HopException {
    if (value instanceof byte[] bytes) {
      return bytes;
    }
    String s = text(value);
    try {
      return Base64.getDecoder().decode(s);
    } catch (IllegalArgumentException e) {
      // Not a BYTES column: hand back the text itself
      return s.getBytes(StandardCharsets.UTF_8);
    }
  }

  /** FLOAT64 takes NaN and the infinities as text: JSON has no number for them. */
  private static Object toBigQueryNumber(Double number) {
    if (number.isNaN() || number.isInfinite()) {
      return number.toString();
    }
    return number;
  }

  private static String text(Object value) throws HopException {
    if (value instanceof Map || value instanceof Collection) {
      throw new HopException("a RECORD or REPEATED value can only be read as a String");
    }
    return value.toString();
  }

  /** BigQuery separates the date and the time with a space or a T: ISO wants the T. */
  private static String isoDateTime(String s) {
    return s.length() > 10 && s.charAt(10) == ' ' ? s.substring(0, 10) + 'T' + s.substring(11) : s;
  }

  private static String hopTypeName(int hopType) {
    return hopType >= 0 && hopType < IValueMeta.typeCodes.length
        ? IValueMeta.typeCodes[hopType]
        : String.valueOf(hopType);
  }
}
