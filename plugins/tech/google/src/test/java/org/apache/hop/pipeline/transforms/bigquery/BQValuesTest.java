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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.StandardSQLTypeName;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaAvroRecord;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaJson;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.Test;

/** #10097: the BigQuery values both engines read and write. */
class BQValuesTest {

  private static final Instant DEC_1 = Instant.parse("2026-12-01T07:00:00Z");

  private static Instant local(LocalDateTime dateTime) {
    return dateTime.atZone(ZoneId.systemDefault()).toInstant();
  }

  @Test
  void aTimestampIsThePointInTimeNotMicrosecondsReadAsMilliseconds() throws Exception {
    // Beam (TableRow) text, the JSON API's seconds, and the client's Instant
    for (Object value : new Object[] {"2026-12-01 07:00:00 UTC", "1.7961084E9", DEC_1}) {
      assertEquals(Date.from(DEC_1), BQValues.toHop(IValueMeta.TYPE_DATE, value, "c"), "" + value);
    }
  }

  @Test
  void aTimestampKeepsItsMicroseconds() throws Exception {
    Timestamp timestamp =
        (Timestamp)
            BQValues.toHop(IValueMeta.TYPE_TIMESTAMP, "2026-12-01 07:00:00.123456 UTC", "c");
    assertEquals(Instant.parse("2026-12-01T07:00:00.123456Z"), timestamp.toInstant());
  }

  @Test
  void dateDatetimeAndTimeAreLocalTime() throws Exception {
    assertEquals(
        Date.from(local(LocalDate.of(2026, 12, 1).atStartOfDay())),
        BQValues.toHop(IValueMeta.TYPE_DATE, "2026-12-01", "c"));
    for (String datetime : new String[] {"2026-12-01T08:30:00", "2026-12-01 08:30:00.000000"}) {
      assertEquals(
          Date.from(local(LocalDateTime.of(2026, 12, 1, 8, 30))),
          BQValues.toHop(IValueMeta.TYPE_DATE, datetime, "c"),
          datetime);
    }
    assertEquals(
        Date.from(local(LocalDate.EPOCH.atTime(LocalTime.of(8, 30, 15)))),
        BQValues.toHop(IValueMeta.TYPE_DATE, "08:30:15", "c"));
  }

  @Test
  void numbersAndBooleansArriveAsText() throws Exception {
    assertEquals(42L, BQValues.toHop(IValueMeta.TYPE_INTEGER, "42", "c"));
    assertEquals(42L, BQValues.toHop(IValueMeta.TYPE_INTEGER, 42.0d, "c"));
    assertEquals(10.5d, BQValues.toHop(IValueMeta.TYPE_NUMBER, "10.5", "c"));
    assertEquals(
        new BigDecimal("12345678901234567890.123456789"),
        BQValues.toHop(IValueMeta.TYPE_BIGNUMBER, "12345678901234567890.123456789", "c"));
    assertEquals(Boolean.TRUE, BQValues.toHop(IValueMeta.TYPE_BOOLEAN, "true", "c"));
    assertEquals(Boolean.FALSE, BQValues.toHop(IValueMeta.TYPE_BOOLEAN, false, "c"));
  }

  @Test
  void bytesArriveAsBase64() throws Exception {
    byte[] bytes = "hop".getBytes(StandardCharsets.UTF_8);
    String base64 = Base64.getEncoder().encodeToString(bytes);
    assertArrayEquals(bytes, (byte[]) BQValues.toHop(IValueMeta.TYPE_BINARY, base64, "c"));
    assertArrayEquals(bytes, (byte[]) BQValues.toHop(IValueMeta.TYPE_BINARY, bytes, "c"));
    assertEquals(base64, BQValues.toHop(IValueMeta.TYPE_STRING, bytes, "c"));
  }

  /** #5064: RECORD and REPEATED columns are handed back as JSON. */
  @Test
  void recordAndRepeatedBecomeJson() throws Exception {
    Map<String, Object> record = new LinkedHashMap<>();
    record.put("city", "Ghent");
    record.put("zip", "9000");
    assertEquals(
        "{\"city\":\"Ghent\",\"zip\":\"9000\"}",
        BQValues.toHop(IValueMeta.TYPE_STRING, record, "c"));
    assertEquals("[\"a\",\"b\"]", BQValues.toHop(IValueMeta.TYPE_STRING, List.of("a", "b"), "c"));
  }

  @Test
  void nullStaysNull() throws Exception {
    assertNull(BQValues.toHop(IValueMeta.TYPE_DATE, null, "c"));
  }

  @Test
  void aWrongValueNamesTheColumn() {
    HopException e =
        assertThrows(
            HopException.class, () -> BQValues.toHop(IValueMeta.TYPE_INTEGER, "abc", "amount"));
    assertTrue(e.getMessage().contains("'amount'"), e.getMessage());
    HopException record =
        assertThrows(
            HopException.class,
            () -> BQValues.toHop(IValueMeta.TYPE_INTEGER, Map.of("a", "1"), "address"));
    assertTrue(record.getMessage().contains("only be read as a String"), record.getMessage());
  }

  @Test
  void aDateIsWrittenAsLocalTimeAndATimestampAsUtc() throws Exception {
    // A Date goes to a DATETIME column: the local time, as the Beam engines have always written it
    Date date = Date.from(local(LocalDateTime.of(2026, 12, 1, 8, 30, 15, 123_000_000)));
    assertEquals("2026-12-01 08:30:15.123000", BQValues.toBigQuery(new ValueMetaDate("d"), date));
    // A Timestamp goes to a TIMESTAMP column, which reads text without a time zone as UTC
    Timestamp timestamp = Timestamp.from(Instant.parse("2026-12-01T07:00:00.123456789Z"));
    assertEquals(
        "2026-12-01 07:00:00.123456", BQValues.toBigQuery(new ValueMetaTimestamp("t"), timestamp));
  }

  @Test
  void aDateOrTimestampFollowsTheColumnItGoesTo() throws Exception {
    // An existing table may have other column types than a new table gets
    Date date = Date.from(local(LocalDateTime.of(2026, 12, 1, 8, 30)));
    assertEquals(
        "2026-12-01 07:00:00.000000",
        BQValues.toBigQuery(new ValueMetaDate("d"), Date.from(DEC_1), "TIMESTAMP"));
    assertEquals("2026-12-01", BQValues.toBigQuery(new ValueMetaDate("d"), date, "DATE"));
    assertEquals("08:30:00.000000", BQValues.toBigQuery(new ValueMetaDate("d"), date, "TIME"));
    assertEquals(
        "2026-12-01 08:30:00.000000",
        BQValues.toBigQuery(
            new ValueMetaTimestamp("t"), new Timestamp(date.getTime()), "DATETIME"));
  }

  @Test
  void aDatetimeReadsBackAsTheDateThatWasWritten() throws Exception {
    Date date = Date.from(local(LocalDateTime.of(2026, 12, 1, 8, 30, 15)));
    Object written = BQValues.toBigQuery(new ValueMetaDate("d"), date);
    assertEquals(date, BQValues.toHop(IValueMeta.TYPE_DATE, written, "d"));
  }

  @Test
  void otherValuesAreWrittenAsTheJsonApiTakesThem() throws Exception {
    assertEquals(42L, BQValues.toBigQuery(new ValueMetaInteger("i"), 42L));
    assertEquals(1.5d, BQValues.toBigQuery(new ValueMetaNumber("n"), 1.5d));
    assertEquals("NaN", BQValues.toBigQuery(new ValueMetaNumber("n"), Double.NaN));
    assertEquals(
        "Infinity", BQValues.toBigQuery(new ValueMetaNumber("n"), Double.POSITIVE_INFINITY));
    assertEquals(
        "0.000000001", BQValues.toBigQuery(new ValueMetaBigNumber("b"), new BigDecimal("1E-9")));
    assertEquals(
        "aG9w",
        BQValues.toBigQuery(new ValueMetaBinary("x"), "hop".getBytes(StandardCharsets.UTF_8)));
    assertNull(BQValues.toBigQuery(new ValueMetaString("s"), null));
  }

  @Test
  void newColumnsGetTheSameTypeOnEveryEngine() {
    assertEquals("DATETIME", BQValues.toBigQueryType(new ValueMetaDate("d")));
    assertEquals("TIMESTAMP", BQValues.toBigQueryType(new ValueMetaTimestamp("t")));
    assertEquals("NUMERIC", BQValues.toBigQueryType(new ValueMetaBigNumber("b")));
    assertEquals("BYTES", BQValues.toBigQueryType(new ValueMetaBinary("x")));
    assertEquals("INT64", BQValues.toBigQueryType(new ValueMetaInteger("i")));
  }

  @Test
  void namesAreQuoted() {
    assertEquals("`p.d.t`", BQValues.tableName("p", "d", "t"));
    assertEquals("`d.t`", BQValues.tableName("", "d", "t"));
    assertEquals("`a\\`b`", BQValues.quote("a`b"));
  }

  @Test
  void bigQueryTypesWithoutAHopTypeBecomeStrings() {
    assertEquals(IValueMeta.TYPE_BIGNUMBER, BQType.hopTypeOf("NUMERIC"));
    assertEquals(IValueMeta.TYPE_BINARY, BQType.hopTypeOf("BYTES"));
    assertEquals(IValueMeta.TYPE_JSON, BQType.hopTypeOf("JSON"));
    assertEquals(IValueMeta.TYPE_STRING, BQType.hopTypeOf("SOMETHING_NEW"));
  }

  @Test
  void aJsonColumnBecomesHopJson() throws Exception {
    JsonNode expected = new ObjectMapper().readTree("{\"city\":\"Ghent\",\"zip\":9000}");
    assertEquals(
        expected, BQValues.toHop(IValueMeta.TYPE_JSON, "{\"city\":\"Ghent\",\"zip\":9000}", "j"));
    Map<String, Object> record = new LinkedHashMap<>();
    record.put("city", "Ghent");
    record.put("zip", 9000);
    assertEquals(expected, BQValues.toHop(IValueMeta.TYPE_JSON, record, "rec"));
    assertThrows(HopException.class, () -> BQValues.toHop(IValueMeta.TYPE_JSON, "{not json", "j"));
  }

  @Test
  void hopJsonIsWrittenAsCompactJsonText() throws Exception {
    ValueMetaJson valueMeta = new ValueMetaJson("j");
    valueMeta.setPrettyPrinting(true);
    JsonNode json = new ObjectMapper().readTree("{\"a\": [1, 2], \"b\": {\"c\": null}}");
    assertEquals("{\"a\":[1,2],\"b\":{\"c\":null}}", BQValues.toBigQuery(valueMeta, json));
  }

  @Test
  void anArrayOfFloatsBecomesAVector() throws Exception {
    // The local engine hands over the text of each element, a Beam TableRow the numbers
    assertArrayEquals(
        new float[] {0.1f, -2.5f},
        (float[]) BQValues.toHop(IValueMeta.TYPE_VECTOR, List.of("0.1", "-2.5"), "v"));
    assertArrayEquals(
        new float[] {0.1f, -2.5f},
        (float[]) BQValues.toHop(IValueMeta.TYPE_VECTOR, List.of(0.1d, -2.5d), "v"));
    assertArrayEquals(
        new float[] {0.1f, 3f}, (float[]) BQValues.toHop(IValueMeta.TYPE_VECTOR, "[0.1, 3]", "v"));
    assertThrows(
        HopException.class, () -> BQValues.toHop(IValueMeta.TYPE_VECTOR, "{\"a\": 1}", "v"));
  }

  @Test
  void aVectorIsWrittenAsARepeatedFloat64() throws Exception {
    IValueMeta valueMeta = new ValueMetaBase("v", IValueMeta.TYPE_VECTOR);
    assertEquals(
        List.of(0.1d, -2.5d, "NaN"),
        BQValues.toBigQuery(valueMeta, new float[] {0.1f, -2.5f, Float.NaN}));
    assertEquals("FLOAT64", BQValues.toBigQueryType(valueMeta));
    assertTrue(BQValues.isRepeated(valueMeta));
    assertFalse(BQValues.isRepeated(new ValueMetaNumber("n")));
  }

  @Test
  void jsonAndAvroRecordsGetAJsonColumn() {
    assertEquals("JSON", BQValues.toBigQueryType(new ValueMetaJson("j")));
    assertEquals("JSON", BQValues.toBigQueryType(new ValueMetaAvroRecord("a")));
    assertEquals(StandardSQLTypeName.JSON, BeamBQOutput.mapType(new ValueMetaJson("j")));
  }

  @Test
  void aUuidIsReadFromItsText() throws Exception {
    UUID uuid = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
    assertEquals(uuid, BQValues.toHop(IValueMeta.TYPE_UUID, uuid.toString(), "u"));
  }

  @Test
  void anArrayOfFloatsIsAStringWithoutTheVectorValueType() {
    // The Vector value type is a plugin: without it, Get fields keeps the JSON text
    Field field =
        Field.newBuilder("v", StandardSQLTypeName.FLOAT64).setMode(Field.Mode.REPEATED).build();
    assertEquals(IValueMeta.TYPE_STRING, BQType.hopTypeOf(field));
  }
}
