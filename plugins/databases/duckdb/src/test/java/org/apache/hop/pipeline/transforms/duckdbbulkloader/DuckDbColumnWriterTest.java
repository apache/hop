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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Every column type the bulk loader writes, through the real DuckDB appender. */
class DuckDbColumnWriterTest {

  private Connection connection;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    connection = DriverManager.getConnection("jdbc:duckdb:");
  }

  @AfterEach
  void tearDown() throws Exception {
    connection.close();
  }

  private void execute(String sql) throws Exception {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  /** Appends one row of one column, then reads the column back as text. */
  private String roundTrip(String columnType, IValueMeta valueMeta, Object value) throws Exception {
    execute("CREATE OR REPLACE TABLE t (c " + columnType + ")");
    DuckDbColumnWriter writer = DuckDbColumnWriter.mapped("c", columnType, 0, valueMeta);
    try (DuckDBAppender appender = connection.unwrap(DuckDBConnection.class).createAppender("t")) {
      appender.beginRow();
      writer.write(appender, new Object[] {value});
      appender.endRow();
    }
    try (PreparedStatement statement =
            connection.prepareStatement("SELECT CAST(c AS VARCHAR) FROM t");
        ResultSet resultSet = statement.executeQuery()) {
      assertTrue(resultSet.next());
      return resultSet.getString(1);
    }
  }

  @Test
  void hopIntegersGoIntoEveryIntegerType() throws Exception {
    ValueMetaInteger integer = new ValueMetaInteger("i");
    assertEquals("-7", roundTrip("TINYINT", integer, -7L));
    assertEquals("200", roundTrip("UTINYINT", integer, 200L));
    assertEquals("-30000", roundTrip("SMALLINT", integer, -30_000L));
    assertEquals("60000", roundTrip("USMALLINT", integer, 60_000L));
    assertEquals("2000000000", roundTrip("INTEGER", integer, 2_000_000_000L));
    assertEquals("4000000000", roundTrip("UINTEGER", integer, 4_000_000_000L));
    assertEquals("9000000000000", roundTrip("BIGINT", integer, 9_000_000_000_000L));
    assertEquals("42", roundTrip("UBIGINT", integer, 42L));
    assertEquals("42", roundTrip("HUGEINT", integer, 42L));
  }

  @Test
  void aBigNumberFillsTheUnsignedRange() throws Exception {
    assertEquals(
        "18446744073709551615",
        roundTrip("UBIGINT", new ValueMetaBigNumber("b"), new BigDecimal("18446744073709551615")));
  }

  @Test
  void anIntegerOutsideTheColumnTypeIsRefusedWithTheValue() {
    HopException refused =
        assertThrows(
            HopException.class, () -> roundTrip("TINYINT", new ValueMetaInteger("small"), 300L));
    assertTrue(refused.getMessage().contains("small"), refused.getMessage());
    assertTrue(refused.getMessage().contains("300"), refused.getMessage());
  }

  @Test
  void decimalsAreScaledToTheColumn() throws Exception {
    assertEquals(
        "12.35", roundTrip("DECIMAL(10,2)", new ValueMetaBigNumber("d"), new BigDecimal("12.345")));
    assertEquals("3.50", roundTrip("DECIMAL(4,2)", new ValueMetaNumber("n"), 3.5));
    assertEquals("7.00", roundTrip("DECIMAL(4,2)", new ValueMetaInteger("i"), 7L));
  }

  @Test
  void floatingPointAndBooleans() throws Exception {
    assertEquals("1.5", roundTrip("DOUBLE", new ValueMetaNumber("n"), 1.5));
    assertEquals("2.25", roundTrip("FLOAT", new ValueMetaNumber("n"), 2.25));
    assertEquals("true", roundTrip("BOOLEAN", new ValueMetaBoolean("b"), true));
    assertEquals("false", roundTrip("BOOLEAN", new ValueMetaString("s"), "N"));
  }

  @Test
  void textJsonEnumsAndUuids() throws Exception {
    assertEquals("héllo", roundTrip("VARCHAR", new ValueMetaString("s"), "héllo"));
    assertEquals("12", roundTrip("VARCHAR", new ValueMetaInteger("i"), 12L));
    assertEquals("{\"a\":1}", roundTrip("JSON", new ValueMetaString("j"), "{\"a\":1}"));
    assertEquals("happy", roundTrip("ENUM('sad', 'happy')", new ValueMetaString("e"), "happy"));
    assertEquals(
        "6b6f9f5e-8a3e-4c8e-9d3f-0d4b3c2a1f00",
        roundTrip("UUID", new ValueMetaString("u"), "6b6f9f5e-8a3e-4c8e-9d3f-0d4b3c2a1f00"));
  }

  @Test
  void binary() throws Exception {
    assertEquals("ab", roundTrip("BLOB", new ValueMetaBinary("b"), new byte[] {'a', 'b'}));
  }

  @Test
  void datesAndTimesInTheJvmTimeZone() throws Exception {
    LocalDateTime moment = LocalDateTime.of(2026, 3, 29, 1, 30, 15);
    Date date = Date.from(moment.atZone(ZoneId.systemDefault()).toInstant());
    ValueMetaDate dateMeta = new ValueMetaDate("d");

    assertEquals("2026-03-29", roundTrip("DATE", dateMeta, date));
    assertEquals("01:30:15", roundTrip("TIME", dateMeta, date));
    assertEquals("2026-03-29 01:30:15", roundTrip("TIMESTAMP", dateMeta, date));
    assertEquals("2026-03-29 01:30:15", roundTrip("TIMESTAMP_S", dateMeta, date));
  }

  @Test
  void aTimestampKeepsItsNanoseconds() throws Exception {
    Timestamp timestamp = Timestamp.valueOf("2026-12-04 10:11:12.123456789");
    assertEquals(
        "2026-12-04 10:11:12.123456789",
        roundTrip("TIMESTAMP_NS", new ValueMetaTimestamp("t"), timestamp));
    assertEquals(
        "2026-12-04 10:11:12.123456",
        roundTrip("TIMESTAMP", new ValueMetaTimestamp("t"), timestamp));
  }

  @Test
  void aTimestampWithTimeZoneIsTheSameInstant() throws Exception {
    Date date = new Date(1_700_000_000_000L);
    execute("SET TimeZone = 'UTC'");
    assertEquals(
        "2023-11-14 22:13:20+00",
        roundTrip("TIMESTAMP WITH TIME ZONE", new ValueMetaDate("d"), date));
  }

  @Test
  void aVectorGoesIntoAFloatArrayOrList() throws Exception {
    assertEquals(
        "[1.0, 2.5, -3.0]", roundTrip("FLOAT[3]", new ValueMetaString("v"), "[1, 2.5, -3]"));
    assertEquals("[0.5]", roundTrip("FLOAT[]", new ValueMetaString("v"), "[0.5]"));
  }

  @Test
  void nullsAreNull() throws Exception {
    assertEquals(null, roundTrip("INTEGER", new ValueMetaInteger("i"), null));
    assertEquals(null, roundTrip("VARCHAR", new ValueMetaString("s"), null));
  }

  @Test
  void aTypeTheLoaderCannotWriteIsRefusedUpFront() {
    assertFalse(DuckDbColumnWriter.isSupported("STRUCT(a INTEGER)"));
    assertFalse(DuckDbColumnWriter.isSupported("INTERVAL"));
    assertFalse(DuckDbColumnWriter.isSupported("INTEGER[]"));
    HopException refused =
        assertThrows(
            HopException.class,
            () -> DuckDbColumnWriter.mapped("s", "STRUCT(a INTEGER)", 0, new ValueMetaString("s")));
    assertTrue(refused.getMessage().contains("STRUCT(a INTEGER)"), refused.getMessage());
  }

  /** A column no field goes into gets its default, and the row still has all its columns. */
  @Test
  void anUnmappedColumnGetsItsDefault() throws Exception {
    execute("CREATE TABLE d (id INTEGER, label VARCHAR DEFAULT 'none', note VARCHAR)");
    List<DuckDbColumnWriter> writers = new ArrayList<>();
    writers.add(DuckDbColumnWriter.mapped("id", "INTEGER", 0, new ValueMetaInteger("id")));
    writers.add(DuckDbColumnWriter.unmapped("label", "VARCHAR"));
    writers.add(DuckDbColumnWriter.unmapped("note", "VARCHAR"));
    try (DuckDBAppender appender = connection.unwrap(DuckDBConnection.class).createAppender("d")) {
      appender.beginRow();
      for (DuckDbColumnWriter writer : writers) {
        writer.write(appender, new Object[] {5L});
      }
      appender.endRow();
    }
    try (PreparedStatement statement =
            connection.prepareStatement("SELECT id, label, note IS NULL FROM d");
        ResultSet resultSet = statement.executeQuery()) {
      assertTrue(resultSet.next());
      assertEquals(5, resultSet.getInt(1));
      assertEquals("none", resultSet.getString(2));
      assertTrue(resultSet.getBoolean(3));
    }
  }
}
