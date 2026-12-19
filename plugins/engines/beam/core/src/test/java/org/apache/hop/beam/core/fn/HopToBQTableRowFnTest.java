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

package org.apache.hop.beam.core.fn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaJson;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * #10097: a JSON value goes to BigQuery the way the write method needs it, and a Date and a
 * Timestamp the way earlier versions wrote them.
 */
class HopToBQTableRowFnTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  private static TableRow write(boolean loadJob, String json) throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaJson("payload"));
    HopToBQTableRowFn fn = new HopToBQTableRowFn("bq out", JsonRowMeta.toJson(rowMeta), loadJob);
    return fn.apply(
        new HopRow(new Object[] {1L, json == null ? null : new ObjectMapper().readTree(json)}));
  }

  @Test
  void aLoadJobGetsTheJsonObject() throws Exception {
    // A load job would store the text as a JSON string
    TableRow row = write(true, "{\"city\":\"Ghent\",\"amount\":12.5,\"tags\":[1,2]}");
    assertEquals(
        Map.of("city", "Ghent", "amount", new BigDecimal("12.5"), "tags", List.of(1, 2)),
        row.get("payload"));
  }

  @Test
  void aStreamingInsertGetsTheJsonText() throws Exception {
    TableRow row = write(false, "{\"city\":\"Ghent\"}");
    assertEquals("{\"city\":\"Ghent\"}", row.get("payload"));
  }

  @Test
  void aJsonScalarAndNullStayWhatTheyAre() throws Exception {
    assertEquals("Ghent", write(true, "\"Ghent\"").get("payload"));
    assertFalse(write(true, null).containsKey("payload"));
  }

  @Test
  void aDateIsTheLocalTimeAndATimestampUtc() throws Exception {
    // The values of Hop 2.20: a DATETIME column with the local time, a TIMESTAMP column in UTC
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaDate("d"));
    rowMeta.addValueMeta(new ValueMetaTimestamp("t"));
    Date date =
        Date.from(
            LocalDateTime.of(2026, 12, 1, 8, 30, 15).atZone(ZoneId.systemDefault()).toInstant());
    Timestamp timestamp = Timestamp.from(Instant.parse("2026-12-01T07:00:00.123456Z"));
    for (boolean loadJob : new boolean[] {true, false}) {
      TableRow row =
          new HopToBQTableRowFn("bq out", JsonRowMeta.toJson(rowMeta), loadJob)
              .apply(new HopRow(new Object[] {date, timestamp}));
      assertEquals("2026-12-01 08:30:15.000000", row.get("d"));
      assertEquals("2026-12-01 07:00:00.123456", row.get("t"));
    }
  }
}
