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

package org.apache.hop.beam.core.fn;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

import com.google.api.services.bigquery.model.TableRow;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** #10097: BigQuery rows on Beam become the same Hop rows as on the local engine. */
class BQTableRowToHopFnTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  private static BQTableRowToHopFn fn(List<String> columns) throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("customer_name"));
    rowMeta.addValueMeta(new ValueMetaDate("created"));
    rowMeta.addValueMeta(new ValueMetaString("address"));
    BQTableRowToHopFn fn = new BQTableRowToHopFn("bq in", JsonRowMeta.toJson(rowMeta), columns);
    fn.setUp();
    return fn;
  }

  @Test
  void aRenamedFieldIsReadFromItsBigQueryColumn() throws Exception {
    TableRow row = new TableRow();
    row.set("id", "1");
    row.set("NAME", "alice");
    row.set("created", "2026-12-01 07:00:00 UTC");
    row.set("address", Map.of("city", "Ghent"));

    Object[] hopRow = fn(List.of("id", "name", "created", "address")).toHopRow(row);

    assertArrayEquals(
        new Object[] {
          1L, "alice", Date.from(Instant.parse("2026-12-01T07:00:00Z")), "{\"city\":\"Ghent\"}"
        },
        hopRow);
  }

  @Test
  void aNullColumnIsMissingFromTheRow() throws Exception {
    TableRow row = new TableRow();
    row.set("id", "2");
    assertArrayEquals(
        new Object[] {2L, null, null, null},
        fn(List.of("id", "name", "created", "address")).toHopRow(row));
  }
}
