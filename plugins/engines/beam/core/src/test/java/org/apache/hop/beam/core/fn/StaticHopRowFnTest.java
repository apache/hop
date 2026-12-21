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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.util.Date;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The row of a Row generator reaches the workers unchanged. As data XML a Boolean true came back
 * false, a Binary null, and a Date shifted when the worker's time zone differed.
 */
class StaticHopRowFnTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void everyTypeComesBackUnchanged() throws Exception {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaBoolean("flag"));
    rowMeta.addValueMeta(new ValueMetaBinary("bytes"));
    rowMeta.addValueMeta(new ValueMetaDate("date"));
    rowMeta.addValueMeta(new ValueMetaInteger("integer"));
    rowMeta.addValueMeta(new ValueMetaNumber("number"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("big"));
    rowMeta.addValueMeta(new ValueMetaString("text"));
    rowMeta.addValueMeta(new ValueMetaString("nothing"));
    Date date = new Date(1_766_000_123_456L);
    Object[] row = {
      Boolean.TRUE, new byte[] {1, 2, 3}, date, 42L, 1.5, new BigDecimal("12.340"), "Y", null
    };

    // The row meta travels as JSON, the row in Hop's binary format
    IRowMeta workerRowMeta = JsonRowMeta.fromJson(JsonRowMeta.toJson(rowMeta));
    Object[] copy = StaticHopRowFn.decodeRow(workerRowMeta, StaticHopRowFn.encodeRow(rowMeta, row));

    assertEquals(Boolean.TRUE, copy[0]);
    assertArrayEquals(new byte[] {1, 2, 3}, (byte[]) copy[1]);
    assertEquals(date, copy[2]);
    assertEquals(42L, copy[3]);
    assertEquals(1.5, copy[4]);
    assertEquals(new BigDecimal("12.340"), copy[5]);
    assertEquals("Y", copy[6]);
    assertNull(copy[7]);
  }
}
