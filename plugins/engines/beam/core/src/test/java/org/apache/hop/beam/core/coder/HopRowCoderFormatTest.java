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

package org.apache.hop.beam.core.coder;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Date;
import java.util.HexFormat;
import java.util.UUID;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.hop.beam.core.HopRow;
import org.junit.jupiter.api.Test;

class HopRowCoderFormatTest {

  /**
   * Two rows written by the coder of earlier Hop versions, back to back: the row of {@link
   * #sampleRow()}, then {"second"}.
   */
  private static final String LEGACY_ROWS =
      "aced000577720000000a00000000020000000341414101000000000500000000000000640000000001bff8"
          + "00000000000000000000030000000034441444000000000900000000000c5d47128b5e00000000000401"
          + "000000000600072d31322e33343000000000080000000301020300000003e900000007aced000577130000"
          + "00010000000002000000067365636f6e64";

  /** The row of {@link #jsonUuidVectorRow()}, written by the coder of an earlier Hop version. */
  private static final String LEGACY_JSON_UUID_VECTOR_ROW =
      "aced0005774100000003000000000b0000000e7b2261223a5b312c6e756c6c5d7d00000000200f8fad5bd9cb"
          + "469fa16570867728950e0000000600000000023f000000c0000000";

  private final HopRowCoder coder = new HopRowCoder();

  private static Object[] sampleRow() {
    Timestamp timestamp = new Timestamp(810311L);
    timestamp.setNanos(311123456);
    return new Object[] {
      "AAA",
      null,
      100L,
      -1.5,
      new Date(876876868L),
      timestamp,
      Boolean.TRUE,
      new BigDecimal("-12.340"),
      new byte[] {1, 2, 3},
      Integer.valueOf(7)
    };
  }

  private static Object[] jsonUuidVectorRow() throws IOException {
    return new Object[] {
      new ObjectMapper().readTree("{\"a\":[1,null]}"),
      UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e"),
      new float[] {0.5f, -2f}
    };
  }

  private byte[] encode(HopRow... rows) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (HopRow row : rows) {
      coder.encode(row, out);
    }
    return out.toByteArray();
  }

  private static void assertSameValues(Object[] expected, Object[] actual) {
    assertEquals(expected.length, actual.length);
    for (int i = 0; i < expected.length; i++) {
      if (expected[i] instanceof byte[] bytes) {
        assertArrayEquals(bytes, (byte[]) actual[i], "value " + i);
      } else if (expected[i] instanceof float[] vector) {
        assertArrayEquals(vector, (float[]) actual[i], "value " + i);
      } else if (expected[i] == null) {
        assertNull(actual[i], "value " + i);
      } else {
        assertEquals(expected[i].getClass(), actual[i].getClass(), "class of value " + i);
        assertEquals(expected[i], actual[i], "value " + i);
      }
    }
  }

  @Test
  void everyTypeRoundTrips() throws IOException {
    Object[] row = sampleRow();
    HopRow decoded = coder.decode(new ByteArrayInputStream(encode(new HopRow(row))));
    assertSameValues(row, decoded.getRow());
    assertEquals(
        ((BigDecimal) row[7]).scale(), ((BigDecimal) decoded.getRow()[7]).scale(), "scale");
    assertEquals(311123456, ((Timestamp) decoded.getRow()[5]).getNanos());
  }

  @Test
  void extremesAndNegativesRoundTrip() throws IOException {
    Object[] row = {
      Long.MIN_VALUE,
      Long.MAX_VALUE,
      -1L,
      0L,
      new Date(-86_400_000L * 365 * 100),
      Integer.MIN_VALUE,
      Double.NaN,
      -0.0d,
      Boolean.FALSE,
      new BigDecimal("1E+5"),
      new BigDecimal("123456789012345678901234567890.123456789"),
      "",
      "é ü 漢字 😀",
      new byte[0],
      InetAddress.getByAddress("host", new byte[] {10, 0, 0, 1}),
      InetAddress.getByAddress("host6", new byte[16])
    };
    HopRow decoded = coder.decode(new ByteArrayInputStream(encode(new HopRow(row))));
    assertSameValues(row, decoded.getRow());
    assertEquals(-5, ((BigDecimal) decoded.getRow()[9]).scale());
  }

  @Test
  void jsonUuidAndVectorRoundTrip() throws IOException {
    byte[] bytes = encode(new HopRow(jsonUuidVectorRow()), new HopRow(new Object[] {new float[0]}));
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    assertSameValues(jsonUuidVectorRow(), coder.decode(in).getRow());
    assertSameValues(new Object[] {new float[0]}, coder.decode(in).getRow());
    assertEquals(-1, in.read());
  }

  @Test
  void readsJsonUuidAndVectorOfTheLegacyFormat() throws IOException {
    ByteArrayInputStream in =
        new ByteArrayInputStream(HexFormat.of().parseHex(LEGACY_JSON_UUID_VECTOR_ROW));
    assertSameValues(jsonUuidVectorRow(), coder.decode(in).getRow());
    assertEquals(-1, in.read());
  }

  @Test
  void rowsWithoutValuesRoundTrip() throws IOException {
    byte[] bytes = encode(new HopRow(), new HopRow(new Object[0]));
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    assertNull(coder.decode(in).getRow());
    assertEquals(0, coder.decode(in).getRow().length);
  }

  @Test
  void rowsBackToBackInOneStream() throws IOException {
    Object[] first = sampleRow();
    Object[] second = {"second", 2L};
    ByteArrayInputStream in =
        new ByteArrayInputStream(encode(new HopRow(first), new HopRow(second)));
    assertSameValues(first, coder.decode(in).getRow());
    assertSameValues(second, coder.decode(in).getRow());
    assertEquals(-1, in.read());
  }

  @Test
  void onlyTheValuesOfTheRowAreWritten() throws IOException {
    // A row buffer can be larger than its row: the length decides
    HopRow row = new HopRow(new Object[] {"a", 1L, "unused", "unused"}, 2);
    HopRow decoded = coder.decode(new ByteArrayInputStream(encode(row)));
    assertEquals(2, decoded.length());
    assertEquals("a", decoded.getRow()[0]);
    assertEquals(1L, decoded.getRow()[1]);
  }

  @Test
  void readsRowsOfTheLegacyFormat() throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(HexFormat.of().parseHex(LEGACY_ROWS));
    assertSameValues(sampleRow(), coder.decode(in).getRow());
    assertSameValues(new Object[] {"second"}, coder.decode(in).getRow());
    assertEquals(-1, in.read());
  }

  @Test
  void encodingIsCompact() throws IOException {
    // Pins the format: 1 format byte, 1 length byte, then per value a tag and its bytes. The
    // legacy format took 120 bytes for this row (145 with the 25 of the second row)
    assertEquals(48, encode(new HopRow(sampleRow())).length);
    assertEquals(145, HexFormat.of().parseHex(LEGACY_ROWS).length);
  }

  @Test
  void truncatedRowsFail() throws IOException {
    assertTruncatedRowsFail(encode(new HopRow(sampleRow())));
    assertTruncatedRowsFail(encode(new HopRow(jsonUuidVectorRow())));
  }

  private void assertTruncatedRowsFail(byte[] bytes) {
    for (int length = 0; length < bytes.length; length++) {
      byte[] truncated = Arrays.copyOf(bytes, length);
      assertThrows(
          IOException.class,
          () -> coder.decode(new ByteArrayInputStream(truncated)),
          "truncated at " + length);
    }
  }

  @Test
  void unknownFormatFails() {
    assertThrows(
        CoderException.class, () -> coder.decode(new ByteArrayInputStream(new byte[] {7, 0})));
    assertThrows(EOFException.class, () -> coder.decode(new ByteArrayInputStream(new byte[0])));
  }
}
