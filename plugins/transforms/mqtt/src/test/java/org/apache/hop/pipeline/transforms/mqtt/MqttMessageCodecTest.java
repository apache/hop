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

package org.apache.hop.pipeline.transforms.mqtt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.Date;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaInternetAddress;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaSerializable;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The bytes must stay those of the external hop-plugins transforms: both ends may differ. */
class MqttMessageCodecTest {

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void writesTheFormatOfTheExternalPlugin() throws Exception {
    assertArrayEquals(
        "héllo".getBytes(StandardCharsets.UTF_8),
        MqttMessageCodec.toBytes("héllo", new ValueMetaString("m")));
    assertArrayEquals(
        ByteBuffer.allocate(8).putLong(42L).array(),
        MqttMessageCodec.toBytes(42L, new ValueMetaInteger("m")));
    assertArrayEquals(
        ByteBuffer.allocate(8).putDouble(1.5).array(),
        MqttMessageCodec.toBytes(1.5, new ValueMetaNumber("m")));
    assertArrayEquals(
        ByteBuffer.allocate(8).putLong(1234567L).array(),
        MqttMessageCodec.toBytes(new Date(1234567L), new ValueMetaDate("m")));
    Timestamp timestamp = new Timestamp(1234000L);
    timestamp.setNanos(5);
    assertArrayEquals(
        ByteBuffer.allocate(12).putLong(1234000L).putInt(5).array(),
        MqttMessageCodec.toBytes(timestamp, new ValueMetaTimestamp("m")));
    assertArrayEquals(new byte[] {1}, MqttMessageCodec.toBytes(true, new ValueMetaBoolean("m")));
    assertArrayEquals(new byte[] {0}, MqttMessageCodec.toBytes(false, new ValueMetaBoolean("m")));
    assertArrayEquals(
        new byte[] {7, 8}, MqttMessageCodec.toBytes(new byte[] {7, 8}, new ValueMetaBinary("m")));
  }

  @Test
  void doesNotPublishEmptyValues() throws Exception {
    assertNull(MqttMessageCodec.toBytes(null, new ValueMetaString("m")));
    assertNull(MqttMessageCodec.toBytes("", new ValueMetaString("m")));
  }

  @Test
  void readsWhatItWrites() throws Exception {
    assertEquals("héllo", roundTrip("héllo", new ValueMetaString("m")));
    assertEquals(42L, roundTrip(42L, new ValueMetaInteger("m")));
    assertEquals(1.5, roundTrip(1.5, new ValueMetaNumber("m")));
    assertEquals(new Date(1234567L), roundTrip(new Date(1234567L), new ValueMetaDate("m")));
    Timestamp timestamp = new Timestamp(1234000L);
    timestamp.setNanos(123456789);
    assertEquals(timestamp, roundTrip(timestamp, new ValueMetaTimestamp("m")));
    assertEquals(true, roundTrip(true, new ValueMetaBoolean("m")));
    assertEquals(false, roundTrip(false, new ValueMetaBoolean("m")));
  }

  /** Types without a byte format of their own travel as their text. */
  @Test
  void readsOtherTypesFromTheirText() throws Exception {
    BigDecimal big = new BigDecimal("12345678901234567890.0123456789");
    byte[] bytes = MqttMessageCodec.toBytes(big, new ValueMetaBigNumber("m"));
    assertEquals(big.toString(), new String(bytes, StandardCharsets.UTF_8));
    assertEquals(
        0,
        big.compareTo(
            (BigDecimal) MqttMessageCodec.fromBytes(bytes, IValueMeta.TYPE_BIGNUMBER, false)));

    InetAddress address = InetAddress.getByName("127.0.0.1");
    assertEquals(address, roundTrip(address, new ValueMetaInternetAddress("m")));
  }

  @Test
  void readsFourByteIntegersAndFloats() throws Exception {
    assertEquals(7L, read(ByteBuffer.allocate(4).putInt(7).array(), IValueMeta.TYPE_INTEGER));
    assertEquals(2.5, read(ByteBuffer.allocate(4).putFloat(2.5f).array(), IValueMeta.TYPE_NUMBER));
  }

  @Test
  void readsJavaObjectsOnlyWhenAllowed() throws Exception {
    byte[] bytes = MqttMessageCodec.toBytes("an object", new ValueMetaSerializable("m"));

    assertThrows(
        HopValueException.class,
        () -> MqttMessageCodec.fromBytes(bytes, IValueMeta.TYPE_SERIALIZABLE, false));
    assertEquals(
        "an object", MqttMessageCodec.fromBytes(bytes, IValueMeta.TYPE_SERIALIZABLE, true));
  }

  @Test
  void reportsAMessageThatIsTooShort() {
    assertThrows(
        HopValueException.class,
        () -> MqttMessageCodec.fromBytes(new byte[] {1, 2}, IValueMeta.TYPE_INTEGER, false));
  }

  private static Object roundTrip(Object value, IValueMeta valueMeta) throws HopValueException {
    return read(MqttMessageCodec.toBytes(value, valueMeta), valueMeta.getType());
  }

  private static Object read(byte[] payload, int type) throws HopValueException {
    return MqttMessageCodec.fromBytes(payload, type, false);
  }
}
