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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.Date;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;

/**
 * Turns Hop values into message bytes and back, in the format of the MQTT transforms of the
 * external hop-plugins project: strings in UTF-8, integers and dates as 8 bytes, numbers as an
 * 8-byte double, timestamps as 8 bytes of milliseconds and 4 bytes of nanoseconds, booleans as one
 * byte, serializable values with Java serialization.
 */
public final class MqttMessageCodec {
  private static final Class<?> PKG = MqttMessageCodec.class;

  private MqttMessageCodec() {}

  /**
   * @return the bytes to publish, or null for a null or empty value: those are not published
   */
  public static byte[] toBytes(Object value, IValueMeta valueMeta) throws HopValueException {
    if (value == null || Utils.isEmpty(value.toString())) {
      return null;
    }
    try {
      switch (valueMeta.getType()) {
        case IValueMeta.TYPE_STRING:
          return valueMeta.getString(value).getBytes(StandardCharsets.UTF_8);
        case IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_DATE:
          // A date goes as its milliseconds.
          return ByteBuffer.allocate(Long.BYTES).putLong(valueMeta.getInteger(value)).array();
        case IValueMeta.TYPE_NUMBER:
          return ByteBuffer.allocate(Double.BYTES).putDouble(valueMeta.getNumber(value)).array();
        case IValueMeta.TYPE_TIMESTAMP:
          Timestamp timestamp = (Timestamp) value;
          return ByteBuffer.allocate(Long.BYTES + Integer.BYTES)
              .putLong(timestamp.getTime())
              .putInt(timestamp.getNanos())
              .array();
        case IValueMeta.TYPE_BINARY:
          return valueMeta.getBinary(value);
        case IValueMeta.TYPE_BOOLEAN:
          return new byte[] {(byte) (Boolean.TRUE.equals(valueMeta.getBoolean(value)) ? 1 : 0)};
        case IValueMeta.TYPE_SERIALIZABLE:
          if (!(value instanceof Serializable)) {
            throw new HopValueException(
                BaseMessages.getString(PKG, "MqttMessageCodec.Error.NotSerializable"));
          }
          ByteArrayOutputStream bytes = new ByteArrayOutputStream();
          try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
          }
          return bytes.toByteArray();
        default:
          // Big numbers, internet addresses, ...: their text.
          return valueMeta.getString(value).getBytes(StandardCharsets.UTF_8);
      }
    } catch (HopValueException e) {
      throw e;
    } catch (Exception e) {
      throw new HopValueException(e);
    }
  }

  /**
   * @param payload the bytes of a message
   * @param type the Hop type to read them as
   * @param allowObjects whether Java deserialization is allowed, for type Serializable
   * @return the value
   */
  public static Object fromBytes(byte[] payload, int type, boolean allowObjects)
      throws HopValueException {
    try {
      switch (type) {
        case IValueMeta.TYPE_STRING, IValueMeta.TYPE_NONE:
          return new String(payload, StandardCharsets.UTF_8);
        case IValueMeta.TYPE_INTEGER:
          ByteBuffer integer = ByteBuffer.wrap(payload);
          return payload.length == Integer.BYTES ? (long) integer.getInt() : integer.getLong();
        case IValueMeta.TYPE_NUMBER:
          ByteBuffer number = ByteBuffer.wrap(payload);
          return payload.length == Float.BYTES ? (double) number.getFloat() : number.getDouble();
        case IValueMeta.TYPE_DATE:
          return new Date(ByteBuffer.wrap(payload).getLong());
        case IValueMeta.TYPE_TIMESTAMP:
          ByteBuffer buffer = ByteBuffer.wrap(payload);
          Timestamp timestamp = new Timestamp(buffer.getLong());
          timestamp.setNanos(buffer.getInt());
          return timestamp;
        case IValueMeta.TYPE_BINARY:
          return payload;
        case IValueMeta.TYPE_BOOLEAN:
          return payload.length > 0 && payload[0] > 0;
        case IValueMeta.TYPE_SERIALIZABLE:
          if (!allowObjects) {
            throw new HopValueException(
                BaseMessages.getString(PKG, "MqttMessageCodec.Error.ObjectsNotAllowed"));
          }
          try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(payload))) {
            return in.readObject();
          }
        default:
          // Big numbers, internet addresses, ...: the publisher sends their text.
          return ValueMetaFactory.createValueMeta(type)
              .convertData(new ValueMetaString(), new String(payload, StandardCharsets.UTF_8));
      }
    } catch (HopValueException e) {
      throw e;
    } catch (Exception e) {
      throw new HopValueException(
          BaseMessages.getString(
              PKG, "MqttMessageCodec.Error.Read", IValueMeta.getTypeDescription(type)),
          e);
    }
  }
}
