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

package org.apache.hop.beam.core.coder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.Date;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.util.VarInt;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaAvroRecord;

/**
 * Encodes a Hop row for Beam: every row a runner shuffles, groups, keeps as a side input or holds
 * in state goes through this coder, so its size is what Dataflow bills as shuffle.
 *
 * <p>A row is a format byte, the number of values plus one as a variable-length integer (0 for a
 * row without values), then each value: a tag byte (0 for null) and the value. Integers, dates and
 * lengths are variable-length, a boolean is its tag.
 *
 * <p>Rows that start with the stream header of {@link java.io.ObjectOutputStream} were written by
 * earlier Hop versions, which wrote a Java object stream per row. They are still read, so a
 * streaming job that is updated in place keeps the rows it has in flight.
 */
public class HopRowCoder extends AtomicCoder<HopRow> {

  /** The first byte of a row in this format. */
  private static final int FORMAT_COMPACT = 1;

  /** The first byte of {@link java.io.ObjectOutputStream}'s stream header, the old format. */
  private static final int FORMAT_LEGACY_OBJECT_STREAM = 0xAC;

  /** Distinct from {@link IValueMeta#TYPE_INTEGER}, which is a Hop Long. */
  private static final int INDEX_INTEGER = 1001;

  private static final int TAG_NULL = 0;
  private static final int TAG_STRING = 1;
  private static final int TAG_LONG = 2;
  private static final int TAG_TIMESTAMP = 3;
  private static final int TAG_DATE = 4;
  private static final int TAG_TRUE = 5;
  private static final int TAG_FALSE = 6;
  private static final int TAG_DOUBLE = 7;
  private static final int TAG_BIGDECIMAL = 8;
  private static final int TAG_BINARY = 9;
  private static final int TAG_INDEX_INTEGER = 10;
  private static final int TAG_INET = 11;
  private static final int TAG_AVRO = 12;
  private static final int TAG_JSON = 13;
  private static final int TAG_UUID = 14;
  private static final int TAG_VECTOR = 15;

  private static final ObjectMapper JSON = new ObjectMapper();

  @Override
  public void encode(HopRow hopRow, OutputStream out) throws IOException {
    out.write(FORMAT_COMPACT);
    Object[] row = hopRow.getRow();
    if (row == null) {
      VarInt.encode(0, out);
      return;
    }
    int length = hopRow.length();
    VarInt.encode(length + 1, out);
    for (int i = 0; i < length; i++) {
      write(out, row[i]);
    }
  }

  private static void write(OutputStream out, Object object) throws IOException {
    if (object == null) {
      out.write(TAG_NULL);
    } else if (object instanceof String string) {
      out.write(TAG_STRING);
      writeBytes(out, string.getBytes(StandardCharsets.UTF_8));
    } else if (object instanceof Long lng) {
      out.write(TAG_LONG);
      writeZigZag(out, lng);
    } else if (object instanceof Timestamp timestamp) {
      // Before Date: a Timestamp is a Date
      out.write(TAG_TIMESTAMP);
      writeZigZag(out, timestamp.getTime());
      VarInt.encode(timestamp.getNanos(), out);
    } else if (object instanceof Date date) {
      out.write(TAG_DATE);
      writeZigZag(out, date.getTime());
    } else if (object instanceof Boolean bool) {
      out.write(bool ? TAG_TRUE : TAG_FALSE);
    } else if (object instanceof Double dbl) {
      out.write(TAG_DOUBLE);
      writeLong(out, Double.doubleToLongBits(dbl));
    } else if (object instanceof BigDecimal bigDecimal) {
      out.write(TAG_BIGDECIMAL);
      writeZigZag(out, bigDecimal.scale());
      writeBytes(out, bigDecimal.unscaledValue().toByteArray());
    } else if (object instanceof byte[] bytes) {
      out.write(TAG_BINARY);
      writeBytes(out, bytes);
    } else if (object instanceof Integer integer) {
      // Indexed Hop values store a java.lang.Integer index, not a Hop Long
      out.write(TAG_INDEX_INTEGER);
      writeZigZag(out, integer);
    } else if (object instanceof InetAddress inetAddress) {
      out.write(TAG_INET);
      writeBytes(out, inetAddress.getHostName().getBytes(StandardCharsets.UTF_8));
      writeBytes(out, inetAddress.getAddress());
    } else if (object instanceof GenericRecord genericRecord) {
      out.write(TAG_AVRO);
      // The schema and the datum, each with its length
      DataOutputStream dataOutputStream = new DataOutputStream(out);
      try {
        new ValueMetaAvroRecord("avro").writeData(dataOutputStream, genericRecord);
      } catch (HopFileException e) {
        throw new IOException("Error serializing an Avro record", e);
      }
      dataOutputStream.flush();
    } else if (object instanceof JsonNode jsonNode) {
      out.write(TAG_JSON);
      writeBytes(out, JSON.writeValueAsBytes(jsonNode));
    } else if (object instanceof UUID uuid) {
      out.write(TAG_UUID);
      writeLong(out, uuid.getMostSignificantBits());
      writeLong(out, uuid.getLeastSignificantBits());
    } else if (object instanceof float[] vector) {
      out.write(TAG_VECTOR);
      VarInt.encode(vector.length, out);
      ByteBuffer buffer = ByteBuffer.allocate(vector.length * Float.BYTES);
      buffer.asFloatBuffer().put(vector);
      out.write(buffer.array());
    } else {
      throw new CoderException(
          "Data type for object class " + object.getClass().getName() + " isn't supported yet");
    }
  }

  @Override
  public HopRow decode(InputStream in) throws IOException {
    int format = in.read();
    switch (format) {
      case FORMAT_COMPACT:
        return decodeCompact(in);
      case FORMAT_LEGACY_OBJECT_STREAM:
        return decodeLegacy(
            new SequenceInputStream(
                new ByteArrayInputStream(new byte[] {(byte) FORMAT_LEGACY_OBJECT_STREAM}), in));
      case -1:
        throw new EOFException("No Hop row left to decode");
      default:
        throw new CoderException("Unknown Hop row format " + format);
    }
  }

  private static HopRow decodeCompact(InputStream in) throws IOException {
    int length = VarInt.decodeInt(in) - 1;
    if (length < 0) {
      return new HopRow();
    }
    Object[] row = new Object[length];
    for (int i = 0; i < length; i++) {
      row[i] = read(in);
    }
    return new HopRow(row, length);
  }

  private static Object read(InputStream in) throws IOException {
    int tag = in.read();
    switch (tag) {
      case TAG_NULL:
        return null;
      case TAG_STRING:
        return new String(readBytes(in), StandardCharsets.UTF_8);
      case TAG_LONG:
        return readZigZag(in);
      case TAG_TIMESTAMP:
        {
          Timestamp timestamp = new Timestamp(readZigZag(in));
          timestamp.setNanos(VarInt.decodeInt(in));
          return timestamp;
        }
      case TAG_DATE:
        return new Date(readZigZag(in));
      case TAG_TRUE:
        return Boolean.TRUE;
      case TAG_FALSE:
        return Boolean.FALSE;
      case TAG_DOUBLE:
        return Double.longBitsToDouble(readLong(in));
      case TAG_BIGDECIMAL:
        {
          int scale = (int) readZigZag(in);
          return new BigDecimal(new BigInteger(readBytes(in)), scale);
        }
      case TAG_BINARY:
        return readBytes(in);
      case TAG_INDEX_INTEGER:
        return (int) readZigZag(in);
      case TAG_INET:
        {
          String hostname = new String(readBytes(in), StandardCharsets.UTF_8);
          return InetAddress.getByAddress(hostname, readBytes(in));
        }
      case TAG_AVRO:
        try {
          return new ValueMetaAvroRecord("avro").readData(new DataInputStream(in));
        } catch (HopFileException e) {
          throw new IOException("Error de-serializing an Avro record", e);
        }
      case TAG_JSON:
        return JSON.readTree(readBytes(in));
      case TAG_UUID:
        return new UUID(readLong(in), readLong(in));
      case TAG_VECTOR:
        {
          float[] vector = new float[VarInt.decodeInt(in)];
          ByteBuffer.wrap(readBytes(in, vector.length * Float.BYTES)).asFloatBuffer().get(vector);
          return vector;
        }
      case -1:
        throw new EOFException("A Hop row ended before its last value");
      default:
        throw new CoderException("Unknown Hop value tag " + tag);
    }
  }

  private static void writeBytes(OutputStream out, byte[] bytes) throws IOException {
    VarInt.encode(bytes.length, out);
    out.write(bytes);
  }

  private static byte[] readBytes(InputStream in) throws IOException {
    return readBytes(in, VarInt.decodeInt(in));
  }

  private static byte[] readBytes(InputStream in, int length) throws IOException {
    byte[] bytes = in.readNBytes(length);
    if (bytes.length != length) {
      throw new EOFException("A Hop row ended inside a value");
    }
    return bytes;
  }

  /** The eight bytes of the value: for values that aren't small numbers. */
  private static void writeLong(OutputStream out, long value) throws IOException {
    for (int shift = 56; shift >= 0; shift -= 8) {
      out.write((int) (value >>> shift));
    }
  }

  private static long readLong(InputStream in) throws IOException {
    long value = 0;
    for (int i = 0; i < 8; i++) {
      int b = in.read();
      if (b < 0) {
        throw new EOFException("A Hop row ended inside a value");
      }
      value = (value << 8) | b;
    }
    return value;
  }

  /** Small negative numbers stay small: -1 is 1, 1 is 2. */
  private static void writeZigZag(OutputStream out, long value) throws IOException {
    VarInt.encode((value << 1) ^ (value >> 63), out);
  }

  private static long readZigZag(InputStream in) throws IOException {
    long zigZag = VarInt.decodeLong(in);
    return (zigZag >>> 1) ^ -(zigZag & 1);
  }

  /** Reads a row of the old format: a Java object stream with int type tags. */
  private static HopRow decodeLegacy(InputStream inStream) throws IOException {
    ObjectInputStream in = new ObjectInputStream(inStream);
    int length = in.readInt();
    if (length < 0) {
      return new HopRow();
    }
    Object[] row = new Object[length];
    for (int i = 0; i < length; i++) {
      boolean isNull = in.readBoolean();
      if (!isNull) {
        int objectType = in.readInt();
        row[i] = readLegacy(in, objectType);
      }
    }
    return new HopRow(row, length);
  }

  private static Object readLegacy(ObjectInputStream in, int objectType) throws IOException {
    switch (objectType) {
      case IValueMeta.TYPE_STRING:
        {
          int length = in.readInt();
          byte[] data = new byte[length];
          in.readFully(data);
          return new String(data, StandardCharsets.UTF_8);
        }

      case IValueMeta.TYPE_INTEGER:
        {
          return in.readLong();
        }

      case INDEX_INTEGER:
        return in.readInt();

      case IValueMeta.TYPE_TIMESTAMP:
        {
          Timestamp timestamp = new Timestamp(in.readLong());
          timestamp.setNanos(in.readInt());
          return timestamp;
        }

      case IValueMeta.TYPE_DATE:
        {
          return new Date(in.readLong());
        }

      case IValueMeta.TYPE_BOOLEAN:
        {
          return in.readBoolean();
        }

      case IValueMeta.TYPE_NUMBER:
        {
          return in.readDouble();
        }

      case IValueMeta.TYPE_BIGNUMBER:
        {
          return new BigDecimal(in.readUTF());
        }

      case IValueMeta.TYPE_BINARY:
        {
          byte[] bytes = new byte[in.readInt()];
          in.readFully(bytes);
          return bytes;
        }

      case IValueMeta.TYPE_INET:
        {
          String hostname = (String) readLegacy(in, IValueMeta.TYPE_STRING);
          byte[] addr = new byte[in.readInt() == 1 ? 4 : 16];
          in.readFully(addr);
          return InetAddress.getByAddress(hostname, addr);
        }

      case IValueMeta.TYPE_AVRO:
        {
          try {
            String schemaJson = in.readUTF();
            Schema schema = new Schema.Parser().parse(schemaJson);
            ValueMetaAvroRecord valueMeta = new ValueMetaAvroRecord("read", schema);
            DataInputStream dataInputStream = new DataInputStream(in);
            return valueMeta.readData(dataInputStream);
          } catch (Exception e) {
            throw new IOException(
                "Error de-serializing Avro schema and generic record from JSON", e);
          }
        }

      case IValueMeta.TYPE_JSON:
        return JSON.readTree((String) readLegacy(in, IValueMeta.TYPE_STRING));

      case IValueMeta.TYPE_UUID:
        return new UUID(in.readLong(), in.readLong());

      case IValueMeta.TYPE_VECTOR:
        {
          float[] vector = new float[in.readInt()];
          for (int i = 0; i < vector.length; i++) {
            vector[i] = in.readFloat();
          }
          return vector;
        }

      default:
        throw new IOException("Data type not supported yet: " + objectType);
    }
  }

  @Override
  public void verifyDeterministic() {
    // The same row always gives the same bytes
  }
}
