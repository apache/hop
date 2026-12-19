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
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.Date;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaAvroRecord;

public class HopRowCoder extends AtomicCoder<HopRow> {
  /** Distinct from {@link IValueMeta#TYPE_INTEGER}, which is a Hop Long. */
  private static final int INDEX_INTEGER = 1001;

  private static final ObjectMapper JSON = new ObjectMapper();

  @Override
  public void encode(HopRow hopRow, OutputStream outStream) throws IOException {

    Object[] row = hopRow.getRow();
    ObjectOutputStream out = new ObjectOutputStream(outStream);

    // Length
    //
    if (row == null) {
      out.writeInt(-1);
      return; // all done
    } else {
      out.writeInt(hopRow.length());
    }

    // The values
    //
    for (int i = 0; i < hopRow.length(); i++) {
      Object object = row[i];
      // Null?
      //
      out.writeBoolean(object == null);

      if (object != null) {
        // Type?
        //
        int objectType = getObjectType(object);
        out.writeInt(objectType);

        // The object itself
        //
        write(out, objectType, object);
      }
    }
    out.flush();
  }

  @Override
  public HopRow decode(InputStream inStream) throws IOException {

    ObjectInputStream in = new ObjectInputStream(inStream);

    Object[] row = null;
    int length = in.readInt();
    if (length < 0) {
      return new HopRow(row);
    }
    row = new Object[length];
    for (int i = 0; i < length; i++) {
      // Null?
      boolean isNull = in.readBoolean();
      if (!isNull) {
        int objectType = in.readInt();
        Object object = read(in, objectType);
        row[i] = object;
      }
    }

    return new HopRow(row, length);
  }

  @Override
  public void verifyDeterministic() {
    // Sure
  }

  private void write(ObjectOutputStream out, int objectType, Object object) throws IOException {
    switch (objectType) {
      case IValueMeta.TYPE_STRING:
        {
          String string = (String) object;
          byte[] data = string.getBytes(StandardCharsets.UTF_8);
          out.writeInt(data.length);
          out.write(data);
        }
        break;
      case IValueMeta.TYPE_INTEGER:
        {
          Long lng = (Long) object;
          out.writeLong(lng);
        }
        break;
      case INDEX_INTEGER:
        out.writeInt((Integer) object);
        break;
      case IValueMeta.TYPE_TIMESTAMP:
        {
          out.writeLong(((Timestamp) object).getTime());
          out.writeInt(((Timestamp) object).getNanos());
        }
        break;
      case IValueMeta.TYPE_DATE:
        {
          long lng = ((Date) object).getTime();
          out.writeLong(lng);
        }
        break;
      case IValueMeta.TYPE_BOOLEAN:
        {
          boolean b = (Boolean) object;
          out.writeBoolean(b);
        }
        break;
      case IValueMeta.TYPE_NUMBER:
        {
          Double dbl = (Double) object;
          out.writeDouble(dbl);
        }
        break;
      case IValueMeta.TYPE_BIGNUMBER:
        {
          BigDecimal bd = (BigDecimal) object;
          out.writeUTF(bd.toString());
        }
        break;
      case IValueMeta.TYPE_BINARY:
        {
          byte[] bytes = (byte[]) object;
          out.writeInt(bytes.length);
          out.write(bytes);
        }
        break;
      case IValueMeta.TYPE_INET:
        {
          InetAddress inetAddress = (InetAddress) object;
          write(out, IValueMeta.TYPE_STRING, inetAddress.getHostName());
          out.writeInt(inetAddress.getAddress().length == 4 ? 1 : 2);
          out.write(inetAddress.getAddress());
        }
        break;
      case IValueMeta.TYPE_AVRO:
        {
          // Write the schema and record. This way we can continue to do interesting things later
          // on.
          //
          GenericRecord genericRecord = (GenericRecord) object;

          try {
            // Write the schema as a JSON string...
            //
            out.writeUTF(genericRecord.getSchema().toString(false));

            // Now we perform the binary serialization of the data
            //
            ValueMetaAvroRecord valueMeta =
                new ValueMetaAvroRecord("write", genericRecord.getSchema());
            DataOutputStream dataOutputStream = new DataOutputStream(out);
            valueMeta.writeData(dataOutputStream, genericRecord);
            dataOutputStream.flush();
          } catch (Exception e) {
            throw new IOException("Error serializing Avro generic schema and record to String", e);
          }
        }
        break;
      case IValueMeta.TYPE_JSON:
        write(out, IValueMeta.TYPE_STRING, JSON.writeValueAsString(object));
        break;
      case IValueMeta.TYPE_UUID:
        {
          UUID uuid = (UUID) object;
          out.writeLong(uuid.getMostSignificantBits());
          out.writeLong(uuid.getLeastSignificantBits());
        }
        break;
      case IValueMeta.TYPE_VECTOR:
        {
          float[] vector = (float[]) object;
          out.writeInt(vector.length);
          for (float element : vector) {
            out.writeFloat(element);
          }
        }
        break;
      default:
        throw new IOException(
            "Data type not supported yet: " + objectType + " - " + object.toString());
    }
  }

  private Object read(ObjectInputStream in, int objectType) throws IOException {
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
          String hostname = (String) read(in, IValueMeta.TYPE_STRING);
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
        return JSON.readTree((String) read(in, IValueMeta.TYPE_STRING));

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

  private int getObjectType(Object object) throws CoderException {
    if (object instanceof String) {
      return IValueMeta.TYPE_STRING;
    }
    if (object instanceof Integer) {
      // Indexed Hop values store a java.lang.Integer index, not a Hop Long.
      return INDEX_INTEGER;
    }
    if (object instanceof Long) {
      return IValueMeta.TYPE_INTEGER;
    }
    if (object instanceof Timestamp) {
      return IValueMeta.TYPE_TIMESTAMP;
    }
    if (object instanceof Date) {
      return IValueMeta.TYPE_DATE;
    }
    if (object instanceof Boolean) {
      return IValueMeta.TYPE_BOOLEAN;
    }
    if (object instanceof Double) {
      return IValueMeta.TYPE_NUMBER;
    }
    if (object instanceof BigDecimal) {
      return IValueMeta.TYPE_BIGNUMBER;
    }
    if (object instanceof byte[]) {
      return IValueMeta.TYPE_BINARY;
    }
    if (object instanceof InetAddress) {
      return IValueMeta.TYPE_INET;
    }
    if (object instanceof GenericRecord) {
      return IValueMeta.TYPE_AVRO;
    }
    if (object instanceof JsonNode) {
      return IValueMeta.TYPE_JSON;
    }
    if (object instanceof UUID) {
      return IValueMeta.TYPE_UUID;
    }
    if (object instanceof float[]) {
      return IValueMeta.TYPE_VECTOR;
    }
    throw new CoderException(
        "Data type for object class " + object.getClass().getName() + " isn't supported yet");
  }
}
