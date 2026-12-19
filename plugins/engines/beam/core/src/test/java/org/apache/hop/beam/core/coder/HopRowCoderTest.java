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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.sql.Timestamp;
import java.util.Date;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.hop.beam.core.HopRow;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HopRowCoderTest {

  ByteArrayOutputStream outputStream;
  private HopRowCoder hopRowCoder;

  @BeforeEach
  void setUp() {

    outputStream = new ByteArrayOutputStream(1000000);
    hopRowCoder = new HopRowCoder();
  }

  @Test
  void testEncodeDecodeBasic() throws IOException {

    HopRow row1 =
        new HopRow(
            new Object[] {"AAA", "BBB", 100L, 1.234, new Date(876876868), new Timestamp(810311)});

    hopRowCoder.encode(row1, outputStream);
    outputStream.flush();
    outputStream.close();
    byte[] bytes = outputStream.toByteArray();

    ByteArrayInputStream inputStream = new ByteArrayInputStream(bytes);
    HopRow row1d = hopRowCoder.decode(inputStream);

    assertEquals(row1, row1d);
  }

  @Test
  void integerIndexRoundTripsWithoutBecomingALong() throws IOException {
    HopRow row = new HopRow(new Object[] {Integer.valueOf(1), 2L});
    hopRowCoder.encode(row, outputStream);
    HopRow decoded = hopRowCoder.decode(new ByteArrayInputStream(outputStream.toByteArray()));
    assertEquals(Integer.class, decoded.getRow()[0].getClass());
    assertEquals(1, decoded.getRow()[0]);
    assertEquals(Long.class, decoded.getRow()[1].getClass());
    assertEquals(2L, decoded.getRow()[1]);
  }

  @Test
  void testEncodeDecodeAvro() throws Exception {
    String schemaJson =
        """
                    {
                      "doc": "No documentation URL for now",
                      "fields": [
                        {
                          "name": "id",
                          "type": [
                            "long",
                            "null"
                          ]
                        },
                        {
                          "name": "sysdate",
                          "type": [
                            "string",
                            "null"
                          ]
                        },
                        {
                          "name": "num",
                          "type": [
                            "double",
                            "null"
                          ]
                        },
                        {
                          "name": "int",
                          "type": [
                            "long",
                            "null"
                          ]
                        },
                        {
                          "name": "str",
                          "type": [
                            "string",
                            "null"
                          ]
                        },
                        {
                          "name": "uuid",
                          "type": [
                            "string",
                            "null"
                          ]
                        }
                      ],
                      "name": "all_values",
                      "namespace": "hop.apache.org",
                      "type": "record"
                    }""";
    Schema schema = new Schema.Parser().parse(schemaJson);

    GenericRecord genericRecord = new GenericData.Record(schema);
    genericRecord.put("id", 1234567L);
    genericRecord.put("sysdate", new Utf8("2021/02/04 15:28:45.999"));
    genericRecord.put("num", 1234.5678);
    genericRecord.put("int", 987654321L);
    genericRecord.put("str", new Utf8("Apache Hop"));
    genericRecord.put("uuid", new Utf8("193343413af2349123"));

    // Create a row with an ID, a name and an avro record...
    //
    Object[] row = {123L, "Apache Hop", genericRecord};
    HopRow hopRow = new HopRow(row);

    HopRowCoder hopRowCoder = new HopRowCoder();

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    hopRowCoder.encode(hopRow, out);
    out.flush();
    out.close();

    // Re-inflate
    //
    ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
    HopRow decoded = hopRowCoder.decode(in);

    assertEquals(row[0], decoded.getRow()[0]);
    assertEquals(row[1], decoded.getRow()[1]);

    GenericRecord verify = (GenericRecord) decoded.getRow()[2];
    assertEquals(schema.toString(true), verify.getSchema().toString(true));
    for (String key : new String[] {"id", "sysdate", "num", "int", "str", "uuid"}) {
      assertTrue(genericRecord.hasField(key));
      assertTrue(verify.hasField(key));
      assertEquals(genericRecord.get(key), verify.get(key));
    }
  }

  @Test
  void testEncodeDecodeBinary() throws IOException {
    // Longer than 255 bytes so a length written as a single byte can't pass by accident
    byte[] binary = new byte[300];
    for (int i = 0; i < binary.length; i++) {
      binary[i] = (byte) i;
    }
    HopRow row1 = new HopRow(new Object[] {"before", binary, new byte[0], "after", 42L});

    hopRowCoder.encode(row1, outputStream);
    HopRow row1d = hopRowCoder.decode(new ByteArrayInputStream(outputStream.toByteArray()));

    Object[] decoded = row1d.getRow();
    assertEquals(5, row1d.length());
    assertEquals("before", decoded[0]);
    assertArrayEquals(binary, (byte[]) decoded[1]);
    assertArrayEquals(new byte[0], (byte[]) decoded[2]);
    assertEquals("after", decoded[3]);
    assertEquals(42L, decoded[4]);
  }

  @Test
  void testEncodeDecodeInet() throws IOException {
    InetAddress ipv4 = InetAddress.getByAddress("host4", new byte[] {10, 0, 0, 1});
    InetAddress ipv6 =
        InetAddress.getByAddress(
            "host6",
            new byte[] {0x20, 0x01, 0x0d, (byte) 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1});
    HopRow row1 = new HopRow(new Object[] {ipv4, ipv6, "after"});

    hopRowCoder.encode(row1, outputStream);
    HopRow row1d = hopRowCoder.decode(new ByteArrayInputStream(outputStream.toByteArray()));

    assertEquals(row1, row1d);
    assertEquals("host4", ((InetAddress) row1d.getRow()[0]).getHostName());
    assertEquals("host6", ((InetAddress) row1d.getRow()[1]).getHostName());
  }

  @Test
  void jsonUuidAndVectorValuesRoundTrip() throws IOException {
    JsonNode json = new ObjectMapper().readTree("{\"city\":\"Ghent\",\"zip\":9000,\"tags\":[1,2]}");
    UUID uuid = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
    float[] vector = {0.1f, -2.5f, Float.MAX_VALUE};
    HopRow row = new HopRow(new Object[] {json, uuid, vector, new float[0], "after"});

    hopRowCoder.encode(row, outputStream);
    Object[] decoded =
        hopRowCoder.decode(new ByteArrayInputStream(outputStream.toByteArray())).getRow();

    assertEquals(json, decoded[0]);
    assertEquals(uuid, decoded[1]);
    assertArrayEquals(vector, (float[]) decoded[2]);
    assertArrayEquals(new float[0], (float[]) decoded[3]);
    assertEquals("after", decoded[4]);
  }
}
