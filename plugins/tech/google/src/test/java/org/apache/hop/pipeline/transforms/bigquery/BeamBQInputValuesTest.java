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

package org.apache.hop.pipeline.transforms.bigquery;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** #10097: the values of the BigQuery client in the shape {@link BQValues} reads. */
class BeamBQInputValuesTest {

  private static FieldValue primitive(String value) {
    return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
  }

  @Test
  void aTimestampIsAnInstantWithItsMicroseconds() {
    Field field = Field.of("ts", LegacySQLTypeName.TIMESTAMP);
    assertEquals(
        Instant.parse("2026-12-01T07:00:00.123456Z"),
        BeamBQInput.toJsonValue(primitive("1796108400.123456"), field));
  }

  @Test
  void bytesAreBytesAndTheRestIsText() {
    byte[] bytes = {1, 2, 3};
    assertArrayEquals(
        bytes,
        (byte[])
            BeamBQInput.toJsonValue(
                primitive(Base64.getEncoder().encodeToString(bytes)),
                Field.of("b", LegacySQLTypeName.BYTES)));
    assertEquals(
        "2026-12-01T08:00:00",
        BeamBQInput.toJsonValue(
            primitive("2026-12-01T08:00:00"), Field.of("dt", LegacySQLTypeName.DATETIME)));
    assertNull(BeamBQInput.toJsonValue(primitive(null), Field.of("s", LegacySQLTypeName.STRING)));
  }

  @Test
  void aRecordWithARepeatedTimestampBecomesMapsAndLists() {
    Field tags =
        Field.newBuilder("tags", LegacySQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
    Field seen =
        Field.newBuilder("seen", LegacySQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build();
    Field record = Field.of("info", LegacySQLTypeName.RECORD, tags, seen);
    FieldValue value =
        FieldValue.of(
            FieldValue.Attribute.RECORD,
            FieldValueList.of(
                List.of(
                    FieldValue.of(FieldValue.Attribute.REPEATED, List.of(primitive("a"))),
                    FieldValue.of(
                        FieldValue.Attribute.REPEATED, List.of(primitive("1796108400"))))));
    assertEquals(
        Map.of("tags", List.of("a"), "seen", List.of("2026-12-01 07:00:00.000000 UTC")),
        BeamBQInput.toJsonValue(value, record));
  }
}
