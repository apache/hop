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

package org.apache.hop.core.vectorstore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.UUID;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.Test;

class VectorStoreValuesTest {

  @Test
  void testToFloats() {
    float[] expected = {0.1f, -2f, 3.5f};
    assertArrayEquals(expected, VectorValues.toFloats(expected));
    assertArrayEquals(expected, VectorValues.toFloats(new double[] {0.1, -2, 3.5}));
    assertArrayEquals(expected, VectorValues.toFloats(List.of(0.1, -2, 3.5)));
    assertArrayEquals(expected, VectorValues.toFloats(" [0.1, -2 ,3.5e0] "));
    assertArrayEquals(new float[0], VectorValues.toFloats("[]"));
  }

  @Test
  void testToFloatsRejectsWhatIsNoVector() {
    assertThrows(IllegalArgumentException.class, () -> VectorValues.toFloats("0.1, 0.2"));
    assertThrows(IllegalArgumentException.class, () -> VectorValues.toFloats("[0.1, x]"));
    assertThrows(IllegalArgumentException.class, () -> VectorValues.toFloats("[0.1, NaN]"));
    assertThrows(
        IllegalArgumentException.class,
        () -> VectorValues.toFloats(new float[] {Float.POSITIVE_INFINITY}));
  }

  @Test
  void testIsEmpty() {
    assertTrue(VectorValues.isEmpty(null));
    assertTrue(VectorValues.isEmpty(new float[0]));
    assertTrue(VectorValues.isEmpty("  "));
    assertTrue(VectorValues.isEmpty(" [ ] "));
    assertTrue(VectorValues.isEmpty(List.of()));
    assertFalse(VectorValues.isEmpty("[1]"));
    assertFalse(VectorValues.isEmpty(new float[] {1f}));
  }

  @Test
  void testRecordIds() {
    assertEquals("doc_0", VectorRecordIds.of("doc", 0));
    // Version 5 UUIDs in the Hop namespace, as Python's uuid.uuid5 computes them.
    assertEquals(
        UUID.fromString("f9a28f37-76a0-5897-aa05-0c36dd1474c3"), VectorRecordIds.toUuid("doc_0"));
    assertEquals(
        UUID.fromString("3e61e3b7-121a-50a5-bcfa-1281204be3b5"), VectorRecordIds.toUuid("héllo"));
    String uuid = "6f1d2c3b-4a59-4e87-9d10-2b3c4d5e6f70";
    assertEquals(UUID.fromString(uuid), VectorRecordIds.toUuid(uuid));
    // Not in canonical form: hashed like any other ID.
    assertEquals(5, VectorRecordIds.toUuid(uuid.toUpperCase().replace("-", "")).version());
  }

  @Test
  void testFieldTypes() throws Exception {
    assertEquals(VectorFieldType.STRING, VectorFieldType.of(new ValueMetaString("s")));
    assertEquals(VectorFieldType.INTEGER, VectorFieldType.of(new ValueMetaInteger("i")));
    assertEquals(VectorFieldType.NUMBER, VectorFieldType.of(new ValueMetaNumber("n")));
    assertEquals(VectorFieldType.BOOLEAN, VectorFieldType.of(new ValueMetaBoolean("b")));

    assertEquals(42L, VectorFieldType.INTEGER.toStoredValue(new ValueMetaString("s"), "42"));
    assertEquals(42L, VectorFieldType.INTEGER.fromStoredValue("42"));
    assertEquals(42L, VectorFieldType.INTEGER.fromStoredValue(42));
    assertEquals(1.5, VectorFieldType.NUMBER.fromStoredValue("1.5"));
    assertEquals(Boolean.TRUE, VectorFieldType.BOOLEAN.fromStoredValue("Y"));
    assertEquals(Boolean.TRUE, VectorFieldType.BOOLEAN.fromStoredValue("true"));
    assertEquals(Boolean.FALSE, VectorFieldType.BOOLEAN.fromStoredValue("false"));
    assertEquals("12", VectorFieldType.STRING.fromStoredValue(12L));
  }

  @Test
  void testScores() {
    assertEquals(0.6, VectorDistanceMetric.scoreOfCosineDistance(0.4), 1e-9);
    assertEquals(0.5, VectorDistanceMetric.scoreOfEuclideanDistance(1.0), 1e-9);
    assertEquals(0.5, VectorDistanceMetric.scoreOfSquaredEuclideanDistance(1.0), 1e-9);
    assertEquals(2.0, VectorDistanceMetric.scoreOfNegativeInnerProduct(-2.0), 1e-9);
  }

  @Test
  void testFieldNames() {
    assertTrue(VectorStoreFields.isValidName("Category"));
    assertEquals("category", VectorStoreFields.normalizeName(" Category "));
    assertFalse(VectorStoreFields.isValidName("1st"));
    assertFalse(VectorStoreFields.isValidName("with space"));
    assertTrue(VectorStoreFields.isReserved("ID"));
    assertTrue(VectorStoreFields.isFilterable("document_id"));
    assertFalse(VectorStoreFields.isFilterable("content"));
  }
}
