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

package org.apache.hop.staticschema.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SchemaDefinitionMappingTest {

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static IRowMeta queryColumns() {
    IRowMeta actual = new RowMeta();
    actual.addValueMeta(new ValueMetaInteger("ID"));
    actual.addValueMeta(new ValueMetaString("NAME"));
    actual.addValueMeta(new ValueMetaString("EMAIL"));
    return actual;
  }

  @Test
  void columnsArePutInTheOrderOfTheDefinitionAndUndeclaredOnesAreLeftOut() throws Exception {
    IRowMeta declared = new RowMeta();
    declared.addValueMeta(new ValueMetaString("name"));
    declared.addValueMeta(new ValueMetaInteger("id"));

    SchemaDefinitionMapping mapping =
        SchemaDefinitionMapping.of("customers", declared, queryColumns());

    assertEquals(2, mapping.size());
    assertArrayEquals(
        new Object[] {"Ann", 1L}, mapping.map(new Object[] {1L, "Ann", "ann@example.com"}));
  }

  @Test
  void aValueOfAnotherTypeIsConvertedAndNullStaysNull() throws Exception {
    IRowMeta declared = new RowMeta();
    declared.addValueMeta(new ValueMetaNumber("ID"));
    declared.addValueMeta(new ValueMetaString("EMAIL"));

    SchemaDefinitionMapping mapping =
        SchemaDefinitionMapping.of("customers", declared, queryColumns());

    assertArrayEquals(new Object[] {1.0, null}, mapping.map(new Object[] {1L, "Ann", null}));
  }

  @Test
  void aMissingColumnNamesTheFieldAndTheDefinition() {
    IRowMeta declared = new RowMeta();
    declared.addValueMeta(new ValueMetaString("PHONE"));

    HopException e =
        assertThrows(
            HopException.class,
            () -> SchemaDefinitionMapping.of("customers", declared, queryColumns()));

    assertTrue(
        e.getMessage()
            .contains("Field PHONE of schema definition customers is not in the query result"),
        e.getMessage());
  }

  @Test
  void aValueThatCanNotBeConvertedNamesTheFieldAndTheDefinition() throws Exception {
    IRowMeta declared = new RowMeta();
    declared.addValueMeta(new ValueMetaInteger("NAME"));

    SchemaDefinitionMapping mapping =
        SchemaDefinitionMapping.of("customers", declared, queryColumns());

    HopException e =
        assertThrows(HopException.class, () -> mapping.map(new Object[] {1L, "Ann", null}));
    assertTrue(
        e.getMessage()
            .contains("Field NAME of schema definition customers: can't convert String to Integer"),
        e.getMessage());
  }
}
