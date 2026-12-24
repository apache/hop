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
 *
 */

package org.apache.hop.pipeline;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.Test;

class DeclaredRowLayoutTest {

  private static IRowMeta layout(String... namesAndTypes) {
    RowMeta rowMeta = new RowMeta();
    for (int i = 0; i < namesAndTypes.length; i += 2) {
      String name = namesAndTypes[i];
      switch (namesAndTypes[i + 1]) {
        case "Integer" -> rowMeta.addValueMeta(new ValueMetaInteger(name));
        case "Date" -> rowMeta.addValueMeta(new ValueMetaDate(name));
        case "Timestamp" -> rowMeta.addValueMeta(new ValueMetaTimestamp(name));
        default -> rowMeta.addValueMeta(new ValueMetaString(name));
      }
    }
    return rowMeta;
  }

  private static DeclaredRowLayout declared(boolean typesMustMatch) {
    return new DeclaredRowLayout(
        "t", "'next'", layout("id", "Integer", "name", "String"), typesMustMatch, null);
  }

  @Test
  void theDeclaredLayoutPassesTheRowOn() throws Exception {
    Object[] row = {1L, "a"};
    assertSame(row, declared(true).toDeclared(layout("id", "Integer", "name", "String"), row));
  }

  @Test
  void fieldsAfterTheDeclaredOnesPassTheRowOn() throws Exception {
    Object[] row = {1L, "a", "extra"};
    assertSame(
        row,
        declared(true).toDeclared(layout("id", "Integer", "name", "String", "x", "String"), row));
  }

  @Test
  void fieldsInAnotherOrderAreTakenByName() throws Exception {
    DeclaredRowLayout declared = declared(true);
    IRowMeta written = layout("x", "String", "name", "String", "id", "Integer");

    assertArrayEquals(
        new Object[] {1L, "a"}, declared.toDeclared(written, new Object[] {"x", "a", 1L}));
    assertArrayEquals(
        new Object[] {2L, "b"}, declared.toDeclared(written, new Object[] {"y", "b", 2L}));
  }

  @Test
  void aCopyOfTheWrittenLayoutMapsTheSameWay() throws Exception {
    DeclaredRowLayout declared = declared(true);
    declared.toDeclared(layout("name", "String", "id", "Integer"), new Object[] {"a", 1L});

    assertArrayEquals(
        new Object[] {2L, "b"},
        declared.toDeclared(layout("name", "String", "id", "Integer"), new Object[] {"b", 2L}));
  }

  @Test
  void otherNamesInTheSamePlacesPassTheRowOn() throws Exception {
    Object[] row = {1L, "a"};
    assertSame(row, declared(true).toDeclared(layout("ID_1", "Integer", "label", "String"), row));
  }

  @Test
  void aSubTypeIsReadable() throws Exception {
    DeclaredRowLayout declared =
        new DeclaredRowLayout("t", "'next'", layout("d", "Date"), true, null);
    Object[] row = {new Timestamp(0)};
    assertSame(row, declared.toDeclared(layout("d", "Timestamp"), row));
  }

  @Test
  void aMissingFieldFails() {
    for (boolean typesMustMatch : new boolean[] {true, false}) {
      HopTransformException e =
          assertThrows(
              HopTransformException.class,
              () ->
                  declared(typesMustMatch).toDeclared(layout("id", "Integer"), new Object[] {1L}));
      assertTrue(e.getMessage().contains("[name]"), e.getMessage());
      assertTrue(e.getMessage().contains("Transform 't'"), e.getMessage());
      assertTrue(e.getMessage().contains("where it declares"), e.getMessage());
    }
  }

  @Test
  void aTypeTheNextTransformCannotReadFailsWhenTypesMustMatch() {
    HopTransformException e =
        assertThrows(
            HopTransformException.class,
            () ->
                declared(true)
                    .toDeclared(
                        layout("name", "String", "id", "String", "x", "String"),
                        new Object[] {"a", "1", "x"}));
    assertTrue(e.getMessage().contains("[id]"), e.getMessage());
    assertTrue(e.getMessage().contains("of another type"), e.getMessage());
  }

  @Test
  void anotherTypeIsTakenByNameWhenTheEngineConvertsTypes() throws Exception {
    assertArrayEquals(
        new Object[] {"1", "a"},
        declared(false)
            .toDeclared(
                layout("name", "String", "id", "String", "x", "String"),
                new Object[] {"a", "1", "x"}));
  }

  @Test
  void anotherTypeInTheDeclaredPlacePassesTheRowOnWhenTheEngineConvertsTypes() throws Exception {
    Object[] row = {"1", "a"};
    assertSame(row, declared(false).toDeclared(layout("id", "String", "name", "String"), row));
    assertFalse(
        DeclaredRowLayout.readableAs(new ValueMetaInteger("id"), new ValueMetaString("id")));
  }
}
