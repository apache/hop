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

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.junit.TrimWitness;
import org.junit.jupiter.api.Test;

/**
 * Pins the characters the trim of Hop removes, for every char value. Every transform with a "Trim
 * type" option trims with these methods, so a change here changes the results of existing
 * pipelines. Issue #2836.
 */
class ConstTrimCharactersTest {

  private static final int[] TRIM_TYPES = {
    IValueMeta.TRIM_TYPE_NONE,
    IValueMeta.TRIM_TYPE_LEFT,
    IValueMeta.TRIM_TYPE_RIGHT,
    IValueMeta.TRIM_TYPE_BOTH
  };

  @Test
  void isSpaceAcceptsExactlyTheHopSpaces() {
    assertEquals(28, TrimWitness.HOP_SPACES.length());
    for (int i = Character.MIN_VALUE; i <= Character.MAX_VALUE; i++) {
      char c = (char) i;
      assertEquals(TrimWitness.HOP_SPACES.indexOf(c) >= 0, Const.isSpace(c), () -> describe(c));
    }
  }

  @Test
  void trimsEveryCharacterAsIsSpaceSays() {
    for (int i = Character.MIN_VALUE; i <= Character.MAX_VALUE; i++) {
      char c = (char) i;
      String value = c + "x" + c;
      boolean space = TrimWitness.HOP_SPACES.indexOf(c) >= 0;

      assertEquals(space ? "x" + c : value, Const.ltrim(value), () -> "ltrim " + describe(c));
      assertEquals(space ? c + "x" : value, Const.rtrim(value), () -> "rtrim " + describe(c));
      assertEquals(space ? "x" : value, Const.trim(value), () -> "trim " + describe(c));
    }
  }

  @Test
  void trimToTypeTrimsTheWitness() {
    for (TrimWitness witness : new TrimWitness[] {TrimWitness.ALL, TrimWitness.XML}) {
      for (int trimType : TRIM_TYPES) {
        assertEquals(
            witness.trimmed(trimType),
            Const.trimToType(witness.value(), trimType),
            "trim type " + trimType);
      }
    }
  }

  @Test
  void trimToTypeLeavesUnknownTrimTypesAlone() {
    String value = TrimWitness.ALL.value();
    assertEquals(value, Const.trimToType(value, -1));
    assertEquals(value, Const.trimToType(value, 4));
  }

  @Test
  void onlySpacesBecomeEmpty() {
    String spaces = TrimWitness.HOP_SPACES;
    assertEquals("", Const.ltrim(spaces));
    assertEquals("", Const.rtrim(spaces));
    assertEquals("", Const.trim(spaces));
    for (int trimType : TRIM_TYPES) {
      String expected = trimType == IValueMeta.TRIM_TYPE_NONE ? spaces : "";
      assertEquals(expected, Const.trimToType(spaces, trimType));
      assertEquals("", Const.trimToType("", trimType));
    }
  }

  @Test
  void nullStaysNull() {
    assertNull(Const.ltrim(null));
    assertNull(Const.rtrim(null));
    assertNull(Const.trim(null));
    for (int trimType : TRIM_TYPES) {
      assertNull(Const.trimToType(null, trimType));
    }
  }

  private static String describe(char c) {
    return String.format("U+%04X %s", (int) c, Character.getName(c));
  }
}
