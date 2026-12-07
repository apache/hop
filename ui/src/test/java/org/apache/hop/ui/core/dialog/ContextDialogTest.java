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

package org.apache.hop.ui.core.dialog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.gui.AreaOwner;
import org.apache.hop.core.gui.DPoint;
import org.apache.hop.core.gui.Rectangle;
import org.apache.hop.core.gui.plugin.action.GuiAction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The rule that decides which entry typing a full name selects.
 *
 * <p>Relevance scoring alone put "If null" above "Null if" and "Spark lake table input" above
 * "Table input", so typing a transform's own name and pressing Enter created a different one.
 */
class ContextDialogTest {

  @Test
  @DisplayName("a name equal to the search text is an exact match")
  void matchesTheSameName() {
    assertTrue(ContextDialog.isExactName("Null if", "Null if"));
  }

  @Test
  @DisplayName("case and surrounding space do not matter")
  void ignoresCaseAndSpace() {
    assertTrue(ContextDialog.isExactName("Avro decode", "avro DECODE"));
    assertTrue(ContextDialog.isExactName("  Table input  ", "Table input"));
    assertTrue(ContextDialog.isExactName("Table input", "  Table input  "));
  }

  @Test
  @DisplayName("a name that merely contains the search text is not an exact match")
  void doesNotMatchASubstring() {
    assertFalse(ContextDialog.isExactName("Spark lake table input", "Table input"));
    assertFalse(ContextDialog.isExactName("If null", "Null if"));
  }

  @Test
  @DisplayName("an empty search matches nothing, so the ordinary ranking is left alone")
  void emptySearchMatchesNothing() {
    assertFalse(ContextDialog.isExactName("Table input", ""));
    assertFalse(ContextDialog.isExactName("Table input", "   "));
    assertFalse(ContextDialog.isExactName("Table input", null));
  }

  @Test
  @DisplayName("a missing name matches nothing")
  void nullNameMatchesNothing() {
    assertFalse(ContextDialog.isExactName(null, "Table input"));
  }

  @Test
  @DisplayName("exact match: only names containing the text match, nothing fuzzy")
  void exactMatchScoreIsLiteralOnTheName() {
    assertTrue(ContextDialog.exactMatchScore("Select values", "select") > 0.0);
    assertTrue(ContextDialog.exactMatchScore("Table input", "INPUT") > 0.0);
    assertEquals(0.0, ContextDialog.exactMatchScore("Table input", "select"));
    // A typo is not forgiven
    assertEquals(0.0, ContextDialog.exactMatchScore("Select values", "selct"));
    assertEquals(0.0, ContextDialog.exactMatchScore("Select values", ""));
    assertEquals(0.0, ContextDialog.exactMatchScore("Select values", null));
  }

  @Test
  @DisplayName("exact match ranks equal names over prefixes over substrings")
  void exactMatchScoreRanking() {
    double equal = ContextDialog.exactMatchScore("Table input", "table input");
    double prefix = ContextDialog.exactMatchScore("Table input", "table");
    double substring = ContextDialog.exactMatchScore("Spark lake table input", "table");
    assertTrue(equal > prefix);
    assertTrue(prefix > substring);
    assertTrue(substring > 0.0);
  }

  @Test
  @DisplayName("the information area says why an item matched, except for an obvious name match")
  void describeMatch() {
    assertEquals("", ContextDialog.describeMatch(null));
    assertEquals(
        "",
        ContextDialog.describeMatch(
            new GuiAction.Match(0.97, GuiAction.MatchSource.NAME, "Select values")));
    assertEquals(
        "Matched on: keyword select\n",
        ContextDialog.describeMatch(
            new GuiAction.Match(0.78, GuiAction.MatchSource.KEYWORD, "select")));
    assertEquals(
        "Matched on: description\n",
        ContextDialog.describeMatch(
            new GuiAction.Match(0.8, GuiAction.MatchSource.DESCRIPTION, "Some\nlong text")));
  }

  @Test
  @DisplayName("arrow keys move to the nearest item, also when two are less than a pixel apart")
  void closestAreaComparesFractionalDistances() {
    Rectangle current = new Rectangle(0, 0, 10, 10); // centre 5,5
    AreaOwner diagonal = area(1, 1); // centre 6,6: 1.41 away
    AreaOwner beside = area(1, 0); // centre 6,5: 1.0 away
    AreaOwner far = area(40, 40);

    // Truncating the difference to an int made 1.41 and 1.0 equal, so the first one won.
    assertSame(beside, ContextDialog.closestArea(current, List.of(diagonal, beside, far)));
    assertSame(beside, ContextDialog.closestArea(current, List.of(far, beside, diagonal)));
    assertNull(ContextDialog.closestArea(current, List.of()));
  }

  private static AreaOwner area(int x, int y) {
    return new AreaOwner(
        AreaOwner.AreaType.CUSTOM, x, y, 10, 10, new DPoint(0, 0), null, "item " + x + "," + y);
  }
}
