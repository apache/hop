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

package org.apache.hop.core.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TextFileInputFieldTest {

  @Test
  void fieldsSortByPositionAtTheExtremes() {
    TextFileInputField unset = new TextFileInputField("unset", -1, -1);
    TextFileInputField far = new TextFileInputField("far", Integer.MAX_VALUE, 1);
    TextFileInputField lowest = new TextFileInputField("lowest", Integer.MIN_VALUE, 1);

    // Subtracting the positions overflows for these pairs and gives the wrong sign.
    assertTrue(far.compareTo(unset) > 0);
    assertTrue(unset.compareTo(far) < 0);
    assertTrue(lowest.compareTo(far) < 0);
    assertTrue(far.compare(lowest) > 0);
    assertEquals(0, far.compareTo(new TextFileInputField("other", Integer.MAX_VALUE, 5)));

    List<TextFileInputField> fields = new ArrayList<>(List.of(far, unset, lowest));
    Collections.sort(fields);
    assertEquals(List.of(lowest, unset, far), fields);
  }

  @Test
  void equalFieldsHaveEqualHashCodes() {
    TextFileInputField first = new TextFileInputField("a", 10, 3);
    TextFileInputField samePosition = new TextFileInputField("b", 10, 7);

    assertEquals(first, samePosition);
    assertEquals(first.hashCode(), samePosition.hashCode());
    Set<TextFileInputField> set = new HashSet<>(List.of(first, samePosition));
    assertEquals(1, set.size());
  }

  @Test
  void equalsRejectsOtherTypesAndNull() {
    TextFileInputField field = new TextFileInputField("a", 10, 3);

    assertFalse(field.equals(null));
    assertNotEquals("a", field);
    assertNotEquals(new TextFileInputField("a", 11, 3), field);
  }
}
