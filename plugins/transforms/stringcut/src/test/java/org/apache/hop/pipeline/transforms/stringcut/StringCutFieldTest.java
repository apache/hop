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

package org.apache.hop.pipeline.transforms.stringcut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.HashSet;
import java.util.List;
import org.junit.jupiter.api.Test;

class StringCutFieldTest {

  @Test
  void equalFieldsHashAlike() {
    StringCutField first = new StringCutField("name", "short", "0", "3");
    StringCutField second = new StringCutField("name", "short", "0", "3");

    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    assertEquals(1, new HashSet<>(List.of(first, second)).size());
  }

  @Test
  void theOutputFieldIsPartOfTheField() {
    // Cutting the same input into two output fields is two different fields.
    assertNotEquals(
        new StringCutField("name", "first3", "0", "3"),
        new StringCutField("name", "other3", "0", "3"));
  }
}
