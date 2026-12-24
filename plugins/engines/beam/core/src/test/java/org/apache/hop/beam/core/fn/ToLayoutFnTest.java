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

package org.apache.hop.beam.core.fn;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.Test;

class ToLayoutFnTest {

  private static IRowMeta layout(String... names) {
    RowMeta rowMeta = new RowMeta();
    for (String name : names) {
      rowMeta.addValueMeta(
          name.startsWith("n") ? new ValueMetaInteger(name) : new ValueMetaString(name));
    }
    return rowMeta;
  }

  @Test
  void rowsThatStartWithTheFieldsNeedNoMapping() {
    assertFalse(ToLayoutFn.needsMapping(layout("a", "n1", "x"), layout("a", "n1")));
    assertFalse(ToLayoutFn.needsMapping(layout("a", "n1"), layout("a", "n1")));
  }

  @Test
  void fewerFieldsNeedMapping() {
    assertTrue(ToLayoutFn.needsMapping(layout("a"), layout("a", "n1")));
  }

  @Test
  void otherNamesOrTypesNeedMapping() {
    assertTrue(ToLayoutFn.needsMapping(layout("n1", "a"), layout("a", "n1")));
    assertTrue(ToLayoutFn.needsMapping(layout("a", "b"), layout("a", "n1")));
  }
}
