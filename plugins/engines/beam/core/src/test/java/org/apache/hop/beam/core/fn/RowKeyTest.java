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

package org.apache.hop.beam.core.fn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.Test;

class RowKeyTest {

  private static final IRowMeta ROW_META = rowMeta();

  private static IRowMeta rowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("a"));
    rowMeta.addValueMeta(new ValueMetaString("b"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("n"));
    return rowMeta;
  }

  private static String key(boolean ignoreCase, Object... row) throws Exception {
    RowKey rowKey = new RowKey(List.of("a", "b", "n"), ignoreCase ? List.of("a") : List.of());
    rowKey.init(ROW_META);
    return rowKey.text(row);
  }

  @Test
  void valuesDoNotRunTogether() throws Exception {
    assertNotEquals(key(false, "ab", "c", null), key(false, "a", "bc", null));
  }

  @Test
  void aNullAndAnEmptyStringAreOneKey() throws Exception {
    assertEquals(key(false, null, "x", null), key(false, "", "x", null));
  }

  @Test
  void aFieldComparedWithoutCaseIgnoresCase() throws Exception {
    assertEquals(key(true, "Abc", "x", null), key(true, "aBC", "x", null));
    assertNotEquals(key(true, "x", "Abc", null), key(true, "x", "aBC", null));
  }

  @Test
  void equalNumbersAreOneKey() throws Exception {
    assertEquals(
        key(false, "a", "b", new BigDecimal("1.50")), key(false, "a", "b", new BigDecimal("1.5")));
  }

  @Test
  void aNullNumberIsNotZero() throws Exception {
    assertNotEquals(key(false, "a", "b", null), key(false, "a", "b", BigDecimal.ZERO));
  }

  @Test
  void aMissingKeyFieldIsReported() {
    RowKey rowKey = new RowKey(List.of("missing"), List.of());

    assertThrows(HopException.class, () -> rowKey.init(ROW_META));
  }
}
