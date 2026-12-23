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

package org.apache.hop.core.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class StorageUnitConverterTest {

  private final StorageUnitConverter converter = new StorageUnitConverter();

  @Test
  void aSizeWithAUnitIsCountedInBytes() {
    assertEquals(123L, converter.displaySizeToByteCount("123B"));
    assertEquals(5L * 1024 * 1024, converter.displaySizeToByteCount("5MB"));
    assertEquals(3L * 1024 / 2 * 1024 * 1024, converter.displaySizeToByteCount("1.5GB"));
    assertEquals(2L * 1024, converter.displaySizeToByteCount("2kb"));
  }

  @Test
  void aCommaIsADecimalSeparator() {
    assertEquals(3L * 1024 / 2 * 1024 * 1024, converter.displaySizeToByteCount("1,5gb"));
  }

  @Test
  void theFirstNumberWithAUnitCounts() {
    assertEquals(5L * 1024 * 1024, converter.displaySizeToByteCount("part 12 of 5MB, then 6GB"));
  }

  @Test
  void withoutANumberAndAUnitThereIsNoSize() {
    assertEquals(-1L, converter.displaySizeToByteCount(null));
    assertEquals(-1L, converter.displaySizeToByteCount(""));
    assertEquals(-1L, converter.displaySizeToByteCount("12"));
    assertEquals(-1L, converter.displaySizeToByteCount("5 MB"));
    assertEquals(-1L, converter.displaySizeToByteCount("5TB"));
  }
}
