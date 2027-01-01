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

package org.apache.hop.core.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class LineRangesTest {

  @Test
  void numbersAndRanges() {
    LineRanges ranges = LineRanges.parse("3,5..7,10");

    assertEquals(List.of(3L, 5L, 6L, 7L, 10L), lines(ranges));
    assertEquals(10, ranges.last());
  }

  /** As Sample rows does: a part it can't read is not in the sample. */
  @Test
  void otherPartsAreLeftOut() {
    LineRanges ranges = LineRanges.parse("2, 4,a,6..,8..9");

    assertEquals(List.of(2L, 8L, 9L), lines(ranges));
    assertEquals(9, ranges.last());
  }

  @Test
  void overlappingAndReversedRanges() {
    assertEquals(List.of(1L, 2L, 3L, 4L), lines(LineRanges.parse("1..3,2..4")));
    assertEquals(List.of(), lines(LineRanges.parse("9..5")));
  }

  @Test
  void noLines() {
    assertEquals(List.of(), lines(LineRanges.parse(null)));
    assertEquals(0, LineRanges.parse("").last());
  }

  @Test
  void aNumberThatIsTooLargeIsAnError() {
    assertThrows(NumberFormatException.class, () -> LineRanges.parse("99999999999999999999"));
  }

  private static List<Long> lines(LineRanges ranges) {
    return LongStream.rangeClosed(0, 20).filter(ranges::contains).boxed().toList();
  }
}
