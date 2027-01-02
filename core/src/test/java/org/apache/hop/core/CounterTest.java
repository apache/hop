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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Test class for counter functionality. */
class CounterTest {
  /** Constructor test 1. */
  @Test
  void testConstructor1() {
    Counter cnt1 = new Counter();
    assertEquals(1L, cnt1.getCounter());
    assertEquals(1L, cnt1.getIncrement());
    assertEquals(0L, cnt1.getMaximum());
    assertEquals(1L, cnt1.getStart());
    assertFalse(cnt1.isLoop());

    Counter cnt2 = new Counter(2L);
    assertEquals(2L, cnt2.getCounter());
    assertEquals(1L, cnt2.getIncrement());
    assertEquals(0L, cnt2.getMaximum());
    assertEquals(2L, cnt2.getStart());
    assertFalse(cnt2.isLoop());

    Counter cnt3 = new Counter(3L, 2L);
    assertEquals(3L, cnt3.getCounter());
    assertEquals(2L, cnt3.getIncrement());
    assertEquals(0L, cnt3.getMaximum());
    assertEquals(3L, cnt3.getStart());
    assertFalse(cnt3.isLoop());

    Counter cnt4 = new Counter(5L, 2L, 20L);
    assertEquals(5L, cnt4.getCounter());
    assertEquals(2L, cnt4.getIncrement());
    assertEquals(20L, cnt4.getMaximum());
    assertEquals(5L, cnt4.getStart());
    assertTrue(cnt4.isLoop());
  }

  /** Test the setting of stuff. */
  @Test
  void testSets() {
    Counter cnt1 = new Counter();
    cnt1.setCounter(5L);
    assertEquals(5L, cnt1.getCounter());

    cnt1.setIncrement(2L);
    assertEquals(2L, cnt1.getIncrement());

    cnt1.setLoop(true);
    assertTrue(cnt1.isLoop());

    cnt1.setMaximum(100L);
    assertEquals(100L, cnt1.getMaximum());
  }

  /** Test next(). */
  @Test
  void testNext() {
    Counter cnt1 = new Counter();
    cnt1.setCounter(2L);
    assertEquals(2L, cnt1.getAndNext());
    assertEquals(3L, cnt1.getAndNext());
    assertEquals(4L, cnt1.getAndNext());
    assertEquals(5L, cnt1.getAndNext());
    assertEquals(6L, cnt1.getAndNext());
    assertEquals(7L, cnt1.getAndNext());
    assertEquals(8L, cnt1.getAndNext());
    assertEquals(9L, cnt1.getAndNext());
    assertEquals(10L, cnt1.getAndNext());

    Counter cnt2 = new Counter();
    cnt2.setCounter(1L);
    cnt2.setIncrement(3L);
    cnt2.setMaximum(10L);
    assertEquals(1L, cnt2.getAndNext());
    assertEquals(4L, cnt2.getAndNext());
    assertEquals(7L, cnt2.getAndNext());
    assertEquals(10L, cnt2.getAndNext());
    assertEquals(13L, cnt2.getAndNext());

    Counter cnt3 = new Counter();
    cnt3.setCounter(1L);
    cnt3.setIncrement(3L);
    cnt3.setMaximum(11L);
    cnt3.setLoop(true);
    assertEquals(1L, cnt3.getAndNext());
    assertEquals(4L, cnt3.getAndNext());
    assertEquals(7L, cnt3.getAndNext());
    assertEquals(10L, cnt3.getAndNext());
    assertEquals(1L, cnt3.getAndNext());
    assertEquals(4L, cnt3.getAndNext());
    assertEquals(7L, cnt3.getAndNext());
    assertEquals(10L, cnt3.getAndNext());
    assertEquals(1L, cnt3.getAndNext());

    cnt3.setCounter(10L);
    assertEquals(10L, cnt3.getAndNext());
  }

  /** The value of row n without counting up to it is what the counter gives the n-th row. */
  @ParameterizedTest
  @CsvSource({
    "1, 1, 999999999",
    "1, 1, 10",
    "10, 5, 27",
    "0, 3, 0",
    "100, -7, 50",
    "100, -7, 200",
    "5, 0, 9",
    "-5, 2, 5",
    "3, 4, 3",
    "1, 20, 10"
  })
  void testValueAt(long start, long increment, long maximum) {
    Counter counter = new Counter(start, increment, maximum);
    long cycle = Counter.cycleLength(start, increment, maximum);
    for (long index = 0; index < 50; index++) {
      assertEquals(
          counter.getAndNext(), Counter.valueAt(start, increment, cycle, index), "row " + index);
    }
  }
}
