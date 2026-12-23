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
package org.apache.hop.execution;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Date;
import org.junit.jupiter.api.Test;

class LastPeriodTest {

  private static final ZoneId BRUSSELS = ZoneId.of("Europe/Brussels");

  @Test
  void minutesAcrossTheChangeToSummerTimeAreRealMinutes() {
    // At 01:00 UTC on 29 March 2026 the clocks in Brussels jump from 02:00 to 03:00
    Instant now = Instant.parse("2026-03-29T01:02:00Z"); // 03:02 local time
    Date fourMinutesAgo = Date.from(Instant.parse("2026-03-29T00:58:00Z")); // 01:58 local time

    assertTrue(LastPeriod.FIVE_MINUTES.matches(fourMinutesAgo, now, BRUSSELS));
  }

  @Test
  void hoursAcrossTheChangeToWinterTimeAreRealHours() {
    // At 01:00 UTC on 25 October 2026 the clocks in Brussels go back from 03:00 to 02:00
    Instant now = Instant.parse("2026-10-25T01:30:00Z"); // 02:30 local time, the second time
    Date twoHoursAgo = Date.from(Instant.parse("2026-10-24T23:20:00Z")); // 01:20 local time

    assertFalse(LastPeriod.ONE_HOUR.matches(twoHoursAgo, now, BRUSSELS));
  }

  @Test
  void monthsCountTheYearsToo() {
    Instant now = Instant.parse("2026-12-15T12:00:00Z");
    Date thirteenMonthsAgo =
        Date.from(ZonedDateTime.ofInstant(now, BRUSSELS).minusMonths(13).toInstant());
    Date threeWeeksAgo =
        Date.from(ZonedDateTime.ofInstant(now, BRUSSELS).minusWeeks(3).toInstant());

    assertFalse(LastPeriod.ONE_MONTH.matches(thirteenMonthsAgo, now, BRUSSELS));
    assertTrue(LastPeriod.ONE_MONTH.matches(threeWeeksAgo, now, BRUSSELS));
  }
}
