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

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.util.Date;
import lombok.Getter;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

@Getter
public enum LastPeriod implements IEnumHasCodeAndDescription {
  NONE("-"),
  FIVE_MINUTES("< 5m"),
  FIFTEEN_MINUTES("< 15m"),
  THIRTY_MINUTES("< 30m"),
  ONE_HOUR("< 1h"),
  TWO_HOURS("< 2h"),
  FOUR_HOURS("< 4h"),
  SIX_HOURS("< 6h"),
  TWELVE_HOURS("< 12h"),
  ONE_DAY("< 1d"),
  TWO_DAYS("< 2d"),
  FOUR_DAYS("< 4d"),
  ONE_WEEK("< 1w"),
  TWO_WEEKS("< 2w"),
  ONE_MONTH("< 1M"),
  TWO_MONTHS("< 2M"),
  THREE_MONTHS("< 3M"),
  SIX_MONTHS("< 6M"),
  ONE_YEAR("< 1Y"),
  ;
  private final String description;

  private LastPeriod(String description) {
    this.description = description;
  }

  public String getCode() {
    return name();
  }

  public static LastPeriod lookupDescription(String description) {
    for (LastPeriod lastPeriod : values()) {
      // This is a case sensitive equals() to see the difference
      // between Months and minutes.
      //
      if (lastPeriod.description.equals(description)) {
        return lastPeriod;
      }
    }
    return ONE_HOUR;
  }

  public boolean matches(Date date) {
    return matches(date, Instant.now(), ZoneId.systemDefault());
  }

  /**
   * Hours and minutes are measured between instants, so a change to or from daylight saving time
   * does not move an execution in or out of a period. Months and years count calendar dates in the
   * given time zone.
   */
  boolean matches(Date date, Instant now, ZoneId zone) {
    Instant pastTime = date.toInstant();
    Duration elapsed = Duration.between(pastTime, now);
    Period calendar =
        Period.between(LocalDate.ofInstant(pastTime, zone), LocalDate.ofInstant(now, zone));
    return switch (this) {
      case FIVE_MINUTES -> elapsed.toMinutes() <= 5;
      case FIFTEEN_MINUTES -> elapsed.toMinutes() <= 15;
      case THIRTY_MINUTES -> elapsed.toMinutes() <= 30;
      case ONE_HOUR -> elapsed.toHours() <= 1;
      case TWO_HOURS -> elapsed.toHours() <= 2;
      case FOUR_HOURS -> elapsed.toHours() <= 4;
      case SIX_HOURS -> elapsed.toHours() <= 6;
      case TWELVE_HOURS -> elapsed.toHours() <= 12;
      case ONE_DAY -> elapsed.toDays() <= 1;
      case TWO_DAYS -> elapsed.toDays() <= 2;
      case FOUR_DAYS -> elapsed.toDays() <= 4;
      case ONE_WEEK -> elapsed.toDays() <= 7;
      case TWO_WEEKS -> elapsed.toDays() <= 14;
      case ONE_MONTH -> calendar.toTotalMonths() <= 1;
      case TWO_MONTHS -> calendar.toTotalMonths() <= 2;
      case THREE_MONTHS -> calendar.toTotalMonths() <= 3;
      case SIX_MONTHS -> calendar.toTotalMonths() <= 6;
      case ONE_YEAR -> calendar.getYears() <= 1;
      default -> true;
    };
  }

  public LocalDateTime calculateStartDate() {
    LocalDateTime now = LocalDateTime.now(ZoneId.systemDefault());

    return switch (this) {
      case FIVE_MINUTES -> now.minusMinutes(5);
      case FIFTEEN_MINUTES -> now.minusMinutes(15);
      case THIRTY_MINUTES -> now.minusMinutes(30);
      case ONE_HOUR -> now.minusHours(1);
      case TWO_HOURS -> now.minusHours(2);
      case FOUR_HOURS -> now.minusHours(4);
      case SIX_HOURS -> now.minusHours(6);
      case TWELVE_HOURS -> now.minusHours(12);
      case ONE_DAY -> now.minusDays(1);
      case TWO_DAYS -> now.minusDays(2);
      case FOUR_DAYS -> now.minusDays(4);
      case ONE_WEEK -> now.minusDays(7);
      case TWO_WEEKS -> now.minusDays(14);
      case ONE_MONTH -> now.minusMonths(1);
      case TWO_MONTHS -> now.minusMonths(2);
      case THREE_MONTHS -> now.minusMonths(3);
      case SIX_MONTHS -> now.minusMonths(6);
      case ONE_YEAR -> now.minusYears(1);
      default -> LocalDateTime.of(1900, 1, 1, 0, 0);
    };
  }
}
