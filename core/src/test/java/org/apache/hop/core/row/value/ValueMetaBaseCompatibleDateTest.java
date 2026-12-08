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

package org.apache.hop.core.row.value;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.hop.core.row.IValueMeta;
import org.junit.jupiter.api.Test;

/**
 * A date whose conversion metadata has no date format is written in the compatible format. Value
 * metas on different threads do that at the same time, and each must get its own date back.
 */
class ValueMetaBaseCompatibleDateTest {

  @Test
  void aDateWithoutAFormatIsWrittenInTheCompatibleFormat() throws Exception {
    Date date = new Date(1_713_176_430_123L);

    assertEquals(expected(date), withoutDateFormat().getCompatibleString(date));
  }

  @Test
  void valueMetasOnDifferentThreadsKeepTheirOwnDate() throws Exception {
    int threads = 8;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Callable<Integer>> work = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        // Dates years apart, so a mix-up shows in every field.
        Date date = new Date(1_000_000_000_000L + t * 40_000_000_000L + t * 123L);
        String expected = expected(date);
        work.add(
            () -> {
              IValueMeta valueMeta = withoutDateFormat();
              int wrong = 0;
              for (int i = 0; i < 5000; i++) {
                if (!expected.equals(valueMeta.getCompatibleString(date))) {
                  wrong++;
                }
              }
              return wrong;
            });
      }
      int wrong = 0;
      for (Future<Integer> done : pool.invokeAll(work)) {
        wrong += done.get();
      }
      assertEquals(0, wrong, "dates written with another thread's value");
    } finally {
      pool.shutdownNow();
    }
  }

  /** Conversion metadata without a date format: what makes the compatible format the fallback. */
  private static IValueMeta withoutDateFormat() {
    ValueMetaDate valueMeta = new ValueMetaDate("date");
    valueMeta.setConversionMetadata(mock(IValueMeta.class));
    return valueMeta;
  }

  private static String expected(Date date) {
    return new SimpleDateFormat(ValueMetaBase.COMPATIBLE_DATE_FORMAT_PATTERN).format(date);
  }
}
