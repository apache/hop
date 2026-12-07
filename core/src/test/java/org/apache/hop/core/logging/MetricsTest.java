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

package org.apache.hop.core.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.hop.core.metrics.MetricsSnapshotType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class MetricsTest {

  private final Locale defaultLocale = Locale.getDefault();

  @AfterEach
  void restoreLocale() {
    Locale.setDefault(defaultLocale);
  }

  @Test
  void metricsWithTheSameCodeInAnotherCaseAreEqualAndHashAlike() {
    Metrics upper = new Metrics(MetricsSnapshotType.START, "PIPELINE_INIT", "Init");
    Metrics lower = new Metrics(MetricsSnapshotType.STOP, "pipeline_init", "Other description");

    assertEquals(upper, lower);
    assertEquals(upper.hashCode(), lower.hashCode());
    Set<Metrics> set = new HashSet<>(List.of(upper, lower));
    assertEquals(1, set.size());
  }

  @Test
  void theHashDoesNotDependOnTheDefaultLocale() {
    Metrics metrics = new Metrics(MetricsSnapshotType.START, "INIT", "Init");
    int hash = metrics.hashCode();

    // In Turkish, "I".toLowerCase() is a dotless i.
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));

    assertEquals(hash, new Metrics(MetricsSnapshotType.START, "init", "Init").hashCode());
  }

  @Test
  void differentCodesAreNotEqual() {
    assertNotEquals(
        new Metrics(MetricsSnapshotType.START, "A", "x"),
        new Metrics(MetricsSnapshotType.START, "B", "x"));
  }
}
