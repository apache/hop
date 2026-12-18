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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.templates.model.HopVersionRange;
import org.junit.jupiter.api.Test;

class HopVersionsTest {

  private static HopVersionRange range(String min, String max) {
    HopVersionRange range = new HopVersionRange();
    range.setMin(min);
    range.setMax(max);
    return range;
  }

  @Test
  void comparesNumerically() {
    assertTrue(HopVersions.compare("2.10.0", "2.9.0") > 0);
    assertEquals(0, HopVersions.compare("2.20", "2.20.0"));
    assertTrue(HopVersions.compare("2.21.0-SNAPSHOT", "2.21.0") < 0);
    assertTrue(HopVersions.compare("2.21.0-rc1", "2.21.0-rc2") < 0);
  }

  @Test
  void aDevelopmentBuildCountsAsItsRelease() {
    assertTrue(HopVersions.fits("2.21.0-SNAPSHOT", range("2.21.0", null)));
    assertTrue(HopVersions.fits("2.21.0-SNAPSHOT", range(null, "2.21.0")));
  }

  @Test
  void checksBothBounds() {
    assertFalse(HopVersions.fits("2.19.0", range("2.20.0", null)));
    assertFalse(HopVersions.fits("2.22.0", range("2.20.0", "2.21.9")));
    assertTrue(HopVersions.fits("2.21.3", range("2.20.0", "2.21.9")));
  }

  @Test
  void unknownVersionsAndMissingRangesFit() {
    assertTrue(HopVersions.fits(null, range("9.0.0", null)));
    assertTrue(HopVersions.fits("2.21.0", null));
    assertTrue(HopVersions.fits("2.21.0", range("", "")));
  }
}
