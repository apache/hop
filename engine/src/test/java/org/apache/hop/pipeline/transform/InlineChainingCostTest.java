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

package org.apache.hop.pipeline.transform;

import static org.apache.hop.pipeline.transform.InlineChainingCost.HEAVY;
import static org.apache.hop.pipeline.transform.InlineChainingCost.LIGHT;
import static org.apache.hop.pipeline.transform.InlineChainingCost.MODERATE;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class InlineChainingCostTest {
  @Test
  void moderateBudgetUsesPhysicalLanesAndExactFractions() {
    assertTrue(LIGHT.allowsAutomatic(1, 16, 0));
    assertFalse(MODERATE.allowsAutomatic(7, 16, 0));
    assertTrue(MODERATE.allowsAutomatic(8, 16, 0));
    assertFalse(MODERATE.allowsAutomatic(8, 16, 1));
    assertFalse(MODERATE.allowsAutomatic(11, 16, 1));
    assertTrue(MODERATE.allowsAutomatic(12, 16, 2));
    assertFalse(MODERATE.allowsAutomatic(2, 3, 1));
    assertTrue(MODERATE.allowsAutomatic(1, 1, 3));
    assertFalse(HEAVY.allowsAutomatic(32, 16, 0));
  }
}
