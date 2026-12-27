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
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class InlineRegexCostTest {
  @Test
  void estimatesDotsAndSmallAlternationsAsLight() {
    assertEquals(LIGHT, InlineRegexCost.estimate("a.b"));
    assertEquals(LIGHT, InlineRegexCost.estimate("^(foo|bar|baz).*"));
  }

  @Test
  void estimatesSeveralRepetitionsAsModerateAndComplexGroupsAsHeavy() {
    assertEquals(MODERATE, InlineRegexCost.estimate("a*b+c?d{1,2}"));
    assertEquals(HEAVY, InlineRegexCost.estimate("((a+)+)+$"));
    assertEquals(HEAVY, InlineRegexCost.estimate("(ab|a){2,}"));
    assertEquals(HEAVY, InlineRegexCost.estimate("(a)\\1"));
  }

  @Test
  void ignoresOperatorsInEscapesQuotedLiteralsAndCharacterClasses() {
    assertEquals(LIGHT, InlineRegexCost.estimate("\\(\\(x\\+\\|\\?\\*\\)\\)"));
    assertEquals(LIGHT, InlineRegexCost.estimate("\\Q((x+|?*))\\E"));
    assertEquals(LIGHT, InlineRegexCost.estimate("[]()|?*+]{1,3}"));
    assertEquals(LIGHT, InlineRegexCost.estimate("[a-z&&[^()|?*+]]+"));
    assertEquals(HEAVY, InlineRegexCost.estimate("[a-z&&[^()|?*+]]((x+)+)"));
  }
}
