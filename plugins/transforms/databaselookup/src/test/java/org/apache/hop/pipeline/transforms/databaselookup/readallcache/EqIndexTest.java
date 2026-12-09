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

package org.apache.hop.pipeline.transforms.databaselookup.readallcache;

import static org.junit.jupiter.api.Assertions.fail;

import java.util.BitSet;
import java.util.List;

class EqIndexTest extends IndexTestBase<EqIndex> {

  static List<Object[]> createSampleData() {
    return IndexTestBase.createSampleData();
  }

  public EqIndexTest() {
    super(EqIndex.class, null);
  }

  @Override
  void doAssertMatches(BitSet candidates, long lookupValue, long actualValue) {
    if (lookupValue != actualValue) {
      fail(
          String.format(
              "Expected to find [%d] among %s, but got [%d]",
              lookupValue, candidates, actualValue));
    }
  }

  @Override
  public void assertLookupFor_MinusOne() {
    assertFindsNothing(-1);
  }

  @Override
  public void assertLookupFor_Zero() {
    assertFindsCorrectly(0, 1);
  }

  @Override
  public void assertLookupFor_One() {
    assertFindsCorrectly(1, 1);
  }

  @Override
  public void assertLookupFor_Two() {
    assertFindsCorrectly(2, 2);
  }

  @Override
  public void assertLookupFor_Three() {
    assertFindsCorrectly(3, 1);
  }

  @Override
  public void assertLookupFor_Hundred() {
    assertFindsNothing(100);
  }
}
