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

class GtIndexTest extends IndexTestBase<GtIndex> {

  static List<Object[]> createSampleData() {
    return IndexTestBase.createSampleData();
  }

  public GtIndexTest() {
    super(GtIndex.class, null);
  }

  @Override
  void doAssertMatches(BitSet candidates, long lookupValue, long actualValue) {
    if (!(actualValue > lookupValue)) {
      fail(
          String.format(
              "All found values are expected to be greater than [%d], but got [%d] among %s",
              lookupValue, actualValue, candidates));
    }
  }

  @Override
  public void assertLookupFor_MinusOne() {
    // should be all
    assertFindsCorrectly(-1, 5);
  }

  @Override
  public void assertLookupFor_Zero() {
    // should be [1, 2, 2, 3]
    assertFindsCorrectly(0, 4);
  }

  @Override
  public void assertLookupFor_One() {
    assertFindsCorrectly(1, 3);
  }

  @Override
  public void assertLookupFor_Two() {
    assertFindsCorrectly(2, 1);
  }

  @Override
  public void assertLookupFor_Three() {
    assertFindsNothing(3);
  }

  @Override
  public void assertLookupFor_Hundred() {
    assertFindsNothing(100);
  }
}
