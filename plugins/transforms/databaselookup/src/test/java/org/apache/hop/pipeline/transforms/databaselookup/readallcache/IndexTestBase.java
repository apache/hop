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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Base class for index cases against the shared data set family [0, 1, 2, 2, 3] (sorted, reverse,
 * shuffled). Subclasses implement assertions for lookups of -1, 0, 1, 2, 3, and 100.
 */
public abstract class IndexTestBase<T extends Index> {

  private static Long[][] toMatrix(long... values) {
    Long[][] result = new Long[values.length][];
    for (int i = 0; i < values.length; i++) {
      result[i] = new Long[] {values[i]};
    }
    return result;
  }

  static Stream<Long[][]> sampleData() {
    return Stream.of(toMatrix(0, 1, 2, 2, 3), toMatrix(3, 2, 2, 1, 0), toMatrix(1, 3, 2, 0, 2));
  }

  /** Retained for subclasses that still reference the old helper. */
  static List<Object[]> createSampleData() {
    return Arrays.asList(
        new Object[] {toMatrix(0, 1, 2, 2, 3)},
        new Object[] {toMatrix(3, 2, 2, 1, 0)},
        new Object[] {toMatrix(1, 3, 2, 0, 2)});
  }

  private final Class<T> clazz;

  Long[][] rows;
  T index;
  SearchingContext context;

  public IndexTestBase(Class<T> clazz) {
    this.clazz = clazz;
  }

  /**
   * @deprecated use {@link #IndexTestBase(Class)}
   */
  @Deprecated
  public IndexTestBase(Class<T> clazz, Long[][] ignoredRows) {
    this(clazz);
  }

  private void prepare(Long[][] sampleRows) throws Exception {
    this.rows = sampleRows;
    index = createIndexInstance(0, new ValueMetaInteger(), sampleRows.length);
    index.performIndexingOf(rows);

    context = new SearchingContext();
    context.init(sampleRows.length);
  }

  T createIndexInstance(int column, IValueMeta meta, int rowsAmount) throws Exception {
    return clazz
        .getDeclaredConstructor(int.class, IValueMeta.class, int.class)
        .newInstance(column, meta, rowsAmount);
  }

  @AfterEach
  void tearDown() {
    index = null;
    context = null;
    rows = null;
  }

  void assertFindsNothing(long value) {
    assertFalse(context.isEmpty());
    index.applyRestrictionsTo(context, new ValueMetaInteger(), value);
    assertTrue(context.isEmpty(), "Expected not to find anything matching " + value);
  }

  void assertFindsCorrectly(long lookupValue, int expectedAmount) {
    assertFalse(context.isEmpty());
    index.applyRestrictionsTo(context, new ValueMetaInteger(), lookupValue);

    assertFalse(context.isEmpty(), "Expected to find something");

    BitSet actual = context.getCandidates();
    int cnt = expectedAmount;
    int lastSetBit = 0;
    while (cnt > 0) {
      lastSetBit = actual.nextSetBit(lastSetBit);
      if (lastSetBit < 0) {
        fail("Expected to find " + expectedAmount + " values, but got: " + actual.toString());
      }

      doAssertMatches(actual, lookupValue, rows[lastSetBit][0]);

      lastSetBit++;
      cnt--;
    }
  }

  abstract void doAssertMatches(BitSet candidates, long lookupValue, long actualValue);

  abstract void assertLookupFor_MinusOne();

  abstract void assertLookupFor_Zero();

  abstract void assertLookupFor_One();

  abstract void assertLookupFor_Two();

  abstract void assertLookupFor_Three();

  abstract void assertLookupFor_Hundred();

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_MinusOne(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_MinusOne();
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_Zero(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_Zero();
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_One(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_One();
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_Two(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_Two();
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_Three(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_Three();
  }

  @ParameterizedTest
  @MethodSource(
      "org.apache.hop.pipeline.transforms.databaselookup.readallcache.IndexTestBase#sampleData")
  void runsLookupFor_Hundred(Long[][] sampleRows) throws Exception {
    prepare(sampleRows);
    assertLookupFor_Hundred();
  }
}
