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
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.junit.TrimWitness;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** How a String field trims by its trim type when it is read or converted. Issue #2836. */
class ValueMetaTrimTypeTest {

  private static final TrimWitness WITNESS = TrimWitness.ALL;

  @ParameterizedTest
  @ValueSource(
      ints = {
        IValueMeta.TRIM_TYPE_NONE,
        IValueMeta.TRIM_TYPE_LEFT,
        IValueMeta.TRIM_TYPE_RIGHT,
        IValueMeta.TRIM_TYPE_BOTH,
        -1,
        4
      })
  void getStringTrimsByTrimType(int trimType) throws Exception {
    ValueMetaString meta = new ValueMetaString("s");
    meta.setTrimType(trimType);

    assertEquals(WITNESS.trimmed(trimType), meta.getString(WITNESS.value()));
    assertNull(meta.getString(null));
  }

  @ParameterizedTest
  @ValueSource(
      ints = {
        IValueMeta.TRIM_TYPE_NONE,
        IValueMeta.TRIM_TYPE_LEFT,
        IValueMeta.TRIM_TYPE_RIGHT,
        IValueMeta.TRIM_TYPE_BOTH
      })
  void getStringOfIndexedStorageTrimsByTrimType(int trimType) throws Exception {
    ValueMetaString meta = new ValueMetaString("s");
    meta.setTrimType(trimType);
    meta.setStorageType(IValueMeta.STORAGE_TYPE_INDEXED);
    meta.setIndex(new Object[] {WITNESS.value()});

    assertEquals(WITNESS.trimmed(trimType), meta.getString(0));
  }

  @ParameterizedTest
  @ValueSource(
      ints = {
        IValueMeta.TRIM_TYPE_NONE,
        IValueMeta.TRIM_TYPE_LEFT,
        IValueMeta.TRIM_TYPE_RIGHT,
        IValueMeta.TRIM_TYPE_BOTH
      })
  void convertDataFromStringTrimsByTrimType(int trimType) throws Exception {
    ValueMetaString meta = new ValueMetaString("s");

    assertEquals(
        WITNESS.trimmed(trimType),
        meta.convertDataFromString(
            WITNESS.value(), new ValueMetaString("in"), null, null, trimType));
  }
}
