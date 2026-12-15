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

package org.apache.hop.spark.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.spark.pipeline.handler.NativeTransformHarness;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.Test;

/** The Spark expressions for Hop's value rules give what Hop's value metadata gives. */
class SparkHopColumnsTest {

  /** The column of the values, as Hop's getString gives it. */
  private static void assertReadAsHop(IValueMeta valueMeta, List<String> values) throws Exception {
    List<String> expected = new ArrayList<>();
    for (String value : values) {
      // Null stays null: Hop pads it too, but looks for null before it reads the text
      expected.add(value == null ? null : valueMeta.getString(value));
    }
    Dataset<String> input =
        NativeTransformHarness.spark().createDataset(values, Encoders.STRING()).coalesce(1);
    Dataset<String> read =
        input
            .select(SparkHopColumns.asRead(functions.col("value"), valueMeta))
            .as(Encoders.STRING());
    assertEquals(expected, read.collectAsList(), valueMeta.toStringMeta());
  }

  /** Every character around and inside a value: Hop trims more than the space. */
  @Test
  void trimsTheCharactersHopTrims() throws Exception {
    List<String> values = new ArrayList<>(Arrays.asList(null, "", "a", " ", " \t\r\n\u00a0 "));
    for (char c = 0; c < Character.MAX_VALUE; c++) {
      if (!Character.isSurrogate(c)) {
        values.add(" " + c + "a" + c + "b" + c + " ");
      }
    }
    // A character outside the basic plane, two chars in Java
    values.add(" \ud83d\ude00 ");
    for (int trimType :
        new int[] {
          IValueMeta.TRIM_TYPE_NONE,
          IValueMeta.TRIM_TYPE_LEFT,
          IValueMeta.TRIM_TYPE_RIGHT,
          IValueMeta.TRIM_TYPE_BOTH
        }) {
      IValueMeta valueMeta = new ValueMetaString("s");
      valueMeta.setTrimType(trimType);
      assertReadAsHop(valueMeta, values);
    }
  }

  /** Trimmed first, then padded or cut to the length of the field, counted in Java's chars. */
  @Test
  void padsAndCutsAsHop() throws Exception {
    for (int trimType : new int[] {IValueMeta.TRIM_TYPE_NONE, IValueMeta.TRIM_TYPE_BOTH}) {
      for (int length : new int[] {-1, 3}) {
        IValueMeta valueMeta = new ValueMetaString("s");
        valueMeta.setTrimType(trimType);
        valueMeta.setLength(length);
        valueMeta.setOutputPaddingEnabled(true);
        assertReadAsHop(
            valueMeta,
            Arrays.asList(
                null, "", " ", "a", " a ", "abc", "abcd", "\ud83d\ude00", "\ud83d\ude00bc"));
      }
    }
  }

  @Test
  void otherTypesAsTheyAre() {
    IValueMeta valueMeta = new ValueMetaInteger("n");
    valueMeta.setTrimType(IValueMeta.TRIM_TYPE_BOTH);
    Column column = functions.col("n");
    assertSame(column, SparkHopColumns.asRead(column, valueMeta));
    assertSame(column, SparkHopColumns.sortKey(column, valueMeta, false));
  }
}
