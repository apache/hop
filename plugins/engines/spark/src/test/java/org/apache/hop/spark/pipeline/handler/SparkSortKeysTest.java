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

package org.apache.hop.spark.pipeline.handler;

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Spark works out an expression it sorts on again for every comparison: sorting on a trim was five
 * times slower than on a column with the trimmed values.
 */
class SparkSortKeysTest {

  private static final StructType INPUT =
      new StructType().add("s", DataTypes.StringType, true).add("n", DataTypes.LongType, true);

  private static Dataset<Row> input() throws Exception {
    String[] values = {"b", " a", "C", " B"};
    return rows(INPUT, values.length, 1, i -> new Object[] {values[(int) i], i});
  }

  @Test
  void aTrimmedPaddedOrCaselessKeyIsAColumn() throws Exception {
    IValueMeta trimmed = new ValueMetaString("s");
    trimmed.setTrimType(IValueMeta.TRIM_TYPE_BOTH);
    IValueMeta padded = new ValueMetaString("s");
    padded.setLength(3);
    padded.setOutputPaddingEnabled(true);
    SparkSortKeys keys = new SparkSortKeys("key_");
    Column trimmedWithoutCase = keys.key(functions.col("s"), trimmed, false);
    keys.key(functions.col("s"), trimmed, true);
    keys.key(functions.col("s"), padded, true);
    keys.key(functions.col("s"), new ValueMetaString("s"), false);
    Dataset<Row> rows = keys.addTo(input());
    assertArrayEquals(new String[] {"s", "n", "key_0", "key_1", "key_2", "key_3"}, rows.columns());
    Dataset<Row> sorted = keys.dropFrom(rows.orderBy(trimmedWithoutCase, functions.col("n")));
    assertArrayEquals(new String[] {"s", "n"}, sorted.columns());
    assertEquals(
        List.of(" a | 1", "b | 0", " B | 3", "C | 2"),
        NativeTransformHarness.text(sorted.collectAsList()));
  }

  /** A second copy of the value in every row costs more than the test for an empty String. */
  @Test
  void anyOtherKeyIsNoColumn() throws Exception {
    SparkSortKeys keys = new SparkSortKeys("key_");
    keys.key(functions.col("s"), new ValueMetaString("s"));
    keys.key(functions.col("n"), new ValueMetaInteger("n"), false);
    assertArrayEquals(new String[] {"s", "n"}, keys.addTo(input()).columns());
  }
}
