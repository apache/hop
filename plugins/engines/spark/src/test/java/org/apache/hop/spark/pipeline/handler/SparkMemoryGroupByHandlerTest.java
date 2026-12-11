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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertReadsOnce;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.runAll;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;

import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.GGroup;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta.GroupType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Memory group by gives Hop's rows for no input, with and without "always give back a row", and
 * reads its input once.
 */
class SparkMemoryGroupByHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("category", DataTypes.StringType, true)
          .add("amount", DataTypes.LongType, true);

  private static Object[] row(long i) {
    return new Object[] {"c" + (i % 3), i};
  }

  private static PipelineMeta group(boolean groupField, boolean oneRow) {
    MemoryGroupByMeta meta = new MemoryGroupByMeta();
    if (groupField) {
      meta.getGroups().add(new GGroup("category"));
    }
    meta.getAggregates().add(new GAggregate("n", "amount", GroupType.CountAll, null));
    meta.getAggregates().add(new GAggregate("total", "amount", GroupType.Sum, null));
    meta.setAlwaysGivingBackOneRow(oneRow);
    return pipeline(
        injector("src", "category", "String", "amount", "Integer"),
        transform("group", "MemoryGroupBy", meta));
  }

  @Test
  void noInputAsHop() throws Exception {
    for (boolean groupField : new boolean[] {false, true}) {
      for (boolean oneRow : new boolean[] {false, true}) {
        assertSameRows(
            group(groupField, oneRow),
            "group",
            new SparkMemoryGroupByHandler(),
            rows(INPUT, 0, 1, SparkMemoryGroupByHandlerTest::row));
      }
    }
  }

  /** Finding out whether there were rows doesn't run the transforms before this one again. */
  @Test
  void readsItsInputOnce() throws Exception {
    for (boolean groupField : new boolean[] {false, true}) {
      for (boolean oneRow : new boolean[] {false, true}) {
        assertReadsOnce(
            "group field " + groupField + ", always one row " + oneRow,
            rows(INPUT, 1000, 4, SparkMemoryGroupByHandlerTest::row),
            input ->
                runAll(
                    group(groupField, oneRow),
                    "group",
                    new SparkMemoryGroupByHandler(),
                    input,
                    new Variables()));
      }
    }
  }

  @Test
  void rowsWithoutAGroupFieldAsHop() throws Exception {
    for (boolean oneRow : new boolean[] {false, true}) {
      assertSameRows(
          group(false, oneRow),
          "group",
          new SparkMemoryGroupByHandler(),
          rows(INPUT, 10, 1, SparkMemoryGroupByHandlerTest::row));
    }
  }
}
