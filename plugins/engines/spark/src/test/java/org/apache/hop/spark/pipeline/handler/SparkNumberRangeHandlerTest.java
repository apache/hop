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

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsAndErrors;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.withErrorHop;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.numberrange.NumberRangeMeta;
import org.apache.hop.pipeline.transforms.numberrange.NumberRangeRule;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/** Number range as Spark expressions gives Hop's labels. */
class SparkNumberRangeHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("id", DataTypes.LongType, true)
          .add("amount", DataTypes.DoubleType, true);

  private static PipelineMeta ranges(String field) {
    NumberRangeMeta meta = new NumberRangeMeta();
    meta.setInputField(field);
    meta.setOutputField("range");
    meta.setFallBackValue("other");
    List<NumberRangeRule> rules = new ArrayList<>();
    rules.add(new NumberRangeRule("", "10", "small"));
    rules.add(new NumberRangeRule("5", "20", "middle"));
    rules.add(new NumberRangeRule("20", "", "large"));
    rules.add(new NumberRangeRule("15", "18", null));
    meta.setRules(rules);
    return pipeline(
        injector("src", "id", "Integer", "amount", "Number"),
        transform("range", "NumberRange", meta));
  }

  private static Object[] row(long i) {
    return new Object[] {i % 11 == 0 ? null : i - 5, i % 7 == 0 ? null : (i - 5) * 0.75};
  }

  @Test
  void numbersAndIntegersAsHop() throws Exception {
    assertSameRows(
        ranges("amount"),
        "range",
        new SparkNumberRangeHandler(),
        rows(INPUT, 60, 4, SparkNumberRangeHandlerTest::row));
    assertSameRows(
        ranges("id"),
        "range",
        new SparkNumberRangeHandler(),
        rows(INPUT, 60, 4, SparkNumberRangeHandlerTest::row));
  }

  @Test
  void benchmark() throws Exception {
    bench(
        "Number range",
        ranges("amount"),
        "range",
        new SparkNumberRangeHandler(),
        rows(INPUT, 2_000_000, 4, SparkNumberRangeHandlerTest::row),
        in ->
            in.withColumn(
                "range",
                when(col("amount").lt(10), "small")
                    .when(col("amount").lt(20), "middle")
                    .when(col("amount").geq(20), "large")
                    .otherwise("other")));
  }

  @Test
  void withAnErrorHopNoRowFails() throws Exception {
    assertEquals(
        0L,
        assertSameRowsAndErrors(
            withErrorHop(ranges("amount"), "range"),
            "range",
            new SparkNumberRangeHandler(),
            rows(INPUT, 60, 4, SparkNumberRangeHandlerTest::row)));
  }

  @Test
  void aNaNBoundLeftToHop() throws Exception {
    // Hop never matches it; Spark orders NaN above every number
    NumberRangeMeta meta = new NumberRangeMeta();
    meta.setInputField("amount");
    meta.setOutputField("range");
    meta.setFallBackValue("other");
    meta.getRules().add(new NumberRangeRule("", "NaN", "below"));
    PipelineMeta pipelineMeta =
        pipeline(
            injector("src", "id", "Integer", "amount", "Number"),
            transform("range", "NumberRange", meta));
    assertFalse(
        new SparkNumberRangeHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("range"), new Variables()));
  }
}
