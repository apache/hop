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

package org.apache.hop.spark.pipeline.handler;

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertInputsLeftToHop;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.assertSameRowsFromInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.benchInputs;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.Condition;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.joinrows.JoinRowsMeta;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Join rows gives the combinations of the local engine, with and without a condition, main row by
 * main row.
 */
class SparkJoinRowsHandlerTest {

  private static final StructType INPUT =
      new StructType().add("id", DataTypes.LongType, true).add("name", DataTypes.StringType, true);
  private static final StructType DAYS = new StructType().add("day", DataTypes.TimestampType, true);

  private static PipelineMeta join(String main, Condition condition, TransformMeta... sources) {
    JoinRowsMeta meta = new JoinRowsMeta();
    meta.setDefault();
    meta.setDirectory(System.getProperty("java.io.tmpdir"));
    meta.setMainTransformName(main);
    if (condition != null) {
      meta.setCondition(condition);
    }
    return pipeline(List.of(sources), transform("join", "JoinRows", meta));
  }

  private static TransformMeta source(String name) {
    return injector(name, "id", "Integer", "name", "String");
  }

  private static Dataset<Row> input(String name, long n) throws Exception {
    return rows(
        INPUT, n, 3, i -> new Object[] {i % 7 == 6 ? null : i, i % 5 == 0 ? null : name + " " + i});
  }

  private static Dataset<Row> days(long n) throws Exception {
    return rows(DAYS, n, 2, i -> new Object[] {SparkAppendHandlerTest.micros(i)});
  }

  @Test
  void twoInputs() throws Exception {
    assertSameRowsFromInputs(
        join("a", null, source("a"), source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("a", input("a", 25), "b", input("b", 9)),
        true);
  }

  /** The fields of the main input come first, then those of the others in the order of the hops. */
  @Test
  void threeInputsWithOtherFieldsAndTheMainOneInTheMiddle() throws Exception {
    assertSameRowsFromInputs(
        join("b", null, injector("days", "day", "Date"), source("b"), source("c")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("days", days(3), "b", input("b", 9), "c", input("c", 4)),
        true);
  }

  @Test
  void withoutAMainInputTheFirstHopIsIt() throws Exception {
    assertSameRowsFromInputs(
        join(null, null, injector("days", "day", "Date"), source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("days", days(5), "b", input("b", 4)),
        true);
  }

  @Test
  void oneInput() throws Exception {
    for (String main : new String[] {null, "a"}) {
      assertSameRowsFromInputs(
          join(
              main,
              new Condition(
                  "id", Condition.Function.LARGER, null, new ValueMetaAndData("constant", 3L)),
              source("a")),
          "join",
          new SparkJoinRowsHandler(),
          Map.of("a", input("a", 25)),
          true);
    }
  }

  @Test
  void anInputWithoutRowsGivesNoRows() throws Exception {
    for (String empty : List.of("a", "b")) {
      String other = "a".equals(empty) ? "b" : "a";
      assertSameRowsFromInputs(
          join("a", null, source("a"), source("b")),
          "join",
          new SparkJoinRowsHandler(),
          Map.of(empty, rows(INPUT, 0, 2, i -> null), other, input(other, 5)),
          true);
    }
  }

  @Test
  void aConditionOnFieldsOfTheSameName() throws Exception {
    assertSameRowsFromInputs(
        join(
            "b",
            new Condition("ID", Condition.Function.SMALLER, "id_1", null),
            source("a"),
            source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("a", input("a", 25), "b", input("b", 12)),
        true);
  }

  /** Hop's null equals a null. Spark makes a join on the value of it, without a fixed order. */
  @Test
  void aConditionWithTheEqualValuesOfTwoInputs() throws Exception {
    assertSameRowsFromInputs(
        join(
            "a",
            new Condition("id", Condition.Function.EQUAL, "id_1", null),
            source("a"),
            source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("a", input("a", 25), "b", input("b", 25)),
        false);
  }

  /** An Integer compared with a String: Hop's own evaluation as a Spark function. */
  @Test
  void aConditionThatNeedsHopsConversion() throws Exception {
    StructType text = new StructType().add("text", DataTypes.StringType, true);
    Condition condition = new Condition();
    condition.addCondition(new Condition("id", Condition.Function.EQUAL, "text", null));
    Condition or =
        new Condition(
            "name", Condition.Function.LIKE, null, new ValueMetaAndData("constant", "%2%"));
    or.setOperator(Condition.Operator.OR);
    condition.addCondition(or);
    assertSameRowsFromInputs(
        join("a", condition, source("a"), injector("b", "text", "String")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of(
            "a", input("a", 25),
            "b", rows(text, 12, 2, i -> new Object[] {i == 3 ? null : "" + i})),
        true);
  }

  /** Hop compares the trimmed Strings of a field with a trim type, for example from a text file. */
  @Test
  void aConditionOnTrimmedFields() throws Exception {
    StructType text = new StructType().add("text", DataTypes.StringType, true);
    String[] left = {"a", " a", "a ", "b", " b ", "  ", null};
    String[] right = {"b", "a", "c", "  a", null};
    Consumer<IRowMeta> trim =
        fields -> fields.getValueMeta(0).setTrimType(IValueMeta.TRIM_TYPE_BOTH);
    for (Condition.Function function :
        List.of(Condition.Function.EQUAL, Condition.Function.SMALLER)) {
      assertSameRowsFromInputs(
          join(
              "a",
              new Condition("text", function, "text_1", null),
              injector("a", trim, "text", "String"),
              injector("b", "text", "String")),
          "join",
          new SparkJoinRowsHandler(),
          Map.of(
              "a", rows(text, left.length, 3, i -> new Object[] {left[(int) i]}),
              "b", rows(text, right.length, 2, i -> new Object[] {right[(int) i]})),
          true);
    }
  }

  /** The field comes from a Sort rows with a collator, which sets how it compares. */
  @Test
  void aConditionWithCompareRulesLeftToHop() throws Exception {
    Consumer<IRowMeta> collator = fields -> fields.getValueMeta(1).setCollatorDisabled(false);
    assertInputsLeftToHop(
        join(
            "a",
            new Condition("name", Condition.Function.SMALLER, "name_1", null),
            injector("a", collator, "id", "Integer", "name", "String"),
            source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of("a", input("a", 12), "b", input("B", 12)),
        false);
  }

  @Test
  void benchmark() throws Exception {
    benchInputs(
        "Join rows",
        join(
            "a",
            new Condition("id", Condition.Function.SMALLER, "id_1", null),
            source("a"),
            source("b")),
        "join",
        new SparkJoinRowsHandler(),
        Map.of(
            "a", input("a", NativeTransformHarness.benchmarking() ? 1_000_000 : 1),
            "b", input("b", 20)));
  }
}
