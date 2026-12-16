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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.bench;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.Condition;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta;
import org.apache.hop.spark.core.HopSparkUtil;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Filter rows as a Spark filter keeps the rows Hop keeps, for every kind of condition. */
class SparkFilterRowsHandlerTest {

  @BeforeAll
  static void initHop() throws Exception {
    // The conditions' constants need Hop's value types
    NativeTransformHarness.spark();
  }

  private static final StructType INPUT =
      new StructType()
          .add("n", DataTypes.LongType, true)
          .add("m", DataTypes.LongType, true)
          .add("s", DataTypes.StringType, true);

  private static Object[] row(long i) {
    String[] texts = {"apple", "banana", "", null, "cherry pie", "a.b"};
    return new Object[] {
      i % 7 == 0 ? null : i % 10, i % 5 == 0 ? null : (i * 3) % 10, texts[(int) (i % texts.length)]
    };
  }

  private static ValueMetaAndData integer(long value) {
    return new ValueMetaAndData(new ValueMetaInteger("constant"), value);
  }

  private static ValueMetaAndData string(String value) {
    return new ValueMetaAndData(new ValueMetaString("constant"), value);
  }

  private static Condition atomic(
      String left, Condition.Function function, String right, ValueMetaAndData value)
      throws Exception {
    return new Condition(left, function, right, value);
  }

  /** src -> filter (-> yes, no when routed) */
  private static PipelineMeta filter(Condition condition, boolean routed) {
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(condition);
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta src = injector("src", "n", "Integer", "m", "Integer", "s", "String");
    TransformMeta filter = transform("filter", "FilterRows", meta);
    pipelineMeta.addTransform(src);
    pipelineMeta.addTransform(filter);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, filter));
    if (routed) {
      TransformMeta yes = transform("yes", "Dummy", new DummyMeta());
      TransformMeta no = transform("no", "Dummy", new DummyMeta());
      pipelineMeta.addTransform(yes);
      pipelineMeta.addTransform(no);
      pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, yes));
      pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, no));
      meta.setTrueTransformName("yes");
      meta.setFalseTransformName("no");
      meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    }
    return pipelineMeta;
  }

  private static Map<String, Dataset<Row>> run(
      PipelineMeta pipelineMeta, ISparkPipelineTransformHandler handler, Dataset<Row> input)
      throws Exception {
    TransformMeta filter = pipelineMeta.findTransform("filter");
    IRowMeta rowMeta =
        pipelineMeta.getTransformFields(
            new Variables(), pipelineMeta.findTransform("src"), filter, null);
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    handler.handleTransform(
        LogChannel.GENERAL,
        new Variables(),
        "spark",
        new SparkPipelineRunConfiguration(),
        new MemoryMetadataProvider(),
        "{}",
        pipelineMeta,
        filter,
        datasets,
        NativeTransformHarness.spark(),
        rowMeta,
        List.of(pipelineMeta.findTransform("src")),
        input);
    return datasets;
  }

  private static void assertSameRows(Condition condition) throws Exception {
    PipelineMeta pipelineMeta = filter(condition, false);
    Dataset<Row> input = rows(INPUT, 60, 4, SparkFilterRowsHandlerTest::row);
    assertTrue(
        new SparkFilterRowsHandler()
            .accepts(pipelineMeta, pipelineMeta.findTransform("filter"), new Variables()),
        "accepts " + condition);
    List<String> hop =
        NativeTransformHarness.text(
            run(pipelineMeta, new SparkGenericTransformHandler(), input)
                .get("filter")
                .collectAsList());
    List<String> spark =
        NativeTransformHarness.text(
            run(pipelineMeta, new SparkFilterRowsHandler(), input).get("filter").collectAsList());
    assertEquals(hop, spark, "rows kept by " + condition);
  }

  /** src -> filter, where the fields s and t of the source get other metadata. */
  private static void assertSameRowsOfText(Condition condition, Consumer<IValueMeta> metadata)
      throws Exception {
    StructType texts =
        new StructType().add("s", DataTypes.StringType, true).add("t", DataTypes.StringType, true);
    String[] values = {"a", " a", "a ", " a ", "ab", "abc", "b", " b", "  ", "", null};
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(condition);
    NativeTransformHarness.assertSameRowsFromInputs(
        NativeTransformHarness.pipeline(
            List.of(
                injector(
                    "src",
                    fields -> fields.getValueMetaList().forEach(metadata),
                    "s",
                    "String",
                    "t",
                    "String")),
            transform("filter", "FilterRows", meta)),
        "filter",
        new SparkFilterRowsHandler(),
        Map.of(
            "src",
            rows(
                texts,
                (long) values.length * values.length,
                4,
                i ->
                    new Object[] {
                      values[(int) i % values.length], values[(int) i / values.length]
                    })),
        true);
  }

  private static List<Condition> textConditions() throws Exception {
    List<Condition> conditions = new ArrayList<>();
    for (Condition.Function function :
        List.of(
            Condition.Function.EQUAL,
            Condition.Function.NOT_EQUAL,
            Condition.Function.SMALLER,
            Condition.Function.SMALLER_EQUAL,
            Condition.Function.LARGER,
            Condition.Function.LARGER_EQUAL)) {
      conditions.add(atomic("s", function, null, string("a")));
      conditions.add(atomic("s", function, "t", null));
    }
    conditions.add(atomic("s", Condition.Function.STARTS_WITH, null, string("a")));
    conditions.add(atomic("s", Condition.Function.ENDS_WITH, null, string("a")));
    conditions.add(atomic("s", Condition.Function.CONTAINS, null, string(" ")));
    conditions.add(atomic("s", Condition.Function.LIKE, null, string("a%")));
    conditions.add(atomic("s", Condition.Function.REGEXP, null, string("a.*")));
    conditions.add(atomic("s", Condition.Function.IN_LIST, null, string("a;b")));
    conditions.add(atomic("s", Condition.Function.NULL, null, null));
    return conditions;
  }

  /** Hop evaluates a condition on the trimmed String of a field with a trim type. */
  @Test
  void aFieldWithATrimTypeComparesTrimmedAsHop() throws Exception {
    for (int trimType :
        new int[] {
          IValueMeta.TRIM_TYPE_LEFT, IValueMeta.TRIM_TYPE_RIGHT, IValueMeta.TRIM_TYPE_BOTH
        }) {
      for (Condition condition : textConditions()) {
        assertSameRowsOfText(condition, field -> field.setTrimType(trimType));
      }
    }
  }

  /** Only the left field's trim type counts, for both sides. */
  @Test
  void theTrimTypeOfOneFieldAsHop() throws Exception {
    for (String trimmed : List.of("s", "t")) {
      for (Condition.Function function :
          List.of(Condition.Function.EQUAL, Condition.Function.SMALLER)) {
        assertSameRowsOfText(
            atomic("s", function, "t", null),
            field -> {
              if (field.getName().equals(trimmed)) {
                field.setTrimType(IValueMeta.TRIM_TYPE_BOTH);
              }
            });
      }
    }
  }

  /** After a Text file output that pads its fields Hop reads a String padded, or cut, to size. */
  @Test
  void aPaddedFieldComparesPaddedAsHop() throws Exception {
    for (Condition condition : textConditions()) {
      assertSameRowsOfText(
          condition,
          field -> {
            field.setLength(2);
            field.setOutputPaddingEnabled(true);
          });
    }
  }

  /** Both targets read the input: the transforms before the filter still run once. */
  @Test
  void readsItsInputOnceForBothTargets() throws Exception {
    PipelineMeta pipelineMeta =
        filter(atomic("n", Condition.Function.LARGER, null, integer(4)), true);
    assertReadsOnce(
        "true and false target",
        rows(INPUT, 1000, 4, SparkFilterRowsHandlerTest::row),
        input -> {
          Map<String, Dataset<Row>> targets = new HashMap<>();
          run(pipelineMeta, new SparkFilterRowsHandler(), input)
              .forEach(
                  (id, rows) -> {
                    if (!"filter".equals(id)) {
                      targets.put(id, rows);
                    }
                  });
          assertEquals(2, targets.size(), "targets");
          return targets;
        });
  }

  @Test
  void comparisonsWithNullsAsHop() throws Exception {
    for (Condition.Function function :
        List.of(
            Condition.Function.EQUAL,
            Condition.Function.NOT_EQUAL,
            Condition.Function.SMALLER,
            Condition.Function.SMALLER_EQUAL,
            Condition.Function.LARGER,
            Condition.Function.LARGER_EQUAL)) {
      assertSameRows(atomic("n", function, null, integer(4)));
      assertSameRows(atomic("n", function, "m", null));
      assertSameRows(atomic("s", function, null, string("banana")));
      assertSameRows(atomic("s", function, null, string("")));
    }
  }

  /** IValueMeta.compare compares an Integer field with a Number constant as Numbers. */
  @Test
  void anIntegerAgainstANumberConstantComparesAsNumbers() throws Exception {
    for (double constant : new double[] {2.5, 3.4, 4.0}) {
      for (Condition.Function function :
          List.of(
              Condition.Function.EQUAL,
              Condition.Function.NOT_EQUAL,
              Condition.Function.SMALLER,
              Condition.Function.SMALLER_EQUAL,
              Condition.Function.LARGER,
              Condition.Function.LARGER_EQUAL)) {
        assertSameRows(
            atomic(
                "n",
                function,
                null,
                new ValueMetaAndData(new ValueMetaNumber("constant"), constant)));
      }
    }
  }

  @Test
  void nullsAndStringFunctionsAsHop() throws Exception {
    assertSameRows(atomic("s", Condition.Function.NULL, null, null));
    assertSameRows(atomic("n", Condition.Function.NOT_NULL, null, null));
    assertSameRows(atomic("s", Condition.Function.CONTAINS, null, string("an")));
    assertSameRows(atomic("s", Condition.Function.STARTS_WITH, null, string("ch")));
    assertSameRows(atomic("s", Condition.Function.ENDS_WITH, null, string("e")));
    assertSameRows(atomic("s", Condition.Function.REGEXP, null, string("a.*")));
    assertSameRows(atomic("s", Condition.Function.REGEXP, null, string("an")));
    assertSameRows(atomic("s", Condition.Function.LIKE, null, string("%an?na")));
    assertSameRows(atomic("s", Condition.Function.IN_LIST, null, string("apple;a.b;cherry")));
    Condition negated = atomic("s", Condition.Function.CONTAINS, null, string("p"));
    negated.setNegated(true);
    assertSameRows(negated);
  }

  /** Conditions without a Spark expression: Hop's own evaluation as a Spark function. */
  @Test
  void conditionsHopEvaluatesAsHop() throws Exception {
    // Two types: Hop converts the right one into the left one's
    assertSameRows(atomic("s", Condition.Function.EQUAL, "n", null));
    assertSameRows(atomic("s", Condition.Function.LARGER, null, integer(3)));
    // String functions on another field, IN LIST with an empty entry
    assertSameRows(atomic("s", Condition.Function.CONTAINS, "s", null));
    assertSameRows(atomic("s", Condition.Function.STARTS_WITH, "s", null));
    assertSameRows(atomic("s", Condition.Function.IN_LIST, null, string("apple;;banana")));
    Condition negated = atomic("s", Condition.Function.SMALLER, "n", null);
    negated.setNegated(true);
    assertSameRows(negated);
    // Next to conditions Spark evaluates
    Condition composite = new Condition();
    composite.addCondition(atomic("n", Condition.Function.LARGER, null, integer(2)));
    Condition hops = atomic("s", Condition.Function.IN_LIST, null, string(";apple;cherry pie"));
    hops.setOperator(Condition.Operator.OR);
    composite.addCondition(hops);
    assertSameRows(composite);
  }

  @Test
  void compositesLeftToRightAsHop() throws Exception {
    for (Condition.Operator operator :
        List.of(
            Condition.Operator.AND,
            Condition.Operator.OR,
            Condition.Operator.AND_NOT,
            Condition.Operator.OR_NOT,
            Condition.Operator.XOR)) {
      Condition composite = new Condition();
      composite.addCondition(atomic("n", Condition.Function.LARGER, null, integer(3)));
      Condition second = atomic("s", Condition.Function.NOT_NULL, null, null);
      second.setOperator(operator);
      composite.addCondition(second);
      Condition third = atomic("m", Condition.Function.SMALLER, null, integer(6));
      third.setOperator(Condition.Operator.OR);
      composite.addCondition(third);
      assertSameRows(composite);
    }
  }

  @Test
  void theTargetsGetTheirRows() throws Exception {
    PipelineMeta pipelineMeta =
        filter(atomic("n", Condition.Function.LARGER, null, integer(4)), true);
    Dataset<Row> input = rows(INPUT, 60, 4, SparkFilterRowsHandlerTest::row);
    Map<String, Dataset<Row>> hop = run(pipelineMeta, new SparkGenericTransformHandler(), input);
    Map<String, Dataset<Row>> spark = run(pipelineMeta, new SparkFilterRowsHandler(), input);
    for (String target : List.of("yes", "no")) {
      String key = HopSparkUtil.createTargetTupleId("filter", target);
      assertEquals(
          NativeTransformHarness.text(hop.get(key).collectAsList()),
          NativeTransformHarness.text(spark.get(key).collectAsList()),
          "rows to " + target);
    }
  }

  /** A Number field against a Number constant, routed: the 0501 sales summary's "large markets". */
  @Test
  void aNumberAgainstANumberConstantRoutesAsHop() throws Exception {
    Condition condition =
        new Condition(
            "<condition><negated>N</negated><operator>-</operator><function>=</function>"
                + "<conditions><condition><negated>N</negated><operator>-</operator>"
                + "<leftvalue>revenue_sum</leftvalue><function>&gt;</function><value>"
                + "<name>constant</name><type>Number</type><text>18200000</text>"
                + "<length>-1</length><precision>-1</precision><isnull>N</isnull><mask/>"
                + "</value><conditions/></condition></conditions></condition>");
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(condition);
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta src = injector("src", "revenue_sum", "Number");
    TransformMeta filter = transform("filter", "FilterRows", meta);
    TransformMeta yes = transform("yes", "Dummy", new DummyMeta());
    TransformMeta no = transform("no", "Dummy", new DummyMeta());
    for (TransformMeta t : List.of(src, filter, yes, no)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, filter));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, yes));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, no));
    meta.setTrueTransformName("yes");
    meta.setFalseTransformName("no");
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    double[] values = {18783.7595, 31679.11, 2.0e7, 18200000.0, 18200000.5, -1};
    Dataset<Row> input =
        rows(
            new StructType().add("revenue_sum", DataTypes.DoubleType, true),
            12,
            3,
            i -> new Object[] {i % 7 == 6 ? null : values[(int) (i % values.length)]});
    Map<String, Dataset<Row>> hop = run(pipelineMeta, new SparkGenericTransformHandler(), input);
    Map<String, Dataset<Row>> spark = run(pipelineMeta, new SparkFilterRowsHandler(), input);
    for (String target : List.of("yes", "no")) {
      String key = HopSparkUtil.createTargetTupleId("filter", target);
      assertEquals(
          NativeTransformHarness.text(hop.get(key).collectAsList()),
          NativeTransformHarness.text(spark.get(key).collectAsList()),
          "rows to " + target);
    }
  }

  /**
   * After a descending Sort rows the planner's field compares descending, the rows Hop's Filter
   * rows gets don't: a condition Spark can't evaluate exactly on such a field runs as Hop's
   * transform, not as Hop's evaluation on the planner's field (which turned the 0501 sales summary
   * around).
   */
  @Test
  void aConditionOnADescendingSortedFieldRunsAsHop() throws Exception {
    org.apache.hop.pipeline.transforms.sort.SortRowsMeta sort =
        new org.apache.hop.pipeline.transforms.sort.SortRowsMeta();
    sort.getSortFields()
        .add(
            new org.apache.hop.pipeline.transforms.sort.SortRowsField(
                "n", false, true, false, 0, false));
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(atomic("n", Condition.Function.LARGER, null, integer(4)));
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta src = injector("src", "n", "Integer", "m", "Integer", "s", "String");
    TransformMeta sortMeta = transform("sort", "SortRows", sort);
    TransformMeta filter = transform("filter", "FilterRows", meta);
    for (TransformMeta t : List.of(src, sortMeta, filter)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, sortMeta));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(sortMeta, filter));
    assertTrue(
        pipelineMeta
            .getPrevTransformFields(new Variables(), filter)
            .searchValueMeta("n")
            .isSortedDescending());
    assertFalse(new SparkFilterRowsHandler().accepts(pipelineMeta, filter, new Variables()));
  }

  /** Hop's transform doesn't start either: the rows would silently be lost (#10004). */
  @Test
  void aTargetThatIsNotInThePipelineFails() throws Exception {
    PipelineMeta pipelineMeta =
        filter(atomic("n", Condition.Function.LARGER, null, integer(4)), true);
    ((FilterRowsMeta) pipelineMeta.findTransform("filter").getTransform())
        .setTrueTransformName("deleted transform");
    pipelineMeta
        .findTransform("filter")
        .getTransform()
        .searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    Dataset<Row> input = rows(INPUT, 10, 1, SparkFilterRowsHandlerTest::row);
    HopException e =
        assertThrows(
            HopException.class, () -> run(pipelineMeta, new SparkFilterRowsHandler(), input));
    assertTrue(e.getMessage().contains("deleted transform"));
  }

  @Test
  void benchmark() throws Exception {
    PipelineMeta pipelineMeta =
        filter(atomic("n", Condition.Function.LARGER, null, integer(4)), false);
    bench(
        "Filter rows",
        pipelineMeta,
        "filter",
        new SparkFilterRowsHandler(),
        rows(INPUT, 2_000_000, 4, SparkFilterRowsHandlerTest::row),
        in -> in.filter(col("n").gt(4)));
  }

  @Test
  void benchmarkHopsEvaluation() throws Exception {
    bench(
        "Filter rows, Hop's evaluation",
        filter(atomic("s", Condition.Function.IN_LIST, null, string("apple;;banana")), false),
        "filter",
        new SparkFilterRowsHandler(),
        rows(INPUT, 2_000_000, 4, SparkFilterRowsHandlerTest::row),
        in -> in.filter(col("s").isin("apple", "", "banana")));
  }
}
