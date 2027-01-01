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
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.injector;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.localRows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.pipeline;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.rows;
import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.Condition;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta;
import org.apache.hop.pipeline.transforms.mergejoin.MergeJoinMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Merge join gives the rows of Hop's local engine for every join type: null and empty keys equal,
 * every left row of a key with every right row of it. Spark gives them in no particular order, so
 * the tests sort them. It reads its inputs once and doesn't sort its output.
 */
class SparkMergeJoinHandlerTest {

  private static final StructType INPUT =
      new StructType()
          .add("side", DataTypes.StringType, true)
          .add("k", DataTypes.StringType, true)
          .add("v", DataTypes.LongType, true);

  /** Sorted on the key as Hop sorts: null and empty first. */
  private static final String[] KEYS = {null, "", "a", "a", "b", "c", "c", "c", "d", "e"};

  private static final String[] SIDES = {"L", "R", "L", "R", "L", "R", "L", "L", "R", "L"};

  private static Object[] row(long i) {
    return new Object[] {SIDES[(int) i], KEYS[(int) i], i};
  }

  private static TransformMeta side(String name, String side) throws Exception {
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setCondition(
        new Condition(
            "side", Condition.Function.EQUAL, null, new ValueMetaAndData("constant", side)));
    return transform(name, "FilterRows", meta);
  }

  /** src copies its rows to "left" and "right", which keep their side's rows. */
  private static PipelineMeta mergeJoin(String joinType) throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta src = injector("src", "side", "String", "k", "String", "v", "Integer");
    src.setDistributes(false);
    pipelineMeta.addTransform(src);
    TransformMeta left = side("left", "L");
    TransformMeta right = side("right", "R");
    MergeJoinMeta meta = new MergeJoinMeta();
    meta.setJoinType(joinType);
    meta.setLeftTransformName("left");
    meta.setRightTransformName("right");
    meta.setKeyFields1(List.of("k"));
    meta.setKeyFields2(List.of("k"));
    TransformMeta join = transform("join", "MergeJoin", meta);
    TransformMeta out = transform("out", "Dummy", new DummyMeta());
    for (TransformMeta transform : List.of(left, right, join, out)) {
      pipelineMeta.addTransform(transform);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, left));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, right));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(left, join));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(right, join));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(join, out));
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    return pipelineMeta;
  }

  @BeforeAll
  static void initHop() throws Exception {
    // The value types of the reference pipeline's condition
    HopEnvironment.init();
  }

  @Test
  void everyJoinTypeAsLocalHop() throws Exception {
    for (String joinType : MergeJoinMeta.joinTypes) {
      PipelineMeta pipelineMeta = mergeJoin(joinType);
      List<Object[]> injected = new ArrayList<>();
      for (long i = 0; i < KEYS.length; i++) {
        injected.add(row(i));
      }
      List<String> expected = localRows(pipelineMeta, injected, List.of("out")).get("out");

      Dataset<Row> all = rows(INPUT, KEYS.length, 3, SparkMergeJoinHandlerTest::row);
      Dataset<Row> joined =
          join(
              pipelineMeta,
              all.filter(functions.col("side").equalTo("L")),
              all.filter(functions.col("side").equalTo("R")));
      assertSameRows(expected, joined, joinType);
    }
  }

  private static void assertSameRows(List<String> expected, Dataset<Row> joined, String joinType)
      throws Exception {
    assertEquals(
        expected.stream().sorted().toList(),
        NativeTransformHarness.text(joined.collectAsList()).stream().sorted().toList(),
        joinType);
  }

  /** No sort of all rows after the join: that would shuffle every joined row once more. */
  @Test
  void doesNotSortItsOutput() throws Exception {
    Dataset<Row> all = rows(INPUT, KEYS.length, 3, SparkMergeJoinHandlerTest::row);
    for (String joinType : MergeJoinMeta.joinTypes) {
      String plan = join(mergeJoin(joinType), all, all).queryExecution().optimizedPlan().toString();
      assertFalse(plan.contains("Sort ["), joinType + ":\n" + plan);
    }
  }

  /** Spark picks the join: a side with a few rows goes to every task instead of a shuffle. */
  @Test
  void aSmallSideIsBroadcast() throws Exception {
    Dataset<Row> small =
        NativeTransformHarness.spark()
            .createDataFrame(List.of(RowFactory.create("S", "a", 1L)), INPUT);
    Dataset<Row> large = rows(INPUT, 1000, 4, i -> row(i % KEYS.length));
    String plan = join(mergeJoin("INNER"), large, small).queryExecution().executedPlan().toString();
    assertTrue(plan.contains("BroadcastHashJoin"), plan);
  }

  private static final StructType KEY_AND_ID =
      new StructType().add("k", DataTypes.StringType, true).add("id", DataTypes.LongType, true);

  private static Dataset<Row> keys(long start, String... keys) throws Exception {
    return rows(KEY_AND_ID, keys.length, 2, i -> new Object[] {keys[(int) i], start + i});
  }

  /** Every join type on two inputs that are sorted as Hop compares their keys. */
  private static void assertJoinsAsHop(
      Consumer<IRowMeta> leftMetadata,
      Consumer<IRowMeta> rightMetadata,
      Dataset<Row> left,
      Dataset<Row> right)
      throws Exception {
    for (String joinType : MergeJoinMeta.joinTypes) {
      MergeJoinMeta meta = new MergeJoinMeta();
      meta.setJoinType(joinType);
      meta.setLeftTransformName("left");
      meta.setRightTransformName("right");
      meta.setKeyFields1(List.of("k"));
      meta.setKeyFields2(List.of("k"));
      PipelineMeta pipelineMeta =
          pipeline(
              List.of(
                  injector("left", leftMetadata, "k", "String", "id", "Integer"),
                  injector("right", rightMetadata, "k", "String", "id", "Integer")),
              transform("join", "MergeJoin", meta));
      meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
      assertSameRows(
          localRows(pipelineMeta, "join", Map.of("left", left, "right", right)),
          join(pipelineMeta, left, right),
          joinType);
    }
  }

  private static Consumer<IRowMeta> trim(int trimType) {
    return fields -> fields.getValueMeta(0).setTrimType(trimType);
  }

  /** Hop compares the trimmed keys of a field with a trim type, and passes on the keys. */
  @Test
  void trimmedKeysAsHop() throws Exception {
    Dataset<Row> left = keys(0, null, "", " ", " a", "a", "a ", "b", "\tc", "e");
    Dataset<Row> right = keys(100, "", "  ", "a", "a ", "\u00a0b", "c", "d");
    Consumer<IRowMeta> both = trim(IValueMeta.TRIM_TYPE_BOTH);
    assertJoinsAsHop(both, both, left, right);
  }

  /** The rules of the left field decide for both keys, the right field has no say. */
  @Test
  void theTrimTypeOfTheLeftFieldAsHop() throws Exception {
    Consumer<IRowMeta> both = trim(IValueMeta.TRIM_TYPE_BOTH);
    Consumer<IRowMeta> none = trim(IValueMeta.TRIM_TYPE_NONE);
    assertJoinsAsHop(both, none, keys(0, " a", "b ", "d"), keys(100, "a ", " b", "c"));
    assertJoinsAsHop(none, both, keys(0, " a", "b", "c"), keys(100, "a", "b ", "c"));
    assertJoinsAsHop(
        trim(IValueMeta.TRIM_TYPE_LEFT),
        none,
        keys(0, " a", "a ", "b"),
        keys(100, "a", " a ", " b"));
    assertJoinsAsHop(
        trim(IValueMeta.TRIM_TYPE_RIGHT),
        none,
        keys(0, " a", "a ", "b"),
        keys(100, " a ", "a", "b "));
  }

  /** After a Text file output that pads its fields Hop compares the keys padded, or cut. */
  @Test
  void paddedKeysAsHop() throws Exception {
    Consumer<IRowMeta> padded =
        fields -> {
          fields.getValueMeta(0).setLength(2);
          fields.getValueMeta(0).setOutputPaddingEnabled(true);
        };
    assertJoinsAsHop(padded, padded, keys(0, null, "a", "abc", "b"), keys(100, "a ", "abd", "c"));
  }

  /** Sort rows marks the fields it sorted without case or descending: Hop joins them so. */
  @Test
  void keysSortedWithoutCaseOrDescendingAsHop() throws Exception {
    Consumer<IRowMeta> withoutCase = fields -> fields.getValueMeta(0).setCaseInsensitive(true);
    assertJoinsAsHop(
        withoutCase, withoutCase, keys(0, "", "a", "A", "B", "d"), keys(100, "A", "b", "C"));
    Consumer<IRowMeta> descending = fields -> fields.getValueMeta(0).setSortedDescending(true);
    assertJoinsAsHop(
        descending, descending, keys(0, "d", "b", "a", "a", null), keys(100, "c", "b", "a", ""));
  }

  /**
   * Neither side is read twice, also when the other side is a few rows of a known size, such as a
   * small file: one Spark broadcasts.
   */
  @Test
  void readsItsInputsOnce() throws Exception {
    Dataset<Row> small =
        NativeTransformHarness.spark()
            .createDataFrame(
                List.of(RowFactory.create("S", "a", 1L), RowFactory.create("S", "b", 2L)), INPUT);
    Dataset<Row> large = rows(INPUT, 1000, 4, i -> row(i % KEYS.length));
    for (String joinType : MergeJoinMeta.joinTypes) {
      assertReadsOnce(
          joinType + ", small left side",
          large,
          right -> Map.of("join", join(mergeJoin(joinType), small, right)));
      assertReadsOnce(
          joinType + ", small right side",
          large,
          left -> Map.of("join", join(mergeJoin(joinType), left, small)));
    }
  }

  private static Dataset<Row> join(PipelineMeta pipelineMeta, Dataset<Row> left, Dataset<Row> right)
      throws Exception {
    Map<String, Dataset<Row>> datasets = new HashMap<>();
    datasets.put("left", left);
    datasets.put("right", right);
    new SparkMergeJoinHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "spark",
            new SparkPipelineRunConfiguration(),
            new MemoryMetadataProvider(),
            "{}",
            pipelineMeta,
            pipelineMeta.findTransform("join"),
            datasets,
            NativeTransformHarness.spark(),
            new RowMeta(),
            List.of(),
            null);
    return datasets.get("join");
  }
}
