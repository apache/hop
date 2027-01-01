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

package org.apache.hop.spark.pipeline;

import static org.apache.hop.spark.pipeline.handler.NativeTransformHarness.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.addsequence.AddSequenceMeta;
import org.apache.hop.pipeline.transforms.detectlastrow.DetectLastRowMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.groupby.Aggregation;
import org.apache.hop.pipeline.transforms.groupby.GroupByMeta;
import org.apache.hop.pipeline.transforms.groupby.GroupingField;
import org.apache.hop.pipeline.transforms.memgroupby.GAggregate;
import org.apache.hop.pipeline.transforms.memgroupby.GGroup;
import org.apache.hop.pipeline.transforms.memgroupby.MemoryGroupByMeta;
import org.apache.hop.pipeline.transforms.mergejoin.MergeJoinMeta;
import org.apache.hop.pipeline.transforms.rowgenerator.GeneratorField;
import org.apache.hop.pipeline.transforms.rowgenerator.RowGeneratorMeta;
import org.apache.hop.pipeline.transforms.samplerows.SampleRowsMeta;
import org.apache.hop.pipeline.transforms.sort.SortRowsField;
import org.apache.hop.pipeline.transforms.sort.SortRowsMeta;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueField;
import org.apache.hop.pipeline.transforms.uniquerows.UniqueRowsMeta;
import org.apache.hop.pipeline.transforms.uniquerowsbyhashset.UniqueRowsByHashSetMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.handler.NativeTransformHarness;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A transform that a native handler leaves to Hop gives the local engine's rows on 4 partitions:
 * with native transforms switched off in the run configuration, or with a setting Spark has no
 * equivalent for. Hop's sort, group by or join of one partition's rows would give wrong rows.
 */
class SparkNativeTransformsOffTest {

  @BeforeAll
  static void startSpark() throws Exception {
    NativeTransformHarness.spark();
  }

  /** The numbers 1 to 40 as "n", with the key "k" going from 1 to 7 over and over: not sorted. */
  private static TransformMeta source(PipelineMeta pipelineMeta, String name, int rows) {
    RowGeneratorMeta generator = new RowGeneratorMeta();
    generator.setRowLimit(Integer.toString(rows));
    generator
        .getFields()
        .add(new GeneratorField("c", "String", null, -1, -1, null, null, null, name, false));
    TransformMeta src = transform(name, "RowGenerator", generator);
    pipelineMeta.addTransform(src);
    TransformMeta n = then(pipelineMeta, src, name + "-n", "Sequence", sequence(name, "n", 1000));
    return then(pipelineMeta, n, name + "-k", "Sequence", sequence(name, "k", 7));
  }

  private static AddSequenceMeta sequence(String source, String field, int maximum) {
    AddSequenceMeta meta = new AddSequenceMeta();
    meta.setDefault();
    meta.setValueName(field);
    meta.setCounterName(source + field);
    meta.setCounterUsed(true);
    meta.setDatabaseUsed(false);
    meta.setStartAt("1");
    meta.setIncrementBy("1");
    meta.setMaxValue(Integer.toString(maximum));
    return meta;
  }

  private static TransformMeta then(
      PipelineMeta pipelineMeta,
      TransformMeta previous,
      String name,
      String pluginId,
      ITransformMeta meta) {
    TransformMeta next = transform(name, pluginId, meta);
    pipelineMeta.addTransform(next);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(previous, next));
    return next;
  }

  private static SortRowsMeta sort(boolean collator) {
    SortRowsMeta meta = new SortRowsMeta();
    meta.setDefault();
    SortRowsField field = new SortRowsField();
    field.setFieldName("k");
    field.setAscending(true);
    field.setCollatorEnabled(collator);
    meta.getSortFields().clear();
    meta.getSortFields().add(field);
    return meta;
  }

  /** The rows "out" receives on the local engine. */
  private static List<String> onTheLocalEngine(PipelineMeta pipelineMeta) throws Exception {
    LocalPipelineEngine pipeline = new LocalPipelineEngine(pipelineMeta, new Variables(), null);
    pipeline.setMetadataProvider(new MemoryMetadataProvider());
    pipeline.prepareExecution();
    List<String> rows = Collections.synchronizedList(new ArrayList<>());
    pipeline
        .getTransform("out", 0)
        .addRowListener(
            new RowAdapter() {
              @Override
              public void rowReadEvent(IRowMeta rowMeta, Object[] row) {
                List<Object> values = new ArrayList<>();
                for (int i = 0; i < rowMeta.size(); i++) {
                  values.add(row[i]);
                }
                rows.add(values.toString());
              }
            });
    pipeline.startThreads();
    pipeline.waitUntilFinished();
    assertEquals(0, pipeline.getErrors(), "errors on the local engine");
    return rows;
  }

  private static List<String> onSpark(PipelineMeta pipelineMeta, boolean nativeTransforms)
      throws Exception {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setSourcePartitions("4");
    runConfiguration.setNativeTransforms(nativeTransforms);
    HopPipelineMetaToSparkConverter converter =
        new HopPipelineMetaToSparkConverter(
            new Variables(), pipelineMeta, new MemoryMetadataProvider(), "spark", runConfiguration);
    List<String> rows = new ArrayList<>();
    try {
      for (Row row : converter.createDataset(NativeTransformHarness.spark()).collectAsList()) {
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < row.length(); i++) {
          values.add(row.get(i));
        }
        rows.add(values.toString());
      }
    } finally {
      converter.unpersistAll();
    }
    return rows;
  }

  private static void assertAsTheLocalEngine(
      PipelineMeta pipelineMeta, boolean nativeTransforms, boolean ordered) throws Exception {
    List<String> local = new ArrayList<>(onTheLocalEngine(pipelineMeta));
    List<String> spark = new ArrayList<>(onSpark(pipelineMeta, nativeTransforms));
    assertFalse(local.isEmpty());
    if (!ordered) {
      Collections.sort(local);
      Collections.sort(spark);
    }
    assertEquals(String.join("\n", local), String.join("\n", spark));
  }

  static Stream<Arguments> transforms() {
    UniqueRowsMeta unique = new UniqueRowsMeta();
    unique.getCompareFields().add(new UniqueField("k", false));
    unique.setCountRows(true);
    unique.setCountField("count");

    UniqueRowsByHashSetMeta hashSet = new UniqueRowsByHashSetMeta();
    hashSet.setCompareFields(
        new ArrayList<>(List.of(new UniqueRowsByHashSetMeta.CompareField("k"))));

    MemoryGroupByMeta memoryGroupBy = new MemoryGroupByMeta();
    memoryGroupBy.getGroups().add(new GGroup("k"));
    memoryGroupBy
        .getAggregates()
        .add(new GAggregate("sum", "n", MemoryGroupByMeta.GroupType.Sum, null));

    GroupByMeta groupBy = new GroupByMeta();
    groupBy.setDefault();
    groupBy.setGroupingFields(new ArrayList<>(List.of(new GroupingField("k"))));
    groupBy.setAggregations(
        new ArrayList<>(
            List.of(
                new Aggregation(
                    "sum",
                    "n",
                    Aggregation.getTypeDescLongFromCode(Aggregation.TYPE_GROUP_SUM),
                    null))));

    SampleRowsMeta sample = new SampleRowsMeta();
    sample.setDefault();
    sample.setLinesRange("1..3,25");
    sample.setLineNumberField("line");

    DetectLastRowMeta lastRow = new DetectLastRowMeta();
    lastRow.setResultFieldName("last");

    return Stream.of(
        Arguments.of("Sequence", sequence("again", "again", 1000), false),
        Arguments.of("SortRows", sort(false), false),
        Arguments.of("Unique", unique, true),
        Arguments.of("UniqueRowsByHashSet", hashSet, false),
        Arguments.of("MemoryGroupBy", memoryGroupBy, false),
        Arguments.of("GroupBy", groupBy, true),
        Arguments.of("SampleRows", sample, false),
        Arguments.of("DetectLastRow", lastRow, false));
  }

  /** Switched on and off: the native handler's rows and Hop's, both as the local engine. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void onAndOffGiveTheLocalEnginesRows(String pluginId, ITransformMeta meta, boolean sortedInput)
      throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta previous = source(pipelineMeta, "src", 40);
    if (sortedInput) {
      previous = then(pipelineMeta, previous, "sort", "SortRows", sort(false));
    }
    TransformMeta tested = then(pipelineMeta, previous, "tested", pluginId, meta);
    then(pipelineMeta, tested, "out", "Dummy", new DummyMeta());
    // Memory group by gives its groups in no particular order, and native Spark the groups and the
    // unique rows of each partition
    assertAsTheLocalEngine(
        pipelineMeta,
        true,
        !Set.of("MemoryGroupBy", "GroupBy", "UniqueRowsByHashSet").contains(pluginId));
    assertAsTheLocalEngine(pipelineMeta, false, !"MemoryGroupBy".equals(pluginId));
  }

  private static SparkTransformPlan planOfTheSort(boolean collator, boolean nativeTransforms)
      throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    then(pipelineMeta, source(pipelineMeta, "src", 40), "tested", "SortRows", sort(collator));
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setNativeTransforms(nativeTransforms);
    return new HopPipelineMetaToSparkConverter(
            new Variables(), pipelineMeta, new MemoryMetadataProvider(), "spark", runConfiguration)
        .plan()
        .get("tested");
  }

  /** The badge on the canvas: Hop's sort gets all rows in one stream, and the reason why. */
  @Test
  void thePlanSaysWhyHopsTransformRuns() throws Exception {
    assertEquals(SparkTransformPlan.Kind.NATIVE, planOfTheSort(false, true).kind());
    assertEquals(
        new SparkTransformPlan(
            SparkTransformPlan.Kind.ONE_STREAM,
            SparkTransformPlan.message("SparkTransformPlan.Setting")),
        planOfTheSort(true, true));
    assertEquals(
        new SparkTransformPlan(
            SparkTransformPlan.Kind.ONE_STREAM,
            SparkTransformPlan.message("SparkTransformPlan.NativeTransformsOff")),
        planOfTheSort(false, false));
  }

  @Test
  void aSortWithACollatorSortsAllRows() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta sorted =
        then(pipelineMeta, source(pipelineMeta, "src", 40), "tested", "SortRows", sort(true));
    then(pipelineMeta, sorted, "out", "Dummy", new DummyMeta());
    assertAsTheLocalEngine(pipelineMeta, true, true);
  }

  @Test
  void onAndOffMergeJoinJoinsAllRows() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta left =
        then(pipelineMeta, source(pipelineMeta, "l", 40), "left", "SortRows", sort(false));
    TransformMeta right =
        then(pipelineMeta, source(pipelineMeta, "r", 5), "right", "SortRows", sort(false));
    MergeJoinMeta meta = new MergeJoinMeta();
    meta.setJoinType("LEFT OUTER");
    meta.setLeftTransformName("left");
    meta.setRightTransformName("right");
    meta.setKeyFields1(List.of("k"));
    meta.setKeyFields2(List.of("k"));
    TransformMeta join = then(pipelineMeta, left, "tested", "MergeJoin", meta);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(right, join));
    then(pipelineMeta, join, "out", "Dummy", new DummyMeta());
    meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    // A Spark join gives its rows in no particular order
    assertAsTheLocalEngine(pipelineMeta, true, false);
    assertAsTheLocalEngine(pipelineMeta, false, true);
  }
}
