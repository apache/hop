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

package org.apache.hop.beam.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.beam.engines.direct.BeamDirectPipelineRunConfiguration;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.apache.hop.pipeline.transforms.mergejoin.MergeJoinMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.Lookup;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.MatchKey;
import org.apache.hop.pipeline.transforms.streamlookup.StreamLookupMeta.ReturnValue;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Filter rows keeps the rows it sends to a target under a target key; its plain name holds only its
 * main output, which is empty. A transform that reads a Filter rows target as one of its named
 * inputs reads the target stream (issue #9887).
 */
class BeamTargetStreamInputsTest {

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  private static TransformMeta injector(String name, String... fieldsAndTypes) {
    InjectorMeta meta = new InjectorMeta();
    for (int i = 0; i < fieldsAndTypes.length; i += 2) {
      meta.getInjectorFields()
          .add(new InjectorField(fieldsAndTypes[i], fieldsAndTypes[i + 1], "-1", "-1"));
    }
    TransformMeta transformMeta = new TransformMeta(name, meta);
    transformMeta.setTransformPluginId("Injector");
    return transformMeta;
  }

  private static TransformMeta filter(String name, String trueTarget) {
    FilterRowsMeta meta = new FilterRowsMeta();
    meta.setTrueTransformName(trueTarget);
    TransformMeta transformMeta = new TransformMeta(name, meta);
    transformMeta.setTransformPluginId("FilterRows");
    return transformMeta;
  }

  private static PCollection<HopRow> rows(Pipeline pipeline, String name, HopRow... rows) {
    return rows.length == 0
        ? pipeline.apply(name, Create.empty(new HopRowCoder()))
        : pipeline.apply(name, Create.of(List.of(rows)).withCoder(new HopRowCoder()));
  }

  /** customers -> filter left -> join <- filter right <- cities */
  @Test
  void mergeJoinReadsFilterRowsTargetStreams() throws Exception {
    TransformMeta customers = injector("customers", "id", "Integer", "name", "String");
    TransformMeta cities = injector("cities", "id", "Integer", "city", "String");
    TransformMeta filterLeft = filter("filter left", "join");
    TransformMeta filterRight = filter("filter right", "join");

    MergeJoinMeta joinMeta = new MergeJoinMeta();
    joinMeta.setJoinType("INNER");
    joinMeta.setLeftTransformName("filter left");
    joinMeta.setRightTransformName("filter right");
    joinMeta.getKeyFields1().add("id");
    joinMeta.getKeyFields2().add("id");
    TransformMeta join = new TransformMeta("join", joinMeta);
    join.setTransformPluginId("MergeJoin");

    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta t : List.of(customers, cities, filterLeft, filterRight, join)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(customers, filterLeft));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(cities, filterRight));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filterLeft, join));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filterRight, join));
    for (TransformMeta t : pipelineMeta.getTransforms()) {
      t.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    }

    Pipeline pipeline = Pipeline.create();
    Map<String, PCollection<HopRow>> collections = new HashMap<>();
    // The main output of a Filter rows: every row went to a target
    collections.put("filter left", rows(pipeline, "left main"));
    collections.put("filter right", rows(pipeline, "right main"));
    collections.put(
        HopBeamUtil.createTargetTupleId("filter left", "join"),
        rows(
            pipeline,
            "left target",
            new HopRow(new Object[] {1L, "Alice"}),
            new HopRow(new Object[] {2L, "Bob"}),
            new HopRow(new Object[] {3L, "Carol"})));
    collections.put(
        HopBeamUtil.createTargetTupleId("filter right", "join"),
        rows(
            pipeline,
            "right target",
            new HopRow(new Object[] {1L, "NYC"}),
            new HopRow(new Object[] {3L, "Chicago"})));

    new BeamMergeJoinTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "direct",
            new BeamDirectPipelineRunConfiguration(),
            "{}",
            new MemoryMetadataProvider(),
            pipelineMeta,
            join,
            collections,
            pipeline,
            null,
            List.of(filterLeft, filterRight),
            null,
            null);

    PAssert.that(collections.get("join"))
        .satisfies(
            joined -> {
              Map<String, String> cityByName = new HashMap<>();
              for (HopRow row : joined) {
                cityByName.put((String) row.getRow()[1], (String) row.getRow()[3]);
              }
              assertEquals(Map.of("Alice", "NYC", "Carol", "Chicago"), cityByName);
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  /** main -> lookup value <- filter (true target) <- lookup source */
  @Test
  void infoStreamFromFilterRowsTarget() throws Exception {
    TransformMeta main = injector("main", "id", "Integer");
    TransformMeta source = injector("lookup source", "id", "Integer", "value", "String");
    TransformMeta filter = filter("filter", "lookup value");

    StreamLookupMeta lookupMeta = new StreamLookupMeta();
    lookupMeta.setSourceTransformName("filter");
    Lookup lookup = new Lookup();
    MatchKey key = new MatchKey();
    key.setKeyStream("id");
    key.setKeyLookup("id");
    lookup.getMatchKeys().add(key);
    ReturnValue value = new ReturnValue();
    value.setValue("value");
    value.setValueName("value");
    value.setValueDefaultType(IValueMeta.TYPE_STRING);
    lookup.getReturnValues().add(value);
    lookupMeta.setLookup(lookup);
    TransformMeta lookupValue = new TransformMeta("lookup value", lookupMeta);
    lookupValue.setTransformPluginId("StreamLookup");

    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta t : List.of(main, source, filter, lookupValue)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(source, filter));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(filter, lookupValue));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(main, lookupValue));
    for (TransformMeta t : pipelineMeta.getTransforms()) {
      t.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
    }

    Pipeline pipeline = Pipeline.create();
    Map<String, PCollection<HopRow>> collections = new HashMap<>();
    collections.put("filter", rows(pipeline, "filter main"));
    collections.put(
        HopBeamUtil.createTargetTupleId("filter", "lookup value"),
        rows(
            pipeline,
            "filter target",
            new HopRow(new Object[] {1L, "one"}),
            new HopRow(new Object[] {2L, "two"})));
    PCollection<HopRow> input =
        rows(
            pipeline,
            "main rows",
            new HopRow(new Object[] {1L}),
            new HopRow(new Object[] {2L}),
            new HopRow(new Object[] {3L}));
    IRowMeta rowMeta = pipelineMeta.getTransformFields(new Variables(), main, lookupValue, null);

    new BeamGenericTransformHandler()
        .handleTransform(
            LogChannel.GENERAL,
            new Variables(),
            "direct",
            new BeamDirectPipelineRunConfiguration(),
            "{}",
            new MemoryMetadataProvider(),
            pipelineMeta,
            lookupValue,
            collections,
            pipeline,
            rowMeta,
            List.of(main),
            input,
            LogChannel.GENERAL.getLogChannelId());

    PAssert.that(collections.get("lookup value"))
        .satisfies(
            looked -> {
              Map<Long, String> valueById = new HashMap<>();
              for (HopRow row : looked) {
                valueById.put((Long) row.getRow()[0], (String) row.getRow()[1]);
              }
              Map<Long, String> expected = new HashMap<>();
              expected.put(1L, "one");
              expected.put(2L, "two");
              expected.put(3L, null);
              assertEquals(expected, valueById);
              return null;
            });
    pipeline.run().waitUntilFinish();
  }
}
