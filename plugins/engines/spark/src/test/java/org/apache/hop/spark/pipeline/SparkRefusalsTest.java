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

package org.apache.hop.spark.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.filterrows.FilterRowsMeta;
import org.apache.hop.pipeline.transforms.mapping.SimpleMappingMeta;
import org.apache.hop.pipeline.transforms.missing.Missing;
import org.apache.hop.pipeline.transforms.setvalueconstant.SetValueConstantMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.SparkTransformPlan.Kind;
import org.apache.hop.spark.util.SparkConst;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * What the engine refuses, it refuses before a run starts, wherever it runs, and the plan of the
 * badges shows the same.
 */
class SparkRefusalsTest {

  @TempDir Path folder;

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void aTransformPluginThatIsNotInstalledIsRefused() throws Exception {
    TransformMeta missing = of("calc", "Calculator", new Missing("calc", "Calculator"));
    PipelineMeta pipelineMeta = pipeline(dummy("in"), missing, dummy("out"));

    assertRefused(
        pipelineMeta, "calc", "'calc' (Calculator): the transform plugin is not installed");
  }

  @Test
  void aBannedTransformIsRefused() throws Exception {
    PipelineMeta pipelineMeta =
        pipeline(dummy("in"), of("mask", SparkConst.MASK_FIELDS_PLUGIN_ID, new DummyMeta()));

    assertRefused(pipelineMeta, "mask", "Mask fields is not supported");
  }

  @Test
  void aTransformWithASparkVersionThatDistributesIsRefused() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta in = add(pipelineMeta, dummy("in"));
    TransformMeta constant =
        add(
            pipelineMeta,
            of("constant", SparkConst.SET_VALUE_CONSTANT_PLUGIN_ID, new SetValueConstantMeta()));
    TransformMeta a = add(pipelineMeta, dummy("a"));
    TransformMeta b = add(pipelineMeta, dummy("b"));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, constant));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(constant, a));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(constant, b));
    constant.setDistributes(true);

    assertRefused(pipelineMeta, "constant", "distributes its rows over 2 next transforms");

    constant.setDistributes(false);
    assertRuns(pipelineMeta);
  }

  @Test
  void theErrorHopAndTargetStreamsAreNotDistributed() throws Exception {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta in =
        add(
            pipelineMeta,
            of("in", SparkConst.SET_VALUE_CONSTANT_PLUGIN_ID, new SetValueConstantMeta()));
    TransformMeta out = add(pipelineMeta, dummy("out"));
    TransformMeta errors = add(pipelineMeta, dummy("errors"));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, out));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, errors));
    TransformErrorMeta errorMeta = new TransformErrorMeta(in, errors);
    errorMeta.setEnabled(true);
    in.setTransformErrorMeta(errorMeta);
    assertNull(SparkRefusals.distribute(pipelineMeta, in));

    PipelineMeta filtered = new PipelineMeta();
    TransformMeta source = add(filtered, dummy("in"));
    FilterRowsMeta filterMeta = new FilterRowsMeta();
    TransformMeta filter =
        add(filtered, of("filter", SparkConst.FILTER_ROWS_PLUGIN_ID, filterMeta));
    TransformMeta yes = add(filtered, dummy("yes"));
    TransformMeta no = add(filtered, dummy("no"));
    filtered.addPipelineHop(new PipelineHopMeta(source, filter));
    filtered.addPipelineHop(new PipelineHopMeta(filter, yes));
    filtered.addPipelineHop(new PipelineHopMeta(filter, no));
    filterMeta.setTrueTransformName("yes");
    filterMeta.setFalseTransformName("no");
    assertNull(SparkRefusals.distribute(filtered, filter));
  }

  @Test
  void mirrorPartitioningIsRefused() throws Exception {
    TransformMeta mirrored = dummy("mirrored");
    TransformPartitioningMeta partitioning = new TransformPartitioningMeta();
    partitioning.setMethodType(TransformPartitioningMeta.PARTITIONING_METHOD_MIRROR);
    mirrored.setTransformPartitioningMeta(partitioning);

    assertRefused(pipeline(dummy("in"), mirrored), "mirrored", "Mirror");
  }

  @Test
  void aBannedTransformInTheChildPipelineOfAMappingIsRefused() throws Exception {
    Path child = folder.resolve("child.hpl");
    PipelineMeta childMeta = pipeline(dummy("input"), of("mask", "MaskFields", new DummyMeta()));
    childMeta.setName("child");
    Files.writeString(child, childMeta.getXml(new Variables()));
    SimpleMappingMeta meta = new SimpleMappingMeta();
    meta.setFilename(child.toString());
    TransformMeta mapping = of("mapping", "SimpleMapping", meta);
    PipelineMeta pipelineMeta = pipeline(dummy("in"), mapping);
    pipelineMeta.setMetadataProvider(new MemoryMetadataProvider());

    assertRefused(
        pipelineMeta, "mapping", "'mapping': its child pipeline 'child' runs on Spark with it.");

    Files.writeString(child, pipeline(dummy("input"), dummy("output")).getXml(new Variables()));
    assertRuns(pipelineMeta);
  }

  /** The run refuses before Spark starts, and the badge of the transform says the same. */
  private static void assertRefused(PipelineMeta pipelineMeta, String transform, String part)
      throws Exception {
    HopPipelineMetaToSparkConverter converter =
        new HopPipelineMetaToSparkConverter(
            new Variables(),
            pipelineMeta,
            new MemoryMetadataProvider(),
            "spark",
            new SparkPipelineRunConfiguration());
    HopException e = assertThrows(HopException.class, converter::validatePipeline);
    assertTrue(e.getMessage().contains(part), e.getMessage());

    SparkTransformPlan plan = plan(pipelineMeta).get(transform);
    assertEquals(Kind.REFUSED, plan.kind());
    assertTrue(plan.reason().contains(part), plan.reason());
  }

  private static void assertRuns(PipelineMeta pipelineMeta) throws Exception {
    new HopPipelineMetaToSparkConverter(
            new Variables(),
            pipelineMeta,
            new MemoryMetadataProvider(),
            "spark",
            new SparkPipelineRunConfiguration())
        .validatePipeline();
    for (SparkTransformPlan plan : plan(pipelineMeta).values()) {
      assertTrue(plan.kind() != Kind.REFUSED, plan.reason());
    }
  }

  private static Map<String, SparkTransformPlan> plan(PipelineMeta pipelineMeta) throws Exception {
    return HopPipelineMetaToSparkConverter.plan(
        new Variables(), pipelineMeta, new SparkPipelineRunConfiguration());
  }

  /** The transforms in a row, each hop from one to the next. */
  private static PipelineMeta pipeline(TransformMeta... transforms) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (int i = 0; i < transforms.length; i++) {
      pipelineMeta.addTransform(transforms[i]);
      if (i > 0) {
        pipelineMeta.addPipelineHop(new PipelineHopMeta(transforms[i - 1], transforms[i]));
      }
    }
    return pipelineMeta;
  }

  private static TransformMeta add(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    pipelineMeta.addTransform(transformMeta);
    return transformMeta;
  }

  private static TransformMeta dummy(String name) {
    return of(name, SparkConst.DUMMY_PLUGIN_ID, new DummyMeta());
  }

  private static TransformMeta of(String name, String pluginId, ITransformMeta meta) {
    TransformMeta transformMeta = new TransformMeta(name, meta);
    transformMeta.setTransformPluginId(pluginId);
    return transformMeta;
  }
}
