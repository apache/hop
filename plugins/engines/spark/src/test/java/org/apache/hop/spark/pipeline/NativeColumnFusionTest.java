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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.constant.ConstantMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.spark.core.PassThroughTransformMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.util.SparkRunMode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A native column operation between two Hop transforms that fuse would only add two row
 * conversions: it stays in their chain. Next to a native transform it runs natively.
 */
class NativeColumnFusionTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
    HopLogStore.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            PassThroughTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  /** A Hop transform without a Spark handler. */
  private static TransformMeta hop(String name) {
    return of(name, PassThroughTransformMeta.ID, new PassThroughTransformMeta());
  }

  private static TransformMeta of(String name, String pluginId, Object meta) {
    TransformMeta transformMeta =
        new TransformMeta(name, (org.apache.hop.pipeline.transform.ITransformMeta) meta);
    transformMeta.setTransformPluginId(pluginId);
    return transformMeta;
  }

  /** src -> a -> constants -> b */
  private static PipelineMeta chain(TransformMeta a, TransformMeta b) {
    org.apache.hop.pipeline.transforms.injector.InjectorMeta injector =
        new org.apache.hop.pipeline.transforms.injector.InjectorMeta();
    injector
        .getInjectorFields()
        .add(
            new org.apache.hop.pipeline.transforms.injector.InjectorField(
                "n", "Integer", "-1", "-1"));
    TransformMeta src = of("src", "Injector", injector);
    TransformMeta constants = of("constants", "Constant", new ConstantMeta());
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta t : List.of(src, a, constants, b)) {
      pipelineMeta.addTransform(t);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(src, a));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(a, constants));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(constants, b));
    return pipelineMeta;
  }

  private static Map<String, List<TransformMeta>> chains(PipelineMeta pipelineMeta)
      throws Exception {
    return chains(pipelineMeta, new SparkPipelineRunConfiguration());
  }

  private static Map<String, List<TransformMeta>> chains(
      PipelineMeta pipelineMeta, SparkPipelineRunConfiguration runConfiguration) throws Exception {
    return new HopPipelineMetaToSparkConverter(
            new Variables(), pipelineMeta, new MemoryMetadataProvider(), "spark", runConfiguration)
        .findFusedChains(pipelineMeta.getTransforms());
  }

  @Test
  void betweenTwoHopTransformsItStaysInTheChain() throws Exception {
    Map<String, List<TransformMeta>> chains = chains(chain(hop("a"), hop("b")));

    assertEquals(
        List.of("constants", "b"), chains.get("a").stream().map(TransformMeta::getName).toList());
  }

  @Test
  void nextToANativeTransformItRunsNatively() throws Exception {
    Map<String, List<TransformMeta>> chains =
        chains(chain(hop("a"), of("b", "Dummy", new DummyMeta())));

    assertTrue(chains.isEmpty(), "no chain: " + chains);
  }

  @Test
  void withoutNativeTransformsTheyRunAsHopTransforms() throws Exception {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setNativeTransforms(false);
    Map<String, List<TransformMeta>> chains =
        chains(chain(of("a", "Constant", new ConstantMeta()), hop("b")), runConfiguration);

    assertEquals(
        List.of("constants", "b"), chains.get("a").stream().map(TransformMeta::getName).toList());
  }

  @Test
  void withoutNativeTransformsDummyStaysNative() throws Exception {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setNativeTransforms(false);
    Map<String, List<TransformMeta>> chains =
        chains(chain(hop("a"), of("b", "Dummy", new DummyMeta())), runConfiguration);

    assertEquals(
        List.of("constants"), chains.get("a").stream().map(TransformMeta::getName).toList());
  }

  @Test
  void thePlanShowsTheChainAndWhyAConstantRunsInIt() throws Exception {
    Map<String, SparkTransformPlan> plan =
        HopPipelineMetaToSparkConverter.plan(
            new Variables(), chain(hop("a"), hop("b")), new SparkPipelineRunConfiguration());

    assertEquals(SparkTransformPlan.Kind.HOP_FUSED, plan.get("a").kind());
    assertEquals(SparkTransformPlan.Kind.HOP_FUSED, plan.get("constants").kind());
    assertTrue(
        plan.get("constants").reason().startsWith("Between two Hop transforms"),
        plan.get("constants").reason());
    assertTrue(plan.get("b").reason().contains("a, constants, b"), plan.get("b").reason());
  }

  @Test
  void thePlanShowsNativeTransforms() throws Exception {
    Map<String, SparkTransformPlan> plan =
        HopPipelineMetaToSparkConverter.plan(
            new Variables(),
            chain(hop("a"), of("b", "Dummy", new DummyMeta())),
            new SparkPipelineRunConfiguration());

    assertEquals(SparkTransformPlan.Kind.NATIVE, plan.get("constants").kind());
    assertEquals(SparkTransformPlan.Kind.NATIVE, plan.get("b").kind());
    assertEquals(SparkTransformPlan.Kind.HOP, plan.get("a").kind());
    assertEquals(null, plan.get("a").reason());
  }

  @Test
  void thePlanSaysNativeTransformsAreSwitchedOff() throws Exception {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setNativeTransforms(false);
    Map<String, SparkTransformPlan> plan =
        HopPipelineMetaToSparkConverter.plan(
            new Variables(), chain(hop("a"), of("b", "Dummy", new DummyMeta())), runConfiguration);

    assertEquals(SparkTransformPlan.Kind.HOP_FUSED, plan.get("constants").kind());
    assertTrue(plan.get("constants").reason().contains("switched off"));
    assertEquals(SparkTransformPlan.Kind.NATIVE, plan.get("b").kind());
  }

  @Test
  void thePlanShowsATransformForcedOntoTheDriver() throws Exception {
    TransformMeta a = hop("a");
    SparkRunMode.setOverride(a, SparkRunMode.OVERRIDE_FORCE_DRIVER_ONLY);
    Map<String, SparkTransformPlan> plan =
        HopPipelineMetaToSparkConverter.plan(
            new Variables(), chain(a, hop("b")), new SparkPipelineRunConfiguration());

    assertEquals(SparkTransformPlan.Kind.DRIVER, plan.get("a").kind());
    assertTrue(plan.get("a").reason().contains("Force Driver Only"), plan.get("a").reason());
    assertEquals(SparkTransformPlan.Kind.HOP, plan.get("b").kind());
  }

  @Test
  void thePlanFollowsTheRunConfigurationsRunMode() throws Exception {
    SparkPipelineRunConfiguration runConfiguration = new SparkPipelineRunConfiguration();
    runConfiguration.setGenericTransformRunMode(SparkRunMode.DRIVER_ONLY.name());
    TransformMeta b = hop("b");
    SparkRunMode.setOverride(b, SparkRunMode.OVERRIDE_FORCE_DISTRIBUTED);
    Map<String, SparkTransformPlan> plan =
        HopPipelineMetaToSparkConverter.plan(new Variables(), chain(hop("a"), b), runConfiguration);

    assertEquals(SparkTransformPlan.Kind.DRIVER, plan.get("a").kind());
    assertTrue(plan.get("a").reason().contains("run configuration"), plan.get("a").reason());
    assertEquals(SparkTransformPlan.Kind.HOP, plan.get("b").kind());
    assertTrue(plan.get("b").reason().contains("Force distributed"), plan.get("b").reason());
  }
}
