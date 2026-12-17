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

package org.apache.hop.spark.gui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.mapping.SimpleMappingMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.util.SparkConst;
import org.apache.hop.spark.util.SparkRunMode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The badges are planned again when something that changes the plan changes. */
class SparkPlanBadgesTest {

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void theSparkRunModeOfATransformChangesTheFingerprint() {
    TransformMeta in = dummy("in");
    TransformMeta out = dummy("out");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(in);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, out));
    int before = SparkPlanBadges.fingerprint(pipelineMeta, new Variables());

    SparkRunMode.setOverride(out, SparkRunMode.OVERRIDE_FORCE_DRIVER_ONLY);
    int driver = SparkPlanBadges.fingerprint(pipelineMeta, new Variables());
    SparkRunMode.setOverride(out, SparkRunMode.OVERRIDE_INHERIT);

    assertNotEquals(before, driver);
    assertEquals(before, SparkPlanBadges.fingerprint(pipelineMeta, new Variables()));
  }

  @Test
  void anErrorHopChangesTheFingerprint() {
    TransformMeta in = dummy("in");
    TransformMeta out = dummy("out");
    TransformMeta errors = dummy("errors");
    PipelineMeta pipelineMeta = new PipelineMeta();
    for (TransformMeta transformMeta : new TransformMeta[] {in, out, errors}) {
      pipelineMeta.addTransform(transformMeta);
    }
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, out));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, errors));
    TransformErrorMeta errorMeta = new TransformErrorMeta(in, errors);
    errorMeta.setEnabled(true);
    in.setTransformErrorMeta(errorMeta);
    int before = SparkPlanBadges.fingerprint(pipelineMeta, new Variables());

    errorMeta.setMaxErrors("10");

    assertNotEquals(before, SparkPlanBadges.fingerprint(pipelineMeta, new Variables()));
  }

  @Test
  void savingTheChildPipelineOfAMappingChangesTheFingerprint(@TempDir Path folder)
      throws Exception {
    Path child = folder.resolve("child.hpl");
    Files.writeString(child, "<pipeline/>");
    Files.setLastModifiedTime(child, FileTime.fromMillis(1_000_000_000_000L));
    SimpleMappingMeta meta = new SimpleMappingMeta();
    meta.setFilename(child.toString());
    TransformMeta mapping = new TransformMeta("mapping", meta);
    mapping.setTransformPluginId("SimpleMapping");
    TransformMeta in = dummy("in");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(in);
    pipelineMeta.addTransform(mapping);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, mapping));
    int before = SparkPlanBadges.fingerprint(pipelineMeta, new Variables());

    Files.setLastModifiedTime(child, FileTime.fromMillis(1_000_000_060_000L));

    assertNotEquals(before, SparkPlanBadges.fingerprint(pipelineMeta, new Variables()));
  }

  @Test
  void theBadgesPlanWithTheDefaultNativeSparkRunConfiguration() throws Exception {
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    save(metadataProvider, "a-local", new LocalPipelineRunConfiguration(), true);
    save(metadataProvider, "c-spark", new SparkPipelineRunConfiguration(), false);
    SparkPipelineRunConfiguration noNative = new SparkPipelineRunConfiguration();
    noNative.setNativeTransforms(false);
    save(metadataProvider, "b-spark", noNative, false);

    // No native Spark one is the default: the first by name
    SparkPlanBadges.PlannedFor plannedFor = SparkPlanBadges.plannedFor(metadataProvider);
    assertEquals("b-spark", plannedFor.name());
    assertFalse(plannedFor.configuration().isNativeTransforms());

    MemoryMetadataProvider withDefault = new MemoryMetadataProvider();
    save(withDefault, "b-spark", new SparkPipelineRunConfiguration(), false);
    save(withDefault, "c-spark", noNative, true);
    assertEquals("c-spark", SparkPlanBadges.plannedFor(withDefault).name());

    assertNull(SparkPlanBadges.plannedFor(new MemoryMetadataProvider()).name());
    assertNull(SparkPlanBadges.plannedFor(null).name());
  }

  private static void save(
      MemoryMetadataProvider metadataProvider,
      String name,
      IPipelineEngineRunConfiguration engineRunConfiguration,
      boolean defaultSelection)
      throws Exception {
    PipelineRunConfiguration runConfiguration = new PipelineRunConfiguration();
    runConfiguration.setName(name);
    runConfiguration.setEngineRunConfiguration(engineRunConfiguration);
    runConfiguration.setDefaultSelection(defaultSelection);
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);
  }

  private static TransformMeta dummy(String name) {
    TransformMeta transformMeta = new TransformMeta(name, new DummyMeta());
    transformMeta.setTransformPluginId(SparkConst.DUMMY_PLUGIN_ID);
    return transformMeta;
  }
}
