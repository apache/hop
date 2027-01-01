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
package org.apache.hop.beam.pipeline;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import org.apache.hop.beam.pipeline.handler.BeamKeyedTransforms;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.groupby.GroupByMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BeamChildPipelinesTest {

  private final IVariables variables = new Variables();

  private final IHopMetadataProvider metadataProvider = new MemoryMetadataProvider();

  @TempDir Path folder;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
    PluginRegistry registry = PluginRegistry.getInstance();
    registry.registerPluginClass(
        GroupByMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        ChildMappingTestMeta.class.getName(), TransformPluginType.class, Transform.class);
    registry.registerPluginClass(
        BeamInputMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  /** A child pipeline file with one transform. */
  private String child(String name, ITransformMeta transform, String pluginId) throws Exception {
    PipelineMeta child = new PipelineMeta();
    child.setName(name);
    TransformMeta transformMeta = new TransformMeta("child transform", transform);
    transformMeta.setTransformPluginId(pluginId);
    child.addTransform(transformMeta);
    Path file = folder.resolve(name + ".hpl");
    Files.writeString(file, child.getXml(variables));
    return file.toString();
  }

  private static TransformMeta mapping(String childFile) {
    ChildMappingTestMeta mappingMeta = new ChildMappingTestMeta();
    mappingMeta.setFilename(childFile);
    TransformMeta mapping = new TransformMeta("mapping", mappingMeta);
    mapping.setTransformPluginId("SimpleMapping");
    return mapping;
  }

  @Test
  void aChildPipelineOfRowByRowTransformsRuns() throws Exception {
    assertNull(
        BeamChildPipelines.refusal(
            mapping(child("dummy", new DummyMeta(), "Dummy")), variables, metadataProvider));
  }

  /** Group by needs the end of its input, which it never sees inside the mapping. */
  @Test
  void aTransformThatNeedsTheEndOfItsInputIsRefused() throws Exception {
    GroupByMeta groupBy = new GroupByMeta();
    groupBy.setGroupingFields(new ArrayList<>());
    groupBy.setAggregations(new ArrayList<>());

    String refusal =
        BeamChildPipelines.refusal(
            mapping(child("group", groupBy, "GroupBy")), variables, metadataProvider);

    assertNotNull(refusal);
    assertTrue(refusal.contains("'mapping'") && refusal.contains("'group'"), refusal);
    assertTrue(refusal.contains("needs the end of its input"), refusal);
  }

  /** Beam groups the rows of Unique rows in the pipeline itself, not inside the mapping. */
  @Test
  void aTransformThatReadsTheRowsOfAKeyTogetherIsRefused() {
    // The settings are read from the transform XML, which has none here: it compares every field
    TransformMeta unique = new TransformMeta("unique", new DummyMeta());
    unique.setTransformPluginId(BeamKeyedTransforms.UNIQUE_ROWS_PLUGIN_ID);

    String refusal = BeamChildPipelines.ofTheChildTransform(unique);

    assertNotNull(refusal);
    assertTrue(refusal.contains("needs the rows of a key next to each other"), refusal);
  }

  /** A Beam transform only runs as a native Beam transform. */
  @Test
  void aBeamTransformIsRefused() throws Exception {
    String refusal =
        BeamChildPipelines.refusal(
            mapping(child("beam-input", new BeamInputMeta(), "BeamInput")),
            variables,
            metadataProvider);

    assertNotNull(refusal);
    assertTrue(refusal.contains("only as a native Beam transform"), refusal);
  }

  /** A mapping in the child pipeline is looked into as well. */
  @Test
  void aMappingInTheChildPipelineIsLookedInto() throws Exception {
    GroupByMeta groupBy = new GroupByMeta();
    groupBy.setGroupingFields(new ArrayList<>());
    groupBy.setAggregations(new ArrayList<>());
    ChildMappingTestMeta inner = new ChildMappingTestMeta();
    inner.setFilename(child("group", groupBy, "GroupBy"));

    String refusal =
        BeamChildPipelines.refusal(
            mapping(child("outer", inner, "SimpleMapping")), variables, metadataProvider);

    assertNotNull(refusal);
    assertTrue(refusal.contains("'outer'") && refusal.contains("'group'"), refusal);
  }

  /** A child pipeline that can't be loaded now is left to the run. */
  @Test
  void aChildPipelineThatCannotBeLoadedIsLeftToTheRun() {
    assertNull(
        BeamChildPipelines.refusal(
            mapping(folder.resolve("missing.hpl").toString()), variables, metadataProvider));
  }
}
