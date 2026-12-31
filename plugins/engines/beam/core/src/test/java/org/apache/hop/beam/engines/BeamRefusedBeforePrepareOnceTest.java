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

package org.apache.hop.beam.engines;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.beam.core.BeamDefaults;
import org.apache.hop.beam.engines.direct.BeamDirectPipelineRunConfiguration;
import org.apache.hop.beam.transform.PipelineTestBase;
import org.apache.hop.beam.transforms.window.BeamWindowMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RebalancePartitioner;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transforms.dummy.Dummy;
import org.apache.hop.pipeline.transforms.dummy.DummyData;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A pipeline the Beam engine refuses is refused before the once-per-run work of its transforms: it
 * must not truncate or recreate a table and then not run.
 */
class BeamRefusedBeforePrepareOnceTest extends PipelineTestBase {

  /** How often the once-per-run work of the transform ran. */
  private int prepared;

  private class PrepareOnceMeta extends DummyMeta {
    @Override
    public boolean needsPrepareOnce(IVariables variables) {
      return true;
    }

    @Override
    public ITransform createTransform(
        TransformMeta transformMeta,
        ITransformData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      return new Dummy(transformMeta, this, (DummyData) data, copyNr, pipelineMeta, pipeline) {
        @Override
        public void prepareOnce() {
          // As a transform that leaves out what the engine did already
          if (!isPreparedOnce()) {
            prepared++;
          }
        }
      };
    }

    @Override
    public boolean supportsErrorHandling() {
      return true;
    }
  }

  private PipelineMeta pipelineMeta;

  @BeforeEach
  void createPipeline() throws Exception {
    PipelineRunConfiguration runConfiguration = new PipelineRunConfiguration();
    runConfiguration.setName("refused-before-prepare-once");
    BeamDirectPipelineRunConfiguration engine = new BeamDirectPipelineRunConfiguration();
    engine.setEnginePluginId("BeamDirectPipelineEngine");
    runConfiguration.setEngineRunConfiguration(engine);
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(runConfiguration);

    pipelineMeta =
        BeamPipelineMetaUtil.generateBeamInputOutputPipelineMeta(
            "refused-before-prepare-once", "INPUT", "OUTPUT", metadataProvider);
    add("prepares once", "Dummy");
  }

  @Test
  void anAcceptedPipelineIsPrepared() throws Exception {
    prepare();

    assertEquals(1, prepared);
  }

  @Test
  void aPartitioningMethodBeamLacksIsRefusedBeforeToo() throws Exception {
    add("mirrored", "Dummy")
        .setTransformPartitioningMeta(
            new TransformPartitioningMeta("Mirror", new PartitionSchema("two", List.of("1", "2"))));

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("which Beam does not run"), messages);
    assertEquals(0, prepared);
  }

  @Test
  void aPartitionSchemaWithoutPartitionsIsRefusedBeforeToo() throws Exception {
    add("no partitions", "Dummy")
        .setTransformPartitioningMeta(
            new TransformPartitioningMeta(
                RebalancePartitioner.ID, new PartitionSchema("none", List.of())));

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("has no partitions"), messages);
    assertEquals(0, prepared);
  }

  /** Only building the Beam pipeline shows the window: that too comes before the preparation. */
  @Test
  void aPartitionedTransformInAWindowIsRefusedBeforeToo() throws Exception {
    BeamWindowMeta windowMeta = new BeamWindowMeta();
    windowMeta.setWindowType(BeamDefaults.WINDOW_TYPE_FIXED);
    windowMeta.setDuration("60");
    TransformMeta window = new TransformMeta("window", windowMeta);
    window.setTransformPluginId("BeamWindow");
    pipelineMeta.addTransform(window);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(pipelineMeta.findTransform("INPUT"), window));
    TransformMeta partitioned = new TransformMeta("partitioned", new DummyMeta());
    partitioned.setTransformPluginId("Dummy");
    partitioned.setTransformPartitioningMeta(
        new TransformPartitioningMeta(
            RebalancePartitioner.ID, new PartitionSchema("two", List.of("1", "2"))));
    pipelineMeta.addTransform(partitioned);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(window, partitioned));

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("rows in windows"), messages);
    assertEquals(0, prepared);
  }

  @Test
  void aRefusedPipelineIsNotPreparedAndNamesEveryReason() {
    add("rows from result", "RowsFromResult");
    add("set variables", "SetVariable");

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("Get rows from result"), messages);
    assertTrue(messages.contains("Set variables"), messages);
    assertEquals(0, prepared);
  }

  @Test
  void anErrorHopOnANativeTransformIsRefusedBeforeToo() {
    TransformMeta nativeTransform = add("memory group by", "MemoryGroupBy");
    TransformMeta errors = add("errors", "Dummy");
    pipelineMeta.addPipelineHop(new PipelineHopMeta(nativeTransform, errors));
    TransformErrorMeta errorMeta = new TransformErrorMeta(nativeTransform, errors);
    errorMeta.setEnabled(true);
    nativeTransform.setTransformErrorMeta(errorMeta);

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("which has no error hop"), messages);
    assertEquals(0, prepared);
  }

  private void prepare() throws HopException {
    IPipelineEngine<PipelineMeta> engine =
        PipelineEngineFactory.createPipelineEngine(
            variables, "refused-before-prepare-once", metadataProvider, pipelineMeta);
    engine.prepareExecution();
  }

  /** A transform with the plugin id behind INPUT; what it does doesn't matter before a run. */
  private TransformMeta add(String name, String pluginId) {
    TransformMeta transformMeta = new TransformMeta(name, new PrepareOnceMeta());
    transformMeta.setTransformPluginId(pluginId);
    pipelineMeta.addTransform(transformMeta);
    pipelineMeta.addPipelineHop(
        new PipelineHopMeta(pipelineMeta.findTransform("INPUT"), transformMeta));
    return transformMeta;
  }

  private static String causes(Throwable e) {
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t.getMessage()).append('\n');
    }
    return messages.toString();
  }
}
