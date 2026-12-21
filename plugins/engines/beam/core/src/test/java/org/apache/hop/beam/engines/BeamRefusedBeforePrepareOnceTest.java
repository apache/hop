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

import org.apache.hop.beam.engines.direct.BeamDirectPipelineRunConfiguration;
import org.apache.hop.beam.transform.PipelineTestBase;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A pipeline the Beam engine refuses is refused before the once-per-run work of its transforms: it
 * must not truncate or recreate a table and then not run.
 */
class BeamRefusedBeforePrepareOnceTest extends PipelineTestBase {

  /** How often the engine asked the transform for its once-per-run work. */
  private int asked;

  private class PrepareOnceMeta extends DummyMeta {
    @Override
    public boolean needsPrepareOnce(IVariables variables) {
      asked++;
      return false;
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

    assertEquals(1, asked);
  }

  @Test
  void aRefusedPipelineIsNotPreparedAndNamesEveryReason() {
    add("rows from result", "RowsFromResult");
    add("set variables", "SetVariable");

    String messages = causes(assertThrows(HopException.class, this::prepare));

    assertTrue(messages.contains("Get rows from result"), messages);
    assertTrue(messages.contains("Set variables"), messages);
    assertEquals(0, asked);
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
    assertEquals(0, asked);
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
