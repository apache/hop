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
 *
 */

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A transform that writes another layout than it declares: on Beam the next transform reads the
 * declared layout, so the rows are put into it, or the transform fails with a clear message.
 */
class WrittenLayoutPipelineTest extends SingleTransformPipelineTestBase {

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTheTransform() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            WrittenLayoutTransformMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  /** The declared fields in another order: the values are taken by name. */
  @Test
  void fieldsWrittenInAnotherOrderAreTakenByName() throws Exception {
    List<String> lines =
        runAndGetOutputLines(pipeline("tag-first", WrittenLayoutTransformMeta.MODE_TAG_FIRST));

    assertEquals(100, lines.size());
    for (String line : lines) {
      String[] values = line.split(",");
      assertEquals(11, values.length, line);
      assertEquals("T", values[10], line);
      Long.parseLong(values[0].trim());
    }
  }

  /** A declared field that is never written: the transform fails and names the fields. */
  @Test
  void aDeclaredFieldThatIsNotWrittenFails() throws Exception {
    clearOutputFolder();
    IPipelineEngine<PipelineMeta> engine =
        createRunPipeline(variables, pipeline("no-tag", WrittenLayoutTransformMeta.MODE_NO_TAG));

    String log = HopLogStore.getAppender().getBuffer(engine.getLogChannelId(), false).toString();
    assertTrue(engine.getErrors() > 0, log);
    assertTrue(log.contains("where it declares"), log);
    assertTrue(log.contains("[tag]"), log);
  }

  /**
   * A transform with two inputs of different layouts: Beam merges them and the transform reads
   * every row with the layout of its first input, here the one with the extra field 'tag'. The rows
   * of the other input get a null tag instead of making the transform fail.
   */
  @Test
  void rowsOfASecondInputGetTheLayoutOfTheFirst() throws Exception {
    PipelineMeta pipelineMeta = pipeline("two-layouts", WrittenLayoutTransformMeta.MODE_TAG_FIRST);
    TransformMeta input = pipelineMeta.findTransform("INPUT");
    TransformMeta dummy = pipelineMeta.findTransform("dummy");
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, dummy));

    List<String> lines = runAndGetOutputLines(pipelineMeta);

    assertEquals(200, lines.size());
    long tagged = lines.stream().filter(line -> line.endsWith(",T")).count();
    assertEquals(100, tagged, String.join("\n", lines));
  }

  /** INPUT -> the transform -> a Dummy, which reads by position -> OUTPUT. */
  private PipelineMeta pipeline(String name, String mode) throws Exception {
    FileDefinition fileDefinition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(fileDefinition);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(name);
    pipelineMeta.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(INPUT_CUSTOMERS_FILE);
    inputMeta.setFileDefinitionName(fileDefinition.getName());
    TransformMeta input = new TransformMeta("INPUT", inputMeta);
    input.setTransformPluginId("BeamInput");

    WrittenLayoutTransformMeta layoutMeta = new WrittenLayoutTransformMeta();
    layoutMeta.setMode(mode);
    TransformMeta middle = new TransformMeta("layout", layoutMeta);
    middle.setTransformPluginId(WrittenLayoutTransformMeta.ID);

    TransformMeta dummy = new TransformMeta("dummy", new DummyMeta());
    dummy.setTransformPluginId("Dummy");

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFileDefinitionName(null);
    outputMeta.setFilePrefix(name);
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("OUTPUT", outputMeta);
    output.setTransformPluginId("BeamOutput");

    pipelineMeta.addTransform(input);
    pipelineMeta.addTransform(middle);
    pipelineMeta.addTransform(dummy);
    pipelineMeta.addTransform(output);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, middle));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(middle, dummy));
    pipelineMeta.addPipelineHop(new PipelineHopMeta(dummy, output));
    return pipelineMeta;
  }
}
