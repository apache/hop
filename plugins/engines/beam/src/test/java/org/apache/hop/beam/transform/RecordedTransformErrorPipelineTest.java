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

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.apache.hop.beam.metadata.FileDefinition;
import org.apache.hop.beam.transforms.io.BeamInputMeta;
import org.apache.hop.beam.transforms.io.BeamOutputMeta;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RecordedTransformErrorPipelineTest extends SingleTransformPipelineTestBase {

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTransform() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            RecordErrorMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @Test
  void recordedFatalErrorFailsDirectRunner() throws Exception {
    clearOutputFolder();
    assertFalse(runPipeline(pipeline("fail")).getResult().getResult());
  }

  @Test
  void successfulTransformStillEmitsItsRows() throws Exception {
    assertEquals(100, runAndGetOutputLines(pipeline("pass")).size());
  }

  private PipelineMeta pipeline(String transformName) throws Exception {
    FileDefinition definition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(definition);

    PipelineMeta pipeline = new PipelineMeta();
    pipeline.setName("recorded-transform-error");
    pipeline.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(INPUT_CUSTOMERS_FILE);
    inputMeta.setFileDefinitionName(definition.getName());
    TransformMeta input = new TransformMeta("input", inputMeta);
    input.setTransformPluginId("BeamInput");

    TransformMeta transform = new TransformMeta(transformName, new RecordErrorMeta());
    transform.setTransformPluginId(RecordErrorMeta.ID);

    BeamOutputMeta outputMeta = new BeamOutputMeta();
    outputMeta.setOutputLocation(OUTPUT_FOLDER);
    outputMeta.setFilePrefix("rows");
    outputMeta.setFileSuffix(".csv");
    outputMeta.setWindowed(false);
    TransformMeta output = new TransformMeta("output", outputMeta);
    output.setTransformPluginId("BeamOutput");

    pipeline.addTransform(input);
    pipeline.addTransform(transform);
    pipeline.addTransform(output);
    pipeline.addPipelineHop(new PipelineHopMeta(input, transform));
    pipeline.addPipelineHop(new PipelineHopMeta(transform, output));
    return pipeline;
  }

  @Transform(
      id = RecordErrorMeta.ID,
      name = "Record an error for Beam tests",
      description = "Stops without throwing after marking an error",
      categoryDescription = "Testing")
  public static class RecordErrorMeta extends BaseTransformMeta<RecordError, RecordErrorData> {
    static final String ID = "BeamRecordedFatalErrorTest";
  }

  public static class RecordErrorData extends BaseTransformData {}

  public static class RecordError extends BaseTransform<RecordErrorMeta, RecordErrorData> {
    public RecordError(
        TransformMeta transformMeta,
        RecordErrorMeta meta,
        RecordErrorData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      Object[] row = getRow();
      if (row == null) {
        setOutputDone();
        return false;
      }
      if ("fail".equals(getTransformName())) {
        setErrors(1);
        stopAll();
        return false;
      }
      putRow(getInputRowMeta(), row);
      return true;
    }
  }
}
