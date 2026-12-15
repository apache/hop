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

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.beam.engines.direct.BeamDirectPipelineRunConfiguration;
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
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RecordedTransformErrorPipelineTest extends SingleTransformPipelineTestBase {

  @TempDir Path tempDir;

  @BeforeAll
  static void initHopEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @BeforeEach
  void registerTransform() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(
            RecordErrorMeta.class.getName(), TransformPluginType.class, Transform.class);
    var serializer = metadataProvider.getSerializer(PipelineRunConfiguration.class);
    PipelineRunConfiguration config = serializer.load(NAME_RUN_CONFIG);
    config.setExecutionInfoLocationName(null);
    config.setExecutionDataProfileName(null);
    serializer.save(config);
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

  @ParameterizedTest
  @ValueSource(strings = {"1", "500"})
  void recordedFatalErrorFailsBatchedDirectRunner(String bufferSize) throws Exception {
    var serializer = metadataProvider.getSerializer(PipelineRunConfiguration.class);
    PipelineRunConfiguration config = serializer.load(NAME_RUN_CONFIG);
    BeamDirectPipelineRunConfiguration direct =
        (BeamDirectPipelineRunConfiguration) config.getEngineRunConfiguration();
    direct.setStreamingHopTransformsBufferSize(bufferSize);
    serializer.save(config);
    clearOutputFolder();
    assertFalse(runPipeline(pipeline("fail", true)).getResult().getResult());
  }

  @Test
  void recordedBatchCompleteErrorFailsDirectRunner() throws Exception {
    clearOutputFolder();
    // With one row there is no later processElement call to notice the error.
    Path input = tempDir.resolve("single-customer.txt");
    try (var rows = Files.lines(Path.of(INPUT_CUSTOMERS_FILE))) {
      Files.writeString(input, rows.findFirst().orElseThrow() + "\n");
    }
    assertFalse(
        runPipeline(pipeline("fail-on-batch-complete", false, input.toString()))
            .getResult()
            .getResult());
  }

  @Test
  void successfulBatchedTransformStillEmitsItsRows() throws Exception {
    assertEquals(100, runAndGetOutputLines(pipeline("pass", true)).size());
  }

  private PipelineMeta pipeline(String transformName) throws Exception {
    return pipeline(transformName, false);
  }

  private PipelineMeta pipeline(String transformName, boolean batched) throws Exception {
    return pipeline(transformName, batched, INPUT_CUSTOMERS_FILE);
  }

  private PipelineMeta pipeline(String transformName, boolean batched, String inputLocation)
      throws Exception {
    FileDefinition definition = BeamPipelineMetaUtil.createCustomersInputFileDefinition();
    metadataProvider.getSerializer(FileDefinition.class).save(definition);

    PipelineMeta pipeline = new PipelineMeta();
    pipeline.setName("recorded-transform-error");
    pipeline.setMetadataProvider(metadataProvider);

    BeamInputMeta inputMeta = new BeamInputMeta();
    inputMeta.setInputLocation(inputLocation);
    inputMeta.setFileDefinitionName(definition.getName());
    TransformMeta input = new TransformMeta("input", inputMeta);
    input.setTransformPluginId("BeamInput");

    TransformMeta transform = new TransformMeta(transformName, new RecordErrorMeta());
    transform.setTransformPluginId(RecordErrorMeta.ID);
    if (batched) {
      transform.setCopiesString("BATCH");
    }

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
    public void batchComplete() {
      if ("fail-on-batch-complete".equals(getTransformName())) {
        setErrors(1);
      }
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
