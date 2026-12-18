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

package org.apache.hop.beam.engines.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.PipelineOptionsInternal;
import org.apache.hop.beam.engines.BeamBasePipelineEngineTest;
import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.core.plugins.HopURLClassLoader;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BeamFlinkPipelineEngineTest extends BeamBasePipelineEngineTest {

  @Test
  void testFlinkPipelineEngine() throws Exception {

    // [collection] avoids MiniCluster startup; BATCH_FORCED is the Flink default for batch jobs.
    BeamFlinkPipelineRunConfiguration configuration =
        new BeamFlinkPipelineRunConfiguration("[collection]", "1");
    configuration.setEnginePluginId("BeamFlinkPipelineEngine");
    configuration.setTempLocation(System.getProperty("java.io.tmpdir"));
    PipelineRunConfiguration pipelineRunConfiguration =
        new PipelineRunConfiguration(
            "flink",
            "description",
            "",
            Arrays.asList(new DescribedVariable("VAR1", "flink1", "description1")),
            configuration,
            null,
            false);
    // Save the metadata
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(pipelineRunConfiguration);

    PipelineMeta pipelineMeta =
        BeamPipelineMetaUtil.generateBeamInputOutputPipelineMeta(
            "input-process-output", "INPUT", "OUTPUT", metadataProvider);

    IPipelineEngine<PipelineMeta> engine =
        createAndExecutePipeline(
            pipelineRunConfiguration.getName(), metadataProvider, pipelineMeta);
    validateInputOutputEngineMetrics(engine);

    assertEquals("flink1", engine.getVariable("VAR1"));
    assertNull(((BeamFlinkPipelineEngine) engine).getFlinkJobId());
  }

  @Test
  void flinkJobIdIsFixedBeforeSubmission() throws Exception {
    BeamFlinkPipelineRunConfiguration configuration =
        new BeamFlinkPipelineRunConfiguration("127.0.0.1:9", "1");
    configuration.setEnginePluginId("BeamFlinkPipelineEngine");
    configuration.setTempLocation(System.getProperty("java.io.tmpdir"));
    PipelineRunConfiguration pipelineRunConfiguration =
        new PipelineRunConfiguration(
            "flink-job-id",
            "description",
            "",
            Arrays.asList(new DescribedVariable("VAR1", "flink1", "description1")),
            configuration,
            null,
            false);
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(pipelineRunConfiguration);

    PipelineMeta pipelineMeta =
        BeamPipelineMetaUtil.generateBeamInputOutputPipelineMeta(
            "flink-job-id", "INPUT", "OUTPUT", metadataProvider);
    IPipelineEngine<PipelineMeta> engine =
        PipelineEngineFactory.createPipelineEngine(
            variables, pipelineRunConfiguration.getName(), metadataProvider, pipelineMeta);
    engine.prepareExecution();

    Path confDir = null;
    try {
      BeamFlinkPipelineEngine flinkEngine = (BeamFlinkPipelineEngine) engine;
      String jobId = flinkEngine.getFlinkJobId();
      assertNotNull(jobId);
      assertEquals(jobId, JobID.fromHexString(jobId).toHexString());

      FlinkPipelineOptions options =
          flinkEngine.getBeamPipeline().getOptions().as(FlinkPipelineOptions.class);
      confDir = Path.of(options.getFlinkConfDir());
      assertEquals(
          jobId,
          GlobalConfiguration.loadConfiguration(confDir.toString())
              .get(PipelineOptionsInternal.PIPELINE_FIXED_JOB_ID));

      ExecutionState state = flinkEngine.capturePipelineExecutionState();
      assertEquals(jobId, state.getDetails().get(BeamFlinkPipelineEngine.DETAIL_FLINK_JOB_ID));
    } finally {
      FlinkJobConfiguration.delete(confDir);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"[local]", "127.0.0.1:8081", "flink-jobmanager:8081"})
  void fixedJobIdForLocalAndRemoteMasters(String master) {
    assertTrue(BeamFlinkPipelineEngine.acceptsFixedJobId(master));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "[auto]", "[collection]"})
  void noFixedJobIdWhereFlinkIgnoresTheConfDir(String master) {
    assertFalse(BeamFlinkPipelineEngine.acceptsFixedJobId(master));
  }

  /**
   * #10071: with no Flink client environment (Hop GUI, hop-run) the auto master runs embedded, so
   * it gets the plugin's class path and a fixed job id like [local].
   */
  @Test
  void autoMasterWithoutClusterIsEmbedded() {
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded("[auto]", () -> true));
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded(" [auto] ", () -> true));
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded("", () -> true));
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded("[local]", () -> false));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("[auto]", () -> false));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("[collection]", () -> true));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("flink-jobmanager:8081", () -> true));
  }

  /** A test JVM has no flink run environment: Flink hands out a local one. */
  @Test
  void autoMasterRunsLocallyOutsideFlinkRun() {
    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    assertTrue(BeamFlinkPipelineEngine.autoMasterRunsLocally(options));
    options.setStreaming(true);
    assertTrue(BeamFlinkPipelineEngine.autoMasterRunsLocally(options));
  }

  @Test
  void autoMasterWithoutClusterGetsFlinkJobId() throws Exception {
    BeamFlinkPipelineRunConfiguration configuration =
        new BeamFlinkPipelineRunConfiguration("[auto]", "1");
    configuration.setEnginePluginId("BeamFlinkPipelineEngine");
    configuration.setTempLocation(System.getProperty("java.io.tmpdir"));
    PipelineRunConfiguration pipelineRunConfiguration =
        new PipelineRunConfiguration(
            "flink-auto", "description", "", Arrays.asList(), configuration, null, false);
    metadataProvider.getSerializer(PipelineRunConfiguration.class).save(pipelineRunConfiguration);

    PipelineMeta pipelineMeta =
        BeamPipelineMetaUtil.generateBeamInputOutputPipelineMeta(
            "flink-auto", "INPUT", "OUTPUT", metadataProvider);
    IPipelineEngine<PipelineMeta> engine =
        PipelineEngineFactory.createPipelineEngine(
            variables, pipelineRunConfiguration.getName(), metadataProvider, pipelineMeta);
    engine.prepareExecution();

    Path confDir = null;
    try {
      BeamFlinkPipelineEngine flinkEngine = (BeamFlinkPipelineEngine) engine;
      String jobId = flinkEngine.getFlinkJobId();
      assertNotNull(jobId);
      FlinkPipelineOptions options =
          flinkEngine.getBeamPipeline().getOptions().as(FlinkPipelineOptions.class);
      confDir = Path.of(options.getFlinkConfDir());
      assertEquals(
          jobId,
          GlobalConfiguration.loadConfiguration(confDir.toString())
              .get(PipelineOptionsInternal.PIPELINE_FIXED_JOB_ID));
    } finally {
      FlinkJobConfiguration.delete(confDir);
    }
  }

  /** Only embedded Flink runs in this JVM: a cluster cannot reach the plugin's jars. */
  @Test
  void onlyTheLocalMasterIsEmbedded() {
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded("[local]"));
    assertTrue(BeamFlinkPipelineEngine.runsEmbedded(" [local] "));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("[collection]"));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("[auto]"));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded("flink-jobmanager:8081"));
    assertFalse(BeamFlinkPipelineEngine.runsEmbedded(null));
  }

  /**
   * A plugin's URLs come decoded (a space stays a space) or encoded, depending on how the plugin
   * was found. Flink gets encoded file URIs either way, with ';' encoded too, as it splits the
   * class path on it.
   */
  @Test
  void thePluginClasspathIsEncoded() throws Exception {
    URL[] urls = {
      new URL("file:/opt/hop/plugins/engines/beam/hop-engines-beam.jar"),
      new URL("file:/opt/my hop/plugins/a;b/x.jar"),
      new URL("file:/opt/my%20hop/plugins/beam/lib/y.jar")
    };
    try (HopURLClassLoader pluginClassLoader =
        new HopURLClassLoader(urls, getClass().getClassLoader(), "beam")) {
      assertEquals(
          List.of(
              "file:/opt/hop/plugins/engines/beam/hop-engines-beam.jar",
              "file:/opt/my%20hop/plugins/a%3Bb/x.jar",
              "file:/opt/my%20hop/plugins/beam/lib/y.jar"),
          BeamFlinkPipelineEngine.embeddedClasspath(pluginClassLoader));
    }
  }

  /** On a flat class path (a fat jar, tests) Flink sees the Beam classes already. */
  @Test
  void aFlatClasspathAddsNothing() {
    assertEquals(List.of(), BeamFlinkPipelineEngine.embeddedClasspath(getClass().getClassLoader()));
  }
}
