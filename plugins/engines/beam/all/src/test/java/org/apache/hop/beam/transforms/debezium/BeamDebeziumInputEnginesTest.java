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

package org.apache.hop.beam.transforms.debezium;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Debezium input against the runners of every Beam runner plugin. */
class BeamDebeziumInputEnginesTest {
  @BeforeAll
  static void init() throws Exception {
    org.apache.hop.core.HopEnvironment.init();
    org.apache.hop.core.plugins.PluginRegistry.init();
  }

  @Test
  void registeredPluginRejectsSparkAndLocalWhileKeepingTheOtherBeamRunners() {
    var plugin =
        org.apache.hop.core.plugins.PluginRegistry.getInstance()
            .findPluginWithId(
                org.apache.hop.core.plugins.TransformPluginType.class, "BeamDebeziumInput");
    assertNotNull(plugin, "Debezium must be a registered transform plugin");
    var direct = new org.apache.hop.beam.engines.direct.BeamDirectPipelineEngine();
    var flink = new org.apache.hop.beam.engines.flink.BeamFlinkPipelineEngine();
    var dataflow = new org.apache.hop.beam.engines.dataflow.BeamDataFlowPipelineEngine();
    var spark = new org.apache.hop.beam.engines.spark.BeamSparkPipelineEngine();
    assertTrue(
        org.apache.hop.core.plugins.EngineCompatibilityResolver.resolve(
                plugin, "BeamSparkPipelineEngine", spark::supports)
            .isUnsupported());
    assertTrue(
        org.apache.hop.core.plugins.EngineCompatibilityResolver.resolve(
                plugin, "Local", direct::supports)
            .isUnsupported());
    assertTrue(
        org.apache.hop.core.plugins.EngineCompatibilityResolver.resolve(
                plugin, "BeamDirectPipelineEngine", direct::supports)
            .isSupported());
    assertTrue(
        org.apache.hop.core.plugins.EngineCompatibilityResolver.resolve(
                plugin, "BeamFlinkPipelineEngine", flink::supports)
            .isSupported());
    assertTrue(
        org.apache.hop.core.plugins.EngineCompatibilityResolver.resolve(
                plugin, "BeamDataFlowPipelineEngine", dataflow::supports)
            .isSupported());
  }

  @Test
  void sparkIsRejectedBeforeSubmissionBecauseItsStreamingRunnerDoesNotSupportSplittableDoFn() {
    BeamDebeziumInputMeta meta = new BeamDebeziumInputMeta();
    meta.setUsername("cdc");
    var options = PipelineOptionsFactory.create();
    options.setRunner(org.apache.beam.runners.spark.SparkRunner.class);
    Pipeline pipeline = Pipeline.create(options);
    var error =
        assertThrows(
            org.apache.hop.core.exception.HopException.class,
            () ->
                meta.handleTransform(
                    LogChannel.GENERAL,
                    new Variables(),
                    "spark",
                    null,
                    null,
                    null,
                    new PipelineMeta(),
                    new TransformMeta("BeamDebeziumInput", "cdc", meta),
                    new HashMap<>(),
                    pipeline,
                    new RowMeta(),
                    List.of(),
                    null,
                    null));
    assertTrue(error.getMessage().contains("Spark"));
  }
}
