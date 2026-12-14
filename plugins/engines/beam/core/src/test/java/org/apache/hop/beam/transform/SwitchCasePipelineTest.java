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

package org.apache.hop.beam.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hop.beam.util.BeamPipelineMetaUtil;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.junit.jupiter.api.Test;

class SwitchCasePipelineTest extends PipelineTestBase {

  @Test
  void testSwitchCasePipeline() throws Exception {

    PipelineMeta pipelineMeta =
        BeamPipelineMetaUtil.generateSwitchCasePipelineMeta(
            "io-switch-case-output", "INPUT", "OUTPUT", metadataProvider);

    IPipelineEngine<PipelineMeta> pipeline;
    try {
      pipeline = createRunPipeline(variables, pipelineMeta);
    } catch (Exception e) {
      e.printStackTrace();
      throw e;
    }

    assertEquals(0, pipeline.getErrors());
    // Every customer goes to the target of its state, or to the default target
    assertEquals(1L, componentMetric(pipeline, "AR", Pipeline.METRIC_WRITTEN));
    assertEquals(3L, componentMetric(pipeline, "FL", Pipeline.METRIC_WRITTEN));
    assertEquals(2L, componentMetric(pipeline, "NY", Pipeline.METRIC_WRITTEN));
    assertEquals(4L, componentMetric(pipeline, "CA", Pipeline.METRIC_WRITTEN));
    assertEquals(90L, componentMetric(pipeline, "Default", Pipeline.METRIC_WRITTEN));
    assertEquals(100L, componentMetric(pipeline, "OUTPUT", Pipeline.METRIC_OUTPUT));
  }
}
