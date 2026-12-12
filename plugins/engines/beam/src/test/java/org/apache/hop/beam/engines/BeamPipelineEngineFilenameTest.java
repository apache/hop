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

package org.apache.hop.beam.engines;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hop.beam.engines.direct.BeamDirectPipelineEngine;
import org.apache.hop.pipeline.PipelineMeta;
import org.junit.jupiter.api.Test;

/** The engine reports a file name before it has a pipeline, as the local Pipeline does. */
class BeamPipelineEngineFilenameTest {

  @Test
  void filenameIsNullBeforeThePipelineIsSet() {
    BeamDirectPipelineEngine engine = new BeamDirectPipelineEngine();
    assertNull(engine.getFilename());
  }

  @Test
  void filenameComesFromThePipeline() {
    BeamDirectPipelineEngine engine = new BeamDirectPipelineEngine();
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setFilename("/tmp/test.hpl");
    engine.setPipelineMeta(pipelineMeta);
    assertEquals("/tmp/test.hpl", engine.getFilename());
  }
}
