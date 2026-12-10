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

package org.apache.hop.reflection.pipeline.xp;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.reflection.pipeline.meta.PipelineLog;
import org.apache.hop.reflection.pipeline.meta.PipelineToLogLocation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests which pipelines a Pipeline Log object logs: all of them, the listed ones or all except the
 * listed ones.
 */
class PipelineStartLoggingXpTest {

  @TempDir Path tempDir;

  @Test
  void anEmptyListLogsEveryPipeline() throws Exception {
    PipelineLog pipelineLog = new PipelineLog("log");
    pipelineLog.setPipelinesToLog(List.of());
    IPipelineEngine<PipelineMeta> pipeline = pipelineWithFilename("whatever.hpl");

    assertTrue(PipelineStartLoggingXp.shouldLogPipeline(new Variables(), pipelineLog, pipeline));

    // With the exclude option set an empty list still logs everything: nothing is excluded.
    //
    pipelineLog.setExcludeListedPipelines(true);
    assertTrue(PipelineStartLoggingXp.shouldLogPipeline(new Variables(), pipelineLog, pipeline));
  }

  @Test
  void aFilledListLogsOnlyTheListedPipelines() throws Exception {
    Path listed = Files.createFile(tempDir.resolve("listed.hpl"));
    Path other = Files.createFile(tempDir.resolve("other.hpl"));

    PipelineLog pipelineLog = new PipelineLog("log");
    pipelineLog.setPipelinesToLog(List.of(new PipelineToLogLocation(listed.toString())));

    assertTrue(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(listed.toString())));
    assertFalse(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(other.toString())));
  }

  @Test
  void aFilledListWithExcludeLogsEverythingExceptTheListedPipelines() throws Exception {
    Path listed = Files.createFile(tempDir.resolve("listed.hpl"));
    Path other = Files.createFile(tempDir.resolve("other.hpl"));

    PipelineLog pipelineLog = new PipelineLog("log");
    pipelineLog.setPipelinesToLog(List.of(new PipelineToLogLocation(listed.toString())));
    pipelineLog.setExcludeListedPipelines(true);

    assertFalse(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(listed.toString())));
    assertTrue(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(other.toString())));
  }

  @Test
  void aPipelineWithoutAFilenameIsNeverListed() throws Exception {
    Path listed = Files.createFile(tempDir.resolve("listed.hpl"));

    PipelineLog pipelineLog = new PipelineLog("log");
    pipelineLog.setPipelinesToLog(List.of(new PipelineToLogLocation(listed.toString())));

    // An unsaved pipeline can't be in the list: only the exclude option logs it.
    //
    assertFalse(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(null)));

    pipelineLog.setExcludeListedPipelines(true);
    assertTrue(
        PipelineStartLoggingXp.shouldLogPipeline(
            new Variables(), pipelineLog, pipelineWithFilename(null)));
  }

  @SuppressWarnings("unchecked")
  private static IPipelineEngine<PipelineMeta> pipelineWithFilename(String filename) {
    IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    when(pipeline.getFilename()).thenReturn(filename);
    return pipeline;
  }
}
