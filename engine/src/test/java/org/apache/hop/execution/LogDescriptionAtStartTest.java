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

package org.apache.hop.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LoggingBuffer;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.apache.hop.workflow.engines.local.LocalWorkflowEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class LogDescriptionAtStartTest {

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void pipelineLogsADescriptionAndNothingWhenBlankOrDisabled() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("customers");
    meta.setDescription("Loads ${SRC}");
    meta.setExtendedDescription("From CRM");
    LocalPipelineEngine on = new LocalPipelineEngine(meta);
    on.getPipelineRunConfiguration().setLogDescriptionAtStart(true);
    on.setVariable("SRC", "customers");
    on.prepareExecution();
    String logged = text(on.getLogChannelId());
    assertTrue(logged.contains("Loads customers") && logged.contains("From CRM"), logged);

    meta.setDescription("Hidden text");
    meta.setExtendedDescription(null);
    LocalPipelineEngine off = new LocalPipelineEngine(meta);
    off.prepareExecution();
    assertFalse(text(off.getLogChannelId()).contains("Hidden text"), text(off.getLogChannelId()));

    assertEquals(lines(pipeline("   ", " \n ", false)), lines(pipeline("   ", " \n ", true)));
  }

  @Test
  void workflowLogsADescriptionAndNothingWhenBlank() throws Exception {
    WorkflowMeta meta = new WorkflowMeta();
    meta.setName("nightly");
    meta.setExtendedDescription("After hours");
    meta.addAction(new ActionMeta(new ActionStart("START")));
    LocalWorkflowEngine on = new LocalWorkflowEngine(meta);
    on.getWorkflowRunConfiguration().setLogDescriptionAtStart(true);
    on.startExecution();
    assertTrue(text(on.getLogChannelId()).contains("After hours"), text(on.getLogChannelId()));

    assertEquals(lines(workflow("  ", false)), lines(workflow("  ", true)));
  }

  private static LocalPipelineEngine pipeline(String description, String extended, boolean enabled)
      throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("customers");
    meta.setDescription(description);
    meta.setExtendedDescription(extended);
    LocalPipelineEngine engine = new LocalPipelineEngine(meta);
    engine.getPipelineRunConfiguration().setLogDescriptionAtStart(enabled);
    return engine;
  }

  private static LocalWorkflowEngine workflow(String description, boolean enabled)
      throws Exception {
    WorkflowMeta meta = new WorkflowMeta();
    meta.setName("nightly");
    meta.setDescription(description);
    meta.setExtendedDescription(" \t ");
    meta.addAction(new ActionMeta(new ActionStart("START")));
    LocalWorkflowEngine engine = new LocalWorkflowEngine(meta);
    engine.getWorkflowRunConfiguration().setLogDescriptionAtStart(enabled);
    engine.startExecution();
    return engine;
  }

  private static String text(String logChannelId) {
    return HopLogStore.getAppender().getBuffer(logChannelId, false).toString();
  }

  /** Lines for this execution. An extra description log makes the flag-on run longer. */
  private static int lines(LocalPipelineEngine pipeline) throws Exception {
    pipeline.prepareExecution();
    return lines(pipeline.getLogChannelId());
  }

  private static int lines(LocalWorkflowEngine workflow) {
    return lines(workflow.getLogChannelId());
  }

  private static int lines(String logChannelId) {
    LoggingBuffer appender = HopLogStore.getAppender();
    return appender
        .getLogBufferFromTo(logChannelId, false, 0, appender.getLastBufferLineNr())
        .size();
  }
}
