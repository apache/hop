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

package org.apache.hop.reflection.workflow.xp;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.reflection.workflow.meta.WorkflowLog;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engines.remote.RemoteWorkflowEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Workflow Log runs where the workflow runs. For a remote run that is the Hop Server, which logs
 * the workflow itself: the client fires WorkflowStart too, and must not log the run a second time.
 */
class WorkflowStartLoggingXpTest {

  @TempDir Path tempDir;

  @Test
  void aRemoteRunIsNotLoggedOnTheClient() throws Exception {
    RemoteWorkflowEngine remote = mock(RemoteWorkflowEngine.class);

    new WorkflowStartLoggingXp()
        .callExtensionPoint(mock(ILogChannel.class), new Variables(), remote);

    verifyNoInteractions(remote);
  }

  @Test
  void anEmptyListLogsEveryWorkflow() throws Exception {
    WorkflowLog workflowLog = new WorkflowLog("log");
    workflowLog.setWorkflowToLog(List.of());

    assertTrue(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename("whatever.hwf")));

    // With the exclude option set an empty list still logs everything: nothing is excluded.
    //
    workflowLog.setExcludeListedWorkflows(true);
    assertTrue(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename("whatever.hwf")));
  }

  @Test
  void aFilledListLogsOnlyTheListedWorkflows() throws Exception {
    Path listed = Files.createFile(tempDir.resolve("listed.hwf"));
    Path other = Files.createFile(tempDir.resolve("other.hwf"));

    WorkflowLog workflowLog = new WorkflowLog("log");
    workflowLog.setWorkflowToLog(List.of(listed.toString()));

    assertTrue(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename(listed.toString())));
    assertFalse(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename(other.toString())));
  }

  @Test
  void aFilledListWithExcludeLogsEverythingExceptTheListedWorkflows() throws Exception {
    Path listed = Files.createFile(tempDir.resolve("listed.hwf"));
    Path other = Files.createFile(tempDir.resolve("other.hwf"));

    WorkflowLog workflowLog = new WorkflowLog("log");
    workflowLog.setWorkflowToLog(List.of(listed.toString()));
    workflowLog.setExcludeListedWorkflows(true);

    assertFalse(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename(listed.toString())));
    assertTrue(
        WorkflowStartLoggingXp.shouldLogWorkflow(
            new Variables(), workflowLog, workflowWithFilename(other.toString())));
  }

  @SuppressWarnings("unchecked")
  private static IWorkflowEngine<WorkflowMeta> workflowWithFilename(String filename) {
    IWorkflowEngine<WorkflowMeta> workflow = mock(IWorkflowEngine.class);
    when(workflow.getFilename()).thenReturn(filename);
    return workflow;
  }
}
