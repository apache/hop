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

package org.apache.hop.lineage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageHubBootstrap;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.lineage.model.UnitTestLineagePayload;
import org.apache.hop.lineage.xp.LineageHubPipelineCompletedXp;
import org.apache.hop.lineage.xp.LineageHubPipelineStartXp;
import org.apache.hop.lineage.xp.LineageHubWorkflowStartXp;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * A unit test run runs a copy of the pipeline, with data sets in place of transforms: the sinks set
 * up with the {@code HOP_LINEAGE_*} variables get the test's results, not that run, as the sinks of
 * a run configuration do.
 */
class LineageUnitTestRunTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  /** A pipeline run; a unit test run when {@code unitTest} is set. */
  private static Pipeline run(boolean unitTest) {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("orders");
    Pipeline pipeline = mock(Pipeline.class);
    when(pipeline.getPipelineMeta()).thenReturn(meta);
    when(pipeline.getLogChannelId()).thenReturn("run");
    when(pipeline.getLogChannel()).thenReturn(mock(ILogChannel.class));
    when(pipeline.getExtensionDataMap()).thenReturn(new HashMap<>());
    when(pipeline.resolve(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(pipeline.getVariable(LineageSinkRoutes.VAR_RUN_UNIT_TEST))
        .thenReturn(unitTest ? "Y" : null);
    return pipeline;
  }

  /** A workflow run with the variables of a unit test run, as a Workflow executor in it starts. */
  @SuppressWarnings("unchecked")
  private static IWorkflowEngine<WorkflowMeta> workflowOfAUnitTestRun() {
    WorkflowMeta meta = new WorkflowMeta();
    meta.setName("load");
    IWorkflowEngine<WorkflowMeta> workflow = mock(IWorkflowEngine.class);
    when(workflow.getWorkflowMeta()).thenReturn(meta);
    when(workflow.getLogChannelId()).thenReturn("workflow");
    when(workflow.getLogChannel()).thenReturn(mock(ILogChannel.class));
    when(workflow.getExtensionDataMap()).thenReturn(new HashMap<>());
    when(workflow.getResult()).thenReturn(new Result());
    when(workflow.resolve(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(workflow.getVariable(LineageSinkRoutes.VAR_RUN_UNIT_TEST)).thenReturn("Y");
    return workflow;
  }

  private static LineageHub hubWithVariableSinks() {
    LineageHub hub = mock(LineageHub.class);
    when(hub.isEnabled()).thenReturn(true);
    return hub;
  }

  private static List<LineageEvent> emitted(LineageHub hub) {
    ArgumentCaptor<LineageEvent> events = ArgumentCaptor.forClass(LineageEvent.class);
    verify(hub, atLeastOnce()).emit(events.capture());
    return events.getAllValues();
  }

  @Test
  void aUnitTestRunIsNotReportedToTheVariableSinks() throws Exception {
    Pipeline testRun = run(true);
    LineageHub hub = hubWithVariableSinks();

    LineageContext transform;
    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      assertFalse(LineageSinkRoutes.isEnabled(testRun), "nothing to observe of the run itself");
      assertTrue(LineageSinkRoutes.isUnitTestReported(testRun), "its results are");
      new LineageHubPipelineStartXp().callExtensionPoint(null, null, testRun);
      new LineageHubPipelineCompletedXp().callExtensionPoint(null, null, testRun);
      transform =
          LineageRunLifecycleEmitter.transformContextBuilder(testRun, testRun, "t", "Write", 0)
              .build();
    }

    verifyNoInteractions(hub);
    assertFalse(transform.isForVariableSinks());
  }

  @Test
  void aWorkflowAUnitTestRunStartedIsNotReportedToTheVariableSinks() throws Exception {
    IWorkflowEngine<WorkflowMeta> workflow = workflowOfAUnitTestRun();
    LineageHub hub = hubWithVariableSinks();

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      assertFalse(LineageSinkRoutes.isEnabled(workflow));
      new LineageHubWorkflowStartXp().callExtensionPoint(null, null, workflow);
    }

    verifyNoInteractions(hub);
  }

  @Test
  void disabledLineageDoesNotLookUpTheTestedTransform() {
    final var pipeline = mock(Pipeline.class);
    try (var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class);
        var hub = Mockito.mockStatic(LineageHub.class)) {
      LineageUnitTestEmitter.emit(
          pipeline,
          null,
          "orders-test",
          "Write",
          "orders-golden",
          UnitTestLineagePayload.Result.PASSED,
          null);
      Mockito.verify(pipeline, Mockito.never()).getTransform("Write", 0);
      hub.verifyNoInteractions();
    }
  }

  @Test
  void theResultsOfAUnitTestReachTheVariableSinks() {
    Pipeline testRun = run(true);
    ITransform write = mock(ITransform.class);
    when(write.getPipeline()).thenReturn(testRun);
    when(write.getLogChannel()).thenReturn(mock(ILogChannel.class));
    when(write.getTransformName()).thenReturn("Write");
    when(testRun.getTransform("Write", 0)).thenReturn(write);
    LineageHub hub = hubWithVariableSinks();

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      LineageUnitTestEmitter.emit(
          testRun,
          testRun.getPipelineMeta(),
          "orders-test",
          "Write",
          "orders-golden",
          UnitTestLineagePayload.Result.PASSED,
          null);
    }

    List<LineageEvent> events = emitted(hub);
    assertEquals(1, events.size());
    assertEquals(LineageEventKind.UNIT_TEST, events.get(0).getKind());
    assertTrue(events.get(0).getContext().isForVariableSinks());
  }

  @Test
  void aRunThatIsNoUnitTestIsReportedToTheVariableSinks() {
    Pipeline pipeline = run(false);
    LineageHub hub = hubWithVariableSinks();

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      assertTrue(LineageSinkRoutes.isEnabled(pipeline));
      LineageRunLifecycleEmitter.emitPipeline(pipeline, RunLifecyclePhase.STARTED, null);
    }

    for (LineageEvent event : emitted(hub)) {
      assertTrue(event.getContext().isForVariableSinks(), event.getKind() + " for variable sinks");
    }
  }
}
