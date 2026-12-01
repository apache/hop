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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowMetaBuilder;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateComponentMetrics;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.context.LineageSubjectType;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.RunLifecycleLineagePayload;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.lineage.spi.ILineageSink;
import org.apache.hop.pipeline.Pipeline;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * The runs an execution information location recorded become the events those runs emit: with the
 * ids they ran with, the times the location recorded, how they ended, their counts, and the runs
 * that started them.
 */
class LineageExecutionEventsTest {

  private static final long T0 = 1_700_000_000_000L;

  private IExecutionInfoLocation location;
  private final Map<String, List<Execution>> children = new HashMap<>();

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    location = mock(IExecutionInfoLocation.class);
    when(location.findExecutions(anyString()))
        .thenAnswer(i -> children.getOrDefault((String) i.getArgument(0), List.of()));
  }

  private Execution execution(
      ExecutionType type, String id, String name, String parentId, String launchedById, long at) {
    Execution execution =
        ExecutionBuilder.of()
            .withExecutorType(type)
            .withId(id)
            .withName(name)
            .withParentId(parentId)
            .withLaunchedById(launchedById)
            .withCopyNr(type == ExecutionType.Transform ? "0" : null)
            .withExecutionStartDate(new Date(T0 + at))
            .build();
    if (parentId != null) {
      children.computeIfAbsent(parentId, k -> new ArrayList<>()).add(execution);
    }
    return execution;
  }

  private ExecutionState state(String id, long endAt, boolean failed) throws Exception {
    ExecutionState state = new ExecutionState();
    state.setId(id);
    state.setFailed(failed);
    state.setStatusDescription(failed ? "Finished (with errors)" : "Finished");
    state.setExecutionEndDate(new Date(T0 + endAt));
    when(location.getExecutionState(id, false)).thenReturn(state);
    return state;
  }

  private static ExecutionStateComponentMetrics metrics(
      String transform, long output, long errors) {
    Map<String, Long> metrics = new HashMap<>();
    metrics.put(Pipeline.METRIC_OUTPUT.getHeader(), output);
    metrics.put(Pipeline.METRIC_WRITTEN.getHeader(), output);
    metrics.put(Pipeline.METRIC_ERROR.getHeader(), errors);
    return new ExecutionStateComponentMetrics(transform, "0", metrics);
  }

  private void actionResult(String workflowId, String actionId, boolean result, long endAt)
      throws Exception {
    ExecutionData data = new ExecutionData();
    data.setFinished(true);
    data.setCollectionDate(new Date(T0 + endAt));
    RowBuffer rows =
        new RowBuffer(new RowMetaBuilder().addString("key").addString("value").build());
    rows.addRow(ExecutionDataBuilder.RESULT_KEY_RESULT, Boolean.toString(result));
    rows.addRow(ExecutionDataBuilder.RESULT_KEY_ERRORS, "0");
    Map<String, RowBuffer> dataSets = new HashMap<>();
    dataSets.put(ExecutionDataBuilder.KEY_RESULT, rows);
    data.setDataSets(dataSets);
    when(location.getExecutionData(workflowId, actionId)).thenReturn(data);
  }

  private List<LineageEvent> events(Execution execution) throws Exception {
    return LineageExecutionEvents.of(location, execution, new Variables(), null);
  }

  private static List<LineageEvent> lifecycle(List<LineageEvent> events) {
    return events.stream().filter(e -> e.getKind() == LineageEventKind.RUN_LIFECYCLE).toList();
  }

  private static RunLifecyclePhase phase(LineageEvent event) {
    return ((RunLifecycleLineagePayload) event.getPayload()).getPhase();
  }

  private static String describe(LineageEvent event) {
    LineageContext c = event.getContext();
    return c.getSubjectType() + " " + c.getLogChannelId() + " " + phase(event);
  }

  @Test
  void aPipelineRunKeepsItsIdsTimesOutcomeAndCounts() throws Exception {
    Execution pipeline = execution(ExecutionType.Pipeline, "p1", "orders", null, null, 0);
    ExecutionState state = state("p1", 5_000, false);
    state.setMetrics(List.of(metrics("Write", 3, 0)));
    execution(ExecutionType.Transform, "t1", "Write", "p1", null, 100);
    state("t1", 4_000, false);

    List<LineageEvent> events = lifecycle(events(pipeline));

    assertEquals(
        List.of(
            "PIPELINE p1 STARTED",
            "TRANSFORM t1 STARTED",
            "TRANSFORM t1 FINISHED",
            "PIPELINE p1 FINISHED"),
        events.stream().map(LineageExecutionEventsTest::describe).toList());
    assertEquals(T0, events.get(0).getTimestampMillis());
    assertEquals(T0 + 100, events.get(1).getTimestampMillis());
    assertEquals(T0 + 4_000, events.get(2).getTimestampMillis());
    assertEquals(T0 + 5_000, events.get(3).getTimestampMillis());

    Map<String, String> transform = events.get(2).getContext().getAttributes();
    assertEquals("orders", events.get(2).getContext().getPipelineName());
    assertEquals("Write", events.get(2).getContext().getTransformName());
    assertEquals("p1", transform.get("pipelineLogChannelId"));
    assertEquals(
        LineageRunLifecycleEmitter.SUCCESS, transform.get(LineageRunLifecycleEmitter.OUTCOME));
    assertEquals("3", transform.get(LineageRowCounts.LINES_OUTPUT));
    assertEquals(
        "3", events.get(3).getContext().getAttributes().get(LineageRowCounts.LINES_OUTPUT));
    assertNull(
        events
            .get(0)
            .getContext()
            .getAttributes()
            .get(LineageRunLifecycleEmitter.ATTR_PARENT_RUN_ID),
        "a run nothing started");
  }

  @Test
  void aRunThatFailedFailsWithTheTransformsThatFailed() throws Exception {
    Execution pipeline = execution(ExecutionType.Pipeline, "p1", "orders", null, null, 0);
    state("p1", 5_000, true).setMetrics(List.of(metrics("Write", 0, 1), metrics("Read", 0, 0)));
    execution(ExecutionType.Transform, "t1", "Write", "p1", null, 0);
    state("t1", 4_000, true);
    execution(ExecutionType.Transform, "t2", "Read", "p1", null, 0);
    state("t2", 3_000, false);

    Map<String, RunLifecyclePhase> ends = new HashMap<>();
    for (LineageEvent event : lifecycle(events(pipeline))) {
      if (phase(event) != RunLifecyclePhase.STARTED) {
        ends.put(event.getContext().getLogChannelId(), phase(event));
      }
    }

    assertEquals(RunLifecyclePhase.FAILED, ends.get("p1"));
    assertEquals(RunLifecyclePhase.FAILED, ends.get("t1"));
    assertEquals(RunLifecyclePhase.FINISHED, ends.get("t2"));
  }

  @Test
  void aWorkflowRunHasItsActionsAndTheRunsTheyStarted() throws Exception {
    Execution workflow = execution(ExecutionType.Workflow, "w1", "nightly", null, null, 0);
    state("w1", 9_000, false);
    execution(ExecutionType.Action, "a1", "Load orders", "w1", null, 1_000);
    actionResult("w1", "a1", true, 8_000);
    execution(ExecutionType.Pipeline, "p1", "orders", "w1", "a1", 2_000);
    state("p1", 7_000, false);

    List<LineageEvent> events = lifecycle(events(workflow));

    assertEquals(
        List.of(
            "WORKFLOW w1 STARTED",
            "ACTION a1 STARTED",
            "PIPELINE p1 STARTED",
            "PIPELINE p1 FINISHED",
            "ACTION a1 FINISHED",
            "WORKFLOW w1 FINISHED"),
        events.stream().map(LineageExecutionEventsTest::describe).toList());
    assertEquals(T0 + 8_000, events.get(4).getTimestampMillis(), "when the action ended");
    Map<String, String> started = events.get(2).getContext().getAttributes();
    assertEquals(
        "nightly/Load orders", started.get(LineageRunLifecycleEmitter.ATTR_PARENT_JOB_NAME));
    assertEquals("a1", started.get(LineageRunLifecycleEmitter.ATTR_PARENT_RUN_ID));
    assertEquals("nightly", started.get(LineageRunLifecycleEmitter.ATTR_PARENT_WORKFLOW_NAME));
    assertEquals("Load orders", started.get(LineageRunLifecycleEmitter.ATTR_PARENT_ACTION_NAME));
    assertEquals(LineageSubjectType.ACTION, events.get(1).getContext().getSubjectType());
    assertEquals("w1", events.get(1).getContext().getAttributes().get("workflowLogChannelId"));
  }

  @Test
  void anActionWithAFalseResultFails() throws Exception {
    Execution workflow = execution(ExecutionType.Workflow, "w1", "nightly", null, null, 0);
    state("w1", 9_000, true);
    execution(ExecutionType.Action, "a1", "Check", "w1", null, 1_000);
    actionResult("w1", "a1", false, 2_000);

    List<LineageEvent> events = lifecycle(events(workflow));

    assertEquals(RunLifecyclePhase.FAILED, phase(events.get(2)));
    assertEquals("false", events.get(2).getContext().getAttributes().get("result"));
    assertEquals(RunLifecyclePhase.FAILED, phase(events.get(3)));
    // The location keeps that the workflow failed, not how many errors it had
    Map<String, String> workflowEnd = events.get(3).getContext().getAttributes();
    assertEquals("false", workflowEnd.get("result"));
    assertNull(workflowEnd.get("nrErrors"));
    assertNull(workflowEnd.get("errors"));
  }

  @Test
  void aRunStartedByATransformHasThatTransformAsItsParent() throws Exception {
    Execution pipeline = execution(ExecutionType.Pipeline, "p1", "parent", null, null, 0);
    state("p1", 5_000, false);
    execution(ExecutionType.Transform, "t1", "Run child", "p1", null, 0);
    state("t1", 4_000, false);
    execution(ExecutionType.Pipeline, "c1", "child", "p1", "t1", 1_000);
    state("c1", 2_000, false);

    List<LineageEvent> events = lifecycle(events(pipeline));

    assertEquals(
        List.of(
            "PIPELINE p1 STARTED",
            "TRANSFORM t1 STARTED",
            "PIPELINE c1 STARTED",
            "PIPELINE c1 FINISHED",
            "TRANSFORM t1 FINISHED",
            "PIPELINE p1 FINISHED"),
        events.stream().map(LineageExecutionEventsTest::describe).toList());
    Map<String, String> child = events.get(2).getContext().getAttributes();
    assertEquals("parent/Run child", child.get(LineageRunLifecycleEmitter.ATTR_PARENT_JOB_NAME));
    assertEquals("t1", child.get(LineageRunLifecycleEmitter.ATTR_PARENT_RUN_ID));
    assertEquals("Run child", child.get(LineageRunLifecycleEmitter.ATTR_PARENT_TRANSFORM_NAME));
  }

  @Test
  void onlyTheEndedRunsOfThePeriodArePublished() throws Exception {
    Execution recent = execution(ExecutionType.Pipeline, "recent", "orders", null, null, 0);
    recent.setExecutionStartDate(new Date(System.currentTimeMillis() - 60_000L));
    ExecutionState recentState = state("recent", 0, false);
    recentState.setExecutionEndDate(new Date());
    Execution running = execution(ExecutionType.Workflow, "running", "nightly", null, null, 0);
    running.setExecutionStartDate(new Date(System.currentTimeMillis() - 30_000L));
    when(location.getExecutionState("running", false)).thenReturn(new ExecutionState());
    Execution other = execution(ExecutionType.Pipeline, "other", "customers", null, null, 0);
    other.setExecutionStartDate(new Date(System.currentTimeMillis() - 90_000L));
    state("other", 0, false).setExecutionEndDate(new Date());
    Execution old = execution(ExecutionType.Pipeline, "old", "orders", null, null, 0);
    old.setExecutionStartDate(new Date(System.currentTimeMillis() - 3 * 86_400_000L));
    state("old", 0, false)
        .setExecutionEndDate(new Date(System.currentTimeMillis() - 2 * 86_400_000L));
    for (Execution execution : List.of(recent, running, other, old)) {
      when(location.getExecution(execution.getId())).thenReturn(execution);
    }
    // Newest first, as a location lists them
    when(location.getExecutionIds(anyBoolean(), anyInt()))
        .thenReturn(List.of("running", "recent", "other", "old"));
    ILineageSink sink = mock(ILineageSink.class);

    LineageRunPublisher.Result result =
        new LineageRunPublisher(new Variables(), null, mock(ILogChannel.class))
            .publish(location, sink, LastPeriod.ONE_DAY, "ORD");

    assertEquals(1, result.pipelines());
    assertEquals(0, result.workflows());
    assertEquals(0, result.running(), "the running workflow is not an order run");
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<LineageEvent>> published = ArgumentCaptor.forClass(List.class);
    verify(sink).accept(published.capture());
    assertTrue(
        published.getValue().stream()
            .allMatch(e -> e.getContext().getLogChannelId().equals("recent")));

    LineageRunPublisher.Result all =
        new LineageRunPublisher(new Variables(), null, mock(ILogChannel.class))
            .publish(location, mock(ILineageSink.class), LastPeriod.ONE_DAY, null);
    assertEquals(2, all.pipelines());
    assertEquals(1, all.running(), "not ended yet");
  }

  @Test
  void aChildRunIsPublishedWithItsParentOnly() throws Exception {
    Execution workflow = execution(ExecutionType.Workflow, "w1", "nightly", null, null, 0);
    workflow.setExecutionStartDate(new Date(System.currentTimeMillis() - 60_000L));
    state("w1", 0, false).setExecutionEndDate(new Date());
    Execution child = execution(ExecutionType.Pipeline, "p1", "orders", "w1", null, 0);
    child.setExecutionStartDate(new Date(System.currentTimeMillis() - 50_000L));
    state("p1", 0, false).setExecutionEndDate(new Date());
    when(location.getExecution("w1")).thenReturn(workflow);
    when(location.getExecution("p1")).thenReturn(child);
    when(location.getExecutionIds(anyBoolean(), anyInt())).thenReturn(List.of("p1", "w1"));
    ILineageSink sink = mock(ILineageSink.class);

    LineageRunPublisher.Result result =
        new LineageRunPublisher(new Variables(), null, mock(ILogChannel.class))
            .publish(location, sink, LastPeriod.NONE, null);

    assertEquals(0, result.pipelines());
    assertEquals(1, result.workflows());
    verify(sink, times(1)).accept(any());
  }

  // A workflow that ran without the location started a pipeline that ran with it
  @Test
  void aRunWhoseParentWasNotRecordedIsPublishedOnItsOwn() throws Exception {
    Execution child = execution(ExecutionType.Pipeline, "p1", "orders", "unrecorded", "a0", 0);
    child.setExecutionStartDate(new Date(System.currentTimeMillis() - 50_000L));
    state("p1", 0, false).setExecutionEndDate(new Date());
    when(location.getExecution("p1")).thenReturn(child);
    // As the file location lists them: a run with a parent only among the child runs
    when(location.getExecutionIds(eq(false), anyInt())).thenReturn(List.of());
    when(location.getExecutionIds(eq(true), anyInt())).thenReturn(List.of("p1"));

    LineageRunPublisher.Result result =
        new LineageRunPublisher(new Variables(), null, mock(ILogChannel.class))
            .publish(location, mock(ILineageSink.class), LastPeriod.NONE, null);

    assertEquals(1, result.pipelines());
  }

  private Execution recorded(ExecutionType type, String id, String name, String parentId)
      throws Exception {
    Execution execution = execution(type, id, name, parentId, null, 0);
    when(location.getExecution(id)).thenReturn(execution);
    return execution;
  }

  private static Date hoursAgo(long hours) {
    return new Date(System.currentTimeMillis() - hours * 3_600_000L);
  }

  private LineageRunPublisher.Result publish(ILineageSink sink, LastPeriod period, String filter)
      throws Exception {
    return new LineageRunPublisher(new Variables(), null, mock(ILogChannel.class))
        .publish(location, sink, period, filter);
  }

  // A location lists the run that ended last first, not the run that started last
  @Test
  void aRunThatStartedBeforeThePeriodAndEndedInItIsPublished() throws Exception {
    recorded(ExecutionType.Workflow, "long", "nightly", null).setExecutionStartDate(hoursAgo(48));
    state("long", 0, false).setExecutionEndDate(hoursAgo(1));
    recorded(ExecutionType.Pipeline, "short", "orders", null).setExecutionStartDate(hoursAgo(12));
    state("short", 0, false).setExecutionEndDate(hoursAgo(11));
    recorded(ExecutionType.Pipeline, "ended", "orders", null).setExecutionStartDate(hoursAgo(30));
    state("ended", 0, false).setExecutionEndDate(hoursAgo(25));
    when(location.getExecutionIds(anyBoolean(), anyInt()))
        .thenReturn(List.of("long", "short", "ended"));

    LineageRunPublisher.Result result = publish(mock(ILineageSink.class), LastPeriod.ONE_DAY, null);

    assertEquals(1, result.workflows(), "started two days ago, ended an hour ago");
    assertEquals(1, result.pipelines(), "the run that ended before the period is left out");
  }

  @Test
  void aMatchingRunStartedByARunThatDoesNotMatchIsPublishedOnItsOwn() throws Exception {
    recorded(ExecutionType.Workflow, "w1", "nightly", null);
    state("w1", 9_000, false).setExecutionEndDate(new Date());
    recorded(ExecutionType.Pipeline, "p1", "load-customers", "w1");
    state("p1", 5_000, false).setExecutionEndDate(new Date());
    when(location.getExecutionIds(anyBoolean(), anyInt())).thenReturn(List.of("w1", "p1"));
    ILineageSink sink = mock(ILineageSink.class);

    LineageRunPublisher.Result result = publish(sink, LastPeriod.NONE, "LOAD-");

    assertEquals(1, result.pipelines());
    assertEquals(0, result.workflows());
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<LineageEvent>> published = ArgumentCaptor.forClass(List.class);
    verify(sink).accept(published.capture());
    assertTrue(
        published.getValue().stream().allMatch(e -> e.getContext().getLogChannelId().equals("p1")));
  }

  @Test
  void aMatchingRunStartedByAMatchingRunIsPublishedWithIt() throws Exception {
    recorded(ExecutionType.Workflow, "w0", "load-all", null);
    state("w0", 9_000, false).setExecutionEndDate(new Date());
    recorded(ExecutionType.Workflow, "w1", "nightly", "w0");
    state("w1", 8_000, false).setExecutionEndDate(new Date());
    recorded(ExecutionType.Pipeline, "p1", "load-customers", "w1");
    state("p1", 5_000, false).setExecutionEndDate(new Date());
    when(location.getExecutionIds(anyBoolean(), anyInt())).thenReturn(List.of("p1", "w1", "w0"));
    ILineageSink sink = mock(ILineageSink.class);

    LineageRunPublisher.Result result = publish(sink, LastPeriod.NONE, "load-");

    assertEquals(0, result.pipelines(), "published with load-all, two levels up");
    assertEquals(1, result.workflows());
    verify(sink, times(1)).accept(any());
  }

  // Hop stopped while it ran: the location never got an end
  @Test
  void aRunThatNeverEndedIsOnlyCountedWhileItIsRecent() throws Exception {
    recorded(ExecutionType.Pipeline, "crashed", "orders", null).setExecutionStartDate(hoursAgo(72));
    ExecutionState crashed = new ExecutionState();
    crashed.setUpdateTime(hoursAgo(71));
    when(location.getExecutionState("crashed", false)).thenReturn(crashed);
    recorded(ExecutionType.Pipeline, "running", "orders", null).setExecutionStartDate(hoursAgo(30));
    ExecutionState running = new ExecutionState();
    running.setUpdateTime(new Date());
    when(location.getExecutionState("running", false)).thenReturn(running);
    when(location.getExecutionIds(anyBoolean(), anyInt()))
        .thenReturn(List.of("crashed", "running"));

    assertEquals(1, publish(mock(ILineageSink.class), LastPeriod.ONE_DAY, null).running());
    assertEquals(2, publish(mock(ILineageSink.class), LastPeriod.NONE, null).running());
  }

  @Test
  void aRunWithoutARecordedStartStartsAtTheSameTimeEachTime() throws Exception {
    Execution pipeline = execution(ExecutionType.Pipeline, "p1", "orders", null, null, 0);
    pipeline.setExecutionStartDate(null);
    pipeline.setRegistrationDate(null);
    state("p1", 5_000, false);

    List<LineageEvent> first = lifecycle(events(pipeline));
    List<LineageEvent> second = lifecycle(events(pipeline));

    assertEquals(T0 + 5_000, first.get(0).getTimestampMillis(), "when it ended");
    assertEquals(first.get(0).getTimestampMillis(), second.get(0).getTimestampMillis());
  }

  @Test
  void aRunAWorkflowStartedItselfHasTheWorkflowsFileAsParent() throws Exception {
    Execution workflow = execution(ExecutionType.Workflow, "w1", "nightly", null, null, 0);
    workflow.setFilename("/project/nightly.hwf");
    state("w1", 9_000, false);
    execution(ExecutionType.Pipeline, "p1", "orders", "w1", null, 1_000);
    state("p1", 2_000, false);

    List<LineageEvent> events = lifecycle(events(workflow));

    LineageEvent started =
        events.stream()
            .filter(e -> "p1".equals(e.getContext().getLogChannelId()))
            .findFirst()
            .orElseThrow();
    assertEquals(
        "w1",
        started.getContext().getAttributes().get(LineageRunLifecycleEmitter.ATTR_PARENT_RUN_ID));
    assertNotNull(
        started.getContext().getAttributes().get(LineageRunLifecycleEmitter.ATTR_PARENT_FILENAME));
  }
}
