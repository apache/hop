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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateComponentMetrics;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.context.LineagePortableFilename;
import org.apache.hop.lineage.context.LineageSubjectType;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.LineagePayload;
import org.apache.hop.lineage.model.PipelineGraphLineagePayload;
import org.apache.hop.lineage.model.RunLifecycleLineagePayload;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;

/**
 * The lineage of a run that an execution information location recorded, as the events the run
 * emitted, or would have emitted with lineage on: the pipeline or workflow, its transforms or
 * actions, the runs they started, and the tables, files and other datasets the transforms declare
 * they read and write. Each event has the time the location recorded for it, and each run the id it
 * ran with, so a run that was already reported while it ran is the same run, not a second one.
 *
 * <p>What a transform read and wrote is what it declares ({@link LineageDefinitions#declaredIo}),
 * resolved with the variables given and the defaults of the parameters: a location does not keep
 * the values the parameters had. Row counts come from the metrics the location kept.
 */
public final class LineageExecutionEvents {

  /** The run that started a pipeline or workflow run, as a live run names it. */
  private record Parent(
      String runId,
      String jobName,
      String workflowName,
      String actionName,
      String pipelineName,
      String transformName,
      String filename) {}

  private final IExecutionInfoLocation location;
  private final IVariables variables;
  private final ILogChannel log;
  private final List<LineageEvent> events = new ArrayList<>();

  private LineageExecutionEvents(
      IExecutionInfoLocation location, IVariables variables, ILogChannel log) {
    this.location = location;
    this.variables = variables;
    this.log = log;
  }

  /**
   * The events of a run and the runs it started.
   *
   * @param location the location that recorded the run
   * @param execution the run: a pipeline or a workflow
   * @param variables the variables to resolve the names of datasets with
   * @param log where problems with a part of the run are logged; that part is left out
   * @return the events, in the order the run emitted them
   */
  public static List<LineageEvent> of(
      IExecutionInfoLocation location, Execution execution, IVariables variables, ILogChannel log)
      throws HopException {
    LineageExecutionEvents converter = new LineageExecutionEvents(location, variables, log);
    converter.run(execution, null, null);
    return converter.events;
  }

  /**
   * @param fallbackStart when the run started if the location kept no time for it: when the
   *     transform, action or run that started it started; null for a run nothing started
   */
  private void run(Execution execution, Parent parent, Long fallbackStart) throws HopException {
    if (execution.getExecutionType() == ExecutionType.Pipeline) {
      pipeline(execution, parent, fallbackStart);
    } else if (execution.getExecutionType() == ExecutionType.Workflow) {
      workflow(execution, parent, fallbackStart);
    }
  }

  private void pipeline(Execution execution, Parent parent, Long fallbackStart)
      throws HopException {
    String runId = execution.getId();
    ExecutionState state = location.getExecutionState(runId, false);
    PipelineMeta meta = pipelineMeta(execution);
    IVariables runVariables =
        meta == null ? variables : LineagePublisher.variablesOf(meta, variables);
    String filename = execution.getFilename();
    long start = startOf(execution, state, fallbackStart);
    long end = time(state == null ? null : state.getExecutionEndDate(), start);
    boolean failed = state != null && state.isFailed();
    Map<String, Map<String, Long>> metrics = metricsOf(state);

    LineageContext.Builder ctx =
        LineageContext.builder()
            .subjectType(LineageSubjectType.PIPELINE)
            .logChannelId(runId)
            .pipelineName(execution.getName());
    LineageRunLifecycleEmitter.fillFilenameFields(ctx, filename, runVariables);
    if (meta != null) {
      LineageRunLifecycleEmitter.fillDescription(ctx, meta.getDescription());
    }
    fillParent(ctx, parent);
    ctx.putAttribute("errors", Long.toString(sum(metrics, Pipeline.METRIC_ERROR.getHeader())));
    LineageContext started = ctx.build();
    add(start, LineageEventKind.RUN_LIFECYCLE, started, lifecycle(RunLifecyclePhase.STARTED));
    if (meta != null) {
      add(
          start,
          LineageEventKind.PIPELINE_GRAPH,
          started,
          new PipelineGraphLineagePayload(LineageRunLifecycleEmitter.pipelineTransitions(meta)));
    }

    List<Execution> children = location.findExecutions(runId);
    Map<String, List<Execution>> launched = launchedRuns(children);
    String portable = portable(filename, runVariables);
    for (Execution transform : transforms(children, meta)) {
      TransformMeta transformMeta = meta == null ? null : meta.findTransform(transform.getName());
      ExecutionState transformState = location.getExecutionState(transform.getId(), false);
      String copyNr = Const.NVL(transform.getCopyNr(), "0");
      boolean transformFailed = transformState != null && transformState.isFailed();
      long transformStart = time(transform.getExecutionStartDate(), start);
      long transformEnd =
          time(transformState == null ? null : transformState.getExecutionEndDate(), end);

      LineageContext.Builder transformCtx =
          LineageContext.builder()
              .subjectType(LineageSubjectType.TRANSFORM)
              .logChannelId(transform.getId())
              .pipelineName(execution.getName())
              .transformName(transform.getName())
              .copyNr(copyNr);
      LineageRunLifecycleEmitter.fillFilenameFields(transformCtx, filename, runVariables);
      transformCtx.putAttribute("pipelineLogChannelId", runId);
      if (transformMeta != null) {
        transformCtx.putAttribute("transformPluginId", transformMeta.getTransformPluginId());
        LineageRunLifecycleEmitter.fillDescription(transformCtx, transformMeta.getDescription());
        LineageTransformLogic.put(transformCtx, transformMeta, runVariables);
      }
      LineageContext transformStarted = transformCtx.build();
      add(
          transformStart,
          LineageEventKind.RUN_LIFECYCLE,
          transformStarted,
          lifecycle(RunLifecyclePhase.STARTED));

      for (Execution child : launched.getOrDefault(transform.getId(), List.of())) {
        run(
            child,
            new Parent(
                transform.getId(),
                execution.getName() + "/" + transform.getName(),
                null,
                null,
                execution.getName(),
                transform.getName(),
                portable),
            transformStart);
      }

      if (transformMeta != null) {
        try {
          for (LineagePayload io :
              LineageDefinitions.declaredIo(
                  meta, transformMeta, runVariables, false, !transformFailed)) {
            add(transformEnd, LineageDefinitions.kindOf(io), transformStarted, io);
          }
        } catch (Exception e) {
          logError(
              "Unable to read what transform '"
                  + transform.getName()
                  + "' of run "
                  + runId
                  + " reads and writes; it is published without it: "
                  + e.getMessage());
        }
      }

      Map<String, Long> counts = metrics.get(transform.getName() + "\u0000" + copyNr);
      putTransformCounts(transformCtx, counts);
      transformCtx.putAttribute(
          "transformErrors", Long.toString(value(counts, Pipeline.METRIC_ERROR.getHeader())));
      RunLifecyclePhase transformPhase =
          transformFailed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED;
      transformCtx.putAttribute(LineageRunLifecycleEmitter.OUTCOME, outcome(transformFailed));
      add(
          transformEnd,
          LineageEventKind.RUN_LIFECYCLE,
          transformCtx.build(),
          lifecycle(transformPhase));
    }

    // Runs the pipeline started itself, not one of its transforms
    for (Execution child : launched.getOrDefault(runId, List.of())) {
      run(
          child,
          new Parent(runId, execution.getName(), null, null, execution.getName(), null, portable),
          start);
    }

    if (state != null && Const.NVL(state.getStatusDescription(), "").startsWith("Stopped")) {
      ctx.putAttribute(LineageRowCounts.STOPPED, "true");
    }
    ctx.putAttribute(
        LineageRowCounts.LINES_INPUT,
        Long.toString(sum(metrics, Pipeline.METRIC_INPUT.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_OUTPUT,
        Long.toString(sum(metrics, Pipeline.METRIC_OUTPUT.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_UPDATED,
        Long.toString(sum(metrics, Pipeline.METRIC_UPDATED.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_REJECTED,
        Long.toString(sum(metrics, Pipeline.METRIC_REJECTED.getHeader())));
    ctx.putAttribute(LineageRunLifecycleEmitter.OUTCOME, outcome(failed));
    add(
        end,
        LineageEventKind.RUN_LIFECYCLE,
        ctx.build(),
        lifecycle(failed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED));
  }

  private void workflow(Execution execution, Parent parent, Long fallbackStart)
      throws HopException {
    String runId = execution.getId();
    ExecutionState state = location.getExecutionState(runId, false);
    WorkflowMeta meta = workflowMeta(execution);
    IVariables runVariables =
        meta == null ? variables : LineagePublisher.variablesOf(meta, variables);
    String filename = execution.getFilename();
    long start = startOf(execution, state, fallbackStart);
    long end = time(state == null ? null : state.getExecutionEndDate(), start);
    boolean failed = state != null && state.isFailed();

    LineageContext.Builder ctx =
        LineageContext.builder()
            .subjectType(LineageSubjectType.WORKFLOW)
            .logChannelId(runId)
            .workflowName(execution.getName());
    LineageRunLifecycleEmitter.fillFilenameFields(ctx, filename, runVariables);
    if (meta != null) {
      LineageRunLifecycleEmitter.fillDescription(ctx, meta.getDescription());
    }
    fillParent(ctx, parent);
    LineageContext started = ctx.build();
    add(start, LineageEventKind.RUN_LIFECYCLE, started, lifecycle(RunLifecyclePhase.STARTED));
    if (meta != null) {
      add(
          start,
          LineageEventKind.WORKFLOW_GRAPH,
          started,
          new PipelineGraphLineagePayload(LineageRunLifecycleEmitter.workflowTransitions(meta)));
    }

    List<Execution> children = location.findExecutions(runId);
    Map<String, List<Execution>> launched = launchedRuns(children);
    String portable = portable(filename, runVariables);
    List<Execution> actions =
        children.stream()
            .filter(child -> child.getExecutionType() == ExecutionType.Action)
            .sorted(byStart())
            .toList();
    for (Execution action : actions) {
      ActionMeta actionMeta = meta == null ? null : meta.findAction(action.getName());
      long actionStart = time(action.getExecutionStartDate(), start);
      LineageContext.Builder actionCtx =
          LineageContext.builder()
              .subjectType(LineageSubjectType.ACTION)
              .logChannelId(action.getId())
              .workflowName(execution.getName())
              .actionName(action.getName());
      LineageRunLifecycleEmitter.fillFilenameFields(actionCtx, filename, runVariables);
      actionCtx.putAttribute("workflowLogChannelId", runId);
      if (actionMeta != null) {
        if (actionMeta.getAction() != null && actionMeta.getAction().getPluginId() != null) {
          actionCtx.putAttribute("actionPluginId", actionMeta.getAction().getPluginId());
        }
        LineageRunLifecycleEmitter.fillDescription(actionCtx, actionMeta.getDescription());
      }
      add(
          actionStart,
          LineageEventKind.RUN_LIFECYCLE,
          actionCtx.build(),
          lifecycle(RunLifecyclePhase.STARTED));

      for (Execution child : launched.getOrDefault(action.getId(), List.of())) {
        run(
            child,
            new Parent(
                action.getId(),
                execution.getName() + "/" + action.getName(),
                execution.getName(),
                action.getName(),
                null,
                null,
                portable),
            actionStart);
      }

      ActionResult result = actionResult(runId, action.getId());
      long actionEnd = result.end() != null ? result.end().getTime() : actionStart;
      if (result.known()) {
        actionCtx.putAttribute("nrErrors", Long.toString(result.errors()));
        actionCtx.putAttribute("result", Boolean.toString(result.result()));
      }
      // As a live run judges an action: errors, or a false result
      boolean actionFailed = result.known() && (result.errors() > 0 || !result.result());
      actionCtx.putAttribute(LineageRunLifecycleEmitter.OUTCOME, outcome(actionFailed));
      add(
          actionEnd,
          LineageEventKind.RUN_LIFECYCLE,
          actionCtx.build(),
          lifecycle(actionFailed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED));
    }

    // Runs the workflow started itself, not one of its actions
    for (Execution child : launched.getOrDefault(runId, List.of())) {
      run(child, new Parent(runId, execution.getName(), null, null, null, null, portable), start);
    }

    // The location keeps whether the workflow failed, not how many errors it had: no error count
    ctx.putAttribute("result", Boolean.toString(!failed));
    ctx.putAttribute(LineageRunLifecycleEmitter.OUTCOME, outcome(failed));
    add(
        end,
        LineageEventKind.RUN_LIFECYCLE,
        ctx.build(),
        lifecycle(failed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED));
  }

  /**
   * When a run started: as the location recorded it, or else when the location registered it, when
   * it ended, or when what started it started. Never the time of the publication, so that a run
   * published twice starts at the same time.
   */
  private static long startOf(Execution execution, ExecutionState state, Long fallbackStart)
      throws HopException {
    Date start = execution.getExecutionStartDate();
    if (start == null) {
      start = execution.getRegistrationDate();
    }
    if (start == null && state != null) {
      start = state.getExecutionEndDate();
    }
    if (start != null) {
      return start.getTime();
    }
    if (fallbackStart != null) {
      return fallbackStart;
    }
    throw new HopException("The location kept no time for run " + execution.getId());
  }

  /** What an action ended with, from the result the location kept: unknown when it kept none. */
  private record ActionResult(boolean known, boolean result, long errors, Date end) {}

  private ActionResult actionResult(String workflowRunId, String actionRunId) {
    try {
      ExecutionData data = location.getExecutionData(workflowRunId, actionRunId);
      if (data == null) {
        return new ActionResult(false, true, 0L, null);
      }
      Date end = data.isFinished() ? data.getCollectionDate() : null;
      RowBuffer rows =
          data.getDataSets() == null
              ? null
              : data.getDataSets().get(ExecutionDataBuilder.KEY_RESULT);
      if (rows == null || rows.getBuffer() == null) {
        return new ActionResult(false, true, 0L, end);
      }
      Map<String, String> values = new HashMap<>();
      for (Object[] row : rows.getBuffer()) {
        if (row != null && row.length >= 2 && row[0] != null) {
          values.put(row[0].toString(), row[1] == null ? null : row[1].toString());
        }
      }
      return new ActionResult(
          true,
          !"false".equalsIgnoreCase(values.get(ExecutionDataBuilder.RESULT_KEY_RESULT)),
          Const.toLong(values.get(ExecutionDataBuilder.RESULT_KEY_ERRORS), 0L),
          end);
    } catch (Exception e) {
      logError("Unable to read the result of action run " + actionRunId + ": " + e.getMessage());
      return new ActionResult(false, true, 0L, null);
    }
  }

  /**
   * The transforms of a pipeline run, upstream first as {@link LineageDefinitions#inGraphOrder}
   * orders them, each copy in turn. Transforms the pipeline doesn't have follow by name.
   */
  private static List<Execution> transforms(List<Execution> children, PipelineMeta meta) {
    Map<String, Integer> order = new HashMap<>();
    if (meta != null) {
      List<TransformMeta> ordered = LineageDefinitions.inGraphOrder(meta);
      for (int i = 0; i < ordered.size(); i++) {
        order.put(ordered.get(i).getName(), i);
      }
    }
    return children.stream()
        .filter(child -> child.getExecutionType() == ExecutionType.Transform)
        .sorted(
            Comparator.comparing(
                    (Execution t) -> order.getOrDefault(t.getName(), Integer.MAX_VALUE))
                .thenComparing(t -> Const.NVL(t.getName(), ""))
                .thenComparing(t -> Const.toInt(t.getCopyNr(), 0)))
        .toList();
  }

  /**
   * The pipelines and workflows a run started, by the transform or action that started them, or by
   * the run itself when it started them directly. In the order they started.
   */
  private static Map<String, List<Execution>> launchedRuns(List<Execution> children) {
    Map<String, List<Execution>> launched = new LinkedHashMap<>();
    children.stream()
        .filter(
            child ->
                child.getExecutionType() == ExecutionType.Pipeline
                    || child.getExecutionType() == ExecutionType.Workflow)
        .sorted(byStart())
        .forEach(
            child ->
                launched
                    .computeIfAbsent(
                        Utils.isEmpty(child.getLaunchedById())
                            ? child.getParentId()
                            : child.getLaunchedById(),
                        k -> new ArrayList<>())
                    .add(child));
    return launched;
  }

  private static Comparator<Execution> byStart() {
    return Comparator.comparing(
        (Execution e) ->
            e.getExecutionStartDate() == null ? 0L : e.getExecutionStartDate().getTime());
  }

  /** The metrics of each transform copy, by name and copy. */
  private static Map<String, Map<String, Long>> metricsOf(ExecutionState state) {
    Map<String, Map<String, Long>> metrics = new LinkedHashMap<>();
    if (state == null || state.getMetrics() == null) {
      return metrics;
    }
    for (ExecutionStateComponentMetrics component : state.getMetrics()) {
      if (component.getMetrics() != null) {
        metrics.put(
            component.getComponentName() + "\u0000" + Const.NVL(component.getComponentCopy(), "0"),
            component.getMetrics());
      }
    }
    return metrics;
  }

  private static void putTransformCounts(LineageContext.Builder ctx, Map<String, Long> counts) {
    if (counts == null) {
      return;
    }
    ctx.putAttribute(
        LineageRowCounts.LINES_READ,
        Long.toString(value(counts, Pipeline.METRIC_READ.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_WRITTEN,
        Long.toString(value(counts, Pipeline.METRIC_WRITTEN.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_INPUT,
        Long.toString(value(counts, Pipeline.METRIC_INPUT.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_OUTPUT,
        Long.toString(value(counts, Pipeline.METRIC_OUTPUT.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_UPDATED,
        Long.toString(value(counts, Pipeline.METRIC_UPDATED.getHeader())));
    ctx.putAttribute(
        LineageRowCounts.LINES_REJECTED,
        Long.toString(value(counts, Pipeline.METRIC_REJECTED.getHeader())));
  }

  private static long value(Map<String, Long> counts, String header) {
    if (counts == null) {
      return 0L;
    }
    Long value = counts.get(header);
    return value == null ? 0L : value;
  }

  private static long sum(Map<String, Map<String, Long>> metrics, String header) {
    long total = 0L;
    for (Map<String, Long> counts : metrics.values()) {
      total += value(counts, header);
    }
    return total;
  }

  /** Fills in who started a run, as a live run does; nothing for a run nothing started. */
  private static void fillParent(LineageContext.Builder ctx, Parent parent) {
    if (parent == null) {
      return;
    }
    if (!Utils.isEmpty(parent.jobName())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_JOB_NAME, parent.jobName());
    }
    if (!Utils.isEmpty(parent.runId())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_RUN_ID, parent.runId());
    }
    if (!Utils.isEmpty(parent.workflowName())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_WORKFLOW_NAME, parent.workflowName());
    }
    if (!Utils.isEmpty(parent.actionName())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_ACTION_NAME, parent.actionName());
    }
    if (!Utils.isEmpty(parent.pipelineName())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_PIPELINE_NAME, parent.pipelineName());
    }
    if (!Utils.isEmpty(parent.transformName())) {
      ctx.putAttribute(
          LineageRunLifecycleEmitter.ATTR_PARENT_TRANSFORM_NAME, parent.transformName());
    }
    if (!Utils.isEmpty(parent.filename())) {
      ctx.putAttribute(LineageRunLifecycleEmitter.ATTR_PARENT_FILENAME, parent.filename());
    }
  }

  private static String portable(String filename, IVariables variables) {
    if (Utils.isEmpty(filename)) {
      return null;
    }
    String portable = LineagePortableFilename.portableKey(filename, variables);
    return Utils.isEmpty(portable) ? filename : portable;
  }

  /** The pipeline as it ran, from the location; null when it kept none that can be read. */
  private PipelineMeta pipelineMeta(Execution execution) {
    if (Utils.isEmpty(execution.getExecutorXml())) {
      return null;
    }
    try {
      PipelineMeta meta =
          new PipelineMeta(
              XmlHandler.loadXmlString(execution.getExecutorXml(), PipelineMeta.XML_TAG),
              metadataOf(execution));
      meta.setFilename(execution.getFilename());
      return meta;
    } catch (Exception e) {
      logError(
          "Unable to read pipeline run "
              + execution.getId()
              + " as it ran; it is published without its datasets: "
              + e.getMessage());
      return null;
    }
  }

  /** The workflow as it ran, from the location; null when it kept none that can be read. */
  private WorkflowMeta workflowMeta(Execution execution) {
    if (Utils.isEmpty(execution.getExecutorXml())) {
      return null;
    }
    try {
      WorkflowMeta meta =
          new WorkflowMeta(
              XmlHandler.loadXmlString(execution.getExecutorXml(), WorkflowMeta.XML_TAG),
              metadataOf(execution),
              variables);
      meta.setFilename(execution.getFilename());
      return meta;
    } catch (Exception e) {
      logError(
          "Unable to read workflow run " + execution.getId() + " as it ran: " + e.getMessage());
      return null;
    }
  }

  /** The metadata the run had: its connections, as the location kept them. */
  private static IHopMetadataProvider metadataOf(Execution execution) throws HopException {
    return Utils.isEmpty(execution.getMetadataJson())
        ? new SerializableMetadataProvider()
        : new SerializableMetadataProvider(execution.getMetadataJson());
  }

  private void add(
      long timestampMillis, LineageEventKind kind, LineageContext context, LineagePayload payload) {
    events.add(
        new LineageEvent(UUID.randomUUID().toString(), timestampMillis, kind, context, payload));
  }

  private static RunLifecycleLineagePayload lifecycle(RunLifecyclePhase phase) {
    return new RunLifecycleLineagePayload(phase, null);
  }

  private static String outcome(boolean failed) {
    return failed ? LineageRunLifecycleEmitter.FAILED : LineageRunLifecycleEmitter.SUCCESS;
  }

  private static long time(Date date, long otherwise) {
    return date == null ? otherwise : date.getTime();
  }

  private void logError(String message) {
    if (log != null) {
      log.logError(message);
    }
  }
}
