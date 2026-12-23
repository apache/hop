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

package org.apache.hop.telemetry;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hop.core.Const;
import org.apache.hop.core.IExtensionData;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.Slf4jLoggingEventListener;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.execution.context.ExecutionScope;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.workflow.Workflow;
import org.apache.hop.workflow.WorkflowChildLaunch;
import org.apache.hop.workflow.WorkflowExecutionExtension;
import org.apache.hop.www.ServerRequestObservation;

/**
 * Plugin-local SDK and execution records. Execution lifespan is independent of thread activation:
 * only the existing ExecutionContexts listener makes a context current and restores it on the same
 * thread. No execution record owns a thread-local Scope.
 */
public final class OtelRuntime {

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private static volatile OtelRuntime instance;

  private final OtelSdkRegistry registry;
  private final ConcurrentMap<String, OtelConsumerSupport.ActiveSpan> executions =
      new ConcurrentHashMap<>();
  private final ReentrantLock lifecycleLock = new ReentrantLock();
  private volatile boolean closed;
  private final ExecutionScope contextRegistration;
  private final Slf4jLoggingEventListener.TraceRegistration logTraceRegistration;
  private final OtelLogBridge logBridge = new OtelLogBridge(this);

  // Guarded by lifecycleLock. Hop's existing parent logging objects retain their channel ID
  // while a child can still refer to them. Values contain neither the key nor an SDK lease.
  private final Map<String, Ancestry> ancestry = new WeakHashMap<>();

  // Reserved only from scheduling until start, cancellation, launch failure, or host shutdown.
  private final Map<ILoggingObject, ScheduledParent> scheduledParents = new IdentityHashMap<>();

  private record ScheduledParent(String id, Ancestry ancestry) {}

  private record Ancestry(
      Context context,
      HopLifecycle.Owner owner,
      String runId,
      OtelSdkRegistry.Definition definition) {}

  private final Map<HttpSpan, HopLifecycle.Owner> serverRequests = new HashMap<>();
  private final Map<HopLifecycle.Owner, OtelSdkRegistry.SdkLease> serverLeases = new HashMap<>();

  // Only the standalone entry point installs this process-wide fallback.
  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private volatile CliRun cliRun;

  private record CliRun(HopLifecycle.Owner owner, OtelSdkRegistry.SdkLease lease, Span span) {}

  private final Map<HopLifecycle.Owner, AutoCloseable> ownerClosers = new HashMap<>();

  private OtelRuntime(final ClassLoader serviceClassLoader) {
    this.registry = new OtelSdkRegistry(serviceClassLoader, Const.getHopVersion());
    this.contextRegistration = ExecutionContexts.addListener(this::activate);
    this.logTraceRegistration = Slf4jLoggingEventListener.addTraceResolver(this::logTraceIds);
  }

  private boolean attach(final HopLifecycle.Owner owner) {
    if (owner == null) {
      return true;
    }
    lifecycleLock.lock();
    try {
      if (closed || owner.isClosed()) {
        return false;
      }
      if (ownerClosers.containsKey(owner)) {
        return true;
      }
      final AutoCloseable closer = () -> closeOwner(owner);
      if (!owner.register(closer)) {
        return false;
      }
      ownerClosers.put(owner, closer);
      return true;
    } finally {
      lifecycleLock.unlock();
    }
  }

  private void closeOwner(final HopLifecycle.Owner owner) {
    boolean lastOwner = false;
    lifecycleLock.lock();
    try {
      if (ownerClosers.remove(owner) == null) {
        return;
      }
      executions
          .entrySet()
          .removeIf(
              entry -> {
                if (entry.getValue().owner != owner) {
                  return false;
                }
                entry.getValue().close();
                return true;
              });
      for (final var entry : List.copyOf(serverRequests.entrySet())) {
        if (entry.getValue() == owner) {
          entry.getKey().finish(0, true);
        }
      }
      final var cli = cliRun;
      if (cli != null && cli.owner() == owner) {
        closeCli(cli);
      }
      final var serverLease = serverLeases.remove(owner);
      if (serverLease != null) {
        serverLease.close();
      }
      ancestry.values().removeIf(parent -> parent.owner() == owner);
      scheduledParents.values().removeIf(parent -> parent.ancestry().owner() == owner);
      lastOwner = ownerClosers.isEmpty();
      if (lastOwner) {
        closeLocked();
      }
    } finally {
      lifecycleLock.unlock();
      if (lastOwner) {
        registry.awaitShutdown();
      }
    }
  }

  private void closeLocked() {
    if (closed) {
      return;
    }
    closed = true;
    contextRegistration.close();
    logTraceRegistration.close();
    logBridge.unregister();
    try {
      for (final var request : List.copyOf(serverRequests.keySet())) {
        request.finish(0, true);
      }
      for (final var record : executions.values()) {
        record.close();
      }
    } finally {
      executions.clear();
      ancestry.clear();
      scheduledParents.clear();
      serverLeases.clear();
      try {
        final var cli = cliRun;
        if (cli != null) {
          closeCli(cli);
        }
      } finally {
        registry.beginClose();
        ownerClosers.forEach(HopLifecycle.Owner::deregister);
        ownerClosers.clear();
      }
    }
  }

  /** Returns the plugin runtime, replacing an explicitly closed instance on the next use. */
  public static OtelRuntime get() {
    var runtime = instance;
    if (runtime == null || runtime.closed) {
      synchronized (OtelRuntime.class) {
        runtime = instance;
        if (runtime == null || runtime.closed) {
          runtime = new OtelRuntime(OtelRuntime.class.getClassLoader());
          instance = runtime;
        }
      }
    }
    return runtime;
  }

  public static OtelRuntime getIfPresent() {
    final var runtime = instance;
    return runtime == null || runtime.closed ? null : runtime;
  }

  OtelSdkRegistry registry() {
    return registry;
  }

  /** Registers once; the bridge itself owns registration idempotence. */
  void ensureLogBridgeRegistered() {
    logBridge.register();
  }

  OtelConsumerSupport.ActiveSpan findActiveSpan(final String logChannelId) {
    return logChannelId == null ? null : executions.get(logChannelId);
  }

  private Slf4jLoggingEventListener.TraceIds logTraceIds(final String channelId) {
    if (closed) {
      return null;
    }
    final var record = findActiveSpan(channelId);
    if (record != null && record.span.getSpanContext().isValid()) {
      return traceIds(record.span);
    }
    final var cli = cliRun;
    return cli == null ? null : traceIds(cli.span());
  }

  private static Slf4jLoggingEventListener.TraceIds traceIds(final Span span) {
    final var context = span.getSpanContext();
    return context.isValid()
        ? new Slf4jLoggingEventListener.TraceIds(context.getTraceId(), context.getSpanId())
        : null;
  }

  Context cliLogContext() {
    final var cli = cliRun;
    return cli == null ? Context.root() : cli.span().storeInContext(Context.root());
  }

  private ExecutionScope activate(final String channelId) {
    final var record = findActiveSpan(channelId);
    if (record == null) {
      return null;
    }
    final Scope scope = record.context.makeCurrent();
    return scope::close;
  }

  void startCliRun(final HopLifecycle.Owner owner) {
    lifecycleLock.lock();
    try {
      if (cliRun != null || !attach(owner)) {
        return;
      }
      // Process settings control the launcher span and logs; run overrides still control children.
      final var lease = registry.acquire(Map.of("otel.metrics.exporter", "none"));
      if (lease == null) {
        return;
      }
      if (!lease.isLogsEnabled() && !lease.isTracesEnabled()) {
        lease.close();
        return;
      }
      final var span =
          lease.isTracesEnabled()
              ? OtelConsumerSupport.tracer(lease).spanBuilder("hop-run").setNoParent().startSpan()
              : Span.getInvalid();
      cliRun = new CliRun(owner, lease, span);
      if (lease.isLogsEnabled()) {
        logBridge.startCli(lease);
      }
    } finally {
      lifecycleLock.unlock();
    }
  }

  private void closeCli(final CliRun cli) {
    cliRun = null;
    logBridge.stopCli(cli.lease());
    try {
      cli.span().end();
    } finally {
      cli.lease().close();
    }
  }

  void startServerRequest(
      final ServerRequestObservation request, final Map<String, String> overrides) {
    lifecycleLock.lock();
    try {
      if (closed || !attach(request.owner())) {
        return;
      }
      final var lease =
          serverLeases.computeIfAbsent(request.owner(), unused -> registry.acquire(overrides));
      if (lease == null || !lease.isTracesEnabled()) {
        return;
      }
      final var method =
          switch (request.method()) {
            case "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH" ->
                request.method();
            default -> "_OTHER";
          };
      final var span =
          OtelConsumerSupport.tracer(lease)
              .spanBuilder(method)
              .setSpanKind(SpanKind.SERVER)
              .setNoParent()
              .setAttribute("http.request.method", method)
              .startSpan();
      final var observation = new HttpSpan(span);
      if (request.register(observation)) {
        serverRequests.put(observation, request.owner());
      } else {
        span.end();
      }
    } finally {
      lifecycleLock.unlock();
    }
  }

  private final class HttpSpan implements ServerRequestObservation.Observer {
    private final SpanContext context;
    private Span span;

    private HttpSpan(final Span span) {
      this.context = span.getSpanContext();
      this.span = span;
    }

    @Override
    public void finish(final int status, final boolean failed) {
      lifecycleLock.lock();
      try {
        if (span == null) {
          return;
        }
        try {
          if (status > 0) {
            span.setAttribute("http.response.status_code", (long) status);
          }
          if (failed || status >= 500) {
            span.setStatus(StatusCode.ERROR);
          }
          span.end();
        } finally {
          span = null;
          serverRequests.remove(this);
        }
      } finally {
        lifecycleLock.unlock();
      }
    }
  }

  public void startPipeline(final IPipelineEngine<?> pipeline) {
    final var meta = pipeline.getPipelineMeta();
    final var definition =
        new OtelSdkRegistry.Definition(
            "pipeline",
            meta == null || meta.isNameSynchronizedWithFilename() ? null : meta.getName());
    startExecution(
        pipeline.getLogChannelId(),
        "pipeline",
        definition.name(),
        pipeline,
        parentId(pipeline),
        null,
        definition,
        HopLifecycle.executionOwner(pipeline),
        ServerRequestObservation.take(pipeline));
  }

  public void finishPipeline(final Pipeline pipeline) {
    finishExecution(
        pipeline.getLogChannelId(),
        "pipeline",
        pipeline.getErrors(),
        pipeline.isStopped(),
        null,
        pipeline.getRunFailure() == null ? List.of() : List.of(pipeline.getRunFailure()));
  }

  void observeChildLaunch(final WorkflowChildLaunch launch) {
    lifecycleLock.lock();
    try {
      if (!launch.scheduled()) {
        scheduledParents.remove(launch.child());
      } else if (!closed) {
        final var parent = ancestry.get(launch.parentLogChannelId());
        if (parent != null && (parent.owner() == null || !parent.owner().isClosed())) {
          scheduledParents.put(
              launch.child(), new ScheduledParent(launch.parentLogChannelId(), parent));
        }
      }
    } finally {
      lifecycleLock.unlock();
    }
  }

  public void startWorkflow(final ILoggingObject workflow) {
    lifecycleLock.lock();
    try {
      final var scheduled = scheduledParents.remove(workflow);
      final var meta = workflow instanceof Workflow execution ? execution.getWorkflowMeta() : null;
      final var definition =
          new OtelSdkRegistry.Definition(
              "workflow",
              meta == null || meta.isNameSynchronizedWithFilename() ? null : meta.getName());
      startExecution(
          workflow.getLogChannelId(),
          "workflow",
          definition.name(),
          workflow instanceof IVariables variables ? variables : null,
          scheduled == null ? parentId(workflow) : scheduled.id(),
          scheduled == null ? null : scheduled.ancestry(),
          definition,
          HopLifecycle.executionOwner(workflow),
          ServerRequestObservation.take(workflow instanceof IExtensionData data ? data : null));
    } finally {
      lifecycleLock.unlock();
    }
  }

  public void finishWorkflow(final ILoggingObject workflow) {
    long errors = 0;
    ExecutionFailure failure = null;
    if (workflow instanceof Workflow execution) {
      errors = execution.getErrors();
      final var result = execution.getResult();
      if (result != null) {
        errors = Math.max(errors, result.getNrErrors());
      }
      failure = execution.getRunFailure();
      if (failure != null) {
        errors = Math.max(errors, 1);
      }
    }
    finishExecution(
        workflow.getLogChannelId(),
        "workflow",
        errors,
        workflow instanceof Workflow execution && execution.isStopped(),
        null,
        failure == null ? List.of() : List.of(failure));
  }

  public void startAction(final WorkflowExecutionPayload payload) {
    startExecution(
        payload.actionLogChannelId,
        "action",
        payload.actionMetaName,
        payload.workflowVariables,
        payload.workflow == null ? null : payload.workflow.getLogChannelId());
  }

  public void finishAction(final String actionLogChannelId, final boolean succeeded) {
    finishExecution(actionLogChannelId, "action", succeeded ? 0 : 1, false);
  }

  void finishAction(final WorkflowExecutionExtension terminal) {
    final var failure = terminal.actionFailure;
    finishExecution(
        terminal.actionLogChannelId,
        "action",
        terminal.actionFailed || terminal.throwable != null ? 1 : 0,
        false,
        null,
        failure == null ? List.of() : List.of(failure),
        terminal.exportableActionAttributes,
        terminal.actionPluginId);
  }

  public void startTransform(final TransformExecutionPayload payload) {
    final var pipeline =
        payload.variables instanceof ITransform transform ? transform.getPipeline() : null;
    startExecution(
        payload.logChannelId,
        "transform",
        payload.transformName,
        payload.variables,
        pipeline == null ? null : pipeline.getLogChannelId());
  }

  public void finishTransform(final TransformMetaDataCombi combi) {
    if (combi != null && combi.transform != null) {
      final var transform = combi.transform;
      finishExecution(
          transform.getLogChannelId(),
          "transform",
          Math.max(transform.getErrors(), combi.initFailed ? 1 : 0),
          transform.isStopped(),
          transform,
          transform.getPipeline() instanceof Pipeline pipeline
              ? pipeline.getFailures().stream()
                  .filter(
                      failure ->
                          failure.getComponent() != null
                              && transform
                                  .getLogChannelId()
                                  .equals(failure.getComponent().getExecutionId()))
                  .toList()
              : List.of());
    }
  }

  private void startExecution(
      final String channelId,
      final String kind,
      final String name,
      final IVariables variables,
      final String parentId) {
    startExecution(
        channelId,
        kind,
        name,
        variables,
        parentId,
        null,
        null,
        variables instanceof ILoggingObject logging
            ? HopLifecycle.executionOwner(logging)
            : HopLifecycle.executionOwner(parentId),
        null);
  }

  private void startExecution(
      final String channelId,
      final String kind,
      final String name,
      final IVariables variables,
      final String parentId,
      final Ancestry scheduledParent,
      final OtelSdkRegistry.Definition ownDefinition,
      final HopLifecycle.Owner loggingOwner,
      final ServerRequestObservation request) {
    if (channelId == null) {
      return;
    }
    lifecycleLock.lock();
    try {
      if (closed || executions.containsKey(channelId)) {
        return;
      }
      final var parent = scheduledParent == null ? ancestry.get(parentId) : scheduledParent;
      final var owner =
          request != null ? request.owner() : parent == null ? loggingOwner : parent.owner();
      // Do not store the original channel ID in the value of its own weak-key entry.
      final var runId = parent == null ? new String(channelId) : parent.runId();
      if (!attach(owner)) {
        return;
      }
      final var definition =
          ownDefinition != null || parent == null ? ownDefinition : parent.definition();
      final var lease = registry.acquire(OtelRunOverrides.from(variables), definition);
      if (lease == null) {
        return;
      }
      if (!lease.isTracesEnabled() && !lease.isMetricsEnabled() && !lease.isLogsEnabled()) {
        lease.close();
        return;
      }
      Span span = Span.getInvalid();
      OtelConsumerSupport.ActiveSpan record = null;
      try {
        if (lease.isTracesEnabled()) {
          final var builder =
              OtelConsumerSupport.tracer(lease)
                  .spanBuilder(name == null || name.isBlank() ? kind : kind + " " + name)
                  .setAttribute("hop.execution.kind", kind)
                  .setAttribute("hop.execution.id", channelId)
                  .setAttribute("hop.execution.run.id", runId);
          if (name != null
              && !name.isBlank()
              && ("transform".equals(kind) || "action".equals(kind))) {
            builder.setAttribute("hop." + kind + ".name", name);
          }
          if (parentId != null) {
            builder.setAttribute("hop.execution.parent.id", parentId);
          }
          final var cli = cliRun;
          if (request != null) {
            builder.setNoParent();
          } else if (parent != null
              && Span.fromContext(parent.context()).getSpanContext().isValid()) {
            builder.setParent(parent.context());
          } else if (cli != null && cli.owner() == owner && cli.span().getSpanContext().isValid()) {
            builder.setParent(cli.span().storeInContext(Context.root()));
          } else {
            builder.setNoParent();
          }
          final var http =
              request != null && request.observer() instanceof HttpSpan observed ? observed : null;
          if (http != null && http.context.isValid()) {
            builder.addLink(http.context);
          }
          span = builder.startSpan();
        }
        record = new OtelConsumerSupport.ActiveSpan(span, lease, lease.isMetricsEnabled(), owner);
        if (record.metricsOn) {
          record.metrics.recordStarted(kind);
        }
        if (lease.isLogsEnabled()) {
          ensureLogBridgeRegistered();
        }
        executions.put(channelId, record);
        ancestry.put(
            channelId,
            new Ancestry(
                Span.wrap(span.getSpanContext()).storeInContext(Context.root()),
                owner,
                runId,
                definition));
      } catch (final RuntimeException | Error failure) {
        executions.remove(channelId);
        if (record != null) {
          record.close();
        } else {
          span.end();
          lease.close();
        }
        throw failure;
      }
    } finally {
      lifecycleLock.unlock();
    }
  }

  private void finishExecution(
      final String channelId, final String kind, final long errors, final boolean stopped) {
    finishExecution(channelId, kind, errors, stopped, null, List.of());
  }

  private void finishExecution(
      final String channelId,
      final String kind,
      final long errors,
      final boolean stopped,
      final ITransform transform,
      final List<ExecutionFailure> failures) {
    finishExecution(
        channelId,
        kind,
        errors,
        stopped,
        transform,
        failures,
        ExecutionAttributes.exportableSnapshot(transform),
        transform == null ? null : transform.getTransformPluginId());
  }

  private void finishExecution(
      final String channelId,
      final String kind,
      final long errors,
      final boolean stopped,
      final ITransform transform,
      final List<ExecutionFailure> failures,
      final ExecutionAttributes.ExportSnapshot attributes,
      final String pluginId) {
    if (channelId == null) {
      return;
    }
    lifecycleLock.lock();
    try {
      final var record = executions.remove(channelId);
      if (record == null) {
        return;
      }
      try {
        final var outcome = errors > 0 ? "failure" : stopped ? "cancelled" : "success";
        record.span.setAttribute("hop.execution.outcome", outcome);
        record.span.setAttribute("hop.errors", errors);
        if (pluginId != null) {
          record.span.setAttribute("hop." + kind + ".plugin.id", pluginId);
        }
        if (attributes != null && !attributes.values().isEmpty()) {
          TelemetrySpans.publishComponentAttributes(record, kind, attributes);
        }
        if (transform != null) {
          record.span.setAttribute("hop.transform.copy", (long) transform.getCopy());
          recordRows(record, "read", transform.getLinesRead());
          recordRows(record, "written", transform.getLinesWritten());
          setRowAttribute(record, "input", transform.getLinesInput());
          setRowAttribute(record, "output", transform.getLinesOutput());
          setRowAttribute(record, "updated", transform.getLinesUpdated());
          setRowAttribute(record, "rejected", transform.getLinesRejected());
          if (transform instanceof BaseTransform<?, ?> baseTransform) {
            final var skipped = baseTransform.getLinesSkipped();
            // BaseTransform initializes this optional counter to zero, even when unused.
            if (skipped > 0) {
              setRowAttribute(record, "skipped", skipped);
            }
          }
        }
        final var seenFailures = new HashSet<String>();
        for (final var failure : failures) {
          if (seenFailures.size() == 16) {
            break;
          }
          if (seenFailures.add(failure.getFailureId())) {
            TelemetrySpans.recordFailure(record.span, failure);
          }
        }
        if (errors > 0) {
          record.span.setStatus(StatusCode.ERROR);
        }
        if (record.metricsOn) {
          record.metrics.recordCompleted(kind, outcome);
          record.metrics.recordDurationSeconds(
              kind, outcome, (System.nanoTime() - record.startNanos) / 1_000_000_000d);
        }
      } finally {
        record.close();
      }
    } finally {
      lifecycleLock.unlock();
    }
  }

  private static void recordRows(
      final OtelConsumerSupport.ActiveSpan record, final String rowKind, final long count) {
    setRowAttribute(record, rowKind, count);
    if (record.metricsOn && count > 0) {
      record.metrics.recordRows("transform", rowKind, count);
    }
  }

  private static void setRowAttribute(
      final OtelConsumerSupport.ActiveSpan record, final String rowKind, final long count) {
    if (count >= 0) {
      record.span.setAttribute("hop.rows." + rowKind, count);
    }
  }

  private static String parentId(final ILoggingObject execution) {
    final var parent = execution.getParent();
    return parent == null ? null : parent.getLogChannelId();
  }

  /**
   * Ends execution records and releases registrations/SDKs, never closing another thread's Scope.
   * Waits a bounded time for final export, outside the lifecycle lock.
   */
  public void close() {
    lifecycleLock.lock();
    try {
      closeLocked();
    } finally {
      lifecycleLock.unlock();
      registry.awaitShutdown();
    }
  }

  public record WorkflowExecutionPayload(
      ILoggingObject workflow,
      IVariables workflowVariables,
      String actionLogChannelId,
      String actionMetaName) {}

  public record TransformExecutionPayload(
      String logChannelId, String transformName, IVariables variables) {}
}
