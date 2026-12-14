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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.ReadableSpan;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hop.core.IExtensionData;
import org.apache.hop.core.Result;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.failure.FailureCause;
import org.apache.hop.core.failure.FailureComponent;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.workflow.Workflow;
import org.apache.hop.workflow.WorkflowChildLaunch;
import org.apache.hop.workflow.WorkflowExecutionExtension;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Real SDK contexts activated exclusively through Hop's existing observation API. */
class OtelExecutionContextTest {

  private static final Map<String, String> SETTINGS =
      Map.of(
          "otel.sdk.disabled", "false",
          "otel.traces.exporter", "hop-test",
          "otel.metrics.exporter", "none",
          "otel.logs.exporter", "none",
          "otel.service.name", "context-test");

  private OtelRuntime runtime;

  @BeforeEach
  void createRuntime() {
    final var previous = OtelRuntime.getIfPresent();
    if (previous != null) {
      previous.close();
    }
    runtime = OtelRuntime.get();
  }

  @AfterEach
  void closeRuntime() {
    runtime.close();
  }

  @Test
  void invalidConfigurationDoesNotCreateAnExecutionOrActionRecord() {
    final var invalid = new HashMap<>(SETTINGS);
    invalid.put("otel.traces.sampler", "unknown-sampler");
    final var badWorkflow = workflow("bad", invalid);
    runtime.startWorkflow(badWorkflow);
    runtime.startAction(
        new OtelRuntime.WorkflowExecutionPayload(badWorkflow, badWorkflow, "action", "action"));
    assertNull(runtime.findActiveSpan("bad"));
    assertNull(runtime.findActiveSpan("action"));
    runtime.finishAction("action", true);
    runtime.finishWorkflow(badWorkflow);

    final var corrected = workflow("corrected");
    runtime.startWorkflow(corrected);
    assertTrue(runtime.findActiveSpan("corrected").span.isRecording());
    runtime.finishWorkflow(corrected);
  }

  @Test
  void stalledExporterDoesNotBlockExecutionOrHoldTheRuntimeLockDuringClose() throws Exception {
    final var slow = workflow("slow");
    final var other = workflow("other");
    runtime.startWorkflow(slow);
    final var exporter = OtelSdkRegistryTest.latestExporter();
    exporter.shutdownResult = new CompletableResultCode();
    try (final var executor = Executors.newFixedThreadPool(2)) {
      try {
        final var finish = executor.submit(() -> runtime.finishWorkflow(slow));
        assertTrue(exporter.shutdownEntered.await(5, TimeUnit.SECONDS));
        executor
            .submit(
                () -> {
                  runtime.startWorkflow(other);
                  assertTrue(runtime.findActiveSpan("other").span.isRecording());
                  runtime.finishWorkflow(other);
                })
            .get(5, TimeUnit.SECONDS);
        finish.get(5, TimeUnit.SECONDS);

        runtime.startWorkflow(other);
        final var activeExporter = OtelSdkRegistryTest.latestExporter();
        final var closing = executor.submit(runtime::close);
        assertTrue(activeExporter.shutdownEntered.await(5, TimeUnit.SECONDS));
        // Full close still drains the retired SDK, but a late finish must not queue behind it.
        executor.submit(() -> runtime.finishWorkflow(other)).get(5, TimeUnit.SECONDS);
        assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
        exporter.shutdownResult.succeed();
        closing.get(5, TimeUnit.SECONDS);
      } finally {
        exporter.shutdownResult.succeed();
      }
    }
  }

  @Test
  void lifecycleStartDoesNotRebindAnAlreadyOpenActivationSnapshot() {
    final var workflow = workflow("root");
    final var before = Context.current();
    try (final var scope = ExecutionContexts.activate("root")) {
      final var initialActivation = Context.current();
      assertFalse(Span.current().getSpanContext().isValid());
      runtime.startWorkflow(workflow);
      // A lifecycle callback must not mutate scopes opened by this or another listener. The
      // next activation sees the established record; first-root bootstrap ordering is separate.
      assertSame(initialActivation, Context.current());
      try (final var established = ExecutionContexts.activate("root")) {
        assertSame(runtime.findActiveSpan("root").span, Span.current());
      }
      assertSame(initialActivation, Context.current());
      runtime.finishWorkflow(workflow);
    }
    assertSame(before, Context.current());
  }

  @Test
  void lifecycleStartDoesNotBreakAnotherListenersLifoRestoration() {
    final var marker = ContextKey.<String>named("other-listener");
    final var before = Context.current();
    try (final var registration =
        ExecutionContexts.addListener(
            id -> {
              final var scope = Context.current().with(marker, "active").makeCurrent();
              return scope::close;
            })) {
      try (final var scope = ExecutionContexts.activate("root")) {
        assertEquals("active", Context.current().get(marker));
        final var activationSnapshot = Context.current();
        runtime.startWorkflow(workflow("root"));
        assertSame(activationSnapshot, Context.current());
        assertEquals("active", Context.current().get(marker));
      }
      assertSame(before, Context.current());
      assertNull(Context.current().get(marker));
    }
  }

  @Test
  void lifecycleStartAndFinishNeverChangeLauncherContext() {
    final var before = Context.current();
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    assertSame(before, Context.current());
    runtime.finishWorkflow(workflow);
    assertSame(before, Context.current());
  }

  @Test
  void nestedAndRepeatedActivationsReuseOneLifespanAndRestoreLifo() {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    final var root = runtime.findActiveSpan("root").span;
    final var before = Context.current();
    try (final var outer = ExecutionContexts.activate("root")) {
      assertSame(root, Span.current());
      runtime.startAction(
          new OtelRuntime.WorkflowExecutionPayload(workflow, workflow, "action", "a"));
      final var action = runtime.findActiveSpan("action").span;
      try (final var inner = ExecutionContexts.activate("action")) {
        assertSame(action, Span.current());
        try (final var repeated = ExecutionContexts.activate("action")) {
          runtime.startAction(
              new OtelRuntime.WorkflowExecutionPayload(workflow, workflow, "action", "a"));
          assertSame(action, Span.current());
        }
        assertFalse(((ReadableSpan) action).hasEnded());
      }
      assertSame(root, Span.current());
      assertFalse(((ReadableSpan) action).hasEnded());
      runtime.finishAction("action", true);
      assertTrue(((ReadableSpan) action).hasEnded());
    }
    assertSame(before, Context.current());
    assertFalse(((ReadableSpan) root).hasEnded());
    runtime.finishWorkflow(workflow);
  }

  @Test
  void workerActivationAndCompletionCannotLeakScopeOnLauncher() throws Exception {
    final var pipeline = pipeline("pipeline", null);
    runtime.startPipeline(pipeline);
    final var transform = transform("copy", pipeline);
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "copy", transform));
    final var span = runtime.findActiveSpan("copy").span;
    final var launcher = Context.current();
    try (final var executor = Executors.newSingleThreadExecutor()) {
      executor
          .submit(
              () -> {
                final var before = Context.current();
                try (final var scope = ExecutionContexts.activate("copy")) {
                  assertSame(span, Span.current());
                  final var combi = new TransformMetaDataCombi();
                  combi.transform = transform;
                  runtime.finishTransform(combi);
                  assertTrue(((ReadableSpan) span).hasEnded());
                }
                assertSame(before, Context.current());
              })
          .get(5, TimeUnit.SECONDS);
    }
    assertSame(launcher, Context.current());
    runtime.finishPipeline(pipeline);
  }

  @Test
  void delayedChildRetainsAncestryAfterActionCompletion() {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    final var actionId = "delayed-action";
    runtime.startAction(
        new OtelRuntime.WorkflowExecutionPayload(workflow, workflow, actionId, "action"));
    final var parent = runtime.findActiveSpan(actionId).span.getSpanContext();
    final var loggingParent = mock(ILoggingObject.class);
    when(loggingParent.getLogChannelId()).thenReturn(actionId);
    final var child = pipeline("delayed-pipeline", loggingParent);
    runtime.finishAction(actionId, true);
    runtime.finishWorkflow(workflow);

    runtime.startPipeline(child);

    assertEquals(
        parent,
        ((ReadableSpan) runtime.findActiveSpan("delayed-pipeline").span).getParentSpanContext());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void scheduledWorkflowAncestryIsConsumedOnStartOrReleasedOnCancellation(final boolean cancelled)
      throws Exception {
    final var root = workflow("root");
    runtime.startWorkflow(root);
    final var actionId = "scheduling-action";
    runtime.startAction(new OtelRuntime.WorkflowExecutionPayload(root, root, actionId, "action"));
    final var action = runtime.findActiveSpan(actionId).span.getSpanContext();
    final var child = workflow("child");
    final var observer = new OtelWorkflowChildLaunch();
    observer.callExtensionPoint(null, null, new WorkflowChildLaunch(child, actionId, true));
    runtime.finishAction(actionId, true);
    runtime.finishWorkflow(root);
    if (cancelled) {
      observer.callExtensionPoint(null, null, new WorkflowChildLaunch(child, actionId, false));
    }

    runtime.startWorkflow(child);
    final var childSpan = (ReadableSpan) runtime.findActiveSpan("child").span;
    assertEquals(cancelled ? SpanContext.getInvalid() : action, childSpan.getParentSpanContext());
    runtime.finishWorkflow(child);

    // Reusing the engine must not reuse a completed launch's reservation.
    when(child.getLogChannelId()).thenReturn("reused-child");
    runtime.startWorkflow(child);
    final var reused = (ReadableSpan) runtime.findActiveSpan("reused-child").span;
    assertEquals(SpanContext.getInvalid(), reused.getParentSpanContext());
    runtime.finishWorkflow(child);
  }

  @Test
  void parentageComesFromLoggingIdentityNotAmbientThreadContext() {
    final var workflow = workflow("workflow");
    runtime.startWorkflow(workflow);
    final var root = runtime.findActiveSpan("workflow").span;
    runtime.startAction(
        new OtelRuntime.WorkflowExecutionPayload(workflow, workflow, "action", "action"));
    final var action = runtime.findActiveSpan("action").span;
    final var loggingParent = mock(ILoggingObject.class);
    when(loggingParent.getLogChannelId()).thenReturn("action");
    final var pipeline = pipeline("pipeline", loggingParent);
    // Deliberately make a different execution current: it must not determine pipeline parentage.
    try (final var unrelated = root.makeCurrent()) {
      runtime.startPipeline(pipeline);
    }
    final var pipelineSpan = runtime.findActiveSpan("pipeline").span;
    final var transform = transform("copy", pipeline);
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "copy", transform));
    final var transformSpan = runtime.findActiveSpan("copy").span;
    for (final var span : List.of(root, action, pipelineSpan, transformSpan)) {
      assertEquals(
          "workflow",
          ((ReadableSpan) span)
              .toSpanData()
              .getAttributes()
              .get(AttributeKey.stringKey("hop.execution.run.id")));
    }
    assertEquals(root.getSpanContext(), ((ReadableSpan) action).getParentSpanContext());
    assertEquals(action.getSpanContext(), ((ReadableSpan) pipelineSpan).getParentSpanContext());
    assertEquals(
        pipelineSpan.getSpanContext(), ((ReadableSpan) transformSpan).getParentSpanContext());
  }

  @Test
  void unparentedRunDoesNotBorrowAmbientSpan() {
    final var workflow = workflow("other");
    runtime.startWorkflow(workflow);
    final var other = runtime.findActiveSpan("other").span;
    final var pipeline = pipeline("independent", null);
    try (final var scope = other.makeCurrent()) {
      runtime.startPipeline(pipeline);
    }
    final var independent = runtime.findActiveSpan("independent").span;
    assertEquals(SpanContext.getInvalid(), ((ReadableSpan) independent).getParentSpanContext());
    assertFalse(
        other.getSpanContext().getTraceId().equals(independent.getSpanContext().getTraceId()));
  }

  @Test
  void unknownActivationDoesNotChangeTheCallersContextOrInventARecord() {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    try (final var known = ExecutionContexts.activate("root")) {
      final var root = Span.current();
      final var before = Context.current();
      try (final var unknown = ExecutionContexts.activate("unknown")) {
        assertSame(before, Context.current());
        assertNull(runtime.findActiveSpan("unknown"));
      }
      assertSame(root, Span.current());
    }
  }

  @Test
  void runtimeCloseDoesNotCloseAnOpenWorkerScopeOnTheClosingThread() throws Exception {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    final var root = runtime.findActiveSpan("root").span;
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var closingThreadContext = Context.current();
    try (final var executor = Executors.newSingleThreadExecutor()) {
      final var worker =
          executor.submit(
              () -> {
                final var before = Context.current();
                try (final var scope = ExecutionContexts.activate("root")) {
                  entered.countDown();
                  assertTrue(release.await(5, TimeUnit.SECONDS));
                  assertSame(root, Span.current());
                }
                assertSame(before, Context.current());
                return null;
              });
      try {
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        runtime.close();
        assertTrue(((ReadableSpan) root).hasEnded());
        assertSame(closingThreadContext, Context.current());
        assertNull(runtime.findActiveSpan("root"));
      } finally {
        release.countDown();
      }
      worker.get(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void closedRuntimeUnregistersItsContextListenerAndIsReplaced() {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    final var span = runtime.findActiveSpan("root").span;
    runtime.close();
    runtime.close();
    final var replacement = OtelRuntime.get();
    try {
      assertNotSame(runtime, replacement);
      final var before = Context.current();
      try (final var scope = ExecutionContexts.activate("root")) {
        assertFalse(Span.current().getSpanContext().isValid());
      }
      assertSame(before, Context.current());
      assertTrue(((ReadableSpan) span).hasEnded());
    } finally {
      replacement.close();
    }
  }

  @Test
  void actionTerminalThrowableOverridesItsAlreadyReturnedSuccessfulResult() throws Exception {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    runtime.startAction(
        new OtelRuntime.WorkflowExecutionPayload(workflow, workflow, "action", "action"));
    final var span = (ReadableSpan) runtime.findActiveSpan("action").span;
    final var result = new Result();
    result.setResult(true);
    final var terminal = new WorkflowExecutionExtension(workflow, result, null, true);
    terminal.actionLogChannelId = "action";
    terminal.actionExecutionResult = result;
    terminal.throwable = new IllegalStateException("private failure detail");
    terminal.actionPluginId = "WAIT_FOR_FILE";
    terminal.actionAttributes =
        Map.of(
            "hop.action.third_party.unmarked_count", 10L,
            "hop.action.wait_file.check_cycle_s", "private-path-canary",
            "hop.action.wait_file.path", "private-path-canary",
            "hop.action.plugin.id", "private-plugin-canary",
            "hop.execution.id", "private-id-canary");
    final var extensionData = new HashMap<String, Object>();
    final IExtensionData observation = () -> extensionData;
    ExecutionAttributes.mergeExportable(
        observation,
        Map.of(
            "hop.action.third_party.row_count", 10,
            "hop.action.plugin.id", 1,
            "hop.execution.id", 2,
            "hop.transform.third_party.row_count", 3));
    terminal.exportableActionAttributes = ExecutionAttributes.exportableSnapshot(observation);
    new OtelActionFinish().callExtensionPoint(null, workflow, terminal);
    assertTrue(span.hasEnded());
    assertEquals(StatusCode.ERROR, span.toSpanData().getStatus().getStatusCode());
    final var data = span.toSpanData();
    assertTrue(data.getEvents().isEmpty());
    final var attributes = data.getAttributes();
    assertEquals(10L, attributes.get(AttributeKey.longKey("hop.action.third_party.row_count")));
    assertEquals("WAIT_FOR_FILE", attributes.get(AttributeKey.stringKey("hop.action.plugin.id")));
    assertEquals("action", attributes.get(AttributeKey.stringKey("hop.execution.id")));
    assertNull(attributes.get(AttributeKey.longKey("hop.action.third_party.unmarked_count")));
    assertNull(attributes.get(AttributeKey.longKey("hop.transform.third_party.row_count")));
    assertFalse(attributes.toString().contains("canary"));
  }

  @Test
  void workflowTerminalUsesFinalResultErrorsEvenWhenTheCounterWasNotIncremented() {
    final var workflow = workflow("root");
    runtime.startWorkflow(workflow);
    final var span = (ReadableSpan) runtime.findActiveSpan("root").span;
    final var result = new Result();
    result.setResult(false);
    result.setNrErrors(1);
    when(workflow.getResult()).thenReturn(result);
    assertEquals(0, workflow.getErrors());
    runtime.finishWorkflow(workflow);
    assertTrue(span.hasEnded());
    assertEquals(StatusCode.ERROR, span.toSpanData().getStatus().getStatusCode());
  }

  @Test
  void definitionResourceUsesExplicitNameAndIsInheritedByComponents() {
    final var pipeline = pipeline("pipeline", null);
    final var meta = new PipelineMeta();
    meta.setFilename("/private/filename-canary.hpl");
    meta.setNameSynchronizedWithFilename(false);
    meta.setName("Daily import");
    when(pipeline.getPipelineMeta()).thenReturn(meta);
    runtime.startPipeline(pipeline);
    final var transform = transform("copy", pipeline);
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "probe", transform));

    final var root = ((ReadableSpan) runtime.findActiveSpan("pipeline").span).toSpanData();
    final var copy = ((ReadableSpan) runtime.findActiveSpan("copy").span).toSpanData();
    assertEquals(root.getResource(), copy.getResource());
    assertEquals(
        "pipeline", root.getResource().getAttribute(AttributeKey.stringKey("hop.definition.kind")));
    assertEquals(
        "Daily import",
        root.getResource().getAttribute(AttributeKey.stringKey("hop.pipeline.name")));
    assertEquals("pipeline Daily import", root.getName());
    assertFalse(root.getResource().getAttributes().toString().contains("filename-canary"));

    final var other = pipeline("other", null);
    meta.setNameSynchronizedWithFilename(true);
    when(other.getPipelineMeta()).thenReturn(meta);
    when(other.getObjectName()).thenReturn("filename-canary");
    runtime.startPipeline(other);
    final var unnamed = ((ReadableSpan) runtime.findActiveSpan("other").span).toSpanData();
    assertNull(unnamed.getResource().getAttribute(AttributeKey.stringKey("hop.pipeline.name")));
    assertEquals("pipeline", unnamed.getName());
  }

  @Test
  void structuredFailureDoesNotExportItsDiagnosticPayload() {
    final var pipeline = pipeline("pipeline", null);
    runtime.startPipeline(pipeline);
    final var span = (ReadableSpan) runtime.findActiveSpan("pipeline").span;
    final var failure = new ExecutionFailure();
    final var cause = new FailureCause();
    cause.setMessage("secret-message-canary");
    cause.setExceptionClass("secret-class-canary");
    cause.setStackTrace("secret-stack-canary");
    cause.setSqlState("secret-sql-canary");
    failure.setCause(cause);
    failure.setPhase(FailurePhase.FINISH);
    failure.setComponent(
        new FailureComponent(
            FailureComponent.KIND_TRANSFORM,
            "private-name-canary",
            "private-plugin-canary",
            2,
            "copy-channel"));
    final var intermediate = new ExecutionFailure();
    final var root = new ExecutionFailure();
    intermediate.setCausedBy(root);
    failure.setCausedBy(intermediate);
    when(pipeline.getRunFailure()).thenReturn(failure);
    when(pipeline.getErrors()).thenReturn(1);

    runtime.finishPipeline(pipeline);

    final var event = span.toSpanData().getEvents().getFirst();
    assertEquals("hop.failure", event.getName());
    final var attributes = event.getAttributes();
    assertEquals(8, attributes.size());
    assertEquals("transform", attributes.get(AttributeKey.stringKey("hop.failure.component.kind")));
    assertEquals(
        "copy-channel",
        attributes.get(AttributeKey.stringKey("hop.failure.component.execution.id")));
    assertEquals(2L, attributes.get(AttributeKey.longKey("hop.failure.component.copy")));
    assertEquals(
        intermediate.getFailureId(),
        attributes.get(AttributeKey.stringKey("hop.failure.cause.id")));
    assertEquals(
        root.getFailureId(), attributes.get(AttributeKey.stringKey("hop.failure.root.id")));
    assertFalse(attributes.toString().contains("canary"));
  }

  private enum ThirdPartyMode {
    QUICK
  }

  @Test
  void exportsOnlyKnownExceptionClassesNotInferredFromLogs() {
    for (final var fromLog : List.of(false, true)) {
      final var id = "pipeline-" + fromLog;
      final var pipeline = pipeline(id, null);
      runtime.startPipeline(pipeline);
      final var span = (ReadableSpan) runtime.findActiveSpan(id).span;
      final var failure = new ExecutionFailure();
      final var cause = new FailureCause();
      cause.setExceptionClass(NumberFormatException.class.getName());
      cause.setFromLog(fromLog);
      failure.setCause(cause);
      when(pipeline.getRunFailure()).thenReturn(failure);
      when(pipeline.getErrors()).thenReturn(1);

      runtime.finishPipeline(pipeline);

      assertEquals(
          fromLog ? null : NumberFormatException.class.getName(),
          span.toSpanData()
              .getEvents()
              .getFirst()
              .getAttributes()
              .get(AttributeKey.stringKey("hop.failure.exception.class")));
    }
  }

  @Test
  void exportsProducerApprovedEnumButNotRawValues() {
    final var pipeline = pipeline("pipeline", null);
    runtime.startPipeline(pipeline);
    final var transform = transform("copy", pipeline);
    when(transform.getExtensionDataMap()).thenReturn(new HashMap<>());
    ExecutionAttributes.merge(
        transform,
        Map.of(
            "hop.transform.third_party.unmarked_mode", "QUICK",
            "hop.transform.third_party.path", "private-path-canary"));
    ExecutionAttributes.mergeExportable(
        transform, Map.of("hop.transform.third_party.mode", ThirdPartyMode.QUICK));
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "probe", transform));
    final var span = (ReadableSpan) runtime.findActiveSpan("copy").span;
    final var combi = new TransformMetaDataCombi();
    combi.transform = transform;
    runtime.finishTransform(combi);

    final var attributes = span.toSpanData().getAttributes();
    assertEquals("QUICK", attributes.get(AttributeKey.stringKey("hop.transform.third_party.mode")));
    assertNull(attributes.get(AttributeKey.stringKey("hop.transform.third_party.unmarked_mode")));
    assertFalse(attributes.toString().contains("canary"));
  }

  @Test
  void transformSpanUsesDistinctRowCountersAndOmitsUnknownValues() {
    final var pipeline = pipeline("pipeline", null);
    runtime.startPipeline(pipeline);
    final var transform = transform("copy", pipeline);
    when(transform.getLinesRead()).thenReturn(2L);
    when(transform.getLinesWritten()).thenReturn(3L);
    when(transform.getLinesInput()).thenReturn(5L);
    when(transform.getLinesOutput()).thenReturn(7L);
    when(transform.getLinesUpdated()).thenReturn(11L);
    when(transform.getLinesRejected()).thenReturn(-1L);
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "probe", transform));
    final var span = (ReadableSpan) runtime.findActiveSpan("copy").span;
    final var combi = new TransformMetaDataCombi();
    combi.transform = transform;
    runtime.finishTransform(combi);

    final var attributes = span.toSpanData().getAttributes();
    assertEquals(2L, attributes.get(AttributeKey.longKey("hop.rows.read")));
    assertEquals(3L, attributes.get(AttributeKey.longKey("hop.rows.written")));
    assertEquals(5L, attributes.get(AttributeKey.longKey("hop.rows.input")));
    assertEquals(7L, attributes.get(AttributeKey.longKey("hop.rows.output")));
    assertEquals(11L, attributes.get(AttributeKey.longKey("hop.rows.updated")));
    assertNull(attributes.get(AttributeKey.longKey("hop.rows.rejected")));
    assertNull(attributes.get(AttributeKey.longKey("hop.rows.skipped")));
    assertNull(attributes.get(AttributeKey.longKey("hop.rows.deleted")));
  }

  @Test
  void transformSpanExportsAnObservedSkippedCount() {
    final var pipeline = pipeline("pipeline", null);
    runtime.startPipeline(pipeline);
    final var transform = mock(BaseTransform.class);
    when(transform.getLogChannelId()).thenReturn("copy");
    when(transform.getPipeline()).thenReturn(pipeline);
    when(transform.getLinesSkipped()).thenReturn(13L);
    runtime.startTransform(new OtelRuntime.TransformExecutionPayload("copy", "probe", transform));
    final var span = (ReadableSpan) runtime.findActiveSpan("copy").span;
    final var combi = new TransformMetaDataCombi();
    combi.transform = transform;

    runtime.finishTransform(combi);

    assertEquals(
        13L, span.toSpanData().getAttributes().get(AttributeKey.longKey("hop.rows.skipped")));
  }

  private static Workflow workflow(final String id) {
    return workflow(id, SETTINGS);
  }

  private static Workflow workflow(final String id, final Map<String, String> settings) {
    final var workflow = mock(Workflow.class);
    final var configuration = new WorkflowRunConfiguration();
    settings.forEach(
        (key, value) ->
            configuration.getConfigurationVariables().add(new DescribedVariable(key, value, "")));
    when(workflow.getWorkflowRunConfiguration()).thenReturn(configuration);
    when(workflow.getVariable(anyString())).thenAnswer(call -> settings.get(call.getArgument(0)));
    when(workflow.getLogChannelId()).thenReturn(id);
    when(workflow.getObjectName()).thenReturn(id);
    return workflow;
  }

  private static Pipeline pipeline(final String id, final ILoggingObject parent) {
    final var pipeline = mock(Pipeline.class);
    final var configuration = new PipelineRunConfiguration();
    SETTINGS.forEach(
        (key, value) ->
            configuration.getConfigurationVariables().add(new DescribedVariable(key, value, "")));
    when(pipeline.getPipelineRunConfiguration()).thenReturn(configuration);
    when(pipeline.getVariable(anyString())).thenAnswer(call -> SETTINGS.get(call.getArgument(0)));
    when(pipeline.getLogChannelId()).thenReturn(id);
    when(pipeline.getObjectName()).thenReturn(id);
    when(pipeline.getParent()).thenReturn(parent);
    return pipeline;
  }

  private static ITransform transform(final String id, final Pipeline pipeline) {
    final var transform = mock(ITransform.class);
    when(transform.getLogChannelId()).thenReturn(id);
    when(transform.getPipeline()).thenReturn(pipeline);
    return transform;
  }
}
