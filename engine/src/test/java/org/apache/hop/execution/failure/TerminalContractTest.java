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
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.execution.failure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointMap;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.plugins.IClassLoadingPlugin;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.workflow.IActionListener;
import org.apache.hop.workflow.WorkflowExecutionExtension;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engines.local.LocalWorkflowEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class TerminalContractTest {
  private interface TestPlugin extends IPlugin, IClassLoadingPlugin {}

  private TestPlugin extension(
      final HopExtensionPoint point, final IExtensionPoint<Object> callback) throws Exception {
    return extension(point, "default", callback);
  }

  private TestPlugin extension(
      final HopExtensionPoint point, final String suffix, final IExtensionPoint<Object> callback)
      throws Exception {
    final var plugin = mock(TestPlugin.class);
    when(plugin.getName()).thenReturn(point.id);
    when(plugin.getIds()).thenReturn(new String[] {"terminal-contract-" + point.id + "-" + suffix});
    doReturn(IExtensionPoint.class).when(plugin).getMainType();
    when(plugin.loadClass(IExtensionPoint.class)).thenReturn(callback);
    ExtensionPointMap.getInstance().addExtensionPoint(plugin);
    return plugin;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cleanupOfPreparedPipelineAnnouncesDisposalBeforeCancellation(final boolean disposedFirst)
      throws Exception {
    ExecutionFailurePipelineTest.beforeAll();
    final var pipeline =
        new ExecutionFailurePipelineTest().pipelineWith(ExecutionFailurePipelineTest.Mode.SUCCEED);
    pipeline.prepareExecution();
    final var events = new ArrayList<String>();
    final var disposal =
        extension(
            HopExtensionPoint.TransformDisposed, (log, variables, data) -> events.add("dispose"));
    final var terminal =
        extension(
            HopExtensionPoint.PipelineExecutionFinished,
            (log, variables, data) ->
                events.add(
                    pipeline.isStopped() && pipeline.getErrors() == 0 ? "cancelled" : "other"));
    try {
      if (disposedFirst) {
        pipeline.disposeInitializedTransforms();
      }
      pipeline.cleanup();
      pipeline.cleanup();
      assertEquals(List.of("dispose", "cancelled"), events);
      assertFalse(pipeline.isReadyToStart());
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(terminal);
      ExtensionPointMap.getInstance().removeExtensionPoint(disposal);
    }
  }

  @Test
  void authoritativePipelineTerminalSeesCompletionCallbackFailure() throws Exception {
    ExecutionFailurePipelineTest.beforeAll();
    final var pipeline =
        new ExecutionFailurePipelineTest().pipelineWith(ExecutionFailurePipelineTest.Mode.SUCCEED);
    pipeline.prepareExecution();
    final var failure = new HopException("completion callback");
    final var observed = new ArrayList<Boolean>();
    final var completion =
        extension(
            HopExtensionPoint.PipelineCompleted,
            (log, variables, data) -> {
              throw failure;
            });
    final var terminal =
        extension(
            HopExtensionPoint.PipelineExecutionFinished,
            (log, variables, data) -> {
              observed.add(pipeline.getRunFailure() != null && !pipeline.getResult().isResult());
              throw new IllegalStateException("observer must not mask finalizer");
            });
    final var otherTerminal =
        extension(
            HopExtensionPoint.PipelineExecutionFinished,
            "second",
            (log, variables, data) -> {
              observed.add(pipeline.getRunFailure() != null && !pipeline.getResult().isResult());
              throw new AssertionError("observer errors must also be isolated");
            });
    try {
      assertSame(
          failure, assertThrows(HopException.class, pipeline::fireExecutionFinishedListeners));
      assertEquals(List.of(true, true), observed);
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(otherTerminal);
      ExtensionPointMap.getInstance().removeExtensionPoint(terminal);
      ExtensionPointMap.getInstance().removeExtensionPoint(completion);
      pipeline.disposeInitializedTransforms();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void pipelineListenersClassifyBeforeCompletionAndPreserveFirstFailure(final boolean unchecked)
      throws Exception {
    ExecutionFailurePipelineTest.beforeAll();
    final var pipeline =
        new ExecutionFailurePipelineTest().pipelineWith(ExecutionFailurePipelineTest.Mode.SUCCEED);
    pipeline.prepareExecution();
    final var failure =
        unchecked ? new IllegalStateException("listener") : new HopException("listener");
    final List<Boolean> observations = new ArrayList<>();
    if (unchecked) {
      pipeline.addExecutionFinishedListener(
          engine -> {
            throw new HopException("earlier checked");
          });
    }
    pipeline.addExecutionFinishedListener(
        engine -> {
          if (failure instanceof HopException checked) {
            throw checked;
          }
          throw (RuntimeException) failure;
        });
    pipeline.addExecutionFinishedListener(
        engine -> observations.add(!engine.getResult().isResult()));
    final var plugin =
        extension(
            HopExtensionPoint.PipelineCompleted,
            (log, variables, data) -> {
              observations.add(
                  !pipeline.getResult().isResult() && pipeline.getRunFailure() != null);
              throw new HopException("completion");
            });
    try {
      assertSame(failure, assertThrows(Exception.class, pipeline::fireExecutionFinishedListeners));
      assertEquals(List.of(true, true), observations);
      assertEquals(1, pipeline.getErrors());
      assertEquals(unchecked ? 2 : 1, failure.getSuppressed().length);
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
      pipeline.disposeInitializedTransforms();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rootWorkActivatesTheRecordEstablishedByTheStartHook(final boolean workflowRun)
      throws Exception {
    final var startPoint =
        workflowRun ? HopExtensionPoint.WorkflowStart : HopExtensionPoint.PipelinePrepareExecution;
    final var workPoint =
        workflowRun
            ? HopExtensionPoint.WorkflowBeforeActionExecution
            : HopExtensionPoint.TransformBeforeInitialize;
    final var established = new ArrayList<String>();
    final var observed = new ArrayList<String>();
    final var current = new ThreadLocal<String>();
    final var start =
        extension(
            startPoint,
            (log, variables, data) -> {
              observed.add(current.get());
              established.add(log.getLogChannelId());
            });
    final var work = extension(workPoint, (log, variables, data) -> observed.add(current.get()));
    try (final var registration =
        ExecutionContexts.addListener(
            id -> {
              if (!established.contains(id)) {
                return null;
              }
              final var previous = current.get();
              current.set(id);
              return () -> {
                if (previous == null) {
                  current.remove();
                } else {
                  current.set(previous);
                }
              };
            })) {
      final String runId;
      if (workflowRun) {
        HopEnvironment.init();
        final var meta = new WorkflowMeta();
        meta.setName("root-activation");
        meta.addAction(new ActionMeta(new ActionStart("START")));
        final var workflow = new LocalWorkflowEngine(meta);
        assertEquals(0, workflow.startExecution().getNrErrors());
        runId = workflow.getLogChannelId();
      } else {
        ExecutionFailurePipelineTest.beforeAll();
        final var pipeline =
            new ExecutionFailurePipelineTest()
                .pipelineWith(ExecutionFailurePipelineTest.Mode.SUCCEED);
        try {
          pipeline.prepareExecution();
          runId = pipeline.getLogChannelId();
        } finally {
          pipeline.disposeInitializedTransforms();
        }
      }
      assertEquals(List.of(runId), established);
      assertEquals(2, observed.size());
      assertNull(observed.getFirst());
      assertEquals(runId, observed.getLast());
      assertNull(current.get());
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(work);
      ExtensionPointMap.getInstance().removeExtensionPoint(start);
    }
  }

  @Test
  void thrownInitIsFailedAtCompletion() throws Exception {
    ExecutionFailurePipelineTest.beforeAll();
    final var pipeline =
        new ExecutionFailurePipelineTest()
            .pipelineWith(ExecutionFailurePipelineTest.Mode.INIT_THROWS);
    final List<Boolean> observations = new ArrayList<>();
    final var plugin =
        extension(
            HopExtensionPoint.PipelineCompleted,
            (log, variables, data) ->
                observations.add(
                    !pipeline.getResult().isResult() && pipeline.getResult().getNrErrors() > 0));
    try {
      assertThrows(HopException.class, pipeline::prepareExecution);
      assertEquals(List.of(true), observations);
      assertEquals(1, pipeline.getErrors());
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"before", "body", "after", "extension", "root", "checked-root"})
  void workflowTerminalCapturesAvailableOutcome(final String phase) throws Exception {
    HopEnvironment.init();
    final var failure = new IllegalStateException(phase);
    final var meta = new WorkflowMeta();
    meta.setName("terminal-contract");
    meta.addAction(
        new ActionMeta(
            new ActionStart("START") {
              @Override
              public Result execute(final Result previous, final int nr) {
                ExecutionAttributes.merge(this, Map.of("example.counter", 7L));
                if (phase.equals("body")) {
                  throw failure;
                }
                previous.setResult(true);
                return previous;
              }
            }));
    final var workflow = new LocalWorkflowEngine(meta);
    workflow.addActionListener(
        new IActionListener<WorkflowMeta>() {
          @Override
          public void beforeExecution(
              IWorkflowEngine<WorkflowMeta> engine, ActionMeta action, IAction clone) {
            if (phase.equals("before")) {
              throw failure;
            }
          }

          @Override
          public void afterExecution(
              IWorkflowEngine<WorkflowMeta> engine,
              ActionMeta action,
              IAction clone,
              Result result) {
            if (phase.equals("after")) {
              throw failure;
            }
          }
        });
    workflow.addExecutionFinishedListener(
        engine -> {
          if (phase.equals("root")) {
            throw failure;
          } else if (phase.equals("checked-root")) {
            throw new HopException("checked finalizer");
          }
        });
    final List<WorkflowExecutionExtension> terminals = new ArrayList<>();
    final List<Boolean> roots = new ArrayList<>();
    final List<Boolean> actionResults = new ArrayList<>();
    final var terminal =
        extension(
            HopExtensionPoint.WorkflowActionExecutionFinished,
            (log, variables, data) -> {
              final var observed = (WorkflowExecutionExtension) data;
              terminals.add(observed);
              actionResults.add(
                  observed.actionExecutionResult == null
                      ? null
                      : observed.actionExecutionResult.isResult());
            });
    final var after =
        extension(
            HopExtensionPoint.WorkflowAfterActionExecution,
            (log, variables, data) -> {
              if (phase.equals("extension")) {
                throw failure;
              }
            });
    final var root =
        extension(
            HopExtensionPoint.WorkflowExecutionFinished,
            (log, variables, data) ->
                roots.add(!workflow.getResult().isResult() && workflow.getRunFailure() != null));
    try {
      if (phase.equals("root")) {
        assertSame(failure, assertThrows(IllegalStateException.class, workflow::startExecution));
      } else {
        assertFalse(workflow.startExecution().isResult());
      }
      assertEquals(List.of(true), roots);
      assertEquals(1, terminals.size());
      final var observed = terminals.getFirst();
      assertNotNull(observed.actionLogChannelId);
      assertEquals(
          phase.equals("before") ? null : 7L, observed.actionAttributes.get("example.counter"));
      assertThrows(
          UnsupportedOperationException.class,
          () -> observed.actionAttributes.put("example.counter", 8L));
      if (phase.equals("body")) {
        assertNotNull(observed.actionFailure);
      }
      if (phase.endsWith("root")) {
        assertNull(observed.throwable);
      } else {
        assertSame(failure, observed.throwable);
      }
      if (phase.equals("before") || phase.equals("body")) {
        assertNull(observed.actionExecutionResult);
      } else {
        assertNotNull(observed.actionExecutionResult);
        assertEquals(List.of(true), actionResults);
      }
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(terminal);
      ExtensionPointMap.getInstance().removeExtensionPoint(after);
      ExtensionPointMap.getInstance().removeExtensionPoint(root);
    }
  }
}
