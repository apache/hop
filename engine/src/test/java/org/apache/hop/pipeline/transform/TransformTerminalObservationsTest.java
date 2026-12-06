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

package org.apache.hop.pipeline.transform;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointMap;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.plugins.IClassLoadingPlugin;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.execution.context.ExecutionAttribute;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The final transform observation fires once per copy, after disposal and failure classification.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class TransformTerminalObservationsTest {

  private interface TestPlugin extends IPlugin, IClassLoadingPlugin {}

  private record Observation(
      Probe probe, boolean disposedAtTerminal, long errorsAtTerminal, List<FailurePhase> phases) {}

  @Transform(id = "TerminalProbe", name = "Terminal probe transform")
  public static class ProbeMeta extends BaseTransformMeta<Probe, ProbeData> {
    @Getter
    @ExecutionAttribute(key = "probe.attr.a")
    private String attrA = "alpha";

    @Getter
    @ExecutionAttribute(key = "probe.attr.b")
    private boolean attrB = true;

    private boolean initFalse;
    private boolean initThrows;
    private boolean runThrows;
    private boolean disposeThrows;
    private final List<Map<String, Object>> initAttributeMaps = new CopyOnWriteArrayList<>();
  }

  public static class ProbeData extends BaseTransformData {}

  public static class Probe extends BaseTransform<ProbeMeta, ProbeData> {
    private int rows;
    private volatile boolean disposed;

    public Probe(
        TransformMeta transformMeta,
        ProbeMeta meta,
        ProbeData data,
        int copy,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copy, pipelineMeta, pipeline);
    }

    @Override
    public boolean init() {
      // Declarative attributes must already be published before the component's own init.
      final Object attributes =
          getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
      if (attributes instanceof Map<?, ?> map) {
        meta.initAttributeMaps.add((Map<String, Object>) map);
      }
      if (meta.initThrows) {
        throw new IllegalStateException("init failure");
      }
      if (meta.initFalse) {
        return false;
      }
      return super.init();
    }

    @Override
    public boolean processRow() {
      if (meta.runThrows) {
        throw new IllegalStateException("row failure");
      }
      if (++rows < 3) {
        return true;
      }
      setOutputDone();
      return false;
    }

    @Override
    public void dispose() {
      disposed = true;
      super.dispose();
      if (meta.disposeThrows) {
        throw new IllegalStateException("dispose failure");
      }
    }
  }

  private final List<Observation> terminals = new CopyOnWriteArrayList<>();

  @BeforeAll
  static void initialize() throws Exception {
    HopEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(ProbeMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  private TestPlugin extension(final IExtensionPoint<Object> callback) throws Exception {
    final var plugin = mock(TestPlugin.class);
    when(plugin.getName()).thenReturn(HopExtensionPoint.TransformDisposed.id);
    when(plugin.getIds()).thenReturn(new String[] {"terminal-disposal"});
    when(plugin.getMainType()).thenReturn((Class) IExtensionPoint.class);
    when(plugin.loadClass(IExtensionPoint.class)).thenReturn(callback);
    ExtensionPointMap.getInstance().addExtensionPoint(plugin);
    return plugin;
  }

  private LocalPipelineEngine pipeline(final ProbeMeta probe, final int copies) {
    final var meta = new PipelineMeta();
    final var transform = new TransformMeta("probe", probe);
    transform.setCopies(copies);
    meta.addTransform(transform);
    return new LocalPipelineEngine(meta);
  }

  private void run(final Pipeline pipeline) throws Exception {
    pipeline.prepareExecution();
    pipeline.startThreads();
    pipeline.waitUntilFinished();
  }

  private void observe(final Object value, final Pipeline pipeline) {
    final var probe = (Probe) ((TransformMetaDataCombi) value).transform;
    terminals.add(
        new Observation(
            probe,
            probe.disposed,
            probe.getErrors(),
            pipeline.getFailures().stream().map(failure -> failure.getPhase()).toList()));
  }

  @Test
  void terminalFiresExactlyOncePerCopyAfterDispose() throws Exception {
    final var pipeline = pipeline(new ProbeMeta(), 2);
    final var plugin = extension((log, variables, value) -> observe(value, pipeline));
    try {
      run(pipeline);
      pipeline.disposeInitializedTransforms();
      assertEquals(2, terminals.size());
      assertEquals(2, terminals.stream().map(Observation::probe).distinct().count());
      for (final var observation : terminals) {
        assertNotNull(observation.probe());
        assertEquals(0, observation.errorsAtTerminal());
        assertTrue(observation.disposedAtTerminal(), "Terminal must fire after dispose");
        assertTrue(observation.phases().isEmpty());
      }
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedInitializationIsClassifiedBeforeDisposalTerminal(final boolean throwsFailure)
      throws Exception {
    final var meta = new ProbeMeta();
    meta.initThrows = throwsFailure;
    meta.initFalse = !throwsFailure;
    final var pipeline = pipeline(meta, 1);
    final var plugin = extension((log, variables, value) -> observe(value, pipeline));
    try {
      assertThrows(HopException.class, pipeline::prepareExecution);
      pipeline.disposeInitializedTransforms();
      assertEquals(1, terminals.size());
      final var observation = terminals.getFirst();
      assertTrue(observation.disposedAtTerminal());
      assertEquals(List.of(FailurePhase.INIT), observation.phases());
      if (!throwsFailure) {
        assertTrue(observation.errorsAtTerminal() > 0);
      }
      assertTrue(pipeline.getErrors() > 0);
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void executionAndDisposalFailuresAreClassifiedBeforeTerminal(final boolean disposeFailure)
      throws Exception {
    final var meta = new ProbeMeta();
    meta.runThrows = !disposeFailure;
    meta.disposeThrows = disposeFailure;
    final var pipeline = pipeline(meta, 1);
    final var plugin = extension((log, variables, value) -> observe(value, pipeline));
    try {
      run(pipeline);
      assertEquals(1, terminals.size());
      final var observation = terminals.getFirst();
      assertTrue(observation.disposedAtTerminal());
      assertTrue(observation.errorsAtTerminal() > 0);
      assertEquals(
          List.of(disposeFailure ? FailurePhase.FINISH : FailurePhase.RUN), observation.phases());
      assertTrue(pipeline.getErrors() > 0);
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
    }
  }

  @Test
  void throwingTerminalListenerDoesNotAffectRun() throws Exception {
    final var pipeline = pipeline(new ProbeMeta(), 1);
    final var plugin =
        extension(
            (log, variables, value) -> {
              observe(value, pipeline);
              throw new IllegalStateException("listener failure");
            });
    try {
      run(pipeline);
      assertTrue(pipeline.isFinished());
      assertEquals(0, pipeline.getErrors());
      assertEquals(1, terminals.size());
      assertTrue(terminals.getFirst().disposedAtTerminal());
    } finally {
      ExtensionPointMap.getInstance().removeExtensionPoint(plugin);
    }
  }

  @Test
  void attributesArePublishedBeforeInit() throws Exception {
    final var probe = new ProbeMeta();
    run(pipeline(probe, 1));
    assertEquals(1, probe.initAttributeMaps.size());
    final var published = probe.initAttributeMaps.getFirst();
    assertEquals("alpha", published.get("probe.attr.a"));
    assertEquals(Boolean.TRUE, published.get("probe.attr.b"));
  }
}
