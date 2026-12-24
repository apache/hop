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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageHubBootstrap;
import org.apache.hop.lineage.model.DatasetIoLineagePayload;
import org.apache.hop.lineage.model.DatasetIoOperation;
import org.apache.hop.lineage.model.FileIoLineagePayload;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.RunLifecycleLineagePayload;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.lineage.xp.LineageHubPipelineCompletedXp;
import org.apache.hop.lineage.xp.LineageHubPipelineStartXp;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.EngineComponent;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineCapabilities;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * A run on an engine that runs its transforms on workers (Beam, Spark) reports those transforms
 * itself: each under its own run id, as a transform of the run, with what it declares it reads and
 * writes, and the counts the engine gathered.
 */
class LineageEngineTransformsTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  private static TransformMeta transform(String name, IDeclaresLineage.Declaration... declared) {
    ITransformMeta meta =
        mock(ITransformMeta.class, withSettings().extraInterfaces(IDeclaresLineage.class));
    when(((IDeclaresLineage) meta).declaredLineage(any(), any())).thenReturn(List.of(declared));
    TransformMeta transformMeta = new TransformMeta(name, name, meta);
    transformMeta.setTransformPluginId("Fake");
    return transformMeta;
  }

  /** Consume (a Kafka topic) -> Write (a file), with Write listed first. */
  private static PipelineMeta pipelineMeta() {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("orders");
    meta.setFilename("/project/orders.hpl");
    TransformMeta write =
        transform(
            "Write",
            new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, "/data/orders.csv", null));
    TransformMeta consume =
        transform(
            "Consume",
            new IDeclaresLineage.DeclaredDataset(
                DatasetIoOperation.READ, "kafka://broker:9092", "orders"));
    meta.addTransform(write);
    meta.addTransform(consume);
    meta.addPipelineHop(new PipelineHopMeta(consume, write));
    return meta;
  }

  private static IPipelineEngine<PipelineMeta> run(
      boolean transformsOnWorkers, Map<String, List<IEngineComponent>> components) {
    return run(pipelineMeta(), transformsOnWorkers, components);
  }

  @SuppressWarnings("unchecked")
  private static IPipelineEngine<PipelineMeta> run(
      PipelineMeta meta,
      boolean transformsOnWorkers,
      Map<String, List<IEngineComponent>> components) {
    IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    when(pipeline.getPipelineMeta()).thenReturn(meta);
    when(pipeline.getFilename()).thenReturn(meta.getFilename());
    when(pipeline.getLogChannelId()).thenReturn("run");
    when(pipeline.getLogChannel()).thenReturn(mock(ILogChannel.class));
    when(pipeline.getExtensionDataMap()).thenReturn(new HashMap<>());
    // The run is the variables its transforms' names are resolved with
    when(pipeline.resolve(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    PipelineEngineCapabilities capabilities = new PipelineEngineCapabilities();
    capabilities.setTransformLineageDeclared(transformsOnWorkers);
    when(pipeline.getEngineCapabilities()).thenReturn(capabilities);
    components.forEach(
        (name, copies) -> when(pipeline.getComponentCopies(name)).thenReturn(copies));
    return pipeline;
  }

  private static IEngineComponent component(String name, long read, long written, long errors) {
    EngineComponent component = new EngineComponent(name, 0);
    component.setLinesRead(read);
    component.setLinesWritten(written);
    component.setErrors(errors);
    return component;
  }

  private static List<LineageEvent> emitted(LineageHub hub) {
    ArgumentCaptor<LineageEvent> events = ArgumentCaptor.forClass(LineageEvent.class);
    verify(hub, atLeastOnce()).emit(events.capture());
    return events.getAllValues();
  }

  private static List<LineageEvent> runBoth(
      IPipelineEngine<PipelineMeta> pipeline, boolean failed) {
    LineageHub hub = mock(LineageHub.class);
    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      LineageEngineTransforms.started(pipeline);
      LineageEngineTransforms.finished(pipeline, failed);
    }
    return emitted(hub);
  }

  private static RunLifecyclePhase phase(LineageEvent event) {
    return ((RunLifecycleLineagePayload) event.getPayload()).getPhase();
  }

  @Test
  void eachTransformIsReportedAsATransformOfTheRun() {
    IPipelineEngine<PipelineMeta> pipeline =
        run(
            true,
            Map.of(
                "Consume", List.of(component("Consume", 0, 10, 0)),
                "Write", List.of(component("Write", 7, 7, 0), component("Write", 3, 3, 0))));

    List<LineageEvent> events = runBoth(pipeline, false);

    // Both start, upstream first; then each reports its datasets and ends, upstream first
    assertEquals(6, events.size());
    LineageContext consumeStart = events.get(0).getContext();
    assertEquals("Consume", consumeStart.getTransformName());
    assertEquals(RunLifecyclePhase.STARTED, phase(events.get(0)));
    assertEquals("Write", events.get(1).getContext().getTransformName());
    assertEquals("run", consumeStart.getAttributes().get("pipelineLogChannelId"));
    assertEquals("orders", consumeStart.getPipelineName());
    assertEquals("/project/orders.hpl", consumeStart.getHopFilename());
    assertFalse("run".equals(consumeStart.getLogChannelId()), "a run id of its own");

    LineageEvent topic = events.get(2);
    assertEquals(LineageEventKind.DATASET_IO, topic.getKind());
    assertEquals(consumeStart.getLogChannelId(), topic.getContext().getLogChannelId());
    DatasetIoLineagePayload dataset = (DatasetIoLineagePayload) topic.getPayload();
    assertEquals("kafka://broker:9092", dataset.getNamespace());
    assertEquals("orders", dataset.getName());
    assertTrue(dataset.isSuccess());

    LineageEvent consumeEnd = events.get(3);
    assertEquals(RunLifecyclePhase.FINISHED, phase(consumeEnd));
    assertEquals(consumeStart.getLogChannelId(), consumeEnd.getContext().getLogChannelId());
    assertEquals("10", consumeEnd.getContext().getAttributes().get(LineageRowCounts.LINES_WRITTEN));

    assertEquals(LineageEventKind.FILE_IO, events.get(4).getKind());
    LineageEvent writeEnd = events.get(5);
    assertEquals(
        LineageRunLifecycleEmitter.SUCCESS,
        writeEnd.getContext().getAttributes().get(LineageRunLifecycleEmitter.OUTCOME));
    assertEquals(
        "10",
        writeEnd.getContext().getAttributes().get(LineageRowCounts.LINES_READ),
        "the copies' counts add up");
  }

  @Test
  void whenTheEngineCantTellWhichTransformFailedEveryTransformFails() {
    IPipelineEngine<PipelineMeta> pipeline = run(true, Map.of());

    List<LineageEvent> events = runBoth(pipeline, true);

    assertEquals(RunLifecyclePhase.FAILED, phase(events.get(3)));
    assertEquals(RunLifecyclePhase.FAILED, phase(events.get(5)));
    assertFalse(((DatasetIoLineagePayload) events.get(2).getPayload()).isSuccess());
    assertFalse(((FileIoLineagePayload) events.get(4).getPayload()).isSuccess());
  }

  @Test
  void onlyTheTransformWithErrorsFails() {
    IPipelineEngine<PipelineMeta> pipeline =
        run(
            true,
            Map.of(
                "Consume", List.of(component("Consume", 0, 10, 0)),
                "Write", List.of(component("Write", 10, 2, 1))));

    List<LineageEvent> events = runBoth(pipeline, true);

    assertEquals(RunLifecyclePhase.FINISHED, phase(events.get(3)));
    assertEquals(RunLifecyclePhase.FAILED, phase(events.get(5)));
    assertEquals("1", events.get(5).getContext().getAttributes().get("transformErrors"));
  }

  @Test
  void aTransformBehindADisabledHopDoesNotRun() {
    PipelineMeta meta = pipelineMeta();
    TransformMeta parked =
        transform(
            "Parked",
            new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, "/data/parked.csv", null));
    meta.addTransform(parked);
    PipelineHopMeta disabled = new PipelineHopMeta(meta.findTransform("Consume"), parked);
    disabled.setEnabled(false);
    meta.addPipelineHop(disabled);
    IPipelineEngine<PipelineMeta> pipeline = run(meta, true, Map.of());

    List<LineageEvent> events = runBoth(pipeline, false);

    assertEquals(6, events.size(), "Consume and Write only");
    for (LineageEvent event : events) {
      assertFalse("Parked".equals(event.getContext().getTransformName()), event.toString());
    }
  }

  @Test
  void theTransformsThatStartedEndWhenALaterOneCanNotStart() {
    IPipelineEngine<PipelineMeta> pipeline = run(true, Map.of());
    LineageHub hub = mock(LineageHub.class);
    doAnswer(
            invocation -> {
              LineageEvent event = invocation.getArgument(0);
              if ("Write".equals(event.getContext().getTransformName())
                  && event.getPayload() instanceof RunLifecycleLineagePayload lifecycle
                  && lifecycle.getPhase() == RunLifecyclePhase.STARTED) {
                throw new IllegalStateException("the sink refused it");
              }
              return null;
            })
        .when(hub)
        .emit(any());

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      LineageEngineTransforms.started(pipeline);
      LineageEngineTransforms.finished(pipeline, false);
    }

    List<LineageEvent> events = emitted(hub);
    assertEquals(
        4, events.size(), "Consume starts, reports its topic and ends; Write never started");
    assertEquals("Consume", events.get(3).getContext().getTransformName());
    assertEquals(RunLifecyclePhase.FINISHED, phase(events.get(3)));
  }

  @Test
  void anEngineThatRunsItsTransformsItselfLeavesThemToThem() {
    IPipelineEngine<PipelineMeta> pipeline = run(false, Map.of());
    LineageHub hub = mock(LineageHub.class);

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      LineageEngineTransforms.started(pipeline);
      LineageEngineTransforms.finished(pipeline, false);
    }

    verify(hub, never()).emit(any());
  }

  @Test
  void aRunThatDidNotStartEndsNoTransforms() {
    IPipelineEngine<PipelineMeta> pipeline = run(true, Map.of());
    LineageHub hub = mock(LineageHub.class);

    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class)) {
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      LineageEngineTransforms.finished(pipeline, true);
    }

    verify(hub, never()).emit(any());
  }

  @Test
  void suppressedCompletionStillClearsTransformStateAndReleasesHeldSinks() throws Exception {
    IPipelineEngine<PipelineMeta> pipeline = run(true, Map.of());
    when(pipeline.getVariable(LineageSinkRoutes.VAR_RUN_UNIT_TEST)).thenReturn("Y");
    Map<String, Object> state = pipeline.getExtensionDataMap();
    state.put(LineageEngineTransforms.EXTENSION_DATA_KEY, Map.of("write", "transform-run"));
    Set<String> held = Set.of("test-sink");
    state.put(LineageSinkRoutes.EXTENSION_DATA_KEY, held);
    LineageHub hub = mock(LineageHub.class);

    try (var staticHub = Mockito.mockStatic(LineageHub.class)) {
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      new LineageHubPipelineCompletedXp().callExtensionPoint(null, null, pipeline);
    }

    assertFalse(state.containsKey(LineageEngineTransforms.EXTENSION_DATA_KEY));
    verify(pipeline, never()).getErrors();
    verify(hub).release(held);
    verify(hub, never()).emit(any());
    verify(hub, never()).flushQuietly();
    verify(hub, never()).flushIfBacklogged();
  }

  @Test
  void aRunAnotherRunReportsReportsNothing() throws Exception {
    IPipelineEngine<PipelineMeta> pipeline = run(true, Map.of());
    when(pipeline.getVariable(LineageSinkRoutes.VAR_REPORTED_BY_ENGINE)).thenReturn("Y");
    LineageHub hub = mock(LineageHub.class);

    LineageContext transform;
    try (MockedStatic<LineageHub> staticHub = Mockito.mockStatic(LineageHub.class);
        var bootstrap = Mockito.mockStatic(LineageHubBootstrap.class)) {
      bootstrap.when(LineageHubBootstrap::isEnabled).thenReturn(true);
      staticHub.when(LineageHub::getInstance).thenReturn(hub);
      assertFalse(LineageSinkRoutes.isEnabled(pipeline), "even with variable sinks");
      new LineageHubPipelineStartXp().callExtensionPoint(null, null, pipeline);
      transform =
          LineageRunLifecycleEmitter.transformContextBuilder(pipeline, pipeline, "t", "Write", 0)
              .build();
    }

    verify(hub, never()).emit(any());
    assertFalse(transform.isForVariableSinks());
    assertTrue(transform.getSinks().isEmpty());
  }
}
