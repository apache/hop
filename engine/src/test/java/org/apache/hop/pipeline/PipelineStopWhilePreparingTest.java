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

package org.apache.hop.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * A stop can come while a pipeline is getting ready: a user presses stop while the transforms
 * connect to their databases, or a parent stops as it starts a child. It was forgotten when the
 * pipeline started, and every later stop was taken for a repeated one.
 */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineStopWhilePreparingTest {

  private static final int COPIES = 2;

  public static class WorkMeta extends BaseTransformMeta<Work, WorkData> {
    volatile Runnable duringInit = () -> {};
    final AtomicInteger preparedOnce = new AtomicInteger();
    final AtomicInteger processed = new AtomicInteger();
    final AtomicInteger disposed = new AtomicInteger();
    volatile CountDownLatch working = new CountDownLatch(1);

    @Override
    public boolean needsPrepareOnce(IVariables variables) {
      return true;
    }
  }

  public static class WorkData extends BaseTransformData {}

  /** Goes on working until it's stopped. */
  public static class Work extends BaseTransform<WorkMeta, WorkData> {
    public Work(
        TransformMeta transformMeta,
        WorkMeta meta,
        WorkData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean init() {
      meta.duringInit.run();
      return super.init();
    }

    @Override
    public void prepareOnce() {
      // For a real transform: truncate the table
      meta.preparedOnce.incrementAndGet();
    }

    @Override
    public boolean processRow() {
      meta.processed.incrementAndGet();
      meta.working.countDown();
      return true;
    }

    @Override
    public void dispose() {
      meta.disposed.incrementAndGet();
      super.dispose();
    }
  }

  private final WorkMeta work = new WorkMeta();
  private final List<String> events = new CopyOnWriteArrayList<>();
  private final LocalPipelineEngine pipeline = pipeline();

  private LocalPipelineEngine pipeline() {
    TransformMeta transformMeta = new TransformMeta("work", work);
    transformMeta.setCopies(COPIES);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("stop-while-preparing");
    pipelineMeta.addTransform(transformMeta);
    LocalPipelineEngine engine = new LocalPipelineEngine(pipelineMeta);
    engine.setMetadataProvider(new MemoryMetadataProvider());
    engine.addExecutionStartedListener(p -> events.add("started"));
    engine.addExecutionStoppedListener(p -> events.add("stopped"));
    engine.addExecutionFinishedListener(p -> events.add("finished"));
    return engine;
  }

  /** The stop comes while the transforms initialize, which can take as long as a database does. */
  @Test
  void aStopWhileTheTransformsInitializeEndsTheRun() throws Exception {
    work.duringInit = pipeline::stopAll;

    prepareStartAndWait();

    assertEndedWithoutWork();
  }

  /** The transforms that are created after the stop have to know about it too. */
  @Test
  void aStopBeforeTheTransformsExistEndsTheRun() throws Exception {
    pipeline.stopAll();

    prepareStartAndWait();

    assertEndedWithoutWork();
  }

  private void assertEndedWithoutWork() {
    assertEquals(0, work.processed.get(), "No transform gets to process a row");
    assertEquals(0, work.preparedOnce.get(), "The work before the first row isn't done either");
    assertEquals(COPIES, work.disposed.get(), "Every copy lets go of what it took in init()");
    assertEquals(List.of("stopped", "started", "finished"), events);
    assertTrue(pipeline.isStopped());
    assertTrue(pipeline.isFinished());
    assertTrue(pipeline.getResult().isStopped());
    assertEquals(0, pipeline.getErrors());
  }

  /** On a Hop Server a pipeline that was stopped can be started again, and stopped again. */
  @Test
  void aPipelineThatWasStoppedRunsAgain() throws Exception {
    work.duringInit = pipeline::stopAll;
    prepareStartAndWait();
    work.duringInit = () -> {};

    pipeline.prepareExecution();
    pipeline.startThreads();
    assertTrue(work.working.await(10, TimeUnit.SECONDS), "The second run works");
    assertFalse(pipeline.isStopped());
    pipeline.stopAll();
    assertTimeoutPreemptively(Duration.ofSeconds(10), pipeline::waitUntilFinished);

    assertEquals(1, work.preparedOnce.get());
    assertTrue(pipeline.isStopped());
    assertTrue(pipeline.isFinished());
  }

  /** A single-threaded pipeline goes on with other data after an error. That can be stopped too. */
  @Test
  void aPipelineWhoseErrorWasClearedCanBeStopped() throws Exception {
    pipeline.prepareExecution();
    pipeline.stopAll();
    pipeline.clearError();
    assertFalse(pipeline.isStopped());

    pipeline.stopAll();

    assertTrue(pipeline.isStopped());
    pipeline.cleanup();
  }

  private void prepareStartAndWait() {
    assertTimeoutPreemptively(
        Duration.ofSeconds(10),
        () -> {
          pipeline.prepareExecution();
          pipeline.startThreads();
          pipeline.waitUntilFinished();
        });
  }
}
