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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.engines.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
@Timeout(45)
class LocalPipelineEngineBufferReliefTest {
  private static final String SOURCE = "source";
  private static final String RELAY = "relay";
  private static final String SINK = "sink";
  private static final int CAPACITY = 4;
  private static final int ROWS = 2 * CAPACITY + 2;

  private enum Outcome {
    COMPLETE,
    STOP,
    ERROR
  }

  private static final class Scenario {
    private final Outcome outcome;
    private final CountDownLatch dataWritten = new CountDownLatch(1);
    private final CountDownLatch releaseSource = new CountDownLatch(1);
    private final List<Long> received = new ArrayList<>();

    private Scenario(final Outcome outcome) {
      this.outcome = outcome;
    }
  }

  @BeforeAll
  static void registerTransform() throws Exception {
    HopEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            FixtureMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @ParameterizedTest(name = "lock-free={0}, outcome={1}")
  @CsvSource({
    "false, COMPLETE",
    "true, COMPLETE",
    "false, STOP",
    "true, STOP",
    "false, ERROR",
    "true, ERROR"
  })
  void relievesCycleAndCleansUp(
      final boolean lockFree, final Outcome outcome, @TempDir final Path spillDirectory)
      throws Exception {
    final var scenario = new Scenario(outcome);
    final var pipeline = createPipeline(scenario, lockFree, spillDirectory);
    pipeline.prepareExecution();
    final AdaptiveRowSet data;
    final AdaptiveRowSet signal;
    try {
      data = assertInstanceOf(AdaptiveRowSet.class, hop(pipeline, SOURCE, SINK));
      signal = assertInstanceOf(AdaptiveRowSet.class, hop(pipeline, RELAY, SINK));
      final Class<? extends IRowSet> queueType =
          lockFree ? LockFreeRowSet.class : BlockingRowSet.class;
      assertInstanceOf(queueType, hop(pipeline, SOURCE, RELAY));
      assertEquals(0, data.getRelievedRows());
      pipeline.startThreads();
    } catch (Exception | AssertionError failure) {
      pipeline.cleanup();
      throw failure;
    }

    try {
      assertTrue(scenario.dataWritten.await(15, TimeUnit.SECONDS), "source blocked before signal");
      assertTrue(data.hasBoundReader(), "sink worker owns the data queue");
      assertTrue(
          data.getRelievedRows() > 0 && data.getRelievedRows() < ROWS,
          "cycle relief must move a prefix and leave an in-memory suffix");
      assertTrue(data.getPersistedRowCount() > 0, "the prefix must include a persisted batch");
      assertEquals(0, signal.getRelievedRows());
      try (var files = Files.list(spillDirectory)) {
        assertTrue(files.findAny().isPresent(), "a spill file must exist before termination");
      }
      if (outcome == Outcome.STOP) {
        pipeline.stopAll();
      }
      scenario.releaseSource.countDown();
    } finally {
      if (scenario.releaseSource.getCount() != 0) {
        pipeline.stopAll();
        scenario.releaseSource.countDown();
      }
      pipeline.waitUntilFinished();
    }

    assertTrue(pipeline.isFinished());
    assertEquals(outcome != Outcome.COMPLETE, pipeline.isStopped());
    assertEquals(outcome == Outcome.ERROR ? 1 : 0, pipeline.getErrors());
    assertEquals(
        outcome == Outcome.COMPLETE ? LongStream.range(0, ROWS).boxed().toList() : List.of(),
        scenario.received,
        "spill prefix and in-memory suffix must arrive in FIFO order, exactly once");
    for (final var rowSet : List.of(data, signal)) {
      assertFalse(rowSet.hasBoundReader());
      assertTrue(rowSet.isDone());
      assertEquals(0, rowSet.size());
    }
    try (var files = Files.list(spillDirectory)) {
      assertTrue(files.findAny().isEmpty(), "engine teardown must remove spill files");
    }
  }

  private static LocalPipelineEngine createPipeline(
      final Scenario scenario, final boolean lockFree, final Path spillDirectory) {
    final var meta = new PipelineMeta();
    meta.setName("buffer-relief-test");
    final var source = new TransformMeta(SOURCE, new FixtureMeta(scenario));
    final var relay = new TransformMeta(RELAY, new FixtureMeta(scenario));
    final var sink = new TransformMeta(SINK, new FixtureMeta(scenario));
    List.of(source, relay, sink).forEach(meta::addTransform);
    meta.addPipelineHop(new PipelineHopMeta(source, sink));
    meta.addPipelineHop(new PipelineHopMeta(source, relay));
    meta.addPipelineHop(new PipelineHopMeta(relay, sink));

    final var pipeline = new LocalPipelineEngine(meta, new Variables(), new LoggingObject("test"));
    final var config =
        (LocalPipelineRunConfiguration)
            pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
    config.setRowSetSize(Integer.toString(CAPACITY));
    config.setLockFreeRowSets(lockFree);
    config.setMitigateBufferDeadlocks(true);
    config.setBufferDeadlockEagerSpill(false);
    config.setBufferDeadlockBatchRows(2);
    config.setBufferDeadlockCreditRows(CAPACITY);
    config.setBufferDeadlockSpillDirectory(spillDirectory.toString());
    return pipeline;
  }

  private static IRowSet hop(final Pipeline pipeline, final String from, final String to) {
    return pipeline.getRowsets().stream()
        .filter(rowSet -> from.equals(rowSet.getOriginTransformName()))
        .filter(rowSet -> to.equals(rowSet.getDestinationTransformName()))
        .findFirst()
        .orElseThrow();
  }

  @Transform(id = "BufferReliefFixture", name = "Buffer relief fixture")
  public static class FixtureMeta extends BaseTransformMeta<Fixture, FixtureData> {
    private Scenario scenario;

    public FixtureMeta() {}

    private FixtureMeta(final Scenario scenario) {
      this.scenario = scenario;
    }
  }

  public static class FixtureData extends BaseTransformData {}

  public static class Fixture extends BaseTransform<FixtureMeta, FixtureData> {
    public Fixture(
        final TransformMeta transformMeta,
        final FixtureMeta meta,
        final FixtureData data,
        final int copyNr,
        final PipelineMeta pipelineMeta,
        final Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      switch (getTransformName()) {
        case SOURCE -> sendDataThenSignal();
        case RELAY -> {
          final var row = getRow();
          if (row != null) {
            putRow(getInputRowMeta(), row);
            return true;
          }
        }
        case SINK -> {
          // Waiting for the signal closes the cycle: sink -> relay -> source -> sink.
          if (getRowFrom(findInputRowSet(RELAY)) != null) {
            final var input = findInputRowSet(SOURCE);
            Object[] row;
            while ((row = getRowFrom(input)) != null) {
              meta.scenario.received.add((Long) row[0]);
            }
          }
        }
        default -> throw new IllegalStateException("Unknown fixture role");
      }
      setOutputDone();
      return false;
    }

    private void sendDataThenSignal() throws HopException {
      final var rowMeta = new RowMeta();
      rowMeta.addValueMeta(new ValueMetaInteger("id"));
      final var dataOutput = findOutputRowSet(SINK);
      for (long id = 0; id < ROWS && !isStopped(); id++) {
        putRowTo(rowMeta, new Object[] {id}, dataOutput);
      }
      meta.scenario.dataWritten.countDown();
      try {
        if (!meta.scenario.releaseSource.await(25, TimeUnit.SECONDS)) {
          throw new HopException("Fixture source was not released");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopException(e);
      }
      if (isStopped()) {
        return;
      }
      if (meta.scenario.outcome == Outcome.ERROR) {
        throw new HopException("Synthetic transform failure");
      }
      putRowTo(rowMeta, new Object[] {-1L}, findOutputRowSet(RELAY));
    }
  }
}
