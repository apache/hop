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
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.LongStream;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.SpillingRowSet;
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
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities.InputMode;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
@Timeout(45)
class LocalPipelineCompletionReliefTest {
  private static final String SOURCE = "source";
  private static final String RELAY = "relay";
  private static final String OBSERVER = "observer";
  private static final String SINK = "sink";
  private static final int CAPACITY = 4;
  private static final int ROWS = 4 * CAPACITY;

  private enum Role {
    SOURCE,
    RELAY,
    OBSERVER,
    SINK
  }

  @TempDir Path spillDirectory;

  @BeforeAll
  static void registerTransform() throws Exception {
    HopEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            FixtureMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @ParameterizedTest(name = "indirect wait: {0}")
  @ValueSource(booleans = {false, true})
  void spillsBothRejoinInputsBeforePolling(final boolean indirect) throws Exception {
    final var meta = new PipelineMeta();
    final var received = new ArrayList<Long>();
    final var source = add(meta, SOURCE, new FixtureMeta(Role.SOURCE));
    final var relay = add(meta, RELAY, new FixtureMeta(Role.RELAY));
    final var sink =
        add(
            meta,
            SINK,
            new FixtureMeta(Role.SINK, InputMode.READ_ANY, indirect ? OBSERVER : SOURCE, received));
    if (indirect) {
      // The observer has no row hops; it waits for the relay, which needs the split source.
      add(meta, OBSERVER, new FixtureMeta(Role.OBSERVER, InputMode.READ_ANY, RELAY, null));
    }
    connect(meta, source, sink);
    connect(meta, source, relay);
    connect(meta, relay, sink);

    final var pipeline = engine(meta);
    run(
        pipeline,
        () -> {
          assertInstanceOf(SpillingRowSet.class, pipeline.findRowSet(SOURCE, 0, SINK, 0));
          assertInstanceOf(SpillingRowSet.class, pipeline.findRowSet(RELAY, 0, SINK, 0));
          assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(SOURCE, 0, RELAY, 0));
        });

    assertRangesInFifo(received);
  }

  @Test
  void spillsSingleInputWhenReaderWaitsForProducerCompletion() throws Exception {
    final var meta = new PipelineMeta();
    final var received = new ArrayList<Long>();
    final var source = add(meta, SOURCE, new FixtureMeta(Role.SOURCE));
    final var sink =
        add(meta, SINK, new FixtureMeta(Role.SINK, InputMode.READ_ANY, SOURCE, received));
    connect(meta, source, sink);

    final var pipeline = engine(meta);
    run(
        pipeline,
        () -> assertInstanceOf(SpillingRowSet.class, pipeline.findRowSet(SOURCE, 0, SINK, 0)));

    assertEquals(range(0, ROWS), received);
  }

  @ParameterizedTest
  @EnumSource(
      value = InputMode.class,
      names = {"COORDINATED", "UNKNOWN"})
  void relievesSharedCopyFanInWhileDrainingOnePhysicalInput(final InputMode mode) throws Exception {
    final var received = new ArrayList<Long>();
    final var pipeline = sharedCopyFanIn(mode, received);
    run(pipeline, () -> assertCopyInputs(pipeline, RELAY, AdaptiveRowSet.class));

    assertEquals(range(0, 2 * ROWS), received, "copy 0 then copy 1, each in FIFO order");
    final var secondInput = (AdaptiveRowSet) pipeline.findRowSet(RELAY, 1, SINK, 0);
    assertTrue(secondInput.getRelievedRows() > 0, "the unread copy must receive adaptive relief");
  }

  @Test
  void eagerSpillKeepsUnknownCopyReadersAdaptive() throws Exception {
    final var received = new ArrayList<Long>();
    final var pipeline = sharedCopyFanIn(InputMode.UNKNOWN, received);
    final var config =
        (LocalPipelineRunConfiguration)
            pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
    config.setBufferDeadlockEagerSpill(true);
    run(pipeline, () -> assertCopyInputs(pipeline, RELAY, AdaptiveRowSet.class));
    assertEquals(range(0, 2 * ROWS), received);
  }

  @Test
  void keepsReadAnySharedCopyFanInOrdinary() throws Exception {
    final var received = new ArrayList<Long>();
    final var pipeline = sharedCopyFanIn(InputMode.READ_ANY, received);
    run(pipeline, () -> assertCopyInputs(pipeline, RELAY, BlockingRowSet.class));

    assertRangesInFifo(received);
  }

  @Test
  void keepsIndependentSourceCopiesOrdinary() throws Exception {
    final var meta = new PipelineMeta();
    final var received = new ArrayList<Long>();
    final var source = add(meta, SOURCE, new FixtureMeta(Role.SOURCE));
    source.setCopies(2);
    final var sink =
        add(meta, SINK, new FixtureMeta(Role.SINK, InputMode.COORDINATED, null, received));
    connect(meta, source, sink);

    final var pipeline = engine(meta);
    run(pipeline, () -> assertCopyInputs(pipeline, SOURCE, BlockingRowSet.class));

    assertEquals(range(0, 2 * ROWS), received);
  }

  private LocalPipelineEngine sharedCopyFanIn(final InputMode mode, final List<Long> received) {
    final var meta = new PipelineMeta();
    final var source = add(meta, SOURCE, new FixtureMeta(Role.SOURCE));
    final var relay = add(meta, RELAY, new FixtureMeta(Role.RELAY));
    relay.setCopies(2);
    final var sink = add(meta, SINK, new FixtureMeta(Role.SINK, mode, null, received));
    connect(meta, source, relay);
    connect(meta, relay, sink);
    return engine(meta);
  }

  private static void assertCopyInputs(
      final Pipeline pipeline, final String origin, final Class<? extends IRowSet> type) {
    for (int copy = 0; copy < 2; copy++) {
      assertInstanceOf(type, pipeline.findRowSet(origin, copy, SINK, 0), "input from copy " + copy);
    }
  }

  private static void assertRangesInFifo(final List<Long> received) {
    // Read-any input can interleave the two queues differently on each run.
    assertEquals(2 * ROWS, received.size());
    assertEquals(range(0, ROWS), received.stream().filter(id -> id < ROWS).toList());
    assertEquals(range(ROWS, 2 * ROWS), received.stream().filter(id -> id >= ROWS).toList());
  }

  private static List<Long> range(final int start, final int end) {
    return LongStream.range(start, end).boxed().toList();
  }

  private static TransformMeta add(
      final PipelineMeta pipeline, final String name, final FixtureMeta fixture) {
    final var transform = new TransformMeta(name, fixture);
    pipeline.addTransform(transform);
    return transform;
  }

  private static void connect(
      final PipelineMeta pipeline, final TransformMeta from, final TransformMeta to) {
    pipeline.addPipelineHop(new PipelineHopMeta(from, to));
  }

  private LocalPipelineEngine engine(final PipelineMeta meta) {
    meta.setName("completion-relief-test");
    meta.findTransform(SOURCE).setDistributes(true);
    final var pipeline = new LocalPipelineEngine(meta, new Variables(), new LoggingObject("test"));
    final var config =
        (LocalPipelineRunConfiguration)
            pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
    config.setRowSetSize(Integer.toString(CAPACITY));
    config.setLockFreeRowSets(false);
    config.setMitigateBufferDeadlocks(true);
    config.setBufferDeadlockEagerSpill(false);
    config.setBufferDeadlockBatchRows("2");
    config.setBufferDeadlockCreditRows(Integer.toString(CAPACITY));
    config.setBufferDeadlockSpillDirectory(spillDirectory.toString());
    return pipeline;
  }

  private void run(final LocalPipelineEngine pipeline, final Runnable checkQueues)
      throws Exception {
    try {
      pipeline.prepareExecution();
      checkQueues.run();
      pipeline.startThreads();
      final var finished = new FutureTask<Void>(pipeline::waitUntilFinished, null);
      Thread.startVirtualThread(finished);
      try {
        finished.get(15, TimeUnit.SECONDS);
      } catch (TimeoutException e) {
        pipeline.stopAll();
        try {
          finished.get(10, TimeUnit.SECONDS);
        } catch (TimeoutException stopTimeout) {
          e.addSuppressed(stopTimeout);
        }
        fail("Pipeline did not complete before timeout", e);
      } finally {
        if (!finished.isDone()) {
          pipeline.stopAll();
          finished.cancel(true);
        }
      }
      assertTrue(pipeline.isFinished());
      assertFalse(pipeline.isStopped());
      assertEquals(0, pipeline.getErrors());
      try (var files = Files.list(spillDirectory)) {
        assertTrue(files.findAny().isEmpty(), "engine teardown must remove spill files");
      }
    } finally {
      pipeline.cleanup();
    }
  }

  @Transform(id = "CompletionReliefFixture", name = "Completion relief fixture")
  public static class FixtureMeta extends BaseTransformMeta<Fixture, FixtureData>
      implements BufferDeadlockCapabilities {
    private final Role role;
    private final InputMode mode;
    private final String completionTarget;
    private final List<Long> received;

    public FixtureMeta() {
      this(Role.RELAY);
    }

    private FixtureMeta(final Role role) {
      this(role, InputMode.READ_ANY, null, null);
    }

    private FixtureMeta(
        final Role role,
        final InputMode mode,
        final String completionTarget,
        final List<Long> received) {
      this.role = role;
      this.mode = mode;
      this.completionTarget = completionTarget;
      this.received = received;
    }

    @Override
    public InputMode bufferInputMode() {
      return mode;
    }

    @Override
    public List<String> bufferCompletionDependencies() {
      return completionTarget == null ? List.of() : List.of(completionTarget);
    }

    @Override
    public boolean bufferWaitsBeforeReading() {
      return completionTarget != null;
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
      awaitCompletion();
      if (!isStopped()) {
        switch (meta.role) {
          case SOURCE -> emitRanges();
          case RELAY -> {
            final var row = getRow();
            if (row != null) {
              putRow(getInputRowMeta(), row);
              return true;
            }
          }
          case OBSERVER -> {
            // No rows: only expose completion to the waiting sink.
          }
          case SINK -> collect();
        }
      }
      setOutputDone();
      return false;
    }

    private void awaitCompletion() throws HopException {
      if (meta.completionTarget == null) {
        return;
      }
      final var target =
          Objects.requireNonNull(((Pipeline) getPipeline()).findRunThread(meta.completionTarget));
      // This status wait deliberately happens without calling either row-reading API.
      while (!isStopped() && target.getStatus() != ComponentExecutionStatus.STATUS_FINISHED) {
        try {
          Thread.sleep(5);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new HopException(e);
        }
      }
    }

    private void emitRanges() throws HopException {
      final var rowMeta = new RowMeta();
      rowMeta.addValueMeta(new ValueMetaInteger("id"));
      final int outputs = getOutputRowSets().size();
      for (long offset = 0; offset < ROWS && !isStopped(); offset++) {
        for (int output = 0; output < outputs && !isStopped(); output++) {
          // Normal round-robin putRow sends each output its own increasing range.
          putRow(rowMeta, new Object[] {(getCopy() + output) * ROWS + offset});
        }
      }
    }

    private void collect() throws HopException {
      Object[] row;
      if (meta.mode == InputMode.READ_ANY) {
        while ((row = getRow()) != null) {
          meta.received.add((Long) row[0]);
        }
      } else {
        // The ranges do not overlap, so draining the lower range first is a sorted merge.
        final var inputs =
            getInputRowSets().stream()
                .sorted(Comparator.comparingInt(IRowSet::getOriginTransformCopy))
                .toList();
        for (final var input : inputs) {
          while ((row = getRowFrom(input)) != null) {
            meta.received.add((Long) row[0]);
          }
        }
      }
    }
  }
}
