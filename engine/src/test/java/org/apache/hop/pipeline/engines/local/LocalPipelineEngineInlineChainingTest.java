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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.InlineRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.source.ISplitSourceTransform;
import org.apache.hop.pipeline.source.ISplittableSource;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.InlineChainingCost;
import org.apache.hop.pipeline.transform.InlineChainingPolicy;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
@Timeout(30)
class LocalPipelineEngineInlineChainingTest {
  private static final ThreadLocal<String> ACTIVE_CONTEXT = new ThreadLocal<>();
  private static final String SOURCE = "source";
  private static final String MIDDLE = "middle";
  private static final String TAIL = "tail";
  private static final String SINK = "sink";
  private static final List<Long> INPUT = List.of(1L, 2L, 3L, 4L, 5L);

  @BeforeAll
  static void registerProbe() throws HopException {
    HopEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(ProbeMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @Test
  void defaultRunKeepsBufferedHopsAndIndependentWorkers() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT);
    assertFalse(config(pipeline).isEnableInlineChaining());

    run(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, BlockingRowSet.class);
    assertEdge(pipeline, TAIL, SINK, BlockingRowSet.class);
    assertNotSame(worker(pipeline, SOURCE), worker(pipeline, MIDDLE));
    assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, SINK));
    assertNotSame(worker(pipeline, SOURCE), worker(pipeline, SINK));
    assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
  }

  @Test
  void enabledRunSharesWorkerAndMatchesBufferedRowsAndCounters() throws HopException {
    final var buffered = pipeline(Mode.ADD, INPUT);
    run(buffered);
    final var inline = inlinePipeline(Mode.ADD, INPUT);
    inline.prepareExecution();
    final var tail = probe(inline, TAIL);
    final var observed = new ArrayList<IRowMeta>();
    tail.beforeRead = () -> observed.add(tail.firstInput.getRowMeta());
    startAndWait(inline);

    assertInlineChain(inline);
    final var middle = probe(inline, MIDDLE);
    final var outputMeta = observed.getFirst();
    assertEquals(INPUT.size() + 1, observed.size());
    observed.forEach(meta -> assertSame(outputMeta, meta));
    assertNotSame(middle.getInputRowMeta(), outputMeta);
    assertSame(outputMeta, probe(inline, TAIL).getInputRowMeta());
    assertSuccessful(buffered, List.of(11L, 12L, 13L, 14L, 15L));
    assertSuccessful(inline, probe(buffered, SINK).rows);
    for (final var name : List.of(SOURCE, MIDDLE, TAIL, SINK)) {
      assertEquals(probe(buffered, name).getLinesRead(), probe(inline, name).getLinesRead(), name);
      assertEquals(
          probe(buffered, name).getLinesWritten(), probe(inline, name).getLinesWritten(), name);
    }
  }

  @Test
  void dummyCanChainAsAnIntermediateStage() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new DummyMeta());
    config(pipeline).setEnableInlineChaining(true);
    run(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(TAIL, 0, SINK, 0));
    assertEquals(0, pipeline.getErrors());
    assertEquals(List.of(11L, 12L, 13L, 14L, 15L), probe(pipeline, SINK).rows);
    assertEquals(INPUT.size(), pipeline.getTransform(TAIL, 0).getLinesWritten());
  }

  @Test
  void equalCopyHopsKeepIndependentForwardLanes() throws HopException {
    final var pipeline = inlinePipeline(Mode.ADD, INPUT);
    pipeline.getPipelineMeta().getTransforms().forEach(meta -> meta.setCopies(2));
    run(pipeline);

    assertEquals(0, pipeline.getErrors());
    assertEquals(6, pipeline.getRowsets().size());
    for (int copy = 0; copy < 2; copy++) {
      assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(SOURCE, copy, MIDDLE, copy));
      assertInstanceOf(InlineRowSet.class, pipeline.findRowSet(MIDDLE, copy, TAIL, copy));
      assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(TAIL, copy, SINK, copy));
      final var source = (Probe) pipeline.getTransform(SOURCE, copy);
      final var middle = (Probe) pipeline.getTransform(MIDDLE, copy);
      final var sink = (Probe) pipeline.getTransform(SINK, copy);
      assertEquals(1, source.workers.size());
      final var tail = (Probe) pipeline.getTransform(TAIL, copy);
      assertEquals(middle.workers, tail.workers);
      assertNotEquals(source.workers, middle.workers);
      assertNotEquals(tail.workers, sink.workers);
      assertEquals(List.of(11L, 12L, 13L, 14L, 15L), sink.rows);
    }
    assertNotSame(
        worker(pipeline, MIDDLE),
        ((Probe) pipeline.getTransform(MIDDLE, 1)).workers.iterator().next());
  }

  @Test
  void independentSourceSplitsFuseWithOneRowBoundaryAndDeliverEof() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.SINK, List.of()), true);
    final var meta = pipeline.getPipelineMeta();
    meta.removeTransform(meta.indexOfTransform(meta.findTransform(SINK)));
    ((ProbeMeta) meta.findTransform(SOURCE).getTransform()).split = true;
    meta.getTransforms().forEach(transform -> transform.setCopies(2));
    config(pipeline).setRowSetSize("1");
    config(pipeline).setEnableInlineChaining(true);
    run(pipeline);

    assertEquals(0, pipeline.getErrors());
    for (int copy = 0; copy < 2; copy++) {
      assertInstanceOf(InlineRowSet.class, pipeline.findRowSet(SOURCE, copy, MIDDLE, copy));
      assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(MIDDLE, copy, TAIL, copy));
      final var source = (Probe) pipeline.getTransform(SOURCE, copy);
      final var middle = (Probe) pipeline.getTransform(MIDDLE, copy);
      final var sink = (Probe) pipeline.getTransform(TAIL, copy);
      assertEquals(source.workers, middle.workers);
      assertNotEquals(source.workers, sink.workers);
      assertEquals(copy == 0 ? List.of(11L, 12L) : List.of(13L, 14L, 15L), sink.rows);
      assertEquals(1, sink.eofCalls);
    }
  }

  @Test
  void certifiedSourceCanLeadAChainWithoutFusingTheSink() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.SINK, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    final var meta = pipeline.getPipelineMeta();
    meta.removeTransform(meta.indexOfTransform(meta.findTransform(SINK)));
    run(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, BlockingRowSet.class);
    assertSame(worker(pipeline, SOURCE), worker(pipeline, MIDDLE));
    assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, TAIL));
    assertEquals(List.of(11L, 12L, 13L, 14L, 15L), probe(pipeline, TAIL).rows);
    assertEquals(0, pipeline.getErrors());
  }

  @Test
  void boundedSourceFlushesFullAndPartialBatchesInOrderAcrossTwoHops() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    config(pipeline).setInlineHandoffBatchSize(2);
    ((ProbeMeta) pipeline.getPipelineMeta().findTransform(SOURCE).getTransform()).bounded = true;
    pipeline.prepareExecution();
    final var reads = new ArrayList<Long>();
    final var tailReads = new ArrayList<Long>();
    probe(pipeline, SOURCE).afterPut =
        () -> {
          reads.add(probe(pipeline, MIDDLE).getLinesRead());
          tailReads.add(probe(pipeline, TAIL).getLinesRead());
        };
    startAndWait(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertEquals(List.of(0L, 2L, 2L, 4L, 4L), reads);
    assertEquals(reads, tailReads);
    assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
  }

  @Test
  void targetedInlineRowsPublishTheirMetadataInImmediateAndBatchedDelivery() throws HopException {
    final var first = rowMeta();
    final List<IRowMeta> metas = List.of(first, first, rowMeta(), first, rowMeta());
    for (final int batchSize : List.of(1, 2)) {
      final var pipeline = pipeline(Mode.PASS, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
      config(pipeline).setEnableInlineChaining(true);
      config(pipeline).setInlineHandoffBatchSize(batchSize);
      ((ProbeMeta) pipeline.getPipelineMeta().findTransform(SOURCE).getTransform()).bounded = true;
      pipeline.prepareExecution();
      final var source = probe(pipeline, SOURCE);
      final var middle = probe(pipeline, MIDDLE);
      final var afterPuts = new ArrayList<IRowMeta>();
      final var beforeReads = new ArrayList<IRowMeta>();
      final var deliveredCounts = new ArrayList<Integer>();
      source.targetedSourceMetas = metas;
      source.afterPut =
          () -> {
            afterPuts.add(source.getOutputRowSets().getFirst().getRowMeta());
            deliveredCounts.add(beforeReads.size());
          };
      middle.beforeRead = () -> beforeReads.add(middle.firstInput.getRowMeta());
      startAndWait(pipeline);

      assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
      assertSuccessful(pipeline, INPUT);
      assertEquals(
          batchSize == 1 ? List.of(1, 2, 3, 4, 5) : List.of(0, 2, 2, 4, 4), deliveredCounts);
      assertEquals(metas.size(), afterPuts.size());
      assertEquals(metas.size() + 1, beforeReads.size());
      for (int i = 0; i < metas.size(); i++) {
        assertSame(metas.get(i), afterPuts.get(i), "producer metadata at row " + i);
        assertSame(metas.get(i), beforeReads.get(i), "consumer metadata at row " + i);
      }
      assertSame(metas.getLast(), beforeReads.getLast(), "metadata at EOF");
    }
  }

  @Test
  void stoppingBoundedSourceDoesNotDeliverPendingBatchOrHang() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    config(pipeline).setRowSetSize("1");
    config(pipeline).setInlineHandoffBatchSize(2);
    ((ProbeMeta) pipeline.getPipelineMeta().findTransform(SOURCE).getTransform()).bounded = true;
    pipeline.prepareExecution();
    final var source = probe(pipeline, SOURCE);
    source.afterPut =
        () -> {
          if (source.sourceIndex == 3) {
            pipeline.stopAll();
          }
        };
    startAndWait(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertTrue(pipeline.isStopped());
    assertEquals(0, pipeline.getErrors());
    assertEquals(2, probe(pipeline, MIDDLE).getLinesRead());
    assertEquals(2, probe(pipeline, TAIL).getLinesRead());
  }

  @Test
  void unknownSourceDeliversImmediatelyEvenWithBatchSizeConfigured() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    config(pipeline).setInlineHandoffBatchSize(256);
    pipeline.prepareExecution();
    final var reads = new ArrayList<Long>();
    probe(pipeline, SOURCE).afterPut = () -> reads.add(probe(pipeline, TAIL).getLinesRead());
    startAndWait(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertEquals(INPUT, reads);
    assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
  }

  @Test
  void sourceRowLoopKeepsItsContextAndRestoresItAfterEachInlineConsumer() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.SINK, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    final var meta = pipeline.getPipelineMeta();
    meta.removeTransform(meta.indexOfTransform(meta.findTransform(SINK)));
    pipeline.prepareExecution();
    final var source = probe(pipeline, SOURCE);
    final var middle = probe(pipeline, MIDDLE);
    final var sourceId = source.getLogChannelId();
    final var middleId = middle.getLogChannelId();
    final var sourceActivations = new ConcurrentLinkedQueue<Thread>();
    final var consumerCallers = new ConcurrentLinkedQueue<String>();
    try (var registration =
        ExecutionContexts.addListener(
            id -> {
              final var previous = ACTIVE_CONTEXT.get();
              if (sourceId.equals(id)) {
                sourceActivations.add(Thread.currentThread());
              } else if (middleId.equals(id) && previous != null) {
                consumerCallers.add(previous);
              }
              ACTIVE_CONTEXT.set(id);
              return () -> {
                if (previous == null) {
                  ACTIVE_CONTEXT.remove();
                } else {
                  ACTIVE_CONTEXT.set(previous);
                }
              };
            })) {
      startAndWait(pipeline);
    }

    assertEquals(0, pipeline.getErrors());
    final var worker = worker(pipeline, SOURCE);
    assertSame(worker, worker(pipeline, MIDDLE));
    assertEquals(3, sourceActivations.stream().filter(t -> t == worker).count());
    assertEquals(INPUT.size(), consumerCallers.size());
    assertTrue(consumerCallers.stream().allMatch(sourceId::equals));
    assertEquals(INPUT.size(), source.contextsAfterPut.size());
    assertTrue(source.contextsAfterPut.stream().allMatch(sourceId::equals));
  }

  @Test
  void lockFreeEdgesStayParallelUnlessExplicitlyChained() throws HopException {
    for (final var policy : InlineChainingPolicy.values()) {
      final var pipeline = inlinePipeline(Mode.ADD, INPUT);
      config(pipeline).setLockFreeRowSets(true);
      pipeline.getPipelineMeta().findTransform(TAIL).setInlineChainingPolicy(policy);
      run(pipeline);
      if (policy == InlineChainingPolicy.ALWAYS) {
        assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
      } else {
        assertEdge(pipeline, MIDDLE, TAIL, LockFreeRowSet.class);
      }
      assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
    }
  }

  @Test
  void automaticHeavyBoundaryStartsNewChainAndAlwaysBypassesEstimate() throws HopException {
    for (final var policy : InlineChainingPolicy.values()) {
      final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
      config(pipeline).setEnableInlineChaining(true);
      final var middle = pipeline.getPipelineMeta().findTransform(MIDDLE);
      middle.setInlineChainingPolicy(policy);
      final var meta = (ProbeMeta) middle.getTransform();
      meta.cost = InlineChainingCost.HEAVY;
      run(pipeline);

      assertEquals(policy == InlineChainingPolicy.AUTO ? 1 : 0, meta.estimates);
      if (policy == InlineChainingPolicy.ALWAYS) {
        assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
        assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
      } else {
        assertInlineChain(pipeline);
      }
      assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
    }
  }

  @Test
  void incomingOptOutStartsNewChainButKeepsDownstreamChaining() throws HopException {
    final var pipeline = pipeline(Mode.ADD, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    pipeline.getPipelineMeta().findTransform(MIDDLE).setAllowChainingWithUpstream(false);
    run(pipeline);

    assertInlineChain(pipeline);
    assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
  }

  @Test
  void branchingTailKeepsItsOutgoingRoutesBuffered() throws HopException {
    final var pipeline = inlinePipeline(Mode.ADD, INPUT);
    final var meta = pipeline.getPipelineMeta();
    final var tail = meta.findTransform(TAIL);
    tail.setDistributes(false);
    final String secondSink = "second sink";
    final var sink = new TransformMeta(secondSink, new ProbeMeta(Mode.SINK, List.of()));
    meta.addTransform(sink);
    meta.addPipelineHop(new PipelineHopMeta(tail, sink));
    run(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(TAIL, 0, SINK, 0));
    assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(TAIL, 0, secondSink, 0));
    assertSame(worker(pipeline, MIDDLE), worker(pipeline, TAIL));
    assertNotSame(worker(pipeline, TAIL), worker(pipeline, secondSink));
    final var rows = List.of(11L, 12L, 13L, 14L, 15L);
    assertSuccessful(pipeline, rows);
    assertEquals(rows, probe(pipeline, secondSink).rows);
    assertEquals(1, probe(pipeline, secondSink).eofCalls);
  }

  @Test
  void explicitSiblingWinsOverAutomaticRoute() throws HopException {
    final var pipeline = inlinePipeline(Mode.ROUTE, INPUT);
    final var meta = pipeline.getPipelineMeta();
    final var sibling = new TransformMeta("sibling", new ProbeMeta(Mode.PASS, List.of()));
    sibling.setInlineChainingPolicy(InlineChainingPolicy.ALWAYS);
    final var otherSink = new TransformMeta("otherSink", new ProbeMeta(Mode.SINK, List.of()));
    meta.addTransform(sibling);
    meta.addTransform(otherSink);
    meta.addPipelineHop(new PipelineHopMeta(meta.findTransform(MIDDLE), sibling));
    meta.addPipelineHop(new PipelineHopMeta(sibling, otherSink));
    run(pipeline);

    assertEquals(0, pipeline.getErrors());
    assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(MIDDLE, 0, TAIL, 0));
    assertInstanceOf(InlineRowSet.class, pipeline.findRowSet(MIDDLE, 0, "sibling", 0));
    assertEquals(List.of(1L, 3L, 5L), probe(pipeline, SINK).rows);
    assertEquals(List.of(2L, 4L), probe(pipeline, "otherSink").rows);
  }

  @Test
  void targetedForkFusesOneOutputWithoutChangingItsSibling() throws HopException {
    final var pipeline = pipeline(Mode.ROUTE, INPUT, new ProbeMeta(Mode.PASS, List.of()), true);
    config(pipeline).setEnableInlineChaining(true);
    config(pipeline).setRowSetSize("1");
    final var meta = pipeline.getPipelineMeta();
    ((ProbeMeta) meta.findTransform(SOURCE).getTransform()).bounded = true;
    final var sibling = new TransformMeta("sibling", new ProbeMeta(Mode.SINK, List.of()));
    meta.addTransform(sibling);
    meta.addPipelineHop(new PipelineHopMeta(meta.findTransform(MIDDLE), sibling));
    pipeline.prepareExecution();
    final var observed = new ArrayList<Long>();
    probe(pipeline, SOURCE).afterPut = () -> observed.add(probe(pipeline, TAIL).getLinesRead());
    startAndWait(pipeline);

    assertEquals(0, pipeline.getErrors());
    assertEdge(pipeline, SOURCE, MIDDLE, InlineRowSet.class);
    assertInstanceOf(InlineRowSet.class, pipeline.findRowSet(MIDDLE, 0, TAIL, 0));
    assertInstanceOf(BlockingRowSet.class, pipeline.findRowSet(MIDDLE, 0, "sibling", 0));
    assertSame(worker(pipeline, MIDDLE), worker(pipeline, TAIL));
    assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, "sibling"));
    assertEquals(List.of(1L, 3L, 5L), probe(pipeline, SINK).rows);
    assertEquals(List.of(2L, 4L), probe(pipeline, "sibling").rows);
    assertEquals(1, probe(pipeline, SINK).eofCalls);
    assertEquals(1, probe(pipeline, "sibling").eofCalls);
    assertEquals(List.of(1L, 1L, 2L, 2L, 3L), observed);
  }

  @Test
  void splitRejoinRetainsTheQueueNeededByASkewedBranch() throws HopException {
    for (final int batchSize : List.of(1, 256)) {
      final var pipeline = inlinePipeline(Mode.BURST, INPUT);
      config(pipeline).setRowSetSize("1");
      config(pipeline).setDetectBufferDeadlocks(false);
      config(pipeline).setMitigateBufferDeadlocks(false);
      config(pipeline).setInlineHandoffBatchSize(batchSize);
      final var meta = pipeline.getPipelineMeta();
      final var source = meta.findTransform(SOURCE);
      source.setDistributes(false);
      final var sink = meta.findTransform(SINK);
      ((ProbeMeta) sink.getTransform()).drainRightFirst = true;
      final var right = new TransformMeta("right", new ProbeMeta(Mode.PASS, List.of()));
      meta.addTransform(right);
      meta.addPipelineHop(new PipelineHopMeta(source, right));
      meta.addPipelineHop(new PipelineHopMeta(right, sink));
      final var separate =
          new TransformMeta("separate", new ProbeMeta(Mode.CERTIFIED_SOURCE, INPUT));
      final var separatePass =
          new TransformMeta("separate pass", new ProbeMeta(Mode.PASS, List.of()));
      final var separateSink =
          new TransformMeta("separate sink", new ProbeMeta(Mode.SINK, List.of()));
      meta.addTransform(separate);
      meta.addTransform(separatePass);
      meta.addTransform(separateSink);
      meta.addPipelineHop(new PipelineHopMeta(separate, separatePass));
      meta.addPipelineHop(new PipelineHopMeta(separatePass, separateSink));
      final var feeder = new TransformMeta("feeder", new ProbeMeta(Mode.CERTIFIED_SOURCE, INPUT));
      final var feederPass = new TransformMeta("feeder pass", new ProbeMeta(Mode.PASS, List.of()));
      source.setTransform(new ProbeMeta(Mode.PASS, List.of()));
      meta.addTransform(feeder);
      meta.addTransform(feederPass);
      meta.addPipelineHop(new PipelineHopMeta(feeder, feederPass));
      meta.addPipelineHop(new PipelineHopMeta(feederPass, source));

      // The sink waits for the right branch's EOF before reading the left branch. The first
      // left input emits three rows: without the middle -> tail queue, the third write blocks
      // and the source cannot finish feeding the right branch through one-row queues.
      run(pipeline);

      assertEdge(pipeline, MIDDLE, TAIL, BlockingRowSet.class);
      assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, TAIL));
      assertEdge(pipeline, "separate", "separate pass", InlineRowSet.class);
      assertEquals(INPUT, probe(pipeline, "separate sink").rows);
      assertEdge(pipeline, "feeder", "feeder pass", InlineRowSet.class);
      assertEdge(pipeline, "feeder pass", SOURCE, BlockingRowSet.class);
      assertSuccessful(pipeline, List.of(1L, 2L, 3L, 4L, 5L, 11L, 12L, 13L));
    }
  }

  @Test
  void emptySourceDeliversEofOnceToEachInlineConsumer() throws HopException {
    final var pipeline = inlinePipeline(Mode.ADD, List.of());
    run(pipeline);

    assertInlineChain(pipeline);
    assertSuccessful(pipeline, List.of());
    assertEquals(0, probe(pipeline, MIDDLE).getLinesRead());
    assertEquals(0, probe(pipeline, MIDDLE).getLinesWritten());
  }

  @Test
  void twoTargetedWritesPerInputReachTheSoleBoundHopInOrder() throws HopException {
    final var pipeline = inlinePipeline(Mode.EXPAND, List.of(1L, 2L, 3L));
    run(pipeline);

    assertInlineChain(pipeline);
    assertSuccessful(pipeline, List.of(1L, -1L, 2L, -2L, 3L, -3L));
    assertEquals(3, probe(pipeline, MIDDLE).getLinesRead());
    assertEquals(6, probe(pipeline, MIDDLE).getLinesWritten());
  }

  @Test
  void secondReadFailsTheInlineConsumerNotItsCaller() throws HopException {
    final var pipeline = inlinePipeline(Mode.READ_TWICE, INPUT);
    run(pipeline);

    assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    assertEquals(1, pipeline.getErrors());
    assertEquals(0, probe(pipeline, SOURCE).getErrors());
    assertEquals(0, probe(pipeline, MIDDLE).getErrors());
    assertEquals(1, probe(pipeline, TAIL).getErrors());
    assertEquals(0, probe(pipeline, SINK).getErrors());
    assertEquals(1, probe(pipeline, TAIL).getLinesRead());
    assertTrue(probe(pipeline, SINK).rows.isEmpty());
    assertEquals(1, pipeline.getFailures().size());
    final var failure = pipeline.getFailures().getFirst();
    assertEquals(TAIL, failure.getComponent().getName());
    assertEquals(FailurePhase.RUN, failure.getPhase());
    assertEquals(HopTransformException.class.getName(), failure.getCause().getExceptionClass());
    assertTrue(failure.getCause().getMessage().contains("getRow()"));
    assertSame(failure, pipeline.getRunFailure().getCausedBy());
  }

  @Test
  void listenerAddedAfterPreparationKeepsItsHopsBuffered() throws HopException {
    final var pipeline = inlinePipeline(Mode.ADD, INPUT);
    pipeline
        .getPipelineMeta()
        .findTransform(TAIL)
        .setInlineChainingPolicy(InlineChainingPolicy.ALWAYS);
    pipeline.prepareExecution();
    final List<Long> observed = new ArrayList<>();
    probe(pipeline, MIDDLE)
        .addRowListener(
            new RowAdapter() {
              @Override
              public void rowWrittenEvent(final IRowMeta rowMeta, final Object[] row) {
                observed.add((Long) row[0]);
              }
            });
    startAndWait(pipeline);

    assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, BlockingRowSet.class);
    assertEdge(pipeline, TAIL, SINK, BlockingRowSet.class);
    assertNotSame(worker(pipeline, SOURCE), worker(pipeline, MIDDLE));
    assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, SINK));
    assertSuccessful(pipeline, List.of(11L, 12L, 13L, 14L, 15L));
    assertEquals(probe(pipeline, SINK).rows, observed);
  }

  @Test
  void producerAddedAfterPreparationKeepsTheAdditionalInputReachable() throws HopException {
    final var pipeline = inlinePipeline(Mode.ADD, INPUT);
    pipeline.prepareExecution();
    final var producer = pipeline.addRowProducer(MIDDLE, 0);
    assertTrue(producer.putRow(rowMeta(), new Object[] {99L}, false));
    producer.finished();
    startAndWait(pipeline);

    // The logical source -> middle hop still exists, but middle now has two physical inputs.
    assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    assertEdge(pipeline, MIDDLE, TAIL, BlockingRowSet.class);
    assertEdge(pipeline, TAIL, SINK, BlockingRowSet.class);
    assertNotSame(worker(pipeline, SOURCE), worker(pipeline, MIDDLE));
    assertNotSame(worker(pipeline, MIDDLE), worker(pipeline, SINK));
    assertEquals(0, pipeline.getErrors());
    assertEquals(1, probe(pipeline, MIDDLE).eofCalls);
    assertEquals(1, probe(pipeline, TAIL).eofCalls);
    assertEquals(1, probe(pipeline, SINK).eofCalls);
    assertEquals(
        List.of(11L, 12L, 13L, 14L, 15L, 109L),
        probe(pipeline, SINK).rows.stream().sorted().toList());
  }

  private static LocalPipelineEngine pipeline(final Mode middleMode, final List<Long> input) {
    return pipeline(
        middleMode,
        input,
        new ProbeMeta(middleMode == Mode.READ_TWICE ? Mode.READ_TWICE : Mode.PASS, List.of()));
  }

  private static LocalPipelineEngine pipeline(
      final Mode middleMode, final List<Long> input, final ITransformMeta tailMeta) {
    return pipeline(middleMode, input, tailMeta, false);
  }

  private static LocalPipelineEngine pipeline(
      final Mode middleMode,
      final List<Long> input,
      final ITransformMeta tailMeta,
      final boolean certifiedSource) {
    final var meta = new PipelineMeta();
    meta.setName("inline chaining test");
    final var source =
        new TransformMeta(
            SOURCE, new ProbeMeta(certifiedSource ? Mode.CERTIFIED_SOURCE : Mode.SOURCE, input));
    final var middle =
        new TransformMeta(
            MIDDLE,
            new ProbeMeta(middleMode == Mode.READ_TWICE ? Mode.ADD : middleMode, List.of()));
    final var tail = new TransformMeta(TAIL, tailMeta);
    final var sink = new TransformMeta(SINK, new ProbeMeta(Mode.SINK, List.of()));
    meta.addTransform(source);
    meta.addTransform(middle);
    meta.addTransform(tail);
    meta.addTransform(sink);
    meta.addPipelineHop(new PipelineHopMeta(source, middle));
    meta.addPipelineHop(new PipelineHopMeta(middle, tail));
    meta.addPipelineHop(new PipelineHopMeta(tail, sink));
    final var pipeline = new LocalPipelineEngine(meta);
    config(pipeline).setRowSetSize("2");
    return pipeline;
  }

  private static LocalPipelineEngine inlinePipeline(final Mode middleMode, final List<Long> input) {
    final var pipeline = pipeline(middleMode, input);
    config(pipeline).setEnableInlineChaining(true);
    return pipeline;
  }

  private static LocalPipelineRunConfiguration config(final LocalPipelineEngine pipeline) {
    return (LocalPipelineRunConfiguration)
        pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
  }

  private static void run(final LocalPipelineEngine pipeline) throws HopException {
    pipeline.prepareExecution();
    startAndWait(pipeline);
  }

  private static void startAndWait(final LocalPipelineEngine pipeline) throws HopException {
    boolean completed = false;
    try {
      pipeline.startThreads();
      pipeline.waitUntilFinished();
      completed = true;
    } finally {
      if (!completed) {
        pipeline.stopAll();
      }
    }
  }

  private static Probe probe(final LocalPipelineEngine pipeline, final String name) {
    return (Probe) pipeline.getTransform(name, 0);
  }

  private static Thread worker(final LocalPipelineEngine pipeline, final String name) {
    final var workers = probe(pipeline, name).workers;
    assertEquals(1, workers.size(), name + " should process on exactly one worker");
    return workers.iterator().next();
  }

  private static IRowSet assertEdge(
      final LocalPipelineEngine pipeline,
      final String from,
      final String to,
      final Class<? extends IRowSet> type) {
    final var rowSet =
        assertInstanceOf(type, pipeline.findRowSet(from, 0, to, 0), from + " -> " + to);
    assertSame(rowSet, probe(pipeline, from).getOutputRowSets().getFirst());
    return rowSet;
  }

  private static void assertInlineChain(final LocalPipelineEngine pipeline) {
    assertEquals(3, pipeline.getRowsets().size());
    final var first = assertEdge(pipeline, SOURCE, MIDDLE, BlockingRowSet.class);
    final var inline = assertEdge(pipeline, MIDDLE, TAIL, InlineRowSet.class);
    final var last = assertEdge(pipeline, TAIL, SINK, BlockingRowSet.class);
    assertSame(first, probe(pipeline, MIDDLE).firstInput);
    assertSame(inline, probe(pipeline, TAIL).firstInput);
    assertSame(last, probe(pipeline, SINK).firstInput);
    assertNotSame(worker(pipeline, SOURCE), worker(pipeline, MIDDLE));
    assertSame(worker(pipeline, MIDDLE), worker(pipeline, TAIL));
    assertNotSame(worker(pipeline, TAIL), worker(pipeline, SINK));
  }

  private static void assertSuccessful(final LocalPipelineEngine pipeline, final List<Long> rows) {
    assertEquals(0, pipeline.getErrors(), () -> pipeline.getFailures().toString());
    assertEquals(rows, probe(pipeline, SINK).rows);
    assertEquals(rows.size(), probe(pipeline, SINK).getLinesRead());
    assertEquals(1, probe(pipeline, MIDDLE).eofCalls);
    assertEquals(1, probe(pipeline, TAIL).eofCalls);
    assertEquals(1, probe(pipeline, SINK).eofCalls);
  }

  private static IRowMeta rowMeta() {
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    return rowMeta;
  }

  private enum Mode {
    SOURCE,
    CERTIFIED_SOURCE,
    ADD,
    PASS,
    EXPAND,
    BURST,
    ROUTE,
    READ_TWICE,
    SINK
  }

  @Transform(id = "InlineChainingTestProbe", name = "Inline chaining test probe")
  public static class ProbeMeta extends BaseTransformMeta<Probe, ProbeData>
      implements ISplittableSource {
    private final Mode mode;
    private final List<Long> input;
    private InlineChainingCost cost = InlineChainingCost.LIGHT;
    private int estimates;

    @Override
    public InlineChainingCost estimateInlineChainingCost(final IVariables variables) {
      estimates++;
      return cost;
    }

    private boolean bounded;
    private boolean split;

    @Override
    public List<SourceSplit> planSourceSplits(
        PipelineMeta pipeline, TransformMeta owner, IVariables variables, int desiredSplits) {
      return split && desiredSplits == 2
          ? List.of(new SourceSplit("test", 0, 2), new SourceSplit("test", 2, input.size()))
          : List.of();
    }

    private boolean drainRightFirst;

    public ProbeMeta() {
      this(Mode.ADD, List.of());
    }

    private ProbeMeta(final Mode mode, final List<Long> input) {
      this.mode = mode;
      this.input = input;
    }

    @Override
    public boolean supportsInlineChaining() {
      return mode != Mode.SOURCE && mode != Mode.SINK;
    }

    @Override
    public boolean supportsTargetedInlineOutput(final String destination) {
      return mode == Mode.ROUTE && (TAIL.equals(destination) || "sibling".equals(destination));
    }

    @Override
    public boolean isBoundedInlineSource() {
      return bounded;
    }

    @Override
    public boolean consumesMainInput() {
      return !canStartWithoutInput();
    }

    @Override
    public boolean canStartWithoutInput() {
      return mode == Mode.SOURCE || mode == Mode.CERTIFIED_SOURCE;
    }
  }

  public static class ProbeData extends BaseTransformData {}

  public static class Probe extends BaseTransform<ProbeMeta, ProbeData>
      implements ISplitSourceTransform {
    private final Set<Thread> workers = new HashSet<>();
    private final List<Long> rows = new ArrayList<>();
    private final List<String> contextsAfterPut = new ArrayList<>();
    private final IRowMeta sourceRowMeta = rowMeta();
    private IRowSet firstInput;
    private Runnable afterPut = () -> {};
    private Runnable beforeRead = () -> {};
    private List<IRowMeta> targetedSourceMetas = List.of();
    private int sourceIndex;
    private SourceSplit split;

    @Override
    public void setSourceSplit(SourceSplit split) {
      this.split = split;
      sourceIndex = Math.toIntExact(split.start());
    }

    private int eofCalls;
    private boolean rightDrained;

    public Probe(
        final TransformMeta transformMeta,
        final ProbeMeta meta,
        final ProbeData data,
        final int copyNr,
        final PipelineMeta pipelineMeta,
        final Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      if (workers.isEmpty() && !getInputRowSets().isEmpty()) {
        firstInput = getInputRowSets().getFirst();
      }
      workers.add(Thread.currentThread());
      if (meta.canStartWithoutInput()) {
        if (sourceIndex == (split == null ? meta.input.size() : split.end())) {
          setOutputDone();
          return false;
        }
        final int index = sourceIndex++;
        final Object[] row = {meta.input.get(index)};
        if (targetedSourceMetas.isEmpty()) {
          putRow(sourceRowMeta, row);
        } else {
          putRowTo(targetedSourceMetas.get(index), row, getOutputRowSets().getFirst());
        }
        contextsAfterPut.add(ACTIVE_CONTEXT.get());
        afterPut.run();
        return true;
      }

      if (meta.drainRightFirst && !rightDrained) {
        final var rightRow = getRowFrom(findInputRowSet("right"));
        if (rightRow != null) {
          rows.add((Long) rightRow[0]);
          return true;
        }
        rightDrained = true;
      }
      beforeRead.run();
      final var row = getRow();
      if (row == null) {
        eofCalls++;
        setOutputDone();
        return false;
      }
      final long value = (Long) row[0];
      switch (meta.mode) {
        case PASS -> putRow(getInputRowMeta(), row);
        case ADD -> putRow(getInputRowMeta(), new Object[] {value + 10});
        case EXPAND -> {
          final var target = findOutputRowSet(TAIL);
          putRowTo(getInputRowMeta(), new Object[] {value}, target);
          putRowTo(getInputRowMeta(), new Object[] {-value}, target);
        }
        case ROUTE ->
            putRowTo(getInputRowMeta(), row, findOutputRowSet(value % 2 == 0 ? "sibling" : TAIL));
        case BURST -> {
          if (value == 1) {
            for (long output = 11; output <= 13; output++) {
              putRow(getInputRowMeta(), new Object[] {output});
            }
          }
        }
        case READ_TWICE -> getRow();
        case SINK -> rows.add(value);
        default -> throw new IllegalStateException("Unexpected probe mode: " + meta.mode);
      }
      return true;
    }
  }
}
