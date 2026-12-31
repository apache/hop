/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith(RestoreHopEnvironmentExtension.class)
class BufferWaitGraphTest {
  private static final int TRANSITIVE_EDGE_BUDGET = 32;

  @TempDir Path directory;
  private final RowMeta meta = new RowMeta();

  private AdaptiveRowSet candidate(boolean ring, int capacity, int max) {
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var output =
        new AdaptiveRowSet(
            capacity, ring, directory.toString(), new AdaptiveRowSet.Limits(2, max, 4, 50));
    output.setThreadNameFromToCopy("source", 1, "join", 0);
    return output;
  }

  private IRowSet edge(boolean ring, String from, int copy, String to) {
    final IRowSet edge = ring ? new LockFreeRowSet(1) : new BlockingRowSet(1);
    edge.setThreadNameFromToCopy(from, copy, to, 0);
    return edge;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void onlyTheBlockedCopyCanDelayItsOtherOutputs(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var sibling = edge(ring, "source", 1, "other");
    try (final var writer = graph.writing("source", 1, output)) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      assertFalse(graph.isBlockedOnOtherOutput(output));
      assertFalse(graph.isBlockedOnOtherOutput(edge(ring, "source", 0, "other")));
      assertFalse(graph.isBlockedOnOtherOutput(edge(ring, "unrelated", 1, "other")));
      assertTrue(graph.isBlockedOnOtherOutput(sibling));
      try (final var concurrent = graph.reading("source", 1, List.of(sibling))) {
        assertFalse(graph.isBlockedOnOtherOutput(sibling));
      }
      assertTrue(graph.isBlockedOnOtherOutput(sibling));
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void followsOneOrTwoWaitingRelays(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var branch = edge(ring, "source", 1, "first");
    final var first = edge(ring, "first", 0, "second");
    final var second = edge(ring, "second", 0, "join");
    try (final var writer = graph.writing("source", 1, output);
        final var firstReader = graph.reading("first", 0, List.of(branch));
        final var secondReader = graph.reading("second", 0, List.of(first))) {
      assertFalse(graph.isBlockedOnOtherOutput(second)); // The output has room.
      assertTrue(output.putRow(meta, new Object[] {0L}));
      assertTrue(graph.isBlockedOnOtherOutput(first));
      assertTrue(graph.isBlockedOnOtherOutput(second));
      try (final var concurrent = graph.reading("first", 0, List.of(branch))) {
        assertFalse(graph.isBlockedOnOtherOutput(second));
      }
      output.getRowImmediate();
      assertFalse(graph.isBlockedOnOtherOutput(second));
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void requiresEveryReadAlternativeEvenWhenPathsShareAProducer(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var branch = edge(ring, "source", 1, "relay");
    final var left = edge(ring, "relay", 0, "merge");
    final var right = edge(ring, "relay", 0, "merge");
    final var alternative = edge(ring, "source", 0, "merge");
    final var merged = edge(ring, "merge", 0, "reader");
    try (final var writer = graph.writing("source", 1, output);
        final var relay = graph.reading("relay", 0, List.of(branch))) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      try (final var merge = graph.reading("merge", 0, List.of(left, alternative))) {
        assertFalse(graph.isBlockedOnOtherOutput(merged));
      }
      try (final var merge = graph.reading("merge", 0, List.of(left, right))) {
        assertTrue(graph.isBlockedOnOtherOutput(merged));
        assertTrue(right.putRow(meta, new Object[] {1L}));
        assertFalse(graph.isBlockedOnOtherOutput(merged));
        right.getRowImmediate();
        right.setDone();
        assertFalse(graph.isBlockedOnOtherOutput(merged));
      }
    } finally {
      output.close();
    }
  }

  @Test
  void checksEachAlternativeIndependentlyWhenTheyShareAWriter() {
    final var graph = new BufferWaitGraph(1);
    final var output = mock(AdaptiveRowSet.class);
    when(output.getOriginTransformName()).thenReturn("source");
    when(output.getOriginTransformCopy()).thenReturn(1);
    when(output.getDestinationTransformName()).thenReturn("join");
    // Model an empty read snapshot followed by a full queue. The same-output edge
    // must not count as blocked on another output, even when its sibling does.
    when(output.isFull()).thenReturn(true);
    final var sibling = edge(false, "source", 1, "join");
    final var downstream = edge(false, "join", 0, "reader");
    try (final var writer = graph.writing("source", 1, output)) {
      try (final var reader = graph.reading("join", 0, List.of(sibling, output))) {
        assertFalse(graph.isBlockedOnOtherOutput(downstream));
      }
      try (final var reader = graph.reading("join", 0, List.of(output, sibling))) {
        assertFalse(graph.isBlockedOnOtherOutput(downstream));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void keepsThrottlingWhenAReadChainExceedsTheEdgeBudget(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var waits = new ArrayList<BufferWaitGraph.Wait>();
    try (final var writer = graph.writing("source", 1, output)) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      var input = edge(ring, "source", 1, "relay0");
      for (int i = 0; i < TRANSITIVE_EDGE_BUDGET; i++) {
        final var relay = "relay" + i;
        waits.add(graph.reading(relay, 0, List.of(input)));
        input = edge(ring, relay, 0, "relay" + (i + 1));
      }
      assertTrue(graph.isBlockedOnOtherOutput(input));
      final var lastRelay = "relay" + TRANSITIVE_EDGE_BUDGET;
      try (final var reader = graph.reading(lastRelay, 0, List.of(input))) {
        assertFalse(graph.isBlockedOnOtherOutput(edge(ring, lastRelay, 0, "reader")));
      }
    } finally {
      waits.forEach(BufferWaitGraph.Wait::close);
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void sharesTheEdgeBudgetAcrossReadAlternatives(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var relayInputs = new ArrayList<IRowSet>();
    final var joinInputs = new ArrayList<IRowSet>();
    for (int i = 0; i < TRANSITIVE_EDGE_BUDGET / 2; i++) {
      relayInputs.add(edge(ring, "source", 1, "relay"));
      joinInputs.add(edge(ring, "relay", 0, "join"));
    }
    final var downstream = edge(ring, "join", 0, "reader");
    try (final var writer = graph.writing("source", 1, output);
        final var relay = graph.reading("relay", 0, relayInputs)) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      try (final var join = graph.reading("join", 0, joinInputs)) {
        assertTrue(graph.isBlockedOnOtherOutput(downstream));
      }
      // Even alternatives that hit a memoized read result must spend an edge.
      joinInputs.add(edge(ring, "relay", 0, "join"));
      try (final var join = graph.reading("join", 0, joinInputs)) {
        assertFalse(graph.isBlockedOnOtherOutput(downstream));
      }
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aReadCycleDoesNotProveUpstreamBackpressure(final boolean ring) {
    final var graph = new BufferWaitGraph(1);
    final var output = candidate(ring, 1, 4);
    final var branch = edge(ring, "source", 1, "first");
    final var first = edge(ring, "first", 0, "second");
    final var second = edge(ring, "second", 0, "first");
    try (final var writer = graph.writing("source", 1, output);
        final var firstReader = graph.reading("first", 0, List.of(branch, second));
        final var secondReader = graph.reading("second", 0, List.of(first))) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      assertFalse(graph.isBlockedOnOtherOutput(first));
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void externalInputsDoNotAliasTransformWaits(boolean ring) {
    final var output = candidate(ring, 1, 4);
    final var graph = new BufferWaitGraph(1);
    final IRowSet firstProducer = ring ? new LockFreeRowSet(1) : new BlockingRowSet(1);
    final IRowSet secondProducer = ring ? new LockFreeRowSet(1) : new BlockingRowSet(1);
    final var branch = edge(ring, "source", 1, "other");
    final var downstream = edge(ring, "other", 0, "join");
    try (var writer = graph.writing("source", 1, output);
        var join = graph.reading("join", 0, List.of(firstProducer, downstream));
        var other = graph.reading("other", 0, List.of(secondProducer, branch))) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      writer.checkCycle();
      assertEquals(0, output.getRelievedRows());
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void alternativeInputAndCopyIdentity(boolean ring) throws Exception {
    final var output = candidate(ring, 1, 4);
    final var graph = new BufferWaitGraph(1);
    final var other = edge(ring, "other", 0, "join");
    final var branch = edge(ring, "source", 1, "other");
    final var alternative = edge(ring, "source", 2, "other");
    assertTrue(output.putRow(meta, new Object[] {0L}));
    try (var writer = graph.writing("source", 1, output)) {
      writer.checkCycle(); // slow plugin, not waiting on a queue
      try (var join = graph.reading("join", 0, List.of(other));
          var reader = graph.reading("other", 0, List.of(branch, alternative))) {
        writer.checkCycle();
        assertEquals(0, output.getRelievedRows());
        alternative.setDone();
        writer.checkCycle(); // EOF must be processed before re-evaluating the wait
        assertEquals(0, output.getRelievedRows());
      }
      try (var join = graph.reading("join", 0, List.of(other));
          var reader = graph.reading("other", 0, List.of(branch))) {
        try (var helper = graph.reading("other", 0, List.of(branch))) {
          writer.checkCycle();
          assertEquals(0, output.getRelievedRows());
        }
        writer.checkCycle();
        assertEquals(1, output.getRelievedRows());
        for (long i = 1; i <= 4; i++) {
          assertTrue(output.putRow(meta, new Object[] {i}));
        }
        assertEquals(4, output.getRelievedRows());
        assertTrue(output.isFull());
        assertTrue(output.getSpilledRowCount() > 0);
        assertThrows(IllegalStateException.class, writer::checkCycle);
      }
    }
    output.setDone();
    for (long i = 0; i <= 4; i++) {
      assertEquals(i, output.getRowImmediate()[0]);
    }
    assertNull(output.getRowImmediate());
    output.close();
    try (var files = Files.list(directory)) {
      assertEquals(0, files.count());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void relievesWhileDestinationWaitsToWrite(boolean ring) {
    final var output = candidate(ring, 1, 8);
    final var downstream = edge(ring, "join", 0, "sink");
    final var required = edge(ring, "source", 1, "sink");
    final var graph = new BufferWaitGraph(1);
    try (var writer = graph.writing("source", 1, output);
        var destination = graph.writing("join", 0, downstream);
        var sink = graph.reading("sink", 0, List.of(required))) {
      assertTrue(output.putRow(meta, new Object[] {0L}));
      assertTrue(downstream.putRow(meta, new Object[] {0L}));
      writer.checkCycle();
      assertEquals(1, output.getRelievedRows());
      assertTrue(output.putRow(meta, new Object[] {1L}));
      writer.checkCycle();
      assertEquals(2, output.getRelievedRows());
      assertTrue(output.putRow(meta, new Object[] {2L}));
      for (long i = 0; i < 3; i++) {
        assertEquals(i, output.getRowImmediate()[0]);
      }
      assertTrue(output.putRow(meta, new Object[] {3L}));
      required.setDone();
      writer.checkCycle();
      assertEquals(2, output.getRelievedRows());
      assertEquals(3L, output.getRowImmediate()[0]);
    } finally {
      output.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void backpressureAndLowWater(boolean ring) throws Exception {
    final var output = candidate(ring, 1, 20);
    for (long i = 0; i < 100; i++) {
      assertTrue(output.putRow(meta, new Object[] {i}));
      assertFalse(output.putRowWait(meta, new Object[] {-1L}, 0, TimeUnit.NANOSECONDS));
      assertEquals(i, output.getRow()[0]);
    }
    assertEquals(0, output.getRelievedRows());
    try (var files = Files.list(directory)) {
      assertEquals(0, files.count());
    }
    assertTrue(output.putRow(meta, new Object[] {101L}));
    assertTrue(output.relieve(true));
    assertEquals(101L, output.getRow()[0]);
    assertTrue(output.putRow(meta, new Object[] {102L}));
    assertFalse(output.relieve(false));
    output.close();
    assertFalse(output.putRow(meta, new Object[] {103L}));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fullWriterChainAndMandatoryRead(boolean ring) {
    final var output = candidate(ring, 10000, 100);
    final var graph = new BufferWaitGraph(10000);
    final var upstream = new BlockingRowSet(10000);
    upstream.setThreadNameFromToCopy("split", 0, "source", 1);
    final var required = edge(ring, "split", 0, "join");
    for (long i = 0; i < 10000; i++) {
      assertTrue(output.putRow(meta, new Object[] {i}));
      assertTrue(upstream.putRow(meta, new Object[] {i}));
    }
    try (var writer = graph.writing("source", 1, output);
        var split = graph.writing("split", 0, upstream);
        var join = graph.reading("join", 0, List.of(required))) {
      writer.checkCycle();
      assertEquals(4, output.getRelievedRows());
    }
    for (long i = 0; i < 10000; i++) {
      assertEquals(i, output.getRowImmediate()[0]);
    }
    output.close();
  }
}
