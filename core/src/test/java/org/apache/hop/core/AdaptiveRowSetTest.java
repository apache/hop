/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class AdaptiveRowSetTest {

  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({", 15, 50", "invalid, 15, 50", "37, 37, 37", "0, 0, 0"})
  @ResourceLock(Resources.SYSTEM_PROPERTIES)
  void putRowUsesConfiguredTimeout(
      final String override, final int adaptiveMillis, final int plainMillis)
      throws ReflectiveOperationException {
    final var key = Const.HOP_ROWSET_PUT_TIMEOUT;
    final var previous = System.getProperty(key);
    try {
      if (override == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, override);
      }
      final var limits = new AdaptiveRowSet.Limits(2, 0, 0, 50);
      final var meta = new RowMeta();
      meta.addValueMeta(new ValueMetaInteger("sequence"));
      final var row = new Object[] {1L};
      // Observe the timeout at the backend boundary without measuring a wait.
      final var backendField = AdaptiveRowSet.class.getDeclaredField("queue");
      backendField.setAccessible(true);
      for (final boolean lockFree : new boolean[] {false, true}) {
        final var queue = new AdaptiveRowSet(2, lockFree, directory.toString(), limits);
        try {
          final var backend = spy((IRowSet) backendField.get(queue));
          backendField.set(queue, backend);
          assertTrue(queue.putRow(meta, row));
          if (lockFree) {
            verify((LockFreeRowSet) backend)
                .putAdaptive(row, adaptiveMillis, TimeUnit.MILLISECONDS);
          } else {
            verify(backend).putRowWait(null, row, adaptiveMillis, TimeUnit.MILLISECONDS);
          }
          assertSame(row, queue.getRowImmediate());
        } finally {
          queue.close();
        }
      }
      final var blocking = spy(new BlockingRowSet(2));
      final var lockFree = spy(new LockFreeRowSet(2));
      assertTrue(blocking.putRow(meta, row));
      assertTrue(lockFree.putRow(meta, row));
      verify(blocking).putRowWait(meta, row, plainMillis, TimeUnit.MILLISECONDS);
      verify(lockFree).putRowWait(meta, row, plainMillis, TimeUnit.MILLISECONDS);
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void explicitPutsDoNotSpendReliefCredit(final boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            2, lockFree, directory.toString(), new AdaptiveRowSet.Limits(4, 0, 3, 50));
    try {
      assertTrue(queue.putRow(meta, new Object[] {0L}));
      assertTrue(queue.putRow(meta, new Object[] {1L}));
      assertTrue(queue.relieve(true));
      assertTrue(queue.hasReliefCredit());
      assertTrue(queue.putRowWait(meta, new Object[] {2L}, 0, TimeUnit.MILLISECONDS));
      assertTrue(queue.putRowWait(meta, new Object[] {3L}, 0, TimeUnit.MILLISECONDS));

      final var next = new Object[] {4L};
      assertFalse(queue.putRowWait(meta, next, 0, TimeUnit.MILLISECONDS));
      assertFalse(queue.putRowWait(meta, next, 1, TimeUnit.NANOSECONDS));
      assertEquals(2, queue.getRelievedRows());
      assertTrue(queue.putRow(meta, next));
      assertEquals(3, queue.getRelievedRows());
      for (long i = 0; i < 5; i++) {
        assertEquals(i, queue.getRowImmediate()[0]);
      }
      assertNull(queue.getRowImmediate());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void partiallyDrainedNativeBatchDoesNotForcePersistence(boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            4, lockFree, directory.toString(), new AdaptiveRowSet.Limits(5, 0, 0, 50));
    final var rows = new Object[8][];
    try {
      for (int i = 0; i < rows.length; i++) {
        rows[i] = new Object[] {1000L + i};
        assertTrue(queue.putRow(meta, rows[i]));
        if (i == 3) {
          assertTrue(queue.relieve(true));
          assertSame(rows[0], queue.getRowImmediate());
          final var snapshot = rows[1][0];
          rows[1][0] = -1L;
          assertSame(snapshot, queue.getRowImmediate()[0]);
        }
      }
      assertTrue(queue.relieve(true));
      assertEquals(7, queue.getSpilledRowCount());
      assertEquals(0, queue.getPersistedRowCount());
      for (int i = 2; i < rows.length; i++) {
        assertSame(rows[i][0], queue.getRowImmediate()[0]);
      }
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void partialReliefReturnsNativeRowsEvenAfterPersistedSegments(boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            6, lockFree, directory.toString(), new AdaptiveRowSet.Limits(3, 0, 0, 50));
    final var rows = new Object[6][];
    try {
      for (int i = 0; i < rows.length; i++) {
        rows[i] = new Object[] {1000L + i};
        assertTrue(queue.putRow(meta, rows[i]));
      }
      assertTrue(queue.relieve(true));
      assertEquals(3, queue.getPersistedRowCount());
      for (int i = 0; i < rows.length; i++) {
        final var row = queue.getRowImmediate();
        assertEquals(1000L + i, row[0]);
        if (i >= 4) {
          assertSame(rows[i][0], row[0]);
        }
      }
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {16, 256, 4096})
  void fullRingResumesTimedWriterWithoutRelief(final int capacity) throws Exception {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            capacity, true, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    try (var worker = Executors.newSingleThreadExecutor()) {
      for (long i = 0; i < capacity; i++) {
        assertTrue(queue.putRow(meta, new Object[] {i}));
      }
      final var next = new Object[] {(long) capacity};
      assertFalse(queue.putRowWait(meta, next, 0, TimeUnit.MILLISECONDS));
      assertFalse(queue.putRowWait(meta, next, 1, TimeUnit.MILLISECONDS));
      final var writer = worker.submit(() -> queue.putRowWait(meta, next, 5, TimeUnit.SECONDS));
      final var ring = queue.wakeTarget();
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
      while (ring.parkedProducer == null && !writer.isDone() && System.nanoTime() < deadline) {
        Thread.sleep(1);
      }
      assertNotNull(ring.parkedProducer, "writer did not register on the full ring");
      for (long i = 0; i < capacity; i++) {
        assertEquals(i, queue.getRowImmediate()[0]);
      }
      assertTrue(writer.get(2, TimeUnit.SECONDS));
      assertSame(next, queue.getRowImmediate());
      assertNull(ring.parkedProducer);
      assertEquals(0, queue.size());
      assertEquals(0, queue.getRelievedRows());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rejectedOffersCannotChangeSpillMetadataOrFifoOrder(boolean lockFree) {
    final var accepted = new RowMeta();
    accepted.addValueMeta(new ValueMetaInteger("sequence"));
    final var rejected = new RowMeta();
    rejected.addValueMeta(new ValueMetaString("label"));
    final var queue =
        new AdaptiveRowSet(
            4, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    try {
      assertFalse(queue.putRow(rejected, null));
      assertNull(queue.getRowMeta());
      for (long i = 0; i < 4; i++) {
        assertTrue(queue.putRow(accepted, new Object[] {i}));
      }
      assertFalse(queue.putRow(rejected, null));
      assertSame(accepted, queue.getRowMeta());
      assertFalse(queue.putRowWait(rejected, new Object[] {"rejected"}, 1, TimeUnit.MILLISECONDS));
      assertSame(accepted, queue.getRowMeta());
      assertTrue(queue.relieve(true));
      assertTrue(queue.getPersistedRowCount() > 0);
      assertTrue(queue.putRow(accepted, new Object[] {4L}));
      for (long i = 0; i < 5; i++) {
        assertEquals(i, queue.getRowImmediate()[0]);
      }
      assertNull(queue.getRowImmediate());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void explicitMetadataDoesNotRetagRowsAndClearAllowsReuse(boolean lockFree) {
    final var numbers = new RowMeta();
    numbers.addValueMeta(new ValueMetaInteger("sequence"));
    final var labels = new RowMeta();
    labels.addValueMeta(new ValueMetaString("label"));
    final var queue =
        new AdaptiveRowSet(
            3, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    try {
      queue.setRowMeta(labels);
      assertSame(labels, queue.getRowMeta());
      for (long i = 0; i < 3; i++) {
        assertTrue(queue.putRow(numbers, new Object[] {i}));
      }
      assertSame(numbers, queue.getRowMeta());
      queue.setRowMeta(labels);
      assertSame(labels, queue.getRowMeta());
      assertTrue(queue.relieve(true));
      assertTrue(queue.getPersistedRowCount() > 0);
      assertEquals(0L, queue.getRowImmediate()[0]);
      assertEquals(1L, queue.getRowImmediate()[0]);

      queue.setDone();
      queue.clear();
      assertNull(queue.getRowMeta());
      assertNull(queue.getRowImmediate());
      assertFalse(queue.isDone());
      for (var label : new String[] {"a", "b", "c"}) {
        assertTrue(queue.putRow(labels, new Object[] {label}));
      }
      assertSame(labels, queue.getRowMeta());
      assertTrue(queue.relieve(true));
      for (var label : new String[] {"a", "b", "c"}) {
        assertEquals(label, queue.getRowImmediate()[0]);
      }
      assertNull(queue.getRowImmediate());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void racingFirstProducersPreservePerRowCodecs(boolean lockFree) throws Exception {
    final var numbers = new RowMeta();
    numbers.addValueMeta(new ValueMetaInteger("sequence"));
    final var labels = new RowMeta();
    labels.addValueMeta(new ValueMetaString("label"));
    final var queue =
        new AdaptiveRowSet(
            4, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    final var start = new CyclicBarrier(2);
    try (var workers = Executors.newFixedThreadPool(2)) {
      final var first =
          workers.submit(
              () -> {
                start.await(5, TimeUnit.SECONDS);
                assertTrue(queue.putRow(numbers, new Object[] {0L}));
                assertTrue(queue.putRow(numbers, new Object[] {1L}));
                return null;
              });
      final var second =
          workers.submit(
              () -> {
                start.await(5, TimeUnit.SECONDS);
                assertTrue(queue.putRowWait(labels, new Object[] {"a"}, 0, TimeUnit.NANOSECONDS));
                assertTrue(queue.putRowWait(labels, new Object[] {"b"}, 0, TimeUnit.NANOSECONDS));
                return null;
              });
      first.get(5, TimeUnit.SECONDS);
      second.get(5, TimeUnit.SECONDS);
      assertTrue(queue.relieve(true));
      final var nativeNumber = new Object[] {2L};
      final var nativeLabel = new Object[] {"c"};
      assertTrue(queue.putRow(numbers, nativeNumber));
      assertTrue(queue.putRow(labels, nativeLabel));
      int number = 0;
      int label = 0;
      final var expectedLabels = new String[] {"a", "b"};
      for (int i = 0; i < 4; i++) {
        final var value = queue.getRowImmediate()[0];
        if (value instanceof Long) {
          assertEquals((long) number++, value);
        } else {
          assertEquals(expectedLabels[label++], value);
        }
      }
      assertEquals(2, number);
      assertEquals(2, label);
      assertSame(nativeNumber, queue.getRowImmediate());
      assertSame(nativeLabel, queue.getRowImmediate());
      assertNull(queue.getRowImmediate());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void overflowReportsThrottlingHintWithoutMaskingNativeFullness(boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            4, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    try {
      for (long i = 0; i < 4; i++) {
        assertTrue(queue.putRow(meta, new Object[] {i}));
      }
      assertEquals(4, queue.size());
      assertTrue(queue.relieve(true));
      assertEquals(2, queue.size());
      assertFalse(queue.isFull());
      for (long i = 4; i < 8; i++) {
        assertTrue(queue.putRow(meta, new Object[] {i}));
      }
      assertTrue(queue.isFull());
      assertEquals(2, queue.size());
      for (long i = 0; i < 4; i++) {
        assertEquals(i, queue.getRowImmediate()[0]);
      }
      assertEquals(4, queue.size());
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void zeroMaxAllowsRepeatedGrantsOfOneQueueCapacity(boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            2, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 0, 0, 50));
    try {
      for (long i = 0; i < 6; i += 2) {
        assertTrue(queue.putRow(meta, new Object[] {i}));
        assertTrue(queue.putRow(meta, new Object[] {i + 1}));
        assertTrue(queue.relieve(true));
        assertFalse(queue.hasReliefCredit());
        assertEquals(i + 2, queue.getRelievedRows());
      }
      for (long i = 0; i < 6; i++) {
        assertEquals(i, queue.getRowImmediate()[0]);
      }
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void stalledReaderHonorsCapWithoutFailingOnSlowInput(boolean lockFree) {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            1, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 1, 0, 50));
    try {
      assertTrue(queue.putRow(meta, new Object[] {0L}));
      assertTrue(queue.relieveStalledReader());
      assertTrue(queue.putRow(meta, new Object[] {1L}));
      assertFalse(queue.relieveStalledReader());
      final var failure = assertThrows(IllegalStateException.class, () -> queue.relieve(true));
      assertTrue(failure.getMessage().contains("buffer_deadlock_max_rows=1"));
      assertEquals(0L, queue.getRowImmediate()[0]);
      assertTrue(queue.relieveStalledReader());
      assertEquals(1L, queue.getRowImmediate()[0]);
    } finally {
      queue.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void workerHandoffAndClosePreserveQueueLifecycle(boolean lockFree) throws Exception {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            3, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 8, 3, 50));
    try (var workers = Executors.newSingleThreadExecutor()) {
      for (long i = 0; i < 3; i++) {
        assertTrue(queue.putRow(meta, new Object[] {i}));
      }
      assertTrue(queue.relieve(true));
      assertTrue(queue.getPersistedRowCount() > 0);
      assertTrue(queue.putRow(meta, new Object[] {3L}));
      assertEquals(0L, queue.getRowImmediate()[0]);
      final var delivered = workers.submit(queue::getRowImmediate).get(5, TimeUnit.SECONDS);
      assertEquals(1L, delivered[0]);
      workers.submit(queue::close).get(5, TimeUnit.SECONDS);
      assertTrue(queue.isDone());
      assertNull(queue.getRowImmediate());
      assertFalse(queue.putRow(meta, new Object[] {4L}));
      try (var files = Files.list(directory)) {
        assertEquals(0, files.count());
      }
    } finally {
      queue.close();
    }
    assertEquals(0, queue.size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void repeatedTransfersPreserveEachProducersSequence(boolean lockFree) throws Exception {
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("producer"));
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            4, lockFree, directory.toString(), new AdaptiveRowSet.Limits(3, 16, 4, 50));
    try (var workers = Executors.newFixedThreadPool(2)) {
      for (int round = 0; round < 20; round++) {
        final var first = workers.submit(() -> writePair(queue, meta, 0L));
        final var second = workers.submit(() -> writePair(queue, meta, 1L));
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        assertTrue(workers.submit(() -> queue.relieve(true)).get(5, TimeUnit.SECONDS));
        assertTrue(queue.putRow(meta, new Object[] {0L, 2L}));
        final long[] next = {0, 0};
        for (int i = 0; i < 5; i++) {
          final var row = queue.getRowImmediate();
          assertEquals(next[Math.toIntExact((Long) row[0])]++, row[1]);
        }
        assertEquals(3L, next[0]);
        assertEquals(2L, next[1]);
        assertNull(queue.getRowImmediate());
      }
      assertEquals(80L, queue.getRelievedRows());
    } finally {
      queue.close();
    }
  }

  private static void writePair(AdaptiveRowSet queue, RowMeta meta, long producer) {
    assertTrue(queue.putRow(meta, new Object[] {producer, 0L}));
    assertTrue(queue.putRow(meta, new Object[] {producer, 1L}));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void consumerCannotOvertakeAPrefixBeingTransferred(boolean lockFree) throws Exception {
    final var serializing = new CountDownLatch(1);
    final var allowTransfer = new CountDownLatch(1);
    final var consumerStarted = new CountDownLatch(1);
    final var meta =
        new RowMeta() {
          @Override
          public void writeData(DataOutputStream output, Object[] row) throws HopFileException {
            serializing.countDown();
            try {
              if (!allowTransfer.await(10, TimeUnit.SECONDS)) {
                throw new HopFileException("Timed out waiting to resume transfer");
              }
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new HopFileException(e);
            }
            super.writeData(output, row);
          }
        };
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var queue =
        new AdaptiveRowSet(
            3, lockFree, directory.toString(), new AdaptiveRowSet.Limits(2, 8, 2, 50));

    try (var workers = Executors.newFixedThreadPool(2)) {
      try {
        for (long value = 1; value <= 3; value++) {
          assertTrue(queue.putRow(meta, new Object[] {value}));
        }
        final var relief = workers.submit(() -> queue.relieve(true));
        assertTrue(serializing.await(5, TimeUnit.SECONDS));
        assertTrue(queue.putRow(meta, new Object[] {4L}));
        assertTrue(queue.putRow(meta, new Object[] {5L}));
        final var consumer =
            workers.submit(
                () -> {
                  consumerStarted.countDown();
                  final var result = new Object[5];
                  for (int i = 0; i < result.length; i++) {
                    result[i] = queue.getRowImmediate()[0];
                  }
                  return result;
                });
        assertTrue(consumerStarted.await(5, TimeUnit.SECONDS));
        assertThrows(TimeoutException.class, () -> consumer.get(100, TimeUnit.MILLISECONDS));
        allowTransfer.countDown();
        assertTrue(relief.get(5, TimeUnit.SECONDS));
        final var rows = consumer.get(5, TimeUnit.SECONDS);
        for (int i = 0; i < rows.length; i++) {
          assertEquals(i + 1L, rows[i]);
        }
        assertNull(queue.getRowImmediate());
        assertEquals(2, queue.getRelievedRows());
      } finally {
        allowTransfer.countDown();
      }
    } finally {
      queue.close();
    }
  }
}
