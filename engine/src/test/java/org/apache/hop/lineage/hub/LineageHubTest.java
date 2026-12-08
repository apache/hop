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

package org.apache.hop.lineage.hub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.spi.ILineageSink;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class LineageHubTest {

  @BeforeAll
  static void initLogStore() {
    // The hub's error-log paths (queue overflow, sink failures) go through LogChannel,
    // which requires the central log store to be initialized.
    HopLogStore.init();
  }

  @Test
  void emitWhenDisabledDoesNotDeliver() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(false, 100, 10, 1000L, Set.of());
    List<Integer> sizes = new CopyOnWriteArrayList<>();
    ILineageSink sink = batch -> sizes.add(batch.size());
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    Thread.sleep(200);
    hub.shutdown();
    assertTrue(sizes.isEmpty());
  }

  @Test
  void flushDeliversBatchedEvents() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 2, 5000L, Set.of());
    List<Integer> sizes = new ArrayList<>();
    ILineageSink sink = batch -> sizes.add(batch.size());
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    hub.emit(sampleEvent());
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(List.of(2, 1), sizes);
  }

  @Test
  void failingSinkDoesNotPreventOtherSink() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 5000L, Set.of());
    List<List<LineageEvent>> good = new ArrayList<>();
    ILineageSink bad =
        batch -> {
          throw new RuntimeException("sink failure");
        };
    ILineageSink ok = batch -> good.add(new ArrayList<>(batch));
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(bad, ok));
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(1, good.size());
    assertEquals(1, good.get(0).size());
  }

  @Test
  void dropWhenQueueFull() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 1, 10, 60_000L, Set.of());
    Semaphore holdDispatch = new Semaphore(0);
    ILineageSink blocking =
        batch -> {
          try {
            holdDispatch.acquire();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(blocking));
    hub.emit(sampleEvent());
    Thread.sleep(150);
    hub.emit(sampleEvent());
    hub.emit(sampleEvent());
    Thread.sleep(50);
    assertTrue(hub.getDroppedEventCount() >= 1);
    holdDispatch.release(20);
    hub.flush();
    hub.shutdown();
    assertTrue(hub.getDroppedEventCount() >= 1);
  }

  @Test
  void initInvokedOnceBeforeFirstBatch() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger initCount = new AtomicInteger();
    CountDownLatch initialized = new CountDownLatch(1);
    CountDownLatch firstBatch = new CountDownLatch(1);
    ILineageSink sink =
        new ILineageSink() {
          @Override
          public void init(IVariables variables, ILogChannel log) {
            initCount.incrementAndGet();
            initialized.countDown();
          }

          @Override
          public void accept(List<LineageEvent> events) {
            firstBatch.countDown();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    // Lazy: no init before the first emit.
    Thread.sleep(50);
    assertEquals(0, initCount.get());
    hub.emit(sampleEvent());
    assertTrue(initialized.await(2, TimeUnit.SECONDS));
    assertTrue(firstBatch.await(2, TimeUnit.SECONDS));
    hub.emit(sampleEvent());
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(1, initCount.get());
  }

  @Test
  void sinkThatFailsToLoadDoesNotStallFlush() {
    // The OpenLineage sink once died in init() with a NoClassDefFoundError. That is not a
    // HopException, so it killed the dispatcher thread while the hub still said it was running,
    // and every pipeline and workflow completion then waited out the full flush timeout.
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger initCount = new AtomicInteger();
    AtomicInteger accepted = new AtomicInteger();
    ILineageSink broken =
        new ILineageSink() {
          @Override
          public void init(IVariables variables, ILogChannel log) {
            initCount.incrementAndGet();
            throw new NoClassDefFoundError("com/fasterxml/jackson/dataformat/yaml/YAMLFactory");
          }

          @Override
          public void accept(List<LineageEvent> events) {
            accepted.incrementAndGet();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(broken));
    hub.emit(sampleEvent());

    long start = System.nanoTime();
    hub.flush();
    long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertTrue(millis < 5_000, "flush waited " + millis + " ms on a dead worker");

    // Later events must not restart a worker that fails the same way, once per event.
    hub.emit(sampleEvent());
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(1, initCount.get());
    assertEquals(0, accepted.get());
  }

  @Test
  void shutdownInvokesSinkShutdownAndIsIdempotent() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger shutdownCount = new AtomicInteger();
    ILineageSink sink =
        new ILineageSink() {
          @Override
          public void accept(List<LineageEvent> events) {
            // no-op
          }

          @Override
          public void shutdown() {
            shutdownCount.incrementAndGet();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(1, shutdownCount.get());
    // Second call must be a safe no-op; sinks list is cleared after the first shutdown.
    hub.shutdown();
    assertEquals(1, shutdownCount.get());
  }

  @Test
  void flushIsSafeBeforeAnyEmit() {
    // Disabled hub: flush returns without starting a worker or blocking.
    LineageConfiguration disabled = LineageConfiguration.forTesting(false, 100, 10, 50L, Set.of());
    LineageHub disabledHub = LineageHub.newIsolatedForTesting(disabled, List.of());
    assertTimeoutPreemptively(Duration.ofSeconds(10), disabledHub::flush);
    assertEquals(0, disabledHub.getQueuedEventCount());
    // Enabled but idle: no events emitted, no worker running — flush still a no-op.
    LineageConfiguration enabledIdle =
        LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    LineageHub idleHub = LineageHub.newIsolatedForTesting(enabledIdle, List.of());
    assertTimeoutPreemptively(Duration.ofSeconds(10), idleHub::flush);
    assertEquals(0, idleHub.getQueuedEventCount());
  }

  @Test
  void multipleSinksEachReceiveAllEvents() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger a = new AtomicInteger();
    AtomicInteger b = new AtomicInteger();
    ILineageSink sa = batch -> a.addAndGet(batch.size());
    ILineageSink sb = batch -> b.addAndGet(batch.size());
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sa, sb));
    for (int i = 0; i < 7; i++) {
      hub.emit(sampleEvent());
    }
    hub.flush();
    hub.shutdown();
    assertEquals(7, a.get());
    assertEquals(7, b.get());
  }

  @Test
  void batchSizeNeverExceedsBatchMax() throws Exception {
    int max = 3;
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, max, 30_000L, Set.of());
    Semaphore hold = new Semaphore(0);
    List<Integer> sizes = new CopyOnWriteArrayList<>();
    ILineageSink sink =
        batch -> {
          sizes.add(batch.size());
          try {
            hold.acquire();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    // First emit triggers the worker; it pops event 1 and blocks in the sink.
    hub.emit(sampleEvent());
    Thread.sleep(150);
    // Queue up the rest while the dispatcher is held; nothing dispatches until release.
    for (int i = 0; i < 10; i++) {
      hub.emit(sampleEvent());
    }
    hold.release(20);
    hub.flush();
    hub.shutdown();
    for (int s : sizes) {
      assertTrue(s <= max, "batch size " + s + " exceeds batchMax " + max);
    }
    int total = sizes.stream().mapToInt(Integer::intValue).sum();
    assertEquals(11, total);
  }

  @Test
  void eventsPreserveFifoOrderAcrossBatches() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 4, 30_000L, Set.of());
    Semaphore hold = new Semaphore(0);
    List<String> delivered = new CopyOnWriteArrayList<>();
    ILineageSink sink =
        batch -> {
          for (LineageEvent e : batch) {
            delivered.add(e.getEventId());
          }
          try {
            hold.acquire();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    List<String> emitted = new ArrayList<>();
    LineageEvent first = sampleEvent();
    emitted.add(first.getEventId());
    hub.emit(first);
    Thread.sleep(150);
    for (int i = 0; i < 9; i++) {
      LineageEvent e = sampleEvent();
      emitted.add(e.getEventId());
      hub.emit(e);
    }
    hold.release(20);
    hub.flush();
    hub.shutdown();
    assertEquals(emitted, delivered);
  }

  @Test
  void concurrentEmitsAllEventsDelivered() throws Exception {
    int threads = 4;
    int perThread = 250;
    LineageConfiguration cfg =
        LineageConfiguration.forTesting(true, threads * perThread + 100, 50, 50L, Set.of());
    AtomicInteger delivered = new AtomicInteger();
    ILineageSink sink = batch -> delivered.addAndGet(batch.size());
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    CountDownLatch start = new CountDownLatch(1);
    Thread[] producers = new Thread[threads];
    for (int i = 0; i < threads; i++) {
      producers[i] =
          new Thread(
              () -> {
                try {
                  start.await();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  return;
                }
                for (int j = 0; j < perThread; j++) {
                  hub.emit(sampleEvent());
                }
              });
      producers[i].start();
    }
    start.countDown();
    for (Thread t : producers) {
      t.join(5_000);
    }
    hub.flush();
    hub.shutdown();
    assertEquals(threads * perThread, delivered.get());
    assertEquals(0L, hub.getDroppedEventCount());
  }

  @Test
  void sinkInitFailureDoesNotCrashHub() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    CountDownLatch initCalled = new CountDownLatch(1);
    AtomicInteger acceptCount = new AtomicInteger();
    ILineageSink failing =
        new ILineageSink() {
          @Override
          public void init(IVariables variables, ILogChannel log) throws HopException {
            initCalled.countDown();
            throw new HopException("simulated init failure");
          }

          @Override
          public void accept(List<LineageEvent> events) {
            acceptCount.incrementAndGet();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(failing));
    hub.emit(sampleEvent());
    assertTrue(initCalled.await(2, TimeUnit.SECONDS));
    // Brief window for the worker to log the error and exit cleanly.
    Thread.sleep(100);
    hub.shutdown();
    assertEquals(0, acceptCount.get());
  }

  @Test
  void shutdownDeliversPendingEventsInsteadOfDroppingThem() throws Exception {
    // Regression guard for lineage loss on shutdown: events still queued when the worker stops must
    // be dispatched by shutdown(), not silently cleared. A short linger keeps the worker parked in
    // poll() so the events are genuinely still queued when shutdown() is called.
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 1, 30_000L, Set.of());
    Semaphore holdFirst = new Semaphore(0);
    AtomicBoolean firstBatch = new AtomicBoolean(true);
    AtomicInteger acceptCount = new AtomicInteger();
    ILineageSink sink =
        batch -> {
          // Park on the first event so the remaining events pile up on the queue while the worker
          // is busy; release on interrupt so shutdown's worker-stop is not blocked.
          if (firstBatch.compareAndSet(true, false)) {
            try {
              holdFirst.acquire();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          acceptCount.addAndGet(batch.size());
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    Thread.sleep(150); // worker pops event 1 and parks in the sink
    for (int i = 0; i < 3; i++) {
      hub.emit(sampleEvent()); // these queue up while the worker is parked
    }
    long start = System.currentTimeMillis();
    hub.shutdown();
    long elapsed = System.currentTimeMillis() - start;
    assertTrue(elapsed < 10_000, "shutdown took " + elapsed + "ms");
    // All four events are delivered: whatever the worker had not yet processed is drained by
    // shutdown() on the caller's thread rather than being dropped.
    assertEquals(4, acceptCount.get());
  }

  @Test
  void failingSinkShutdownDoesNotAffectOtherSinks() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger okShutdownCount = new AtomicInteger();
    ILineageSink bad =
        new ILineageSink() {
          @Override
          public void accept(List<LineageEvent> events) {
            // no-op
          }

          @Override
          public void shutdown() throws HopException {
            throw new HopException("bad sink shutdown");
          }
        };
    ILineageSink ok =
        new ILineageSink() {
          @Override
          public void accept(List<LineageEvent> events) {
            // no-op
          }

          @Override
          public void shutdown() {
            okShutdownCount.incrementAndGet();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(bad, ok));
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(1, okShutdownCount.get());
  }

  @Test
  void processFlushSplitsLargeDrainAcrossBatchMaxSizedBatches() throws Exception {
    int max = 3;
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, max, 30_000L, Set.of());
    Semaphore hold = new Semaphore(0);
    List<Integer> sizes = new CopyOnWriteArrayList<>();
    ILineageSink sink =
        batch -> {
          sizes.add(batch.size());
          try {
            hold.acquire();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    Thread.sleep(150);
    // While the worker is blocked, enqueue a FlushRequest at the head, then events behind it.
    Thread flusher = new Thread(hub::flush);
    flusher.start();
    Thread.sleep(150);
    for (int i = 0; i < 9; i++) {
      hub.emit(sampleEvent());
    }
    hold.release(20);
    flusher.join(5_000);
    hub.shutdown();
    for (int s : sizes) {
      assertTrue(s <= max, "processFlush produced batch of size " + s + " > " + max);
    }
    int total = sizes.stream().mapToInt(Integer::intValue).sum();
    assertEquals(10, total);
  }

  @Test
  void multipleConcurrentFlushesAreAllReleased() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 30_000L, Set.of());
    Semaphore hold = new Semaphore(0);
    ILineageSink sink =
        batch -> {
          try {
            hold.acquire();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    Thread.sleep(150);
    int flushCount = 5;
    CountDownLatch done = new CountDownLatch(flushCount);
    for (int i = 0; i < flushCount; i++) {
      new Thread(
              () -> {
                hub.flush();
                done.countDown();
              })
          .start();
    }
    Thread.sleep(150);
    hold.release(20);
    assertTrue(done.await(5, TimeUnit.SECONDS), "not all flushes returned");
    hub.shutdown();
  }

  @Test
  void hubResumesAfterShutdown() {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 100, 10, 50L, Set.of());
    AtomicInteger initCount = new AtomicInteger();
    AtomicInteger delivered = new AtomicInteger();
    ILineageSink sink =
        new ILineageSink() {
          @Override
          public void init(IVariables variables, ILogChannel log) {
            initCount.incrementAndGet();
          }

          @Override
          public void accept(List<LineageEvent> events) {
            delivered.addAndGet(events.size());
          }
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    // Reuse the same instance: a fresh worker should spin up and re-initialize the sink.
    hub.emit(sampleEvent());
    hub.flush();
    hub.shutdown();
    assertEquals(2, initCount.get());
    assertEquals(2, delivered.get());
  }

  /**
   * A nested run (one per row of a Pipeline Executor, say) does not wait for the sinks while the
   * queue has room, and waits for them once it is half full, before events get dropped.
   */
  @Test
  void flushIfBackloggedWaitsOnlyOnceTheQueueIsHalfFull() throws Exception {
    LineageConfiguration cfg = LineageConfiguration.forTesting(true, 10, 1, 5000L, Set.of());
    CountDownLatch inSink = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger delivered = new AtomicInteger();
    ILineageSink sink =
        batch -> {
          inSink.countDown();
          try {
            release.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          delivered.addAndGet(batch.size());
        };
    LineageHub hub = LineageHub.newIsolatedForTesting(cfg, List.of(sink));
    hub.emit(sampleEvent());
    assertTrue(inSink.await(5, TimeUnit.SECONDS), "the sink never got the first event");

    // The worker is busy in the sink, so these stay queued: 3 of 10.
    for (int i = 0; i < 3; i++) {
      hub.emit(sampleEvent());
    }
    Thread belowHalf = new Thread(hub::flushIfBacklogged);
    belowHalf.start();
    belowHalf.join(2000);
    assertFalse(belowHalf.isAlive(), "a nested run waited for the sinks with the queue 3/10 full");

    // 5 of 10 queued: now it waits until the sinks have caught up.
    for (int i = 0; i < 2; i++) {
      hub.emit(sampleEvent());
    }
    Thread halfFull = new Thread(hub::flushIfBacklogged);
    halfFull.start();
    halfFull.join(300);
    assertTrue(halfFull.isAlive(), "a nested run did not wait with the queue half full");

    release.countDown();
    halfFull.join(5000);
    assertFalse(halfFull.isAlive());
    assertEquals(6, delivered.get());
    assertEquals(0, hub.getDroppedEventCount());
    hub.shutdown();
  }

  private static LineageEvent sampleEvent() {
    return LineageEvent.of(LineageEventKind.RUN_LIFECYCLE, LineageContext.empty(), null);
  }
}
