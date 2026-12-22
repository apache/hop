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

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.hop.core.row.IRowMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** An interrupt of a thread that puts or gets rows neither loses a row nor the interrupt. */
class BlockingRowSetInterruptTest {

  private static final Object[] ROW = {"row"};

  /** The row sets only hand the row metadata on, so the tests need none. */
  private static final IRowMeta NO_ROW_META = null;

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  @Test
  void putOnAnInterruptedThreadAddsTheRowAndKeepsTheInterrupt() {
    for (IRowSet rowSet : new IRowSet[] {new BlockingRowSet(1), new BlockingListeningRowSet(1)}) {
      Thread.currentThread().interrupt();

      assertTrue(rowSet.putRowWait(NO_ROW_META, ROW, 1, TimeUnit.SECONDS));

      assertTrue(Thread.interrupted(), "the interrupt is kept");
      assertEquals(1, rowSet.size());
    }
  }

  @Test
  void getOnAnInterruptedThreadReturnsTheRowAndKeepsTheInterrupt() {
    for (IRowSet rowSet : new IRowSet[] {new BlockingRowSet(1), new BlockingListeningRowSet(1)}) {
      rowSet.putRow(NO_ROW_META, ROW);
      Thread.currentThread().interrupt();

      assertSame(ROW, rowSet.getRowWait(1, TimeUnit.SECONDS));

      assertTrue(Thread.interrupted(), "the interrupt is kept");
      assertEquals(0, rowSet.size());
    }
  }

  @Test
  void listeningRowSetIsNoLongerBlockingAfterAnInterruptedWait() {
    BlockingListeningRowSet rowSet = new BlockingListeningRowSet(1);
    Thread.currentThread().interrupt();

    assertNull(rowSet.getRowWait(10, TimeUnit.MILLISECONDS));

    assertTrue(Thread.interrupted());
    assertFalse(rowSet.isBlocking());
  }

  @Test
  void anInterruptDuringTheWaitDoesNotEndIt() throws Exception {
    BlockingRowSet rowSet = new BlockingRowSet(1);
    WaitingThread<Object[]> getter =
        WaitingThread.start(() -> rowSet.getRowWait(30, TimeUnit.SECONDS));

    getter.interruptWhileWaiting();
    rowSet.putRow(NO_ROW_META, ROW);

    assertSame(ROW, getter.result());
    assertTrue(getter.endedInterrupted);
  }

  @Test
  void aSecondInterruptGivesUp() throws Exception {
    BlockingQueue<Object> full = new ArrayBlockingQueue<>(1);
    full.add("first");
    WaitingThread<Boolean> putter =
        WaitingThread.start(
            () -> {
              Thread.currentThread().interrupt();
              return UninterruptibleQueues.offer(full, "second", 30, TimeUnit.SECONDS);
            });

    putter.interruptWhileWaiting();

    assertFalse(putter.result());
    assertTrue(putter.endedInterrupted);
    assertEquals(1, full.size());
  }

  /** Runs a call on its own thread and remembers whether that thread ended interrupted. */
  private static final class WaitingThread<T> {
    private final CompletableFuture<T> result = new CompletableFuture<>();
    private final Thread thread;
    private volatile boolean endedInterrupted;

    private WaitingThread(Supplier<T> call) {
      thread =
          new Thread(
              () -> {
                T value = call.get();
                endedInterrupted = Thread.currentThread().isInterrupted();
                result.complete(value);
              });
    }

    static <T> WaitingThread<T> start(Supplier<T> call) {
      WaitingThread<T> waiting = new WaitingThread<>(call);
      waiting.thread.start();
      return waiting;
    }

    void interruptWhileWaiting() throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (thread.getState() != Thread.State.TIMED_WAITING) {
        assertTrue(System.nanoTime() < deadline, "the thread never started waiting");
        Thread.sleep(1);
      }
      thread.interrupt();
    }

    T result() throws Exception {
      return result.get(10, TimeUnit.SECONDS);
    }
  }
}
