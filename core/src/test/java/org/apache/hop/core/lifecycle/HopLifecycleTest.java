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

package org.apache.hop.core.lifecycle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class HopLifecycleTest {

  @AfterEach
  void resetOwners() {
    HopLifecycle.closeAll();
  }

  @Test
  void closingUnusedGenerationRejectsRegistrationWithoutAffectingItsReplacement() {
    try (var previous = HopLifecycle.openOwner("restarting-host");
        var next = HopLifecycle.openOwner("restarting-host")) {
      previous.close();
      assertFalse(previous.register(() -> {}));
      assertTrue(next.register(() -> {}));
      final var previousLog = new LogChannel("host", null, false, true);
      final var nextLog = new LogChannel("host", null, false, true);
      HopLifecycle.bindOwner(previousLog, previous);
      HopLifecycle.bindOwner(nextLog, next);
      assertEquals(previous, HopLifecycle.executionOwner(previousLog));
      assertEquals(next, HopLifecycle.executionOwner(nextLog));
    }
  }

  @Test
  void pooledWorkerResolvesLoggingParentsWithoutAmbientState() throws Exception {
    final var worker = Executors.newSingleThreadExecutor();
    // Create the pooled thread before either host exists.
    worker.submit(() -> {}).get();
    try (var first = HopLifecycle.openOwner("host");
        var second = HopLifecycle.openOwner("host");
        var environment = HopLifecycle.openEnvironmentOwner()) {
      final var firstLog = new LogChannel("host", null, false, true);
      final var secondLog = new LogChannel("host", null, false, true);
      HopLifecycle.bindOwner(firstLog, first);
      HopLifecycle.bindOwner(secondLog, second);
      final var parent = LoggingRegistry.getInstance().getLoggingObject(firstLog.getLogChannelId());
      final var child = new SimpleLoggingObject("child", LoggingObjectType.PIPELINE, parent);
      child.setLogChannelId(LoggingRegistry.getInstance().registerLoggingSource(child, true));
      final var grandchild =
          new SimpleLoggingObject("grandchild", LoggingObjectType.TRANSFORM, child);
      grandchild.setLogChannelId(
          LoggingRegistry.getInstance().registerLoggingSource(grandchild, true));
      assertEquals(first, worker.submit(() -> HopLifecycle.executionOwner(grandchild)).get());
      assertEquals(
          first,
          worker.submit(() -> HopLifecycle.executionOwner(grandchild.getLogChannelId())).get());
      assertEquals(second, worker.submit(() -> HopLifecycle.executionOwner(secondLog)).get());
      assertEquals(environment, worker.submit(() -> HopLifecycle.executionOwner()).get());
      first.close();
      assertEquals(first, worker.submit(() -> HopLifecycle.executionOwner(grandchild)).get());
      assertFalse(HopLifecycle.executionOwner(grandchild).register(() -> {}));
      assertTrue(second.register(() -> {}));
    } finally {
      worker.shutdownNow();
    }
  }

  @Test
  void nearestLoggingOwnerWinsAndCyclesDoNotLoop() {
    try (var rootOwner = HopLifecycle.openOwner("root");
        var childOwner = HopLifecycle.openOwner("child")) {
      final var rootLog = new LogChannel("root", null, false, true);
      HopLifecycle.bindOwner(rootLog, rootOwner);
      final var root = LoggingRegistry.getInstance().getLoggingObject(rootLog.getLogChannelId());
      final var child = new SimpleLoggingObject("child", LoggingObjectType.PIPELINE, root);
      child.setLogChannelId(LoggingRegistry.getInstance().registerLoggingSource(child, true));
      HopLifecycle.bindOwner(child, childOwner);
      assertEquals(childOwner, HopLifecycle.executionOwner(child));
      final var cyclic = new SimpleLoggingObject("cyclic", LoggingObjectType.PIPELINE, null);
      cyclic.setParent(cyclic);
      assertEquals(HopLifecycle.executionOwner(), HopLifecycle.executionOwner(cyclic));
    }
  }

  @Test
  void legacyCloseBeforeFirstRegisterRejectsLateAcquisition() {
    HopLifecycle.closeOwner("test-owner-empty");
    assertFalse(HopLifecycle.register("test-owner-empty", () -> {}));
  }

  @Test
  void registerAndCloseOwnerInOrder() {
    List<String> order = new CopyOnWriteArrayList<>();
    assertTrue(HopLifecycle.register("test-owner-1", () -> order.add("first")));
    assertTrue(HopLifecycle.register("test-owner-1", () -> order.add("second")));

    HopLifecycle.closeOwner("test-owner-1");
    assertEquals(List.of("first", "second"), order);
    // Idempotent.
    HopLifecycle.closeOwner("test-owner-1");
    assertEquals(List.of("first", "second"), order);
    assertTrue(HopLifecycle.isClosed("test-owner-1"));
  }

  @Test
  void ownersAreIsolated() {
    List<String> closed = new CopyOnWriteArrayList<>();
    HopLifecycle.register("test-owner-a", () -> closed.add("a"));
    HopLifecycle.register("test-owner-b", () -> closed.add("b"));

    HopLifecycle.closeOwner("test-owner-a");
    assertEquals(List.of("a"), closed);
    // Closing one owner never closes another's resources.
    assertFalse(HopLifecycle.isClosed("test-owner-b"));
    HopLifecycle.closeOwner("test-owner-b");
    assertEquals(List.of("a", "b"), closed);
  }

  @Test
  void noNewAcquisitionAfterOwnerClosed() {
    assertTrue(HopLifecycle.register("test-owner-c", () -> {}));
    HopLifecycle.closeOwner("test-owner-c");
    // The owner is closed: registration is rejected and the caller must close the resource itself.
    assertFalse(HopLifecycle.register("test-owner-c", () -> {}));
  }

  @Test
  void failingResourceDoesNotPreventOthers() {
    List<String> closed = new CopyOnWriteArrayList<>();
    HopLifecycle.register(
        "test-owner-d",
        () -> {
          throw new IllegalStateException("boom");
        });
    HopLifecycle.register("test-owner-d", () -> closed.add("ok"));

    HopLifecycle.closeOwner("test-owner-d");
    assertEquals(List.of("ok"), closed);
    assertTrue(HopLifecycle.isClosed("test-owner-d"));
  }

  @Test
  void concurrentCloseClosesEachResourceOnce() throws Exception {
    List<String> closed = new CopyOnWriteArrayList<>();
    CountDownLatch start = new CountDownLatch(1);
    for (int i = 0; i < 20; i++) {
      final int idx = i;
      assertTrue(HopLifecycle.register("test-owner-e", () -> closed.add("r" + idx)));
    }
    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      start.countDown();
      for (int i = 0; i < 4; i++) {
        pool.submit(
            () -> {
              try {
                start.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              HopLifecycle.closeOwner("test-owner-e");
            });
      }
    } finally {
      pool.shutdown();
      assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
    }
    assertEquals(20, closed.size());
    assertEquals(20, closed.stream().distinct().count());
  }

  @Test
  void deregisterRemovesWithoutClosing() {
    List<String> closed = new CopyOnWriteArrayList<>();
    AutoCloseable resource = () -> closed.add("closed");
    assertTrue(HopLifecycle.register("test-owner-f", resource));
    HopLifecycle.deregister("test-owner-f", resource);
    HopLifecycle.closeOwner("test-owner-f");
    assertTrue(closed.isEmpty());
  }
}
