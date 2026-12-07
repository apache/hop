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

package org.apache.hop.ui.hopgui.file.pipeline.debug;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** A debugger background thread always reports back, and never hides what went wrong. */
class DebugBackgroundWorkTest {

  private final List<Runnable> uiQueue = new ArrayList<>();
  private final List<String> delivered = new ArrayList<>();
  private final AtomicBoolean gone = new AtomicBoolean();

  @Test
  void theOutcomeRunsOnTheUiThread() {
    task(() -> "found").run();

    assertTrue(delivered.isEmpty(), "nothing runs before the UI thread picks it up");
    runUiQueue();
    assertEquals(List.of("found"), delivered);
  }

  @Test
  void aFailureStillReportsBackAndIsRethrown() {
    IllegalStateException failure = new IllegalStateException("broken");

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                task(() -> {
                      throw failure;
                    })
                    .run());

    assertSame(failure, thrown);
    runUiQueue();
    assertEquals(List.of("failed"), delivered);
  }

  @Test
  void anErrorIsNotSwallowedWhenTheDisplayIsGone() {
    gone.set(true);
    AtomicBoolean cleanedUp = new AtomicBoolean();
    AssertionError error = new AssertionError("out of memory, say");

    Runnable task =
        DebugBackgroundWork.<String>of(
            () -> {
              throw error;
            },
            "failed",
            gone::get,
            uiQueue::add,
            () -> cleanedUp.set(true),
            delivered::add);

    assertSame(error, assertThrows(AssertionError.class, task::run));
    assertTrue(cleanedUp.get(), "the panel is no longer busy");
    assertTrue(uiQueue.isEmpty(), "nothing is posted to a disposed display");
  }

  @Test
  void nothingIsPostedWhenTheDisplayIsGone() {
    gone.set(true);
    AtomicBoolean cleanedUp = new AtomicBoolean();

    DebugBackgroundWork.of(
            () -> "found",
            "failed",
            gone::get,
            uiQueue::add,
            () -> cleanedUp.set(true),
            delivered::add)
        .run();

    assertTrue(cleanedUp.get());
    assertTrue(uiQueue.isEmpty());
    assertTrue(delivered.isEmpty());
  }

  private Runnable task(Supplier<String> work) {
    return DebugBackgroundWork.of(
        work, "failed", gone::get, uiQueue::add, () -> {}, delivered::add);
  }

  private void runUiQueue() {
    List<Runnable> tasks = new ArrayList<>(uiQueue);
    uiQueue.clear();
    tasks.forEach(Runnable::run);
  }
}
