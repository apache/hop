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

import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The body of a debugger thread that does its work off the UI thread and hands the outcome back to
 * it. The outcome is always delivered, also when the work fails, and whatever the work throws still
 * reaches the thread's uncaught exception handler: nothing is swallowed when the display is gone.
 */
final class DebugBackgroundWork {

  private DebugBackgroundWork() {}

  /**
   * @param work what to do off the UI thread
   * @param whenFailed the outcome handed to the UI thread when {@code work} throws
   * @param displayGone whether the display is disposed, so nothing can run on it any more
   * @param asyncExec runs a task on the UI thread
   * @param whenGone runs on this thread instead of {@code onUi} when the display is gone
   * @param onUi receives the outcome on the UI thread
   */
  static <T> Runnable of(
      Supplier<T> work,
      T whenFailed,
      BooleanSupplier displayGone,
      Consumer<Runnable> asyncExec,
      Runnable whenGone,
      Consumer<T> onUi) {
    return () -> {
      T outcome = whenFailed;
      try {
        outcome = work.get();
      } finally {
        deliver(outcome, displayGone, asyncExec, whenGone, onUi);
      }
    };
  }

  private static <T> void deliver(
      T outcome,
      BooleanSupplier displayGone,
      Consumer<Runnable> asyncExec,
      Runnable whenGone,
      Consumer<T> onUi) {
    if (displayGone.getAsBoolean()) {
      whenGone.run();
      return;
    }
    asyncExec.accept(() -> onUi.accept(outcome));
  }
}
