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

package org.apache.hop.ui.core.dialog;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.InvocationTargetException;
import org.apache.hop.core.IRunnableWithProgress;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** A work that calls monitor.done() before it fails still has its failure passed on by run(). */
@Tag("uitest")
class ProgressMonitorDialogDoneUiTest extends SwtBotTestBase {

  /** Long enough for the event loop to see the shell disposed before the work has failed. */
  private static final long FAILURE_DELAY_MS = 300;

  /** Far beyond the time the work takes: past it, run() is stuck. */
  private static final int TIMEOUT_MS = 60_000;

  private Shell shell;

  @BeforeEach
  void createShell() {
    shell = new Shell(display);
  }

  @AfterEach
  void disposeShell() {
    if (shell != null && !shell.isDisposed()) {
      shell.dispose();
    }
  }

  @Test
  void aFailureAfterDoneIsPassedOn() {
    InvocationTargetException failure = new InvocationTargetException(new Exception("Logon"));

    InvocationTargetException thrown =
        assertThrows(
            InvocationTargetException.class,
            () ->
                runWithin(
                    monitor -> {
                      monitor.done();
                      Thread.sleep(FAILURE_DELAY_MS);
                      throw failure;
                    }));

    assertSame(failure, thrown);
  }

  @Test
  void aRuntimeExceptionAfterDoneIsPassedOn() {
    IllegalStateException failure = new IllegalStateException("Unexpected answer");

    InvocationTargetException thrown =
        assertThrows(
            InvocationTargetException.class,
            () ->
                runWithin(
                    monitor -> {
                      monitor.done();
                      Thread.sleep(FAILURE_DELAY_MS);
                      throw failure;
                    }));

    assertSame(failure, thrown.getCause());
  }

  @Test
  void aWorkThatCallsSyncExecAfterDoneEnds() {
    assertDoesNotThrow(
        () ->
            runWithin(
                monitor -> {
                  monitor.done();
                  shell.getDisplay().syncExec(() -> shell.setText("Done"));
                }));
  }

  /**
   * Runs the work in the dialog, failing instead of hanging the build when run() doesn't return:
   * the timer throws out of the event loop of the dialog.
   */
  private void runWithin(IRunnableWithProgress work)
      throws InvocationTargetException, InterruptedException {
    Runnable deadline =
        () -> {
          throw new AssertionError(
              "ProgressMonitorDialog.run() did not return within " + TIMEOUT_MS + " ms");
        };
    display.timerExec(TIMEOUT_MS, deadline);
    try {
      new ProgressMonitorDialog(shell).run(false, work);
    } finally {
      display.timerExec(-1, deadline);
    }
  }
}
