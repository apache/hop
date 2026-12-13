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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.eclipse.swt.widgets.Shell;
import org.junit.jupiter.api.Test;

/** An error reported after its parent window closed is printed, not dropped with an NPE. */
class ErrorDialogDisposedParentTest {

  private static Shell disposedShell() {
    Shell shell = mock(Shell.class);
    when(shell.isDisposed()).thenReturn(true);
    return shell;
  }

  @Test
  void errorWithDisposedParentDoesNotThrow() {
    Shell parent = disposedShell();
    assertDoesNotThrow(
        () -> new ErrorDialog(parent, "Title", "Message", new OutOfMemoryError("boom")));
  }

  @Test
  void nullExceptionWithDisposedParentDoesNotThrow() {
    Shell parent = disposedShell();
    assertDoesNotThrow(() -> new ErrorDialog(parent, "Title", "Message", (Exception) null));
  }

  @Test
  void exceptionWithDisposedParentDoesNotThrow() {
    Shell parent = disposedShell();
    assertDoesNotThrow(
        () -> new ErrorDialog(parent, "Title", "Message", new IllegalStateException("boom")));
  }
}
