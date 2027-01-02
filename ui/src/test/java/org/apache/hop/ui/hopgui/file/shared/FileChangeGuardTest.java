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

package org.apache.hop.ui.hopgui.file.shared;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileChangeGuardTest {

  @TempDir Path folder;

  private final IVariables variables = new Variables();
  private final FileChangeGuard guard = new FileChangeGuard();
  private Path file;

  @BeforeEach
  void setUp() throws Exception {
    file = Files.writeString(folder.resolve("load.hpl"), "one");
  }

  private boolean isChanged() {
    return guard.isChanged(file.toString(), variables);
  }

  @Test
  void aFileThatSomethingElseWroteHasChanged() throws Exception {
    guard.remember(file.toString(), variables);
    assertFalse(isChanged());

    // As long as before, and perhaps in the same second
    Files.writeString(file, "two");
    assertTrue(isChanged());

    guard.remember(file.toString(), variables);
    assertFalse(isChanged(), "this is what the tab has now");
  }

  @Test
  void whatCountsIsWhatIsInTheFile() throws Exception {
    guard.remember(file.toString(), variables);
    Files.delete(file);
    assertFalse(isChanged(), "saving it again undoes nothing");
    Files.writeString(file, "one");
    assertFalse(isChanged(), "as after a git checkout and back");
  }

  @Test
  void aFileThatWasntThereHasChangedOnceItIs() throws Exception {
    Files.delete(file);
    guard.remember(file.toString(), variables);
    assertFalse(isChanged());
    Files.writeString(file, "one");
    assertTrue(isChanged());
  }

  @Test
  void withoutKnowingTheFileThereIsNoTelling() {
    assertFalse(isChanged());
    guard.remember(null, variables);
    assertFalse(isChanged());
    assertFalse(guard.isChanged(null, variables));
    // A folder can't be read as a file
    guard.remember(folder.toString(), variables);
    assertFalse(isChanged());
  }

  /** Without a window there is nobody to ask: a save goes on as it did. */
  @Test
  void aSaveWithoutAWindowGoesOn() throws Exception {
    guard.remember(file.toString(), variables);
    Files.writeString(file, "two");
    assertTrue(guard.confirmSave(null, file.toString(), variables));
  }
}
