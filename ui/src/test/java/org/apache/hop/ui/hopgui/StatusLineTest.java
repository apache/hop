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

package org.apache.hop.ui.hopgui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The status bar shows one line of a status message, short enough not to wrap the status bar. */
class StatusLineTest {

  @Test
  void aShortMessageIsShownAsItIs() {
    assertEquals("3 files restored", StatusLine.of("3 files restored"));
  }

  @Test
  void onlyTheFirstLineIsShown() {
    assertEquals(
        "Pushed to origin:",
        StatusLine.of("\n  Pushed to origin:\nmain: up to date\nv1.0: new tag\n"));
  }

  @Test
  void aLongLineIsCutOff() {
    String line = StatusLine.of("x".repeat(500));

    assertEquals(StatusLine.MAX_LENGTH, line.length());
    assertTrue(line.endsWith("…"));
  }

  @Test
  void noMessageIsAnEmptyLine() {
    assertEquals("", StatusLine.of(null));
    assertEquals("", StatusLine.of("  \n "));
  }
}
