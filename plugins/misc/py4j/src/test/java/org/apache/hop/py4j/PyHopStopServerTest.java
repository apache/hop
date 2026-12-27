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
 *
 */

package org.apache.hop.py4j;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for the PyHop server stop logic, including the full-queue guard of #10252. */
class PyHopStopServerTest {

  private PyHop pyHop;

  @BeforeEach
  void setUp() {
    pyHop = new PyHop();
  }

  @Test
  void stopServerWithoutConfiguredPasswordThrows() {
    HopException e = assertThrows(HopException.class, () -> pyHop.stopServer("secret"));
    assertTrue(e.getMessage().contains("stop password"), e.getMessage());
  }

  @Test
  void stopServerWithWrongPasswordThrows() {
    pyHop.setStopPassword("secret");
    assertThrows(HopException.class, () -> pyHop.stopServer("wrong"));
  }

  @Test
  void stopServerWithCorrectPasswordEnqueuesTheStop() throws Exception {
    pyHop.setStopPassword("secret");
    pyHop.stopServer("secret");
    assertEquals(1, pyHop.getBlockingQueue().size());

    // The queued stop marker lets waitUntilStopped return immediately
    pyHop.waitUntilStopped();
    assertEquals(0, pyHop.getBlockingQueue().size());
  }

  @Test
  void stopServerWithFullQueueDoesNotThrow() throws Exception {
    pyHop.setStopPassword("secret");
    for (int i = 0; i < 10; i++) {
      pyHop.getBlockingQueue().offer(new Object());
    }
    // Regression guard for #10252: add() throws IllegalStateException on a full queue
    pyHop.stopServer("secret");
    assertEquals(10, pyHop.getBlockingQueue().size());
  }
}
