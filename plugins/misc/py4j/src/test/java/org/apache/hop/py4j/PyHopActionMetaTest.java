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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.success.ActionSuccess;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for PyHop.newActionMeta, which always threw NullPointerException before #10259. */
class PyHopActionMetaTest {

  private PyHop pyHop;

  @BeforeAll
  static void beforeAll() throws Exception {
    HopEnvironment.init();
    ActionPluginType.getInstance().registerClassPathPlugin(ActionSuccess.class);
  }

  @BeforeEach
  void setUp() {
    pyHop = new PyHop();
  }

  @Test
  void newActionMetaCreatesTheNamedAction() throws Exception {
    ActionMeta actionMeta = pyHop.newActionMeta("a1", "SUCCESS");
    assertEquals("a1", actionMeta.getName());
    assertNotNull(actionMeta.getAction());
  }

  @Test
  void newActionMetaWithUnknownPluginListsActionPlugins() {
    HopPluginException e =
        assertThrows(HopPluginException.class, () -> pyHop.newActionMeta("a1", "NoSuchPlugin"));
    assertTrue(e.getMessage().contains("These action plugins are available"), e.getMessage());
    assertTrue(e.getMessage().contains("SUCCESS"), e.getMessage());
  }
}
