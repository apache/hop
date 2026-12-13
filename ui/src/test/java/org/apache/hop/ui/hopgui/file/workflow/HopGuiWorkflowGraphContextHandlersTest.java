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

package org.apache.hop.ui.hopgui.file.workflow;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

import java.util.List;
import org.apache.hop.ui.hopgui.context.IGuiContextHandler;
import org.junit.jupiter.api.Test;

/** The workflow graph hands GuiContextUtil a list it can iterate, never null. */
class HopGuiWorkflowGraphContextHandlersTest {

  @Test
  void contextHandlersIsAnEmptyListNotNull() {
    HopGuiWorkflowGraph graph = mock(HopGuiWorkflowGraph.class, CALLS_REAL_METHODS);

    List<IGuiContextHandler> handlers = graph.getContextHandlers();

    assertNotNull(handlers);
    assertTrue(handlers.isEmpty());
  }
}
