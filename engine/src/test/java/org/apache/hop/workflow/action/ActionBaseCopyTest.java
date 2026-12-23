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
package org.apache.hop.workflow.action;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import org.apache.hop.core.Result;
import org.apache.hop.workflow.WorkflowMeta;
import org.junit.jupiter.api.Test;

/** An action copied through {@link ActionBase#ActionBase(ActionBase)} keeps what clone() keeps. */
class ActionBaseCopyTest {

  @Test
  void aCopyKeepsTheAttributesTheParentAndTheChangedFlag() {
    CopiedAction original = new CopiedAction();
    original.setAttribute("group", "key", "value");
    WorkflowMeta parent = mock(WorkflowMeta.class);
    original.setParentWorkflowMeta(parent);
    original.setChanged();
    original.getExtensionDataMap().put("runtime", "data");

    CopiedAction copy = new CopiedAction(original);

    assertEquals("copy me", copy.getName());
    assertEquals("value", copy.getAttribute("group", "key"));
    assertSame(parent, copy.getParentWorkflowMeta());
    assertTrue(copy.hasChanged());
    assertEquals("data", copy.getExtensionDataMap().get("runtime"));
  }

  @Test
  void aCopyHasAttributesOfItsOwn() {
    CopiedAction original = new CopiedAction();
    original.setAttribute("group", "key", "value");

    CopiedAction copy = new CopiedAction(original);
    copy.setAttribute("group", "key", "changed");
    copy.getExtensionDataMap().put("runtime", "only in the copy");

    assertEquals("value", original.getAttribute("group", "key"));
    assertEquals(0, original.getExtensionDataMap().size());
  }

  private static final class CopiedAction extends ActionBase implements IAction {
    CopiedAction() {
      super("copy me", "", "CopiedAction");
    }

    CopiedAction(CopiedAction other) {
      super(other);
    }

    @Override
    public Result execute(Result prevResult, int nr) {
      return prevResult;
    }
  }
}
