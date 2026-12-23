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
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.apache.hop.workflow.actions.ActionFake;
import org.junit.jupiter.api.Test;

class ActionMetaEqualsTest {

  @Test
  void equalsComparesNamesAndNeverMatchesAnotherType() {
    ActionFake action = new ActionFake();
    action.setName("action");
    ActionMeta actionMeta = new ActionMeta(action);
    ActionFake sameName = new ActionFake();
    sameName.setName("ACTION");

    assertEquals(new ActionMeta(sameName), actionMeta);
    Object name = "action";
    assertNotEquals(actionMeta, name);
  }
}
