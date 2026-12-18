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

package org.apache.hop.workflow.actions.qlikview;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ActionQlikViewTest {

  private MemoryMetadataProvider metadataProvider;

  private ActionQlikView action;

  @BeforeAll
  static void initHop() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void createAction() {
    metadataProvider = new MemoryMetadataProvider();
    action = new ActionQlikView("QlikView");
    action.setMetadataProvider(metadataProvider);
    action.setTaskName("Folder/Report.qvf");
  }

  /** A failed task must follow the failure hop, and skip the hops drawn from the action. */
  @Test
  void testRoutesOnResult() {
    assertTrue(action.isEvaluation());
    assertFalse(action.isUnconditional());
  }

  @Test
  void testFailsWithoutConnection() {
    assertFails(action.execute(new Result(), 0));

    action.setConnection("Unknown");
    assertFails(action.execute(new Result(), 0));
  }

  @Test
  void testFailsWithoutQmsUrl() throws HopException {
    metadataProvider
        .getSerializer(QlikViewConnection.class)
        .save(new QlikViewConnection("QMS", "", null));
    action.setConnection("QMS");

    assertFails(action.execute(new Result(), 0));
  }

  @Test
  void testFailsWithoutUser() throws HopException {
    metadataProvider
        .getSerializer(QlikViewConnection.class)
        .save(new QlikViewConnection("QMS", QlikViewConnection.DEFAULT_QMS_URL, null));
    action.setConnection("QMS");

    assertFails(action.execute(new Result(), 0));
  }

  private static void assertFails(Result result) {
    assertFalse(result.getResult());
    assertEquals(1, result.getNrErrors());
  }
}
