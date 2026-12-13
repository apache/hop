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
package org.apache.hop.workflow.actions.mssqlbulkload;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.resource.ResourceEntry;
import org.apache.hop.resource.ResourceReference;
import org.apache.hop.workflow.WorkflowMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class ActionMssqlBulkLoadResourceDependenciesTest {

  @BeforeAll
  static void setUpBeforeClass() throws HopException {
    HopEnvironment.init();
  }

  /**
   * A connection name that matches no connection (deleted, or never set up in this project) made
   * the resource scan fail with an NPE. The data file is still reported.
   */
  @Test
  void unknownConnectionIsSkippedAndFileStillReported() {
    ActionMssqlBulkLoad action = new ActionMssqlBulkLoad();
    action.setConnection("deleted-connection");
    action.setFileName("/data/customers.csv");
    WorkflowMeta workflowMeta = new WorkflowMeta();
    action.setParentWorkflowMeta(workflowMeta);

    List<ResourceReference> references =
        action.getResourceDependencies(new Variables(), workflowMeta);

    assertEquals(1, references.size());
    List<ResourceEntry> entries = references.get(0).getEntries();
    assertEquals(1, entries.size());
    assertEquals(ResourceEntry.ResourceType.FILE, entries.get(0).getResourcetype());
    assertEquals("/data/customers.csv", entries.get(0).getResource());
  }
}
