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

package org.apache.hop.metadata.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.ActionFake;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class WorkflowStructureCheckerTest {

  @BeforeEach
  void setUp() throws Exception {
    PluginRegistry.getInstance()
        .registerPluginClass(ActionFake.class.getName(), ActionPluginType.class, Action.class);
    // Loading logs what it drops, and logging needs a log store to write to.
    HopLogStore.init();
  }

  private static WorkflowMeta load(String body) throws Exception {
    String xml =
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><workflow><name>test</name>"
            + body
            + "</workflow>";
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.loadXml(
        XmlHandler.loadXmlString(xml, WorkflowMeta.XML_TAG),
        null,
        new MemoryMetadataProvider(),
        new Variables());
    return workflowMeta;
  }

  /** Hop's verify reports a missing plugin without an error code, naming the plugin id. */
  private static List<ICheckResult> mentioning(List<ICheckResult> remarks, String text) {
    List<ICheckResult> found = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      if (remark.getErrorCode() == null && remark.getText().contains(text)) {
        found.add(remark);
      }
    }
    return found;
  }

  private static List<ICheckResult> withCode(List<ICheckResult> remarks, String code) {
    List<ICheckResult> found = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      if (code.equals(remark.getErrorCode())) {
        found.add(remark);
      }
    }
    return found;
  }

  private static ActionMeta dummy(String name) {
    ActionDummy action = new ActionDummy();
    action.setName(name);
    return new ActionMeta(action);
  }

  @Test
  void aCleanWorkflowHasNoFindings() throws Exception {
    WorkflowMeta workflowMeta =
        load(
            """
            <actions>
              <action><name>Start</name><type>ActionFake</type></action>
              <action><name>Work</name><type>ActionFake</type></action>
            </actions>
            <hops>
              <hop><from>Start</from><to>Work</to><enabled>Y</enabled></hop>
            </hops>
            """);

    assertTrue(WorkflowStructureChecker.checkWorkflow(workflowMeta).isEmpty());
  }

  @Test
  void aHopThatLoadingDroppedIsReportedOnTheActionThatIsThere() throws Exception {
    WorkflowMeta workflowMeta =
        load(
            """
            <actions>
              <action><name>Start</name><type>ActionFake</type></action>
              <action><name>Run Fuzzy match tests</name><type>ActionFake</type></action>
            </actions>
            <hops>
              <hop><from>Start</from><to>Run Group By tests</to><enabled>Y</enabled></hop>
            </hops>
            """);

    List<ICheckResult> remarks =
        withCode(
            WorkflowStructureChecker.checkWorkflow(workflowMeta),
            WorkflowStructureChecker.ERROR_HOP_TO_UNKNOWN_ACTION);

    assertEquals(1, remarks.size());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertSame(workflowMeta.findAction("Start").getAction(), remarks.get(0).getSourceInfo());
  }

  /**
   * An undo or redo restores the workflow in memory, not its file, so the left-out hops are still
   * reported. Saving writes the file without them, so after a save they are not.
   */
  @Test
  void droppedHopsAreReportedUntilTheWorkflowIsSaved() throws Exception {
    WorkflowMeta workflowMeta =
        load(
            """
            <actions>
              <action><name>Start</name><type>ActionFake</type></action>
            </actions>
            <hops>
              <hop><from>Start</from><to>Run Group By tests</to><enabled>Y</enabled></hop>
            </hops>
            """);
    String snapshot = workflowMeta.getXml(new Variables());

    workflowMeta.restoreContentFromXml(
        XmlHandler.loadXmlString(snapshot, WorkflowMeta.XML_TAG),
        null,
        new MemoryMetadataProvider());

    List<ICheckResult> afterUndo =
        withCode(
            WorkflowStructureChecker.checkWorkflow(workflowMeta),
            WorkflowStructureChecker.ERROR_HOP_TO_UNKNOWN_ACTION);
    assertEquals(1, afterUndo.size());
    assertSame(workflowMeta.findAction("Start").getAction(), afterUndo.get(0).getSourceInfo());

    workflowMeta.forgetHopsDroppedOnLoad();

    assertTrue(
        withCode(
                WorkflowStructureChecker.checkWorkflow(workflowMeta),
                WorkflowStructureChecker.ERROR_HOP_TO_UNKNOWN_ACTION)
            .isEmpty());
  }

  @Test
  void aHopBuiltInCodeToAnActionThatIsNotInTheWorkflowIsReported() {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    ActionMeta start = dummy("Begin");
    workflowMeta.addAction(start);
    workflowMeta.addWorkflowHop(new WorkflowHopMeta(start, dummy("Never added")));

    List<ICheckResult> remarks =
        withCode(
            WorkflowStructureChecker.checkWorkflow(workflowMeta),
            WorkflowStructureChecker.ERROR_HOP_TO_UNKNOWN_ACTION);

    assertEquals(1, remarks.size());
    assertSame(start.getAction(), remarks.get(0).getSourceInfo());
    assertTrue(remarks.get(0).getText().contains("Never added"));
  }

  @Test
  void aSecondActionWithTheSameNameIsReportedIgnoringCase() {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    ActionMeta first = dummy("Load");
    ActionMeta second = dummy("load");
    workflowMeta.addAction(first);
    workflowMeta.addAction(second);

    List<ICheckResult> remarks =
        withCode(
            WorkflowStructureChecker.checkWorkflow(workflowMeta),
            WorkflowStructureChecker.ERROR_DUPLICATE_ACTION_NAME);

    assertEquals(1, remarks.size());
    assertSame(second.getAction(), remarks.get(0).getSourceInfo());
  }

  @Test
  void anActionWhosePluginIsNotInstalledIsReported() throws Exception {
    WorkflowMeta workflowMeta =
        load(
            """
            <actions>
              <action><name>Start</name><type>ActionFake</type></action>
              <action><name>Exotic</name><type>ThisActionPluginIsNotInstalled</type></action>
            </actions>
            """);

    List<ICheckResult> remarks =
        mentioning(
            WorkflowStructureChecker.checkWorkflow(workflowMeta), "ThisActionPluginIsNotInstalled");

    assertEquals(1, remarks.size());
    assertSame(workflowMeta.findAction("Exotic").getAction(), remarks.get(0).getSourceInfo());
    assertTrue(remarks.get(0).getText().contains("ThisActionPluginIsNotInstalled"));
  }

  @Test
  void knownActionPluginsAreTheRegisteredOnes() {
    assertTrue(WorkflowStructureChecker.isKnownActionPlugin("ActionFake"));
    assertFalse(WorkflowStructureChecker.isKnownActionPlugin("ThisActionPluginIsNotInstalled"));
    assertFalse(WorkflowStructureChecker.isKnownActionPlugin(null));
  }

  /** Verify reports the new checks once, and the missing plugin once, as it did before. */
  @Test
  void verifyReportsTheStructureOnceAndTheMissingPluginOnce() throws Exception {
    WorkflowMeta workflowMeta =
        load(
            """
            <actions>
              <action><name>Start</name><type>ActionFake</type></action>
              <action><name>Exotic</name><type>ThisActionPluginIsNotInstalled</type></action>
            </actions>
            <hops>
              <hop><from>Start</from><to>Exotic</to><enabled>Y</enabled></hop>
              <hop><from>Start</from><to>Renamed away</to><enabled>Y</enabled></hop>
            </hops>
            """);

    List<ICheckResult> remarks = new ArrayList<>();
    workflowMeta.checkActions(remarks, false, null, new Variables(), new MemoryMetadataProvider());

    assertEquals(1, mentioning(remarks, "ThisActionPluginIsNotInstalled").size());
    assertEquals(1, withCode(remarks, WorkflowStructureChecker.ERROR_HOP_TO_UNKNOWN_ACTION).size());
  }
}
