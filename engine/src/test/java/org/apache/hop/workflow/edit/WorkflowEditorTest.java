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

package org.apache.hop.workflow.edit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.apache.hop.workflow.edit.WorkflowEdit.AddAction;
import org.apache.hop.workflow.edit.WorkflowEdit.AddHop;
import org.apache.hop.workflow.edit.WorkflowEdit.AddNote;
import org.apache.hop.workflow.edit.WorkflowEdit.ArrangeActions;
import org.apache.hop.workflow.edit.WorkflowEdit.ChangeHop;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteHop;
import org.apache.hop.workflow.edit.WorkflowEdit.RenameAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ReplaceAction;
import org.apache.hop.workflow.edit.WorkflowEdit.SetActionLocation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

// A full reset and init. With a bare HopEnvironment.init() the DUMMY action went missing when
// WorkflowMetaTest had registered a single action into an emptied registry just before: init
// then skips the scan of action plugins, since that plugin type is already registered.
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class WorkflowEditorTest {

  /** An action with properties to configure. */
  @Getter
  @Setter
  public static class ConfigurableAction extends ActionDummy {
    @HopMetadataProperty private boolean failIfEmpty;

    @HopMetadataProperty(key = "target")
    private Target target;
  }

  @Getter
  @Setter
  public static class Target {
    @HopMetadataProperty private String folder;
  }

  /** Writes down what the editor reports for undo. */
  static class Recorder implements IEditUndoListener {
    final List<String> records = new ArrayList<>();
    int restored;

    @Override
    public void added(Object[] objects, int[] positions, boolean nextAlso) {
      records.add("added " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void deleted(Object[] objects, int[] positions, boolean nextAlso) {
      records.add("deleted " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso) {
      records.add("changed " + describe(before) + (nextAlso ? " +" : ""));
    }

    @Override
    public void moved(
        Object[] objects, int[] positions, Point[] previous, Point[] current, boolean nextAlso) {
      records.add("moved " + describe(objects) + (nextAlso ? " +" : ""));
    }

    @Override
    public void restored() {
      restored++;
    }

    private static String describe(Object[] objects) {
      Object object = objects[0];
      if (object instanceof ActionMeta action) {
        return action.getName();
      }
      if (object instanceof WorkflowHopMeta hop) {
        return hop.getFromAction().getName() + "->" + hop.getToAction().getName();
      }
      return "note";
    }
  }

  private static WorkflowMeta workflow(String... names) throws HopException {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    int x = 100;
    for (String name : names) {
      ActionMeta action = WorkflowEditor.newActionMeta("DUMMY", name);
      action.setLocation(x, 100);
      workflowMeta.addAction(action);
      x += 150;
    }
    workflowMeta.clearChanged();
    return workflowMeta;
  }

  private static void hop(WorkflowMeta workflowMeta, String from, String to) {
    workflowMeta.addWorkflowHop(
        new WorkflowHopMeta(workflowMeta.findAction(from), workflowMeta.findAction(to)));
  }

  private static String actionXml(String pluginId, String name) throws HopException {
    ActionMeta action = WorkflowEditor.newActionMeta(pluginId, name);
    action.setLocation(new Point(120, 90));
    return action.getXml();
  }

  @Test
  void aBatchAddsConnectsAndRenamesActions() throws Exception {
    WorkflowMeta workflowMeta = workflow("Begin");
    Recorder undo = new Recorder();

    WorkflowEditor.apply(
        workflowMeta,
        List.of(
            new AddAction("Check", "DUMMY", 250, 100, Map.of()),
            new AddHop("Begin", "Check", true, false, false),
            new RenameAction("Check", "Validate")),
        null,
        null,
        undo);

    ActionMeta validate = workflowMeta.findAction("Validate");
    assertNotNull(validate);
    assertEquals("DUMMY", validate.getAction().getPluginId());
    assertEquals(new Point(250, 100), validate.getLocation());
    WorkflowHopMeta hop = workflowMeta.findWorkflowHop(workflowMeta.findAction("Begin"), validate);
    assertNotNull(hop);
    assertFalse(hop.isEvaluation());
    assertFalse(hop.isUnconditional());
    assertTrue(hop.getXml().contains("<evaluation>N</evaluation>"), hop.getXml());
    assertEquals(
        List.of("added Validate", "added Begin->Validate +", "changed Check +"), undo.records);
  }

  @Test
  void aWorkflowMayLoop() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B");
    hop(workflowMeta, "A", "B");

    EditCheck check =
        WorkflowEditor.check(workflowMeta, List.of(new AddHop("B", "A", true, true, false)), null)
            .get(0);

    assertFalse(check.blocked(), check.message());
    assertNull(check.message());
  }

  @Test
  void checkSeesActionsAddedEarlierInTheBatch() throws Exception {
    WorkflowMeta workflowMeta = workflow("Begin");

    List<EditCheck> checks =
        WorkflowEditor.check(
            workflowMeta,
            List.of(
                new AddAction("Check", "DUMMY", 250, 100, Map.of()),
                new AddHop("Begin", "Check", true, true, false),
                new AddHop("Check", "Missing", true, true, false),
                new AddAction("Begin", "DUMMY", 0, 0, Map.of()),
                new AddAction("Other", "NO_SUCH_ACTION", 0, 0, Map.of()),
                new AddHop("Begin", "Begin", true, true, false)),
            null);

    assertFalse(checks.get(0).blocked());
    assertFalse(checks.get(1).blocked());
    assertEquals("To action not found: Missing", checks.get(2).message());
    assertEquals("Action name already exists: Begin", checks.get(3).message());
    assertEquals("Unknown action plugin: NO_SUCH_ACTION", checks.get(4).message());
    assertEquals("Hop cannot connect an action to itself", checks.get(5).message());
    for (int i = 2; i < checks.size(); i++) {
      assertTrue(checks.get(i).blocked(), checks.get(i).message());
    }
  }

  @Test
  void changeHopSetsOnlyTheFlagsGiven() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B");
    hop(workflowMeta, "A", "B");
    WorkflowHopMeta hop = workflowMeta.getWorkflowHop(0);
    Recorder undo = new Recorder();

    WorkflowEditor.apply(
        workflowMeta, List.of(new ChangeHop("A", "B", null, false, null)), null, null, undo);
    assertTrue(hop.isEnabled());
    assertFalse(hop.isEvaluation());
    assertFalse(hop.isUnconditional());
    assertEquals(List.of("changed A->B"), undo.records);

    WorkflowEditor.apply(
        workflowMeta, List.of(new ChangeHop("A", "B", false, null, true)), null, null);
    assertFalse(hop.isEnabled());
    assertTrue(hop.isUnconditional());
  }

  @Test
  void aDisabledHopCanBeEnabledAgain() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B");
    hop(workflowMeta, "A", "B");
    WorkflowHopMeta hop = workflowMeta.getWorkflowHop(0);
    hop.setEnabled(false);

    WorkflowEditor.apply(
        workflowMeta, List.of(new ChangeHop("A", "B", true, null, null)), null, null);

    assertTrue(hop.isEnabled());
  }

  @Test
  void aHopTheBatchDeletesCannotBeChanged() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B");
    hop(workflowMeta, "A", "B");

    List<EditCheck> checks =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new ChangeHop("A", "B", false, null, null), new DeleteHop("A", "B")),
            null);

    assertTrue(checks.get(0).blocked());
    assertEquals("Hop not found", checks.get(0).message());
    assertFalse(checks.get(1).blocked());
  }

  @Test
  void deletingAnActionAlsoDeletesItsHops() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B");
    hop(workflowMeta, "A", "B");
    Recorder undo = new Recorder();

    WorkflowEditor.apply(
        workflowMeta, List.of(new DeleteAction("B"), new DeleteHop("A", "B")), null, null, undo);

    assertNull(workflowMeta.findAction("B"));
    assertEquals(0, workflowMeta.nrWorkflowHops());
    assertEquals(List.of("deleted A->B", "deleted B +"), undo.records);
  }

  @Test
  void aFailureInTheDryRunLeavesTheWorkflowAlone() throws Exception {
    WorkflowMeta workflowMeta = workflow("Begin");
    Recorder undo = new Recorder();

    assertThrows(
        HopException.class,
        () ->
            WorkflowEditor.apply(
                workflowMeta,
                List.of(
                    new AddAction("Check", "DUMMY", 250, 100, Map.of()),
                    new AddHop("Check", "Missing", true, true, false)),
                null,
                null,
                undo));

    assertNull(workflowMeta.findAction("Check"));
    assertTrue(undo.records.isEmpty());
    assertFalse(workflowMeta.hasChanged());
  }

  @Test
  void anEditThatFailsOnTheWorkflowItselfIsRolledBack() throws Exception {
    WorkflowMeta workflowMeta = workflow("Begin");
    Variables variables = new Variables();
    String before = workflowMeta.getXml(variables);
    Recorder undo = new Recorder();

    HopException e =
        assertThrows(
            HopException.class,
            () ->
                WorkflowEditor.applyOrRestore(
                    workflowMeta,
                    before,
                    List.of(
                        new AddAction("Check", "DUMMY", 250, 100, Map.of()),
                        new AddHop("Check", "Missing", true, true, false)),
                    undo,
                    null,
                    variables));

    assertTrue(e.getMessage().contains("Change 2 could not be applied"), e.getMessage());
    assertNull(workflowMeta.findAction("Check"), "the first edit must be rolled back");
    assertNotNull(workflowMeta.findAction("Begin"));
    assertFalse(workflowMeta.hasChanged(), "the workflow had no unsaved changes before");
    assertEquals(1, undo.restored);
  }

  @Test
  void configureSetsNestedProperties() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    ConfigurableAction action = new ConfigurableAction();
    action.setName("Copy");
    ActionMeta actionMeta = new ActionMeta(action);
    actionMeta.setLocation(100, 100);
    workflowMeta.addAction(actionMeta);

    WorkflowEditor.apply(
        workflowMeta,
        List.of(new ConfigureAction("Copy", Map.of("target.folder", "${OUT}", "failIfEmpty", "Y"))),
        null,
        null);

    assertEquals("${OUT}", action.getTarget().getFolder());
    assertTrue(action.isFailIfEmpty());
  }

  @Test
  void replaceKeepsNameAndLocationAndChecksThePlugin() throws Exception {
    WorkflowMeta workflowMeta = workflow("Check");
    workflowMeta.findAction("Check").setLocation(new Point(50, 60));
    IAction original = workflowMeta.findAction("Check").getAction();
    Recorder undo = new Recorder();

    List<EditCheck> checks =
        WorkflowEditor.check(
            workflowMeta,
            List.of(
                new ReplaceAction("Check", actionXml("DUMMY", "Other")),
                new ReplaceAction("Check", actionXml("SPECIAL", "Start")),
                new ReplaceAction("Check", "<not-an-action/>")),
            null);
    assertFalse(checks.get(0).blocked());
    assertEquals("Replaces the configuration of Check", checks.get(0).message());
    assertEquals(
        "XML plugin id SPECIAL does not match existing action DUMMY", checks.get(1).message());
    assertEquals("Invalid action XML", checks.get(2).message());

    WorkflowEditor.apply(
        workflowMeta,
        List.of(new ReplaceAction("Check", actionXml("DUMMY", "Other"))),
        null,
        null,
        undo);

    assertEquals(1, workflowMeta.nrActions());
    ActionMeta updated = workflowMeta.findAction("Check");
    assertNotNull(updated);
    assertNotSame(original, updated.getAction(), "the configuration comes from the XML");
    assertEquals("Check", updated.getAction().getName());
    assertEquals(new Point(50, 60), updated.getLocation());
    assertEquals(List.of("changed Check"), undo.records);
  }

  @Test
  void locationAndNotes() throws Exception {
    WorkflowMeta workflowMeta = workflow("A");
    Recorder undo = new Recorder();

    WorkflowEditor.apply(
        workflowMeta,
        List.of(new SetActionLocation("A", 400, 300), new AddNote("Nightly", 10, 20, null, 80)),
        null,
        null,
        undo);

    assertEquals(new Point(400, 300), workflowMeta.findAction("A").getLocation());
    assertEquals("Nightly", workflowMeta.getNote(0).getNote());
    assertEquals(80, workflowMeta.getNote(0).getHeight());
    assertEquals(List.of("moved A", "added note +"), undo.records);
  }

  @Test
  void arrangePutsTheActionsInTheOrderOfTheirHops() throws Exception {
    WorkflowMeta workflowMeta = workflow("C", "A", "B");
    hop(workflowMeta, "A", "B");
    hop(workflowMeta, "B", "C");
    Recorder undo = new Recorder();

    WorkflowEditor.apply(workflowMeta, List.of(new ArrangeActions(List.of())), null, null, undo);

    Point a = workflowMeta.findAction("A").getLocation();
    Point b = workflowMeta.findAction("B").getLocation();
    Point c = workflowMeta.findAction("C").getLocation();
    assertTrue(a.x < b.x && b.x < c.x, a + " " + b + " " + c);
    assertEquals(List.of(a.y, a.y), List.of(b.y, c.y));
    assertEquals(List.of("moved C"), undo.records);
    assertTrue(workflowMeta.hasChanged());
  }

  @Test
  void arrangeCanLeaveTheOtherActionsWhereTheyAre() throws Exception {
    WorkflowMeta workflowMeta = workflow("mine", "B", "A");
    workflowMeta.findAction("B").setLocation(400, 304);
    workflowMeta.findAction("A").setLocation(400, 304);
    hop(workflowMeta, "mine", "A");
    hop(workflowMeta, "A", "B");

    WorkflowEditor.apply(
        workflowMeta, List.of(new ArrangeActions(List.of("A", "B"))), null, null, null);

    assertEquals(new Point(100, 100), workflowMeta.findAction("mine").getLocation());
    assertEquals(new Point(400, 304), workflowMeta.findAction("A").getLocation());
    Point b = workflowMeta.findAction("B").getLocation();
    assertTrue(b.x > 400 && b.y == 304, b.toString());
    assertEquals(
        "Action not found: nope",
        WorkflowEditor.check(workflowMeta, List.of(new ArrangeActions(List.of("A", "nope"))), null)
            .get(0)
            .message());
  }

  @Test
  void dryRunReturnsTheChangedWorkflowAndLeavesTheOriginal() throws Exception {
    WorkflowMeta workflowMeta = workflow("Begin");

    String xml =
        WorkflowEditor.dryRun(
            workflowMeta, List.of(new AddAction("Check", "DUMMY", 250, 100, Map.of())), null, null);

    assertTrue(xml.contains("<name>Check</name>"), xml);
    assertNull(workflowMeta.findAction("Check"));
  }

  @Test
  void checkFollowsRenamesAndDeletesEarlierInTheBatch() throws Exception {
    WorkflowMeta workflowMeta = workflow("A", "B", "C", "X", "Y");
    hop(workflowMeta, "A", "B");

    List<EditCheck> renamed =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new RenameAction("A", "Z"), new AddHop("A", "C", true, true, false)),
            null);
    assertEquals(EditCheck.blocked("From action not found: A"), renamed.get(1));

    List<EditCheck> deleted =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new DeleteAction("X"), new AddHop("X", "Y", true, true, false)),
            null);
    assertEquals(EditCheck.blocked("From action not found: X"), deleted.get(1));

    List<EditCheck> replaced =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new DeleteAction("X"), new AddAction("X", "DUMMY", 0, 0, Map.of())),
            null);
    assertEquals(List.of(EditCheck.ok(), EditCheck.ok()), replaced);

    List<EditCheck> hopOfRenamed =
        WorkflowEditor.check(
            workflowMeta, List.of(new RenameAction("A", "Z"), new DeleteHop("Z", "B")), null);
    // The hop delete goes first, before the rename.
    assertEquals(EditCheck.blocked("Hop endpoints not found"), hopOfRenamed.get(1));
    List<EditCheck> changedAfterRename =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new RenameAction("A", "Z"), new ChangeHop("Z", "B", false, null, null)),
            null);
    assertEquals(List.of(EditCheck.ok(), EditCheck.ok()), changedAfterRename);
    List<EditCheck> hopOfDeleted =
        WorkflowEditor.check(
            workflowMeta,
            List.of(new DeleteAction("B"), new ChangeHop("A", "B", false, null, null)),
            null);
    assertEquals(EditCheck.blocked("Hop endpoints not found"), hopOfDeleted.get(1));
    // An action added again under the same name has none of the old hops.
    List<EditCheck> hopOfReadded =
        WorkflowEditor.check(
            workflowMeta,
            List.of(
                new DeleteAction("B"),
                new AddAction("B", "DUMMY", 0, 0, Map.of()),
                new ChangeHop("A", "B", false, null, null)),
            null);
    assertEquals(EditCheck.blocked("Hop not found"), hopOfReadded.get(2));

    List<EditCheck> twice =
        WorkflowEditor.check(
            workflowMeta, List.of(new DeleteHop("A", "B"), new DeleteHop("A", "B")), null);
    assertEquals(EditCheck.ok(), twice.get(0));
    assertEquals(EditCheck.blocked("Hop not found"), twice.get(1));
  }

  @Test
  void whatCheckBlocksApplyRefusesAndWhatItPassesApplies() throws Exception {
    List<List<WorkflowEdit>> batches =
        List.of(
            List.of(new RenameAction("A", "Z"), new AddHop("A", "C", true, true, false)),
            List.of(new DeleteAction("X"), new AddHop("X", "Y", true, true, false)),
            List.of(new DeleteHop("A", "B"), new DeleteHop("A", "B")),
            List.of(
                new DeleteAction("X"),
                new AddAction("X", "DUMMY", 0, 0, Map.of()),
                new AddHop("X", "Y", true, true, false)),
            List.of(new RenameAction("A", "Z"), new AddHop("Z", "C", true, true, false)));
    for (List<WorkflowEdit> batch : batches) {
      WorkflowMeta workflowMeta = workflow("A", "B", "C", "X", "Y");
      hop(workflowMeta, "A", "B");
      boolean blocked =
          WorkflowEditor.check(workflowMeta, batch, null).stream().anyMatch(EditCheck::blocked);
      boolean applied;
      try {
        WorkflowEditor.apply(workflowMeta, batch, null, null);
        applied = true;
      } catch (HopException e) {
        applied = false;
      }
      assertEquals(!blocked, applied, batch.toString());
    }
  }

  @Test
  void propertiesThatCannotBeSetAreReported() throws Exception {
    WorkflowMeta workflowMeta = workflow("A");
    ConfigureAction none = new ConfigureAction("A", Map.of("noSuchKey", "x"));

    assertEquals(
        EditCheck.blocked("None of the properties can be set on action A: noSuchKey"),
        WorkflowEditor.check(workflowMeta, List.of(none), null).get(0));
    assertThrows(
        HopException.class, () -> WorkflowEditor.apply(workflowMeta, List.of(none), null, null));
    assertFalse(workflowMeta.hasChanged());

    AddAction addWithBadProperties = new AddAction("B", "DUMMY", 0, 0, Map.of("noSuchKey", "x"));
    assertTrue(
        WorkflowEditor.check(workflowMeta, List.of(addWithBadProperties), null).get(0).blocked());
    assertThrows(
        HopException.class,
        () -> WorkflowEditor.apply(workflowMeta, List.of(addWithBadProperties), null, null));
    assertNull(workflowMeta.findAction("B"));
  }
}
