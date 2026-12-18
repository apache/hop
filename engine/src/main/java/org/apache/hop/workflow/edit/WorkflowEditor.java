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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.edit.WorkflowEdit.AddAction;
import org.apache.hop.workflow.edit.WorkflowEdit.AddHop;
import org.apache.hop.workflow.edit.WorkflowEdit.AddNote;
import org.apache.hop.workflow.edit.WorkflowEdit.ChangeHop;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteHop;
import org.apache.hop.workflow.edit.WorkflowEdit.RenameAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ReplaceAction;
import org.apache.hop.workflow.edit.WorkflowEdit.SetActionLocation;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

/**
 * Checks and applies a batch of {@link WorkflowEdit}s to a workflow, without Hop GUI.
 *
 * <p>A batch is applied all or nothing: it is first applied to a copy, and when an edit still fails
 * on the workflow itself, the workflow is put back as it was. Hop deletes go first, because
 * deleting an action also removes its hops. Unlike a pipeline, a workflow may loop.
 */
public final class WorkflowEditor {

  private static final Class<?> PKG = WorkflowEditor.class;

  private WorkflowEditor() {}

  // ---------------------------------------------------------------------------------------------
  // Check
  // ---------------------------------------------------------------------------------------------

  /**
   * Check every edit of a batch against the workflow as it will be when the edits before it are
   * applied: an action added or renamed earlier in the batch exists.
   *
   * @return one check per edit, in the order given
   */
  public static List<EditCheck> check(
      WorkflowMeta workflowMeta, List<WorkflowEdit> edits, IHopMetadataProvider metadataProvider) {
    List<EditCheck> results = new ArrayList<>();
    if (edits == null) {
      return results;
    }
    if (workflowMeta == null) {
      for (int i = 0; i < edits.size(); i++) {
        results.add(EditCheck.blocked(message("WorkflowEditor.NoWorkflow")));
      }
      return results;
    }
    Set<String> reservedNames = new HashSet<>();
    Set<String> deletedHops = new HashSet<>();
    for (WorkflowEdit edit : edits) {
      if (edit instanceof DeleteHop delete) {
        deletedHops.add(hopKey(delete.from(), delete.to()));
      }
    }
    for (WorkflowEdit edit : edits) {
      results.add(checkOne(workflowMeta, edit, reservedNames, deletedHops));
    }
    return results;
  }

  private static EditCheck checkOne(
      WorkflowMeta workflowMeta,
      WorkflowEdit edit,
      Set<String> reservedNames,
      Set<String> deletedHops) {
    return switch (edit) {
      case AddAction add -> checkAddAction(workflowMeta, add, reservedNames);
      case DeleteAction delete -> checkExisting(workflowMeta, delete.name());
      case RenameAction rename -> checkRenameAction(workflowMeta, rename, reservedNames);
      case ConfigureAction configure ->
          checkConfigureAction(workflowMeta, configure, reservedNames);
      case ReplaceAction replace -> checkReplaceAction(workflowMeta, replace);
      case SetActionLocation move -> checkExisting(workflowMeta, move.name());
      case AddHop add -> checkAddHop(workflowMeta, add, reservedNames);
      case DeleteHop delete -> checkExistingHop(workflowMeta, delete.from(), delete.to(), Set.of());
      case ChangeHop change ->
          checkExistingHop(workflowMeta, change.from(), change.to(), deletedHops);
      case AddNote note ->
          Utils.isEmpty(note.text())
              ? EditCheck.blocked(message("WorkflowEditor.NoteTextRequired"))
              : EditCheck.ok();
      case null -> EditCheck.blocked(message("WorkflowEditor.NoEdit"));
    };
  }

  private static EditCheck checkAddAction(
      WorkflowMeta workflowMeta, AddAction add, Set<String> reservedNames) {
    if (Utils.isEmpty(add.pluginId())) {
      return EditCheck.blocked(message("WorkflowEditor.PluginIdRequired"));
    }
    if (Utils.isEmpty(add.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (!isKnownPlugin(add.pluginId())) {
      return EditCheck.blocked(message("WorkflowEditor.UnknownPlugin", add.pluginId()));
    }
    if (workflowMeta.findAction(add.name()) != null || reservedNames.contains(add.name().trim())) {
      return EditCheck.blocked(message("WorkflowEditor.NameExists", add.name()));
    }
    reservedNames.add(add.name().trim());
    return EditCheck.ok();
  }

  private static EditCheck checkConfigureAction(
      WorkflowMeta workflowMeta, ConfigureAction configure, Set<String> reservedNames) {
    if (Utils.isEmpty(configure.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    // An action added earlier in the same batch exists by the time this one is applied.
    if (workflowMeta.findAction(configure.name()) == null
        && !reservedNames.contains(configure.name().trim())) {
      return EditCheck.blocked(message("WorkflowEditor.ActionNotFound", configure.name()));
    }
    if (configure.properties() == null || configure.properties().isEmpty()) {
      return EditCheck.blocked(message("WorkflowEditor.NoProperties"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkExisting(WorkflowMeta workflowMeta, String name) {
    if (Utils.isEmpty(name)) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (workflowMeta.findAction(name) == null) {
      return EditCheck.blocked(message("WorkflowEditor.ActionNotFound", name));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkRenameAction(
      WorkflowMeta workflowMeta, RenameAction rename, Set<String> reservedNames) {
    if (Utils.isEmpty(rename.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (Utils.isEmpty(rename.newName())) {
      return EditCheck.blocked(message("WorkflowEditor.NewNameRequired"));
    }
    EditCheck existing = checkExisting(workflowMeta, rename.name());
    if (existing.blocked()) {
      return existing;
    }
    if (!rename.name().trim().equals(rename.newName().trim())
        && (workflowMeta.findAction(rename.newName()) != null
            || reservedNames.contains(rename.newName().trim()))) {
      return EditCheck.blocked(message("WorkflowEditor.NameExists", rename.newName()));
    }
    reservedNames.add(rename.newName().trim());
    return EditCheck.ok();
  }

  private static EditCheck checkAddHop(
      WorkflowMeta workflowMeta, AddHop add, Set<String> reservedNames) {
    String fromName = add.from();
    String toName = add.to();
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndsRequired"));
    }
    if (!actionExists(workflowMeta, fromName, reservedNames)) {
      return EditCheck.blocked(message("WorkflowEditor.FromActionNotFound", fromName));
    }
    if (!actionExists(workflowMeta, toName, reservedNames)) {
      return EditCheck.blocked(message("WorkflowEditor.ToActionNotFound", toName));
    }
    if (fromName.trim().equals(toName.trim())) {
      return EditCheck.blocked(message("WorkflowEditor.HopToItself"));
    }
    ActionMeta from = workflowMeta.findAction(fromName);
    ActionMeta to = workflowMeta.findAction(toName);
    if (from != null && to != null && workflowMeta.findWorkflowHop(from, to, true) != null) {
      return EditCheck.warning(message("WorkflowEditor.HopExists"));
    }
    return EditCheck.ok();
  }

  /** A hop between two actions of the workflow that the batch does not delete. */
  private static EditCheck checkExistingHop(
      WorkflowMeta workflowMeta, String fromName, String toName, Set<String> deletedHops) {
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndsRequired"));
    }
    ActionMeta from = workflowMeta.findAction(fromName);
    ActionMeta to = workflowMeta.findAction(toName);
    if (from == null || to == null) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndpointsNotFound"));
    }
    if (workflowMeta.findWorkflowHop(from, to, true) == null
        || deletedHops.contains(hopKey(fromName, toName))) {
      return EditCheck.blocked(message("WorkflowEditor.NoSuchHop"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkReplaceAction(WorkflowMeta workflowMeta, ReplaceAction replace) {
    EditCheck existingCheck = checkExisting(workflowMeta, replace.name());
    if (existingCheck.blocked()) {
      return existingCheck;
    }
    ActionMeta existing = workflowMeta.findAction(replace.name());
    if (Utils.isEmpty(replace.actionXml())) {
      return EditCheck.blocked(message("WorkflowEditor.XmlRequired"));
    }
    Node node;
    try {
      node = actionNode(replace.actionXml());
    } catch (HopException e) {
      return EditCheck.blocked(message("WorkflowEditor.BadActionXml"));
    }
    String pluginId = XmlHandler.getTagValue(node, "type");
    if (!Utils.isEmpty(pluginId) && !isKnownPlugin(pluginId)) {
      return EditCheck.blocked(message("WorkflowEditor.UnknownPlugin", pluginId));
    }
    String existingId = existing.getAction() != null ? existing.getAction().getPluginId() : "";
    if (!Utils.isEmpty(pluginId) && !Utils.isEmpty(existingId) && !existingId.equals(pluginId)) {
      return EditCheck.blocked(message("WorkflowEditor.PluginIdMismatch", pluginId, existingId));
    }
    return EditCheck.warning(message("WorkflowEditor.ReplaceConfiguration", replace.name()));
  }

  private static boolean actionExists(
      WorkflowMeta workflowMeta, String name, Set<String> reservedNames) {
    return workflowMeta.findAction(name) != null || reservedNames.contains(name.trim());
  }

  private static boolean isKnownPlugin(String pluginId) {
    return PluginRegistry.getInstance().findPluginWithId(ActionPluginType.class, pluginId) != null;
  }

  private static String hopKey(String fromName, String toName) {
    return (fromName == null ? "" : fromName.trim()) + "->" + (toName == null ? "" : toName.trim());
  }

  // ---------------------------------------------------------------------------------------------
  // Apply
  // ---------------------------------------------------------------------------------------------

  /** Apply a batch without recording undo. */
  public static void apply(
      WorkflowMeta workflowMeta,
      List<WorkflowEdit> edits,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    apply(workflowMeta, edits, metadataProvider, variables, IEditUndoListener.NONE);
  }

  /**
   * Apply a batch, all or nothing. When an edit fails, the workflow is put back as it was and an
   * exception says which edit failed.
   *
   * @param metadataProvider resolves metadata an action refers to; null for the workflow's own
   * @param variables to read and copy the workflow with; null for a default set
   * @param undo hears every change, chained so the batch is undone in one step
   */
  public static void apply(
      WorkflowMeta workflowMeta,
      List<WorkflowEdit> edits,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      IEditUndoListener undo)
      throws HopException {
    if (workflowMeta == null) {
      throw new HopException(message("WorkflowEditor.NoWorkflow"));
    }
    if (edits == null || edits.isEmpty()) {
      return;
    }
    List<WorkflowEdit> ordered = inApplyOrder(edits);
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : workflowMeta.getMetadataProvider();
    IVariables vars = variables != null ? variables : Variables.getADefaultVariableSpace();
    IEditUndoListener listener = undo != null ? undo : IEditUndoListener.NONE;
    // The workflow as it is now is kept to put back when an edit fails half way; without it
    // nothing is applied.
    String before;
    try {
      before = workflowMeta.getXml(vars);
    } catch (Exception e) {
      throw new HopException(message("WorkflowEditor.CannotCopy"), e);
    }
    // A run on a copy finds most failures before the workflow is touched. The copy can fail where
    // the workflow itself is fine (a plugin that cannot load its XML); the rollback below still
    // covers that case.
    WorkflowMeta copy = copy(before, provider, vars);
    if (copy != null) {
      for (WorkflowEdit edit : ordered) {
        applyOne(copy, edit, IEditUndoListener.NONE, false, provider, vars);
      }
    }
    applyOrRestore(workflowMeta, before, ordered, listener, provider, vars);
  }

  /**
   * Apply a batch to a copy of the workflow and return the copy as XML. The workflow itself is left
   * alone.
   */
  public static String dryRun(
      WorkflowMeta workflowMeta,
      List<WorkflowEdit> edits,
      IHopMetadataProvider metadataProvider,
      IVariables variables)
      throws HopException {
    if (workflowMeta == null) {
      throw new HopException(message("WorkflowEditor.NoWorkflow"));
    }
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : workflowMeta.getMetadataProvider();
    IVariables vars = variables != null ? variables : Variables.getADefaultVariableSpace();
    WorkflowMeta copy = copy(workflowMeta, provider, vars);
    if (copy == null) {
      throw new HopException(message("WorkflowEditor.CannotCopy"));
    }
    if (edits != null) {
      for (WorkflowEdit edit : inApplyOrder(edits)) {
        applyOne(copy, edit, IEditUndoListener.NONE, false, provider, vars);
      }
    }
    return copy.getXml(vars);
  }

  /** A copy through XML, or null when the workflow cannot be copied. */
  public static WorkflowMeta copy(
      WorkflowMeta workflowMeta, IHopMetadataProvider provider, IVariables variables) {
    try {
      return copy(workflowMeta.getXml(variables), provider, variables);
    } catch (Exception e) {
      return null;
    }
  }

  private static WorkflowMeta copy(
      String xml, IHopMetadataProvider provider, IVariables variables) {
    try {
      Document document = XmlHandler.loadXmlString(xml);
      return new WorkflowMeta(
          XmlHandler.getSubNode(document, WorkflowMeta.XML_TAG), provider, variables);
    } catch (Exception e) {
      return null;
    }
  }

  /** The edits in the order they are applied: hop deletes first, the rest in the order given. */
  public static List<WorkflowEdit> inApplyOrder(List<WorkflowEdit> edits) {
    List<WorkflowEdit> ordered = new ArrayList<>();
    List<WorkflowEdit> rest = new ArrayList<>();
    for (WorkflowEdit edit : edits) {
      if (edit instanceof DeleteHop) {
        ordered.add(edit);
      } else {
        rest.add(edit);
      }
    }
    ordered.addAll(rest);
    return ordered;
  }

  static void applyOrRestore(
      WorkflowMeta workflowMeta,
      String before,
      List<WorkflowEdit> edits,
      IEditUndoListener undo,
      IHopMetadataProvider provider,
      IVariables variables)
      throws HopException {
    boolean changedBefore = workflowMeta.hasChanged();
    int applied = 0;
    try {
      for (int i = 0; i < edits.size(); i++) {
        applyOne(workflowMeta, edits.get(i), undo, i < edits.size() - 1, provider, variables);
        applied++;
      }
    } catch (Exception e) {
      // The failing edit may have changed the workflow before it failed, so put it back even when
      // it was the first.
      HopException failure = new HopException(message("WorkflowEditor.RolledBack", applied + 1), e);
      try {
        restore(workflowMeta, before, provider, changedBefore);
        undo.restored();
      } catch (Exception restoreError) {
        failure.addSuppressed(restoreError);
      }
      throw failure;
    }
  }

  private static void restore(
      WorkflowMeta workflowMeta, String xml, IHopMetadataProvider provider, boolean changedBefore)
      throws HopException {
    Document document = XmlHandler.loadXmlString(xml);
    workflowMeta.restoreContentFromXml(
        XmlHandler.getSubNode(document, WorkflowMeta.XML_TAG),
        workflowMeta.getFilename(),
        provider);
    // Restoring the content clears the changed flag: put back the one it had, so unsaved edits
    // from before the batch still ask to be saved.
    if (changedBefore) {
      workflowMeta.setChanged();
    } else {
      workflowMeta.clearChanged();
    }
  }

  private static void applyOne(
      WorkflowMeta workflowMeta,
      WorkflowEdit edit,
      IEditUndoListener undo,
      boolean chain,
      IHopMetadataProvider provider,
      IVariables variables)
      throws HopException {
    switch (edit) {
      case AddAction add -> addAction(workflowMeta, add, undo, chain);
      case DeleteAction delete -> deleteAction(workflowMeta, delete, undo, chain);
      case RenameAction rename -> renameAction(workflowMeta, rename, undo, chain);
      case ConfigureAction configure -> configureAction(workflowMeta, configure, undo, chain);
      case ReplaceAction replace ->
          replaceAction(workflowMeta, replace, undo, chain, provider, variables);
      case SetActionLocation move -> setActionLocation(workflowMeta, move, undo, chain);
      case AddHop add -> addHop(workflowMeta, add, undo, chain);
      case DeleteHop delete -> deleteHop(workflowMeta, delete, undo, chain);
      case ChangeHop change -> changeHop(workflowMeta, change, undo, chain);
      case AddNote note -> addNote(workflowMeta, note, undo, chain);
      case null -> throw new HopException(message("WorkflowEditor.NoEdit"));
    }
  }

  private static void addAction(
      WorkflowMeta workflowMeta, AddAction add, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta actionMeta = newActionMeta(add.pluginId(), add.name());
    if (actionMeta.getAction() != null) {
      MetadataPropertySetter.set(actionMeta.getAction(), add.properties());
    }
    actionMeta.setLocation(new Point(add.x(), add.y()));
    workflowMeta.addAction(actionMeta);
    undo.added(
        new ActionMeta[] {actionMeta}, new int[] {workflowMeta.indexOfAction(actionMeta)}, chain);
  }

  private static void configureAction(
      WorkflowMeta workflowMeta, ConfigureAction configure, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta existing = requireAction(workflowMeta, configure.name());
    if (existing.getAction() == null) {
      throw new HopException(message("WorkflowEditor.NoMetadata", existing.getName()));
    }
    ActionMeta before = (ActionMeta) existing.clone();
    MetadataPropertySetter.set(existing.getAction(), configure.properties());
    undo.changed(
        new ActionMeta[] {before},
        new ActionMeta[] {existing},
        new int[] {workflowMeta.indexOfAction(existing)},
        chain);
    workflowMeta.setChanged();
  }

  private static void deleteAction(
      WorkflowMeta workflowMeta, DeleteAction delete, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta action = requireAction(workflowMeta, delete.name());
    List<WorkflowHopMeta> hopsToRemove = new ArrayList<>();
    for (int i = 0; i < workflowMeta.nrWorkflowHops(); i++) {
      WorkflowHopMeta hop = workflowMeta.getWorkflowHop(i);
      if ((hop.getFromAction() != null && hop.getFromAction().equals(action))
          || (hop.getToAction() != null && hop.getToAction().equals(action))) {
        hopsToRemove.add(hop);
      }
    }
    for (WorkflowHopMeta hop : hopsToRemove) {
      int hopIndex = workflowMeta.indexOfWorkflowHop(hop);
      undo.deleted(new WorkflowHopMeta[] {hop}, new int[] {hopIndex}, chain);
      workflowMeta.removeWorkflowHop(hop);
    }
    int actionIndex = workflowMeta.indexOfAction(action);
    undo.deleted(new ActionMeta[] {action}, new int[] {actionIndex}, chain);
    workflowMeta.removeAction(actionIndex);
  }

  private static void renameAction(
      WorkflowMeta workflowMeta, RenameAction rename, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta action = requireAction(workflowMeta, rename.name());
    ActionMeta before = (ActionMeta) action.clone();
    action.setName(rename.newName());
    undo.changed(
        new ActionMeta[] {before},
        new ActionMeta[] {action},
        new int[] {workflowMeta.indexOfAction(action)},
        chain);
    workflowMeta.setChanged();
  }

  private static void addHop(
      WorkflowMeta workflowMeta, AddHop add, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta from = requireAction(workflowMeta, add.from());
    ActionMeta to = requireAction(workflowMeta, add.to());
    WorkflowHopMeta hop = new WorkflowHopMeta(from, to);
    hop.setEnabled(add.enabled());
    hop.setUnconditional(add.unconditional());
    hop.setEvaluation(add.evaluation());
    workflowMeta.addWorkflowHop(hop);
    undo.added(
        new WorkflowHopMeta[] {hop}, new int[] {workflowMeta.indexOfWorkflowHop(hop)}, chain);
  }

  private static void deleteHop(
      WorkflowMeta workflowMeta, DeleteHop delete, IEditUndoListener undo, boolean chain)
      throws HopException {
    WorkflowHopMeta hop = requireHop(workflowMeta, delete.from(), delete.to());
    int hopIndex = workflowMeta.indexOfWorkflowHop(hop);
    undo.deleted(new WorkflowHopMeta[] {hop}, new int[] {hopIndex}, chain);
    workflowMeta.removeWorkflowHop(hop);
  }

  private static void changeHop(
      WorkflowMeta workflowMeta, ChangeHop change, IEditUndoListener undo, boolean chain)
      throws HopException {
    WorkflowHopMeta hop = requireHop(workflowMeta, change.from(), change.to());
    WorkflowHopMeta before = (WorkflowHopMeta) hop.clone();
    if (change.enabled() != null) {
      hop.setEnabled(change.enabled());
    }
    if (change.evaluation() != null) {
      hop.setEvaluation(change.evaluation());
    }
    if (change.unconditional() != null) {
      hop.setUnconditional(change.unconditional());
    }
    undo.changed(
        new WorkflowHopMeta[] {before},
        new WorkflowHopMeta[] {hop},
        new int[] {workflowMeta.indexOfWorkflowHop(hop)},
        chain);
    workflowMeta.setChanged();
  }

  private static void setActionLocation(
      WorkflowMeta workflowMeta, SetActionLocation move, IEditUndoListener undo, boolean chain)
      throws HopException {
    ActionMeta action = requireAction(workflowMeta, move.name());
    Point previous = new Point(action.getLocation().x, action.getLocation().y);
    action.setLocation(new Point(move.x(), move.y()));
    undo.moved(
        new ActionMeta[] {action},
        new int[] {workflowMeta.indexOfAction(action)},
        new Point[] {previous},
        new Point[] {action.getLocation()},
        chain);
    workflowMeta.setChanged();
  }

  private static void replaceAction(
      WorkflowMeta workflowMeta,
      ReplaceAction replace,
      IEditUndoListener undo,
      boolean chain,
      IHopMetadataProvider provider,
      IVariables variables)
      throws HopException {
    ActionMeta existing = requireAction(workflowMeta, replace.name());
    ActionMeta parsed = parseAction(replace.actionXml(), provider, variables);
    ActionMeta before = (ActionMeta) existing.clone();
    Point location =
        existing.getLocation() == null
            ? null
            : new Point(existing.getLocation().x, existing.getLocation().y);
    String name = existing.getName();
    existing.replaceMeta(parsed);
    existing.setName(name);
    if (location != null) {
      existing.setLocation(location);
    }
    undo.changed(
        new ActionMeta[] {before},
        new ActionMeta[] {existing},
        new int[] {workflowMeta.indexOfAction(existing)},
        chain);
    workflowMeta.setChanged();
  }

  private static void addNote(
      WorkflowMeta workflowMeta, AddNote add, IEditUndoListener undo, boolean chain) {
    NotePadMeta note = new NotePadMeta();
    note.setNote(add.text().trim());
    note.setLocation(new Point(add.x(), add.y()));
    if (add.width() != null) {
      note.setWidth(add.width());
    }
    if (add.height() != null) {
      note.setHeight(add.height());
    }
    workflowMeta.addNote(note);
    undo.added(new NotePadMeta[] {note}, new int[] {workflowMeta.indexOfNote(note)}, chain);
  }

  private static ActionMeta requireAction(WorkflowMeta workflowMeta, String name)
      throws HopException {
    ActionMeta action = workflowMeta.findAction(name);
    if (action == null) {
      throw new HopException(message("WorkflowEditor.ActionNotFound", name));
    }
    return action;
  }

  private static WorkflowHopMeta requireHop(WorkflowMeta workflowMeta, String from, String to)
      throws HopException {
    ActionMeta fromAction = requireAction(workflowMeta, from);
    ActionMeta toAction = requireAction(workflowMeta, to);
    WorkflowHopMeta hop = workflowMeta.findWorkflowHop(fromAction, toAction, true);
    if (hop == null) {
      throw new HopException(
          message("WorkflowEditor.HopNotFound", fromAction.getName(), toAction.getName()));
    }
    return hop;
  }

  // ---------------------------------------------------------------------------------------------
  // Action plugins and XML
  // ---------------------------------------------------------------------------------------------

  /** A new action of this plugin, named. */
  public static ActionMeta newActionMeta(String pluginId, String name) throws HopException {
    try {
      IAction action =
          PluginRegistry.getInstance().loadClass(ActionPluginType.class, pluginId, IAction.class);
      ActionMeta actionMeta = new ActionMeta(action);
      actionMeta.setName(name);
      return actionMeta;
    } catch (Exception e) {
      throw new HopException(message("WorkflowEditor.CannotLoad", pluginId), e);
    }
  }

  /** The action an {@code <action>} element describes. */
  public static ActionMeta parseAction(
      String actionXml, IHopMetadataProvider provider, IVariables variables) throws HopException {
    Node node = actionNode(actionXml);
    try {
      return new ActionMeta(node, provider, variables);
    } catch (Exception e) {
      throw new HopException(message("WorkflowEditor.BadActionXml"), e);
    }
  }

  private static Node actionNode(String actionXml) throws HopException {
    Node node;
    try {
      Document document = XmlHandler.loadXmlString(actionXml);
      node = XmlHandler.getSubNode(document, ActionMeta.XML_TAG);
    } catch (Exception e) {
      throw new HopException(message("WorkflowEditor.BadActionXml"), e);
    }
    if (node == null) {
      throw new HopException(message("WorkflowEditor.BadActionXml"));
    }
    return node;
  }

  private static String message(String key, Object... parameters) {
    return BaseMessages.getString(PKG, key, parameters);
  }
}
