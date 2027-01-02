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
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.EditUndoRecorder;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.edit.ParameterDefinitions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.layout.LayeredGraphLayout;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.WorkflowMetaLayout;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.edit.WorkflowEdit.AddAction;
import org.apache.hop.workflow.edit.WorkflowEdit.AddHop;
import org.apache.hop.workflow.edit.WorkflowEdit.AddNote;
import org.apache.hop.workflow.edit.WorkflowEdit.ArrangeActions;
import org.apache.hop.workflow.edit.WorkflowEdit.ChangeHop;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ConfigureWorkflow;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteAction;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteHop;
import org.apache.hop.workflow.edit.WorkflowEdit.DeleteParameter;
import org.apache.hop.workflow.edit.WorkflowEdit.RenameAction;
import org.apache.hop.workflow.edit.WorkflowEdit.ReplaceAction;
import org.apache.hop.workflow.edit.WorkflowEdit.SetActionLocation;
import org.apache.hop.workflow.edit.WorkflowEdit.SetParameter;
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

  /** Whether the actions after an action run side by side: its key in the action element. */
  private static final String PARALLEL = "parallel";

  /** The properties of a workflow that an edit sets: Hop keeps the others, such as the dates. */
  private static final List<String> WORKFLOW_KEYS =
      List.of("description", "extended_description", "workflow_version");

  private WorkflowEditor() {}

  // ---------------------------------------------------------------------------------------------
  // Settings
  // ---------------------------------------------------------------------------------------------

  /**
   * The settings every action has next to the properties of its plugin: {@link AddAction} and
   * {@link ConfigureAction} set them with those properties.
   */
  public static List<Settable> actionSettings() {
    return List.of(
        new Settable(
            PARALLEL,
            boolean.class,
            false,
            null,
            null,
            null,
            message("WorkflowEditor.Setting." + PARALLEL),
            null,
            HopMetadataPropertyType.NONE));
  }

  /** The properties {@link ConfigureWorkflow} sets. */
  public static List<Settable> workflowSettings() {
    return WORKFLOW_KEYS.stream().map(key -> new Settable(key, String.class, false)).toList();
  }

  // ---------------------------------------------------------------------------------------------
  // Check
  // ---------------------------------------------------------------------------------------------

  /**
   * Check every edit of a batch against the workflow as it will be when the edits applied before it
   * are: an action added or renamed earlier exists under its new name, one deleted or renamed
   * earlier no longer exists under its old name, and a hop deleted earlier is gone. The edits are
   * checked in the order {@link #apply} applies them (hop deletes first).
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
    BatchState state = BatchState.of(workflowMeta);
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : workflowMeta.getMetadataProvider();
    EditCheck[] checks = new EditCheck[edits.size()];
    for (int index : applyOrder(edits)) {
      checks[index] = checkOne(state, edits.get(index), provider);
    }
    results.addAll(Arrays.asList(checks));
    return results;
  }

  /** Check one edit and, when it is not blocked, apply it to the state. */
  private static EditCheck checkOne(
      BatchState state, WorkflowEdit edit, IHopMetadataProvider provider) {
    return switch (edit) {
      case AddAction add -> checkAddAction(state, add, provider);
      case DeleteAction delete -> checkDeleteAction(state, delete);
      case RenameAction rename -> checkRenameAction(state, rename);
      case ConfigureAction configure -> checkConfigureAction(state, configure, provider);
      case ReplaceAction replace -> checkReplaceAction(state, replace);
      case SetActionLocation move -> checkExisting(state, move.name());
      case ArrangeActions arrange -> checkArrangeActions(state, arrange);
      case AddHop add -> checkAddHop(state, add);
      case DeleteHop delete -> checkDeleteHop(state, delete);
      case ChangeHop change -> checkExistingHop(state, change.from(), change.to());
      case ConfigureWorkflow configure -> checkConfigureWorkflow(configure);
      case SetParameter set -> checkSetParameter(state, set);
      case DeleteParameter delete -> checkDeleteParameter(state, delete);
      case AddNote note ->
          Utils.isEmpty(note.text())
              ? EditCheck.blocked(message("WorkflowEditor.NoteTextRequired"))
              : EditCheck.ok();
      case null -> EditCheck.blocked(message("WorkflowEditor.NoEdit"));
    };
  }

  private static EditCheck checkAddAction(
      BatchState state, AddAction add, IHopMetadataProvider provider) {
    if (Utils.isEmpty(add.pluginId())) {
      return EditCheck.blocked(message("WorkflowEditor.PluginIdRequired"));
    }
    if (Utils.isEmpty(add.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (!isKnownPlugin(add.pluginId())) {
      return EditCheck.blocked(message("WorkflowEditor.UnknownPlugin", add.pluginId()));
    }
    if (state.exists(add.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameExists", add.name()));
    }
    if (!Utils.isEmpty(add.actionXml())) {
      EditCheck xml = checkActionXml(add.actionXml(), add.pluginId());
      if (xml.blocked()) {
        return xml;
      }
    }
    EditCheck properties = checkProperties(add.pluginId(), add.name(), add.properties(), provider);
    if (properties.blocked()) {
      return properties;
    }
    state.addAction(add.name(), add.pluginId());
    return properties;
  }

  private static EditCheck checkDeleteAction(BatchState state, DeleteAction delete) {
    EditCheck existing = checkExisting(state, delete.name());
    if (!existing.blocked()) {
      state.removeAction(delete.name());
    }
    return existing;
  }

  private static EditCheck checkConfigureAction(
      BatchState state, ConfigureAction configure, IHopMetadataProvider provider) {
    EditCheck existing = checkExisting(state, configure.name());
    if (existing.blocked()) {
      return existing;
    }
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      return EditCheck.blocked(message("WorkflowEditor.NoProperties"));
    }
    return checkProperties(
        state.pluginId(configure.name()), configure.name(), configure.properties(), provider);
  }

  /** The XML of an added action: an {@code <action>} element of a known plugin, the one added. */
  private static EditCheck checkActionXml(String actionXml, String pluginId) {
    Node node;
    try {
      node = actionNode(actionXml);
    } catch (HopException e) {
      return EditCheck.blocked(message("WorkflowEditor.BadActionXml"));
    }
    String xmlPluginId = XmlHandler.getTagValue(node, "type");
    if (!Utils.isEmpty(xmlPluginId) && !isKnownPlugin(xmlPluginId)) {
      return EditCheck.blocked(message("WorkflowEditor.UnknownPlugin", xmlPluginId));
    }
    if (!Utils.isEmpty(xmlPluginId) && !xmlPluginId.equals(pluginId)) {
      return EditCheck.blocked(message("WorkflowEditor.XmlOfOtherPlugin", xmlPluginId, pluginId));
    }
    return EditCheck.ok();
  }

  /**
   * Try the properties on a new action of the plugin: keys that can't be set give a warning, and
   * when none of them can, the edit is blocked, as {@link #apply} would fail it.
   */
  private static EditCheck checkProperties(
      String pluginId, String name, Map<String, String> properties, IHopMetadataProvider provider) {
    List<String> keys = MetadataPropertySetter.keysWithValue(properties);
    if (keys.isEmpty() || Utils.isEmpty(pluginId)) {
      return EditCheck.ok();
    }
    ActionMeta actionMeta;
    try {
      actionMeta = newActionMeta(pluginId, name);
    } catch (HopException e) {
      // A plugin that can't be loaded here is reported when the edit is applied.
      return EditCheck.ok();
    }
    if (actionMeta.getAction() == null) {
      return EditCheck.ok();
    }
    List<String> notSet;
    try {
      notSet = setAll(actionMeta, properties, provider);
    } catch (HopException e) {
      String reason = e.getMessage() == null ? "" : e.getMessage().trim();
      return EditCheck.blocked(message("WorkflowEditor.CannotSetProperties", reason));
    }
    if (notSet.isEmpty()) {
      return EditCheck.ok();
    }
    if (notSet.size() == keys.size()) {
      return EditCheck.blocked(
          message("WorkflowEditor.NoPropertySet", name, String.join(", ", notSet)));
    }
    return EditCheck.warning(message("WorkflowEditor.PropertiesNotSet", String.join(", ", notSet)));
  }

  private static EditCheck checkConfigureWorkflow(ConfigureWorkflow configure) {
    List<String> keys = MetadataPropertySetter.keysWithValue(configure.properties());
    if (keys.isEmpty()) {
      return EditCheck.blocked(message("WorkflowEditor.NoProperties"));
    }
    List<String> unknown = keys.stream().filter(key -> !isWorkflowKey(key)).toList();
    if (unknown.size() == keys.size()) {
      return EditCheck.blocked(noSettingSet(unknown));
    }
    return unknown.isEmpty()
        ? EditCheck.ok()
        : EditCheck.warning(message("WorkflowEditor.PropertiesNotSet", String.join(", ", unknown)));
  }

  private static EditCheck checkSetParameter(BatchState state, SetParameter set) {
    if (Utils.isEmpty(trim(set.name()))) {
      return EditCheck.blocked(message("WorkflowEditor.ParameterNameRequired"));
    }
    state.parameters.add(trim(set.name()));
    return EditCheck.ok();
  }

  private static EditCheck checkDeleteParameter(BatchState state, DeleteParameter delete) {
    if (Utils.isEmpty(trim(delete.name()))) {
      return EditCheck.blocked(message("WorkflowEditor.ParameterNameRequired"));
    }
    return state.parameters.remove(trim(delete.name()))
        ? EditCheck.ok()
        : EditCheck.blocked(message("WorkflowEditor.ParameterNotFound", delete.name()));
  }

  private static EditCheck checkExisting(BatchState state, String name) {
    if (Utils.isEmpty(name)) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (!state.exists(name)) {
      return EditCheck.blocked(message("WorkflowEditor.ActionNotFound", name));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkArrangeActions(BatchState state, ArrangeActions arrange) {
    for (String name : arrange.names()) {
      EditCheck existing = checkExisting(state, name);
      if (existing.blocked()) {
        return existing;
      }
    }
    return EditCheck.ok();
  }

  private static EditCheck checkRenameAction(BatchState state, RenameAction rename) {
    if (Utils.isEmpty(rename.name())) {
      return EditCheck.blocked(message("WorkflowEditor.NameRequired"));
    }
    if (Utils.isEmpty(rename.newName())) {
      return EditCheck.blocked(message("WorkflowEditor.NewNameRequired"));
    }
    EditCheck existing = checkExisting(state, rename.name());
    if (existing.blocked()) {
      return existing;
    }
    // Hop matches names ignoring case: a rename that only changes the case keeps the name free.
    if (!trim(rename.name()).equalsIgnoreCase(trim(rename.newName()))
        && state.exists(rename.newName())) {
      return EditCheck.blocked(message("WorkflowEditor.NameExists", rename.newName()));
    }
    state.renameAction(rename.name(), rename.newName());
    return EditCheck.ok();
  }

  private static EditCheck checkAddHop(BatchState state, AddHop add) {
    String fromName = add.from();
    String toName = add.to();
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndsRequired"));
    }
    if (!state.exists(fromName)) {
      return EditCheck.blocked(message("WorkflowEditor.FromActionNotFound", fromName));
    }
    if (!state.exists(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.ToActionNotFound", toName));
    }
    if (trim(fromName).equalsIgnoreCase(trim(toName))) {
      return EditCheck.blocked(message("WorkflowEditor.HopToItself"));
    }
    boolean exists = state.findHop(fromName, toName) != null;
    state.addHop(fromName, toName);
    return exists ? EditCheck.warning(message("WorkflowEditor.HopExists")) : EditCheck.ok();
  }

  private static EditCheck checkDeleteHop(BatchState state, DeleteHop delete) {
    EditCheck existing = checkExistingHop(state, delete.from(), delete.to());
    if (!existing.blocked()) {
      state.removeHop(state.findHop(delete.from(), delete.to()));
    }
    return existing;
  }

  /** A hop between two actions, as the workflow is by then. */
  private static EditCheck checkExistingHop(BatchState state, String fromName, String toName) {
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndsRequired"));
    }
    if (!state.exists(fromName) || !state.exists(toName)) {
      return EditCheck.blocked(message("WorkflowEditor.HopEndpointsNotFound"));
    }
    if (state.findHop(fromName, toName) == null) {
      return EditCheck.blocked(message("WorkflowEditor.NoSuchHop"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkReplaceAction(BatchState state, ReplaceAction replace) {
    EditCheck existingCheck = checkExisting(state, replace.name());
    if (existingCheck.blocked()) {
      return existingCheck;
    }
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
    String existingId = state.pluginId(replace.name());
    if (!Utils.isEmpty(pluginId) && !Utils.isEmpty(existingId) && !existingId.equals(pluginId)) {
      return EditCheck.blocked(message("WorkflowEditor.PluginIdMismatch", pluginId, existingId));
    }
    return EditCheck.warning(message("WorkflowEditor.ReplaceConfiguration", replace.name()));
  }

  private static boolean isKnownPlugin(String pluginId) {
    return PluginRegistry.getInstance().findPluginWithId(ActionPluginType.class, pluginId) != null;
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
   * @param undo hears the changes once the whole batch has applied, chained so that one undo takes
   *     the batch back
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
      EditUndoRecorder discarded = new EditUndoRecorder();
      for (WorkflowEdit edit : ordered) {
        applyOne(copy, edit, discarded, provider, vars);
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
      EditUndoRecorder discarded = new EditUndoRecorder();
      for (WorkflowEdit edit : inApplyOrder(edits)) {
        applyOne(copy, edit, discarded, provider, vars);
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
    for (int index : applyOrder(edits)) {
      ordered.add(edits.get(index));
    }
    return ordered;
  }

  /** The positions of the edits in the order they are applied. */
  private static List<Integer> applyOrder(List<WorkflowEdit> edits) {
    List<Integer> order = new ArrayList<>();
    for (int i = 0; i < edits.size(); i++) {
      if (edits.get(i) instanceof DeleteHop) {
        order.add(i);
      }
    }
    for (int i = 0; i < edits.size(); i++) {
      if (!(edits.get(i) instanceof DeleteHop)) {
        order.add(i);
      }
    }
    return order;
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
    // The undo records are handed over once the whole batch has applied: the first starts an undo
    // step that holds the workflow as it was before the batch, and the others join it.
    EditUndoRecorder records = new EditUndoRecorder();
    int applied = 0;
    try {
      for (WorkflowEdit edit : edits) {
        applyOne(workflowMeta, edit, records, provider, variables);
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
    records.replay(undo);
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
      EditUndoRecorder undo,
      IHopMetadataProvider provider,
      IVariables variables)
      throws HopException {
    switch (edit) {
      case AddAction add -> addAction(workflowMeta, add, undo, provider, variables);
      case DeleteAction delete -> deleteAction(workflowMeta, delete, undo);
      case RenameAction rename -> renameAction(workflowMeta, rename, undo);
      case ConfigureAction configure -> configureAction(workflowMeta, configure, undo, provider);
      case ReplaceAction replace -> replaceAction(workflowMeta, replace, undo, provider, variables);
      case SetActionLocation move -> setActionLocation(workflowMeta, move, undo);
      case ArrangeActions arrange -> arrangeActions(workflowMeta, arrange, undo);
      case AddHop add -> addHop(workflowMeta, add, undo);
      case DeleteHop delete -> deleteHop(workflowMeta, delete, undo);
      case ChangeHop change -> changeHop(workflowMeta, change, undo);
      case ConfigureWorkflow configure -> configureWorkflow(workflowMeta, configure, undo);
      case SetParameter set -> setParameter(workflowMeta, set, undo);
      case DeleteParameter delete -> deleteParameter(workflowMeta, delete, undo);
      case AddNote note -> addNote(workflowMeta, note, undo);
      case null -> throw new HopException(message("WorkflowEditor.NoEdit"));
    }
  }

  private static void addAction(
      WorkflowMeta workflowMeta,
      AddAction add,
      EditUndoRecorder undo,
      IHopMetadataProvider provider,
      IVariables variables)
      throws HopException {
    ActionMeta actionMeta;
    if (!Utils.isEmpty(add.actionXml())) {
      String xmlPluginId = XmlHandler.getTagValue(actionNode(add.actionXml()), "type");
      if (!Utils.isEmpty(xmlPluginId) && !xmlPluginId.equals(add.pluginId())) {
        throw new HopException(
            message("WorkflowEditor.XmlOfOtherPlugin", xmlPluginId, add.pluginId()));
      }
      actionMeta = parseAction(add.actionXml(), provider, variables);
      actionMeta.setName(trim(add.name()));
    } else {
      actionMeta = newActionMeta(add.pluginId(), trim(add.name()));
    }
    if (actionMeta.getAction() != null) {
      setProperties(actionMeta, add.properties(), provider);
    }
    actionMeta.setLocation(new Point(add.x(), add.y()));
    workflowMeta.addAction(actionMeta);
    undo.added(new ActionMeta[] {actionMeta}, new int[] {workflowMeta.indexOfAction(actionMeta)});
  }

  private static void configureAction(
      WorkflowMeta workflowMeta,
      ConfigureAction configure,
      EditUndoRecorder undo,
      IHopMetadataProvider provider)
      throws HopException {
    ActionMeta existing = requireAction(workflowMeta, configure.name());
    if (existing.getAction() == null) {
      throw new HopException(message("WorkflowEditor.NoMetadata", existing.getName()));
    }
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      throw new HopException(message("WorkflowEditor.NoProperties"));
    }
    ActionMeta before = (ActionMeta) existing.clone();
    setProperties(existing, configure.properties(), provider);
    undo.changed(
        new ActionMeta[] {before},
        new ActionMeta[] {existing},
        new int[] {workflowMeta.indexOfAction(existing)});
    workflowMeta.setChanged();
  }

  private static void deleteAction(
      WorkflowMeta workflowMeta, DeleteAction delete, EditUndoRecorder undo) throws HopException {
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
      undo.deleted(new WorkflowHopMeta[] {hop}, new int[] {hopIndex});
      workflowMeta.removeWorkflowHop(hop);
    }
    int actionIndex = workflowMeta.indexOfAction(action);
    undo.deleted(new ActionMeta[] {action}, new int[] {actionIndex});
    workflowMeta.removeAction(actionIndex);
  }

  private static void renameAction(
      WorkflowMeta workflowMeta, RenameAction rename, EditUndoRecorder undo) throws HopException {
    ActionMeta action = requireAction(workflowMeta, rename.name());
    ActionMeta before = (ActionMeta) action.clone();
    // Hops follow the action itself, and no other action points at it by name: as in Hop GUI,
    // setting the name is all a rename takes.
    action.setName(trim(rename.newName()));
    undo.changed(
        new ActionMeta[] {before},
        new ActionMeta[] {action},
        new int[] {workflowMeta.indexOfAction(action)});
    workflowMeta.setChanged();
  }

  private static void arrangeActions(
      WorkflowMeta workflowMeta, ArrangeActions arrange, EditUndoRecorder undo)
      throws HopException {
    List<ActionMeta> actions = new ArrayList<>();
    for (String name : arrange.names()) {
      actions.add(requireAction(workflowMeta, name));
    }
    undo.arranged(
        workflowMeta.getActions(),
        workflowMeta.getNotes(),
        () -> WorkflowMetaLayout.layout(workflowMeta, new LayeredGraphLayout.Options(), actions));
    workflowMeta.setChanged();
  }

  private static void addHop(WorkflowMeta workflowMeta, AddHop add, EditUndoRecorder undo)
      throws HopException {
    ActionMeta from = requireAction(workflowMeta, add.from());
    ActionMeta to = requireAction(workflowMeta, add.to());
    WorkflowHopMeta hop = new WorkflowHopMeta(from, to);
    hop.setEnabled(add.enabled());
    hop.setUnconditional(add.unconditional());
    hop.setEvaluation(add.evaluation());
    workflowMeta.addWorkflowHop(hop);
    undo.added(new WorkflowHopMeta[] {hop}, new int[] {workflowMeta.indexOfWorkflowHop(hop)});
  }

  private static void deleteHop(WorkflowMeta workflowMeta, DeleteHop delete, EditUndoRecorder undo)
      throws HopException {
    WorkflowHopMeta hop = requireHop(workflowMeta, delete.from(), delete.to());
    int hopIndex = workflowMeta.indexOfWorkflowHop(hop);
    undo.deleted(new WorkflowHopMeta[] {hop}, new int[] {hopIndex});
    workflowMeta.removeWorkflowHop(hop);
  }

  private static void changeHop(WorkflowMeta workflowMeta, ChangeHop change, EditUndoRecorder undo)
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
        new int[] {workflowMeta.indexOfWorkflowHop(hop)});
    workflowMeta.setChanged();
  }

  private static void setActionLocation(
      WorkflowMeta workflowMeta, SetActionLocation move, EditUndoRecorder undo)
      throws HopException {
    ActionMeta action = requireAction(workflowMeta, move.name());
    Point previous = new Point(action.getLocation().x, action.getLocation().y);
    action.setLocation(new Point(move.x(), move.y()));
    undo.moved(
        new ActionMeta[] {action},
        new int[] {workflowMeta.indexOfAction(action)},
        new Point[] {previous},
        new Point[] {action.getLocation()});
    workflowMeta.setChanged();
  }

  private static void replaceAction(
      WorkflowMeta workflowMeta,
      ReplaceAction replace,
      EditUndoRecorder undo,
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
        new int[] {workflowMeta.indexOfAction(existing)});
    workflowMeta.setChanged();
  }

  private static void addNote(WorkflowMeta workflowMeta, AddNote add, EditUndoRecorder undo) {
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
    undo.added(new NotePadMeta[] {note}, new int[] {workflowMeta.indexOfNote(note)});
  }

  /**
   * Set the properties of an action. Keys that can't be set are left out; when there are properties
   * and none of them can be set, the edit fails.
   */
  private static void setProperties(
      ActionMeta action, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> keys = MetadataPropertySetter.keysWithValue(properties);
    if (keys.isEmpty()) {
      return;
    }
    List<String> notSet = setAll(action, properties, provider);
    if (notSet.size() == keys.size()) {
      throw new HopException(
          message("WorkflowEditor.NoPropertySet", action.getName(), String.join(", ", notSet)));
    }
  }

  /**
   * Set the properties of the plugin of an action, and with the keys it doesn't have the settings
   * every action has. Returns the keys that were not set.
   */
  private static List<String> setAll(
      ActionMeta action, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> notSet = new ArrayList<>();
    for (String key : MetadataPropertySetter.set(action.getAction(), properties, provider)) {
      if (PARALLEL.equalsIgnoreCase(key.trim())) {
        action.setLaunchingInParallel(bool(key, properties.get(key)));
      } else {
        notSet.add(key);
      }
    }
    return notSet;
  }

  private static boolean bool(String key, String value) throws HopException {
    return switch (value.trim().toLowerCase(Locale.ROOT)) {
      case "true", "y", "yes", "1" -> true;
      case "false", "n", "no", "0" -> false;
      default -> throw new HopException(message("WorkflowEditor.BadBoolean", key, value));
    };
  }

  private static boolean isWorkflowKey(String key) {
    return WORKFLOW_KEYS.stream().anyMatch(key.trim()::equalsIgnoreCase);
  }

  private static String noSettingSet(List<String> keys) {
    return message(
        "WorkflowEditor.NoSettingSet", String.join(", ", keys), String.join(", ", WORKFLOW_KEYS));
  }

  private static void configureWorkflow(
      WorkflowMeta workflowMeta, ConfigureWorkflow configure, EditUndoRecorder undo)
      throws HopException {
    List<String> keys = MetadataPropertySetter.keysWithValue(configure.properties());
    if (keys.isEmpty()) {
      throw new HopException(message("WorkflowEditor.NoProperties"));
    }
    Map<String, String> known = new LinkedHashMap<>();
    for (String key : keys) {
      if (isWorkflowKey(key)) {
        known.put(key.trim().toLowerCase(Locale.ROOT), configure.properties().get(key));
      }
    }
    if (known.isEmpty()) {
      throw new HopException(noSettingSet(keys));
    }
    if (known.containsKey("description")) {
      workflowMeta.setDescription(known.get("description"));
    }
    if (known.containsKey("extended_description")) {
      workflowMeta.setExtendedDescription(known.get("extended_description"));
    }
    if (known.containsKey("workflow_version")) {
      workflowMeta.setWorkflowVersion(known.get("workflow_version"));
    }
    workflowChanged(workflowMeta, undo);
  }

  private static void setParameter(
      WorkflowMeta workflowMeta, SetParameter set, EditUndoRecorder undo) throws HopException {
    if (Utils.isEmpty(trim(set.name()))) {
      throw new HopException(message("WorkflowEditor.ParameterNameRequired"));
    }
    ParameterDefinitions.set(workflowMeta, trim(set.name()), set.defaultValue(), set.description());
    workflowChanged(workflowMeta, undo);
  }

  private static void deleteParameter(
      WorkflowMeta workflowMeta, DeleteParameter delete, EditUndoRecorder undo)
      throws HopException {
    if (!ParameterDefinitions.delete(workflowMeta, trim(delete.name()))) {
      throw new HopException(message("WorkflowEditor.ParameterNotFound", delete.name()));
    }
    workflowChanged(workflowMeta, undo);
  }

  /** The workflow itself changed, none of its actions or hops. */
  private static void workflowChanged(WorkflowMeta workflowMeta, EditUndoRecorder undo) {
    undo.changed(new Object[0], new Object[0], new int[0]);
    workflowMeta.setChanged();
  }

  private static ActionMeta requireAction(WorkflowMeta workflowMeta, String name)
      throws HopException {
    ActionMeta action = workflowMeta.findAction(trim(name));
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

  /**
   * A name as the editor uses it: without leading or trailing spaces, so a name the caller pads
   * still finds the action.
   */
  private static String trim(String name) {
    return name == null ? null : name.trim();
  }

  private static String message(String key, Object... parameters) {
    return BaseMessages.getString(PKG, key, parameters);
  }

  /**
   * The actions and hops of the workflow as they are while a batch is checked: each edit that
   * passes its check is applied to it, in the order {@link #apply} applies them. Names are matched
   * ignoring case, as Hop does.
   */
  private static final class BatchState {
    /** The action names, with their plugin id. */
    private final Map<String, String> actions = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    /** The hops, as from and to names. */
    private final List<String[]> hops = new ArrayList<>();

    /** The names of the parameters, which are case-sensitive. */
    private final Set<String> parameters = new TreeSet<>();

    static BatchState of(WorkflowMeta workflowMeta) {
      BatchState state = new BatchState();
      state.parameters.addAll(Arrays.asList(workflowMeta.listParameters()));
      for (ActionMeta action : workflowMeta.getActions()) {
        if (action.getName() != null) {
          state.actions.putIfAbsent(
              action.getName(),
              action.getAction() != null ? action.getAction().getPluginId() : null);
        }
      }
      for (int i = 0; i < workflowMeta.nrWorkflowHops(); i++) {
        WorkflowHopMeta hop = workflowMeta.getWorkflowHop(i);
        if (hop.getFromAction() != null && hop.getToAction() != null) {
          state.hops.add(new String[] {hop.getFromAction().getName(), hop.getToAction().getName()});
        }
      }
      return state;
    }

    boolean exists(String name) {
      return name != null && actions.containsKey(trim(name));
    }

    String pluginId(String name) {
      return name == null ? null : actions.get(trim(name));
    }

    void addAction(String name, String pluginId) {
      actions.put(trim(name), pluginId);
    }

    /** An action is deleted with its hops. */
    void removeAction(String actionName) {
      String name = trim(actionName);
      actions.remove(name);
      hops.removeIf(hop -> hop[0].equalsIgnoreCase(name) || hop[1].equalsIgnoreCase(name));
    }

    /** A renamed action keeps its hops. */
    void renameAction(String oldActionName, String newActionName) {
      String oldName = trim(oldActionName);
      String newName = trim(newActionName);
      String pluginId = actions.remove(oldName);
      actions.put(newName, pluginId);
      for (String[] hop : hops) {
        for (int end = 0; end < 2; end++) {
          if (hop[end].equalsIgnoreCase(oldName)) {
            hop[end] = newName;
          }
        }
      }
    }

    /** The first hop from -> to, as Hop finds it; or null. */
    String[] findHop(String from, String to) {
      for (String[] hop : hops) {
        if (hop[0].equalsIgnoreCase(trim(from)) && hop[1].equalsIgnoreCase(trim(to))) {
          return hop;
        }
      }
      return null;
    }

    void addHop(String from, String to) {
      hops.add(new String[] {trim(from), trim(to)});
    }

    void removeHop(String[] hop) {
      hops.remove(hop);
    }
  }
}
