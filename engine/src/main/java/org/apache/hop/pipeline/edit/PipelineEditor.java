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

package org.apache.hop.pipeline.edit;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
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
import org.apache.hop.core.edit.MetadataPropertyKeys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.edit.ParameterDefinitions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.layout.LayeredGraphLayout;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.PipelineMetaInfo;
import org.apache.hop.pipeline.PipelineMetaLayout;
import org.apache.hop.pipeline.edit.PipelineEdit.AddHop;
import org.apache.hop.pipeline.edit.PipelineEdit.AddNote;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ArrangeTransforms;
import org.apache.hop.pipeline.edit.PipelineEdit.ChangeHop;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigurePipeline;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteHop;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteParameter;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.RenameTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ReplaceTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.SetErrorHandling;
import org.apache.hop.pipeline.edit.PipelineEdit.SetParameter;
import org.apache.hop.pipeline.edit.PipelineEdit.SetTransformLocation;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

/**
 * Checks and applies a batch of {@link PipelineEdit}s to a pipeline, without Hop GUI.
 *
 * <p>A batch is applied all or nothing: it is first applied to a copy, and when an edit still fails
 * on the pipeline itself, the pipeline is put back as it was. Hop deletes go first, because
 * deleting a transform also removes its hops, and a hop that reverses a deleted one is only valid
 * once that one is gone. {@link #check} checks the batch in the same terms.
 */
public final class PipelineEditor {

  private static final Class<?> PKG = PipelineEditor.class;

  /** The properties of a pipeline that an edit sets: Hop keeps the others, such as the dates. */
  private static final Set<String> PIPELINE_KEYS =
      Set.of(
          "description",
          "extended_description",
          "pipeline_version",
          "capture_transform_performance",
          "transform_performance_capturing_delay",
          "transform_performance_capturing_size_limit");

  /** The properties of the error handling that the edit itself sets. */
  private static final Set<String> ERROR_HANDLING_OWN_KEYS =
      Set.of("source_transform", "target_transform", "is_enabled");

  /** The properties of the error handling that say when the pipeline stops after all. */
  private static final Set<String> ERROR_LIMITS =
      Set.of("max_errors", "max_pct_errors", "min_pct_rows");

  private PipelineEditor() {}

  // ---------------------------------------------------------------------------------------------
  // Settings
  // ---------------------------------------------------------------------------------------------

  /**
   * The settings every transform has next to the properties of its plugin, such as how many copies
   * of it run: {@link AddTransform} and {@link ConfigureTransform} set them with those properties.
   */
  public static List<Settable> transformSettings() {
    return TransformSettings.keys();
  }

  /** The properties {@link ConfigurePipeline} sets. */
  public static List<Settable> pipelineSettings() {
    return MetadataPropertyKeys.of(new PipelineMetaInfo()).settable().stream()
        .filter(key -> PIPELINE_KEYS.contains(key.key()))
        .toList();
  }

  /** The properties {@link SetErrorHandling} takes. */
  public static List<Settable> errorHandlingSettings() {
    return MetadataPropertyKeys.of(new TransformErrorMeta()).settable().stream()
        .filter(key -> ERROR_HANDLING_OWN_KEYS.stream().noneMatch(own -> key.key().startsWith(own)))
        .toList();
  }

  // ---------------------------------------------------------------------------------------------
  // Check
  // ---------------------------------------------------------------------------------------------

  /**
   * Check every edit of a batch against the pipeline as it will be when the edits applied before it
   * are: a transform added or renamed earlier exists under its new name, one deleted or renamed
   * earlier no longer exists under its old name, a hop deleted earlier is gone, and an enabled hop
   * must not close a loop through the enabled hops. The edits are checked in the order {@link
   * #apply} applies them (hop deletes first).
   *
   * @return one check per edit, in the order given
   */
  public static List<EditCheck> check(
      PipelineMeta pipelineMeta, List<PipelineEdit> edits, IHopMetadataProvider metadataProvider) {
    List<EditCheck> results = new ArrayList<>();
    if (edits == null) {
      return results;
    }
    if (pipelineMeta == null) {
      for (int i = 0; i < edits.size(); i++) {
        results.add(EditCheck.blocked(message("PipelineEditor.NoPipeline")));
      }
      return results;
    }
    BatchState state = BatchState.of(pipelineMeta);
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : pipelineMeta.getMetadataProvider();
    EditCheck[] checks = new EditCheck[edits.size()];
    for (int index : applyOrder(edits)) {
      checks[index] = checkOne(state, edits.get(index), provider);
    }
    results.addAll(Arrays.asList(checks));
    return results;
  }

  /** Check one edit and, when it is not blocked, apply it to the state. */
  private static EditCheck checkOne(
      BatchState state, PipelineEdit edit, IHopMetadataProvider provider) {
    return switch (edit) {
      case AddTransform add -> checkAddTransform(state, add, provider);
      case DeleteTransform delete -> checkDeleteTransform(state, delete);
      case RenameTransform rename -> checkRenameTransform(state, rename);
      case ConfigureTransform configure -> checkConfigureTransform(state, configure, provider);
      case ReplaceTransform replace -> checkReplaceTransform(state, replace);
      case SetTransformLocation move -> checkExisting(state, move.name());
      case ArrangeTransforms arrange -> checkArrangeTransforms(state, arrange);
      case AddHop add -> checkAddHop(state, add);
      case DeleteHop delete -> checkDeleteHop(state, delete);
      case ChangeHop change -> checkChangeHop(state, change);
      case SetErrorHandling set -> checkSetErrorHandling(state, set);
      case ConfigurePipeline configure -> checkConfigurePipeline(configure);
      case SetParameter set -> checkSetParameter(state, set);
      case DeleteParameter delete -> checkDeleteParameter(state, delete);
      case AddNote note ->
          Utils.isEmpty(note.text())
              ? EditCheck.blocked(message("PipelineEditor.NoteTextRequired"))
              : EditCheck.ok();
      case null -> EditCheck.blocked(message("PipelineEditor.NoEdit"));
    };
  }

  private static EditCheck checkAddTransform(
      BatchState state, AddTransform add, IHopMetadataProvider provider) {
    if (Utils.isEmpty(add.pluginId())) {
      return EditCheck.blocked(message("PipelineEditor.PluginIdRequired"));
    }
    if (Utils.isEmpty(add.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (!isKnownPlugin(add.pluginId())) {
      return EditCheck.blocked(message("PipelineEditor.UnknownPlugin", add.pluginId()));
    }
    if (state.exists(add.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameExists", add.name()));
    }
    if (!Utils.isEmpty(add.transformXml())) {
      EditCheck xml = checkTransformXml(add.transformXml());
      if (xml.blocked()) {
        return xml;
      }
      String xmlPluginId = pluginIdOf(add.transformXml());
      if (!Utils.isEmpty(xmlPluginId) && !xmlPluginId.equals(add.pluginId())) {
        return EditCheck.blocked(
            message("PipelineEditor.XmlOfOtherPlugin", xmlPluginId, add.pluginId()));
      }
    }
    EditCheck properties = checkProperties(add.pluginId(), add.name(), add.properties(), provider);
    if (properties.blocked()) {
      return properties;
    }
    state.addTransform(add.name(), add.pluginId());
    return properties;
  }

  private static EditCheck checkDeleteTransform(BatchState state, DeleteTransform delete) {
    EditCheck existing = checkExisting(state, delete.name());
    if (!existing.blocked()) {
      state.removeTransform(delete.name());
    }
    return existing;
  }

  private static EditCheck checkConfigureTransform(
      BatchState state, ConfigureTransform configure, IHopMetadataProvider provider) {
    EditCheck existing = checkExisting(state, configure.name());
    if (existing.blocked()) {
      return existing;
    }
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      return EditCheck.blocked(message("PipelineEditor.NoProperties"));
    }
    return checkProperties(
        state.pluginId(configure.name()), configure.name(), configure.properties(), provider);
  }

  /**
   * Try the properties on a new transform of the plugin: keys that can't be set give a warning, and
   * when none of them can, the edit is blocked, as {@link #apply} would fail it.
   */
  private static EditCheck checkProperties(
      String pluginId, String name, Map<String, String> properties, IHopMetadataProvider provider) {
    List<String> keys = MetadataPropertySetter.keysWithValue(properties);
    if (keys.isEmpty() || Utils.isEmpty(pluginId)) {
      return EditCheck.ok();
    }
    TransformMeta transform;
    try {
      transform = new TransformMeta(pluginId, trim(name), loadTransformMeta(pluginId));
    } catch (HopException e) {
      // A plugin that can't be loaded here is reported when the edit is applied.
      return EditCheck.ok();
    }
    List<String> notSet;
    try {
      TransformSettings.prepareForCheck(transform, properties);
      notSet = setAll(transform, properties, provider);
    } catch (HopException e) {
      return EditCheck.blocked(message("PipelineEditor.CannotSetProperties", reason(e)));
    }
    return checkNotSet(name, keys, notSet);
  }

  /** What is told of the properties that can't be set: nothing, a warning, or that none can. */
  private static EditCheck checkNotSet(String name, List<String> keys, List<String> notSet) {
    if (notSet.isEmpty()) {
      return EditCheck.ok();
    }
    if (notSet.size() == keys.size()) {
      return EditCheck.blocked(
          message("PipelineEditor.NoPropertySet", name, String.join(", ", notSet)));
    }
    return EditCheck.warning(message("PipelineEditor.PropertiesNotSet", String.join(", ", notSet)));
  }

  private static EditCheck checkConfigurePipeline(ConfigurePipeline configure) {
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      return EditCheck.blocked(message("PipelineEditor.NoProperties"));
    }
    return checkSettings(new PipelineMetaInfo(), pipelineSettings(), configure.properties());
  }

  /**
   * Try properties of the pipeline, or of the error handling of a transform.
   *
   * @param target a new one to try them on
   * @param settings the properties there are
   */
  private static EditCheck checkSettings(
      Object target, List<Settable> settings, Map<String, String> properties) {
    try {
      List<String> notSet = setSettings(target, settings, properties);
      return notSet.isEmpty()
          ? EditCheck.ok()
          : EditCheck.warning(
              message("PipelineEditor.PropertiesNotSet", String.join(", ", notSet)));
    } catch (HopException e) {
      return EditCheck.blocked(message("PipelineEditor.CannotSetProperties", reason(e)));
    }
  }

  private static EditCheck checkSetErrorHandling(BatchState state, SetErrorHandling set) {
    EditCheck existing = checkExisting(state, set.name());
    if (existing.blocked()) {
      return existing;
    }
    if (Utils.isEmpty(set.target())) {
      return EditCheck.blocked(message("PipelineEditor.HopEndsRequired"));
    }
    if (!state.exists(set.target())) {
      return EditCheck.blocked(message("PipelineEditor.ToTransformNotFound", set.target()));
    }
    if (trim(set.name()).equalsIgnoreCase(trim(set.target()))) {
      return EditCheck.blocked(message("PipelineEditor.HopToItself"));
    }
    EditCheck properties =
        checkSettings(new TransformErrorMeta(), errorHandlingSettings(), set.properties());
    if (properties.blocked()) {
      return properties;
    }
    String badLimit = badLimit(set.properties());
    if (badLimit != null) {
      return EditCheck.blocked(badLimit);
    }
    // Whether the transform can do it depends on its settings, for some: apply looks at those
    String previous = state.errorTarget(set.name());
    boolean replaces = previous != null && !previous.equalsIgnoreCase(trim(set.target()));
    if (replaces) {
      state.removeHop(state.findHop(set.name(), previous));
    }
    BatchState.Hop hop = state.findHop(set.name(), set.target());
    if (hop == null || !hop.enabled) {
      List<String> loop = state.loop(set.name(), set.target());
      if (loop != null) {
        return EditCheck.blocked(message("PipelineEditor.HopLoop", String.join(" -> ", loop)));
      }
    }
    List<String> warnings = new ArrayList<>();
    if (replaces) {
      warnings.add(message("PipelineEditor.ErrorHandlingReplaced", previous, set.name()));
    }
    if (hop == null) {
      state.addHop(set.name(), set.target(), true);
    } else {
      if (hop.enabled && !trim(set.target()).equalsIgnoreCase(previous)) {
        warnings.add(message("PipelineEditor.HopOnlyGetsErrors", hop.from, hop.to));
      }
      hop.enabled = true;
    }
    state.setErrorTarget(set.name(), set.target());
    if (!Utils.isEmpty(properties.message())) {
      warnings.add(properties.message());
    }
    return warnings.isEmpty() ? EditCheck.ok() : EditCheck.warning(String.join(". ", warnings));
  }

  /**
   * What is wrong with the limits of an error handling, or null: Hop doesn't start a pipeline with
   * one that isn't a number.
   */
  private static String badLimit(Map<String, String> properties) {
    for (String key : MetadataPropertySetter.keysWithValue(properties)) {
      String value = properties.get(key).trim();
      if (ERROR_LIMITS.contains(key.trim().toLowerCase(Locale.ROOT))
          && !TransformSettings.isVariable(value)
          && !value.matches("[0-9]{1,9}")) {
        return message("PipelineEditor.BadLimit", key.trim(), value);
      }
    }
    return null;
  }

  private static EditCheck checkSetParameter(BatchState state, SetParameter set) {
    if (Utils.isEmpty(trim(set.name()))) {
      return EditCheck.blocked(message("PipelineEditor.ParameterNameRequired"));
    }
    state.parameters.add(trim(set.name()));
    return EditCheck.ok();
  }

  private static EditCheck checkDeleteParameter(BatchState state, DeleteParameter delete) {
    if (Utils.isEmpty(trim(delete.name()))) {
      return EditCheck.blocked(message("PipelineEditor.ParameterNameRequired"));
    }
    return state.parameters.remove(trim(delete.name()))
        ? EditCheck.ok()
        : EditCheck.blocked(message("PipelineEditor.ParameterNotFound", delete.name()));
  }

  private static EditCheck checkExisting(BatchState state, String name) {
    if (Utils.isEmpty(name)) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (!state.exists(name)) {
      return EditCheck.blocked(message("PipelineEditor.TransformNotFound", name));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkArrangeTransforms(BatchState state, ArrangeTransforms arrange) {
    for (String name : arrange.names()) {
      EditCheck existing = checkExisting(state, name);
      if (existing.blocked()) {
        return existing;
      }
    }
    return EditCheck.ok();
  }

  private static EditCheck checkRenameTransform(BatchState state, RenameTransform rename) {
    if (Utils.isEmpty(rename.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (Utils.isEmpty(rename.newName())) {
      return EditCheck.blocked(message("PipelineEditor.NewNameRequired"));
    }
    EditCheck existing = checkExisting(state, rename.name());
    if (existing.blocked()) {
      return existing;
    }
    // Hop matches names ignoring case: a rename that only changes the case keeps the name free.
    if (!trim(rename.name()).equalsIgnoreCase(trim(rename.newName()))
        && state.exists(rename.newName())) {
      return EditCheck.blocked(message("PipelineEditor.NameExists", rename.newName()));
    }
    state.renameTransform(rename.name(), rename.newName());
    return EditCheck.ok();
  }

  private static EditCheck checkAddHop(BatchState state, AddHop add) {
    String fromName = add.from();
    String toName = add.to();
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("PipelineEditor.HopEndsRequired"));
    }
    if (!state.exists(fromName)) {
      return EditCheck.blocked(message("PipelineEditor.FromTransformNotFound", fromName));
    }
    if (!state.exists(toName)) {
      return EditCheck.blocked(message("PipelineEditor.ToTransformNotFound", toName));
    }
    if (trim(fromName).equalsIgnoreCase(trim(toName))) {
      return EditCheck.blocked(message("PipelineEditor.HopToItself"));
    }
    // A pipeline cannot loop, through any number of enabled hops. A disabled hop carries no rows,
    // so Hop does not count it.
    if (add.enabled()) {
      List<String> loop = state.loop(fromName, toName);
      if (loop != null) {
        return EditCheck.blocked(message("PipelineEditor.HopLoop", String.join(" -> ", loop)));
      }
    }
    boolean exists = state.findHop(fromName, toName) != null;
    state.addHop(fromName, toName, add.enabled());
    return exists ? EditCheck.warning(message("PipelineEditor.HopExists")) : EditCheck.ok();
  }

  private static EditCheck checkDeleteHop(BatchState state, DeleteHop delete) {
    EditCheck existing = checkExistingHop(state, delete.from(), delete.to());
    if (!existing.blocked()) {
      state.removeHop(state.findHop(delete.from(), delete.to()));
    }
    return existing;
  }

  private static EditCheck checkChangeHop(BatchState state, ChangeHop change) {
    EditCheck existing = checkExistingHop(state, change.from(), change.to());
    if (existing.blocked()) {
      return existing;
    }
    BatchState.Hop hop = state.findHop(change.from(), change.to());
    // Enabling a hop can close a loop, as adding one can.
    if (Boolean.TRUE.equals(change.enabled()) && !hop.enabled) {
      List<String> loop = state.loop(change.from(), change.to());
      if (loop != null) {
        return EditCheck.blocked(message("PipelineEditor.HopLoop", String.join(" -> ", loop)));
      }
    }
    if (change.enabled() != null) {
      hop.enabled = change.enabled();
    }
    return EditCheck.ok();
  }

  /** A hop between two transforms, as the pipeline is by then. */
  private static EditCheck checkExistingHop(BatchState state, String fromName, String toName) {
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("PipelineEditor.HopEndsRequired"));
    }
    if (!state.exists(fromName) || !state.exists(toName)) {
      return EditCheck.blocked(message("PipelineEditor.HopEndpointsNotFound"));
    }
    if (state.findHop(fromName, toName) == null) {
      return EditCheck.blocked(message("PipelineEditor.NoSuchHop"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkReplaceTransform(BatchState state, ReplaceTransform replace) {
    EditCheck existingCheck = checkExisting(state, replace.name());
    if (existingCheck.blocked()) {
      return existingCheck;
    }
    if (Utils.isEmpty(replace.transformXml())) {
      return EditCheck.blocked(message("PipelineEditor.XmlRequired"));
    }
    EditCheck xml = checkTransformXml(replace.transformXml());
    if (xml.blocked()) {
      return xml;
    }
    String pluginId = pluginIdOf(replace.transformXml());
    String existingId = state.pluginId(replace.name());
    if (!Utils.isEmpty(pluginId) && !Utils.isEmpty(existingId) && !existingId.equals(pluginId)) {
      return EditCheck.blocked(message("PipelineEditor.PluginIdMismatch", pluginId, existingId));
    }
    return EditCheck.warning(message("PipelineEditor.ReplaceConfiguration", replace.name()));
  }

  /** A {@code <transform>} element of a known plugin. */
  private static EditCheck checkTransformXml(String transformXml) {
    Node node;
    try {
      node = transformNode(transformXml);
    } catch (HopException e) {
      return EditCheck.blocked(message("PipelineEditor.BadTransformXml"));
    }
    String pluginId = XmlHandler.getTagValue(node, "type");
    if (!Utils.isEmpty(pluginId) && !isKnownPlugin(pluginId)) {
      return EditCheck.blocked(message("PipelineEditor.UnknownPlugin", pluginId));
    }
    return EditCheck.ok();
  }

  private static boolean isKnownPlugin(String pluginId) {
    return PluginRegistry.getInstance().findPluginWithId(TransformPluginType.class, pluginId)
        != null;
  }

  // ---------------------------------------------------------------------------------------------
  // Apply
  // ---------------------------------------------------------------------------------------------

  /** Apply a batch without recording undo. */
  public static void apply(
      PipelineMeta pipelineMeta, List<PipelineEdit> edits, IHopMetadataProvider metadataProvider)
      throws HopException {
    apply(pipelineMeta, edits, metadataProvider, IEditUndoListener.NONE);
  }

  /**
   * Apply a batch, all or nothing. When an edit fails, the pipeline is put back as it was and an
   * exception says which edit failed.
   *
   * @param metadataProvider resolves metadata a transform refers to; null for the pipeline's own
   * @param undo hears the changes once the whole batch has applied, chained so that one undo takes
   *     the batch back
   */
  public static void apply(
      PipelineMeta pipelineMeta,
      List<PipelineEdit> edits,
      IHopMetadataProvider metadataProvider,
      IEditUndoListener undo)
      throws HopException {
    if (pipelineMeta == null) {
      throw new HopException(message("PipelineEditor.NoPipeline"));
    }
    if (edits == null || edits.isEmpty()) {
      return;
    }
    List<PipelineEdit> ordered = inApplyOrder(edits);
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : pipelineMeta.getMetadataProvider();
    IEditUndoListener listener = undo != null ? undo : IEditUndoListener.NONE;
    // The pipeline as it is now is kept to put back when an edit fails half way; without it
    // nothing is applied.
    String before;
    try {
      before = pipelineMeta.getXml(Variables.getADefaultVariableSpace());
    } catch (Exception e) {
      throw new HopException(message("PipelineEditor.CannotCopy"), e);
    }
    // A run on a copy finds most failures before the pipeline is touched. The copy can fail where
    // the pipeline itself is fine (a plugin that cannot load its XML); the rollback below still
    // covers that case.
    PipelineMeta copy = copy(before, provider);
    if (copy != null) {
      EditUndoRecorder discarded = new EditUndoRecorder();
      for (PipelineEdit edit : ordered) {
        applyOne(copy, edit, discarded, provider);
      }
    }
    applyOrRestore(pipelineMeta, before, ordered, listener, provider);
  }

  /**
   * Apply a batch to a copy of the pipeline and return the copy as XML. The pipeline itself is left
   * alone.
   */
  public static String dryRun(
      PipelineMeta pipelineMeta, List<PipelineEdit> edits, IHopMetadataProvider metadataProvider)
      throws HopException {
    if (pipelineMeta == null) {
      throw new HopException(message("PipelineEditor.NoPipeline"));
    }
    IHopMetadataProvider provider =
        metadataProvider != null ? metadataProvider : pipelineMeta.getMetadataProvider();
    PipelineMeta copy = copy(pipelineMeta, provider);
    if (copy == null) {
      throw new HopException(message("PipelineEditor.CannotCopy"));
    }
    if (edits != null) {
      EditUndoRecorder discarded = new EditUndoRecorder();
      for (PipelineEdit edit : inApplyOrder(edits)) {
        applyOne(copy, edit, discarded, provider);
      }
    }
    return copy.getXml(Variables.getADefaultVariableSpace());
  }

  /** A copy through XML, or null when the pipeline cannot be copied. */
  public static PipelineMeta copy(PipelineMeta pipelineMeta, IHopMetadataProvider provider) {
    try {
      return copy(pipelineMeta.getXml(Variables.getADefaultVariableSpace()), provider);
    } catch (Exception e) {
      return null;
    }
  }

  private static PipelineMeta copy(String xml, IHopMetadataProvider provider) {
    try {
      Document document = XmlHandler.loadXmlString(xml);
      return new PipelineMeta(XmlHandler.getSubNode(document, PipelineMeta.XML_TAG), provider);
    } catch (Exception e) {
      return null;
    }
  }

  /** The edits in the order they are applied: hop deletes first, the rest in the order given. */
  public static List<PipelineEdit> inApplyOrder(List<PipelineEdit> edits) {
    List<PipelineEdit> ordered = new ArrayList<>();
    for (int index : applyOrder(edits)) {
      ordered.add(edits.get(index));
    }
    return ordered;
  }

  /** The positions of the edits in the order they are applied. */
  private static List<Integer> applyOrder(List<PipelineEdit> edits) {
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
      PipelineMeta pipelineMeta,
      String before,
      List<PipelineEdit> edits,
      IEditUndoListener undo,
      IHopMetadataProvider provider)
      throws HopException {
    boolean changedBefore = pipelineMeta.hasChanged();
    // The undo records are handed over once the whole batch has applied: the first starts an undo
    // step that holds the pipeline as it was before the batch, and the others join it.
    EditUndoRecorder records = new EditUndoRecorder();
    int applied = 0;
    try {
      for (PipelineEdit edit : edits) {
        applyOne(pipelineMeta, edit, records, provider);
        applied++;
      }
    } catch (Exception e) {
      // The failing edit may have changed the pipeline before it failed, so put it back even when
      // it was the first.
      HopException failure = new HopException(message("PipelineEditor.RolledBack", applied + 1), e);
      try {
        restore(pipelineMeta, before, provider, changedBefore);
        undo.restored();
      } catch (Exception restoreError) {
        failure.addSuppressed(restoreError);
      }
      throw failure;
    }
    records.replay(undo);
  }

  private static void restore(
      PipelineMeta pipelineMeta, String xml, IHopMetadataProvider provider, boolean changedBefore)
      throws HopException {
    Document document = XmlHandler.loadXmlString(xml);
    pipelineMeta.restoreContentFromXml(
        XmlHandler.getSubNode(document, PipelineMeta.XML_TAG),
        pipelineMeta.getFilename(),
        provider);
    // Restoring the content clears the changed flag: put back the one it had, so unsaved edits
    // from before the batch still ask to be saved.
    if (changedBefore) {
      pipelineMeta.setChanged();
    } else {
      pipelineMeta.clearChanged();
    }
  }

  private static void applyOne(
      PipelineMeta pipelineMeta,
      PipelineEdit edit,
      EditUndoRecorder undo,
      IHopMetadataProvider provider)
      throws HopException {
    switch (edit) {
      case AddTransform add -> addTransform(pipelineMeta, add, undo, provider);
      case DeleteTransform delete -> deleteTransform(pipelineMeta, delete, undo);
      case RenameTransform rename -> renameTransform(pipelineMeta, rename, undo);
      case ConfigureTransform configure ->
          configureTransform(pipelineMeta, configure, undo, provider);
      case ReplaceTransform replace -> replaceTransform(pipelineMeta, replace, undo, provider);
      case SetTransformLocation move -> setTransformLocation(pipelineMeta, move, undo);
      case ArrangeTransforms arrange -> arrangeTransforms(pipelineMeta, arrange, undo);
      case AddHop add -> addHop(pipelineMeta, add, undo);
      case DeleteHop delete -> deleteHop(pipelineMeta, delete, undo);
      case ChangeHop change -> changeHop(pipelineMeta, change, undo);
      case SetErrorHandling set -> setErrorHandling(pipelineMeta, set, undo);
      case ConfigurePipeline configure -> configurePipeline(pipelineMeta, configure, undo);
      case SetParameter set -> setParameter(pipelineMeta, set, undo);
      case DeleteParameter delete -> deleteParameter(pipelineMeta, delete, undo);
      case AddNote note -> addNote(pipelineMeta, note, undo);
      case null -> throw new HopException(message("PipelineEditor.NoEdit"));
    }
  }

  private static void addTransform(
      PipelineMeta pipelineMeta,
      AddTransform add,
      EditUndoRecorder undo,
      IHopMetadataProvider provider)
      throws HopException {
    String pluginId = add.pluginId();
    ITransformMeta meta;
    if (!Utils.isEmpty(add.transformXml())) {
      TransformMeta parsed = parseTransform(add.transformXml(), provider);
      meta = parsed.getTransform();
      String xmlPluginId = parsed.getTransformPluginId();
      if (Utils.isEmpty(pluginId) && xmlPluginId != null) {
        pluginId = xmlPluginId;
      } else if (!Utils.isEmpty(xmlPluginId) && !xmlPluginId.equals(pluginId)) {
        throw new HopException(message("PipelineEditor.XmlOfOtherPlugin", xmlPluginId, pluginId));
      }
    } else {
      meta = loadTransformMeta(pluginId);
    }
    TransformMeta transformMeta = new TransformMeta(pluginId, trim(add.name()), meta);
    setProperties(transformMeta, add.properties(), provider);
    transformMeta.setLocation(new Point(add.x(), add.y()));
    pipelineMeta.addTransform(transformMeta);
    undo.added(
        new TransformMeta[] {transformMeta},
        new int[] {pipelineMeta.indexOfTransform(transformMeta)});
  }

  private static void deleteTransform(
      PipelineMeta pipelineMeta, DeleteTransform delete, EditUndoRecorder undo)
      throws HopException {
    TransformMeta transform = requireTransform(pipelineMeta, delete.name());
    List<PipelineHopMeta> hopsToRemove = new ArrayList<>();
    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      if ((hop.getFromTransform() != null && hop.getFromTransform().equals(transform))
          || (hop.getToTransform() != null && hop.getToTransform().equals(transform))) {
        hopsToRemove.add(hop);
      }
    }
    for (PipelineHopMeta hop : hopsToRemove) {
      int hopIndex = pipelineMeta.indexOfPipelineHop(hop);
      undo.deleted(new PipelineHopMeta[] {hop}, new int[] {hopIndex});
      pipelineMeta.removePipelineHop(hop);
    }
    int transformIndex = pipelineMeta.indexOfTransform(transform);
    undo.deleted(new TransformMeta[] {transform}, new int[] {transformIndex});
    pipelineMeta.removeTransform(transformIndex);
  }

  private static void renameTransform(
      PipelineMeta pipelineMeta, RenameTransform rename, EditUndoRecorder undo)
      throws HopException {
    TransformMeta transform = requireTransform(pipelineMeta, rename.name());
    String oldName = transform.getName();
    // Hops follow the transform itself. Other transforms can point at it by name, through their
    // info and target streams (Filter rows, Switch / case, Stream lookup, ...): those follow too.
    Map<TransformMeta, List<IStream>> referring = new LinkedHashMap<>();
    for (TransformMeta other : pipelineMeta.getTransforms()) {
      List<IStream> streams = streamsReferringTo(other, transform, oldName);
      if (!streams.isEmpty()) {
        referring.put(other, streams);
      }
    }
    List<TransformMeta> changed = new ArrayList<>();
    changed.add(transform);
    changed.addAll(referring.keySet());
    TransformMeta[] before = new TransformMeta[changed.size()];
    for (int i = 0; i < changed.size(); i++) {
      before[i] = (TransformMeta) changed.get(i).clone();
    }

    // As Hop GUI does: Metadata injection mappings and unit test locations follow the new name.
    TransformMeta renamed = (TransformMeta) transform.clone();
    renamed.setName(trim(rename.newName()));
    pipelineMeta.notifyAllListeners(transform, renamed);
    transform.setName(trim(rename.newName()));
    for (Map.Entry<TransformMeta, List<IStream>> entry : referring.entrySet()) {
      ITransformMeta meta = entry.getKey().getTransform();
      for (IStream stream : entry.getValue()) {
        stream.setTransformMeta(transform);
        stream.setSubject(transform.getName());
        // Transforms that keep the name in a property of their own update it here.
        meta.handleStreamSelection(stream);
      }
      meta.convertIOMetaToTransformNames();
    }

    int[] positions = new int[changed.size()];
    for (int i = 0; i < changed.size(); i++) {
      positions[i] = pipelineMeta.indexOfTransform(changed.get(i));
    }
    undo.changed(before, changed.toArray(new TransformMeta[0]), positions);
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  /** The info and target streams of a transform that point at the transform with this name. */
  private static List<IStream> streamsReferringTo(
      TransformMeta other, TransformMeta transform, String name) {
    List<IStream> streams = new ArrayList<>();
    if (other == transform || other.getTransform() == null) {
      return streams;
    }
    ITransformIOMeta ioMeta = other.getTransform().getTransformIOMeta();
    if (ioMeta == null) {
      return streams;
    }
    List<IStream> candidates = new ArrayList<>(ioMeta.getInfoStreams());
    candidates.addAll(ioMeta.getTargetStreams());
    for (IStream stream : candidates) {
      String subject = stream.getSubject();
      boolean linked = stream.getTransformMeta() == transform;
      boolean named =
          stream.getTransformMeta() == null
              && subject != null
              && subject.trim().equalsIgnoreCase(name);
      if (linked || named) {
        streams.add(stream);
      }
    }
    return streams;
  }

  private static void configureTransform(
      PipelineMeta pipelineMeta,
      ConfigureTransform configure,
      EditUndoRecorder undo,
      IHopMetadataProvider provider)
      throws HopException {
    TransformMeta existing = requireTransform(pipelineMeta, configure.name());
    if (existing.getTransform() == null) {
      throw new HopException(message("PipelineEditor.NoMetadata", existing.getName()));
    }
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      throw new HopException(message("PipelineEditor.NoProperties"));
    }
    TransformMeta before = (TransformMeta) existing.clone();
    setProperties(existing, configure.properties(), provider);
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {existing},
        new int[] {pipelineMeta.indexOfTransform(existing)});
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void replaceTransform(
      PipelineMeta pipelineMeta,
      ReplaceTransform replace,
      EditUndoRecorder undo,
      IHopMetadataProvider provider)
      throws HopException {
    TransformMeta existing = requireTransform(pipelineMeta, replace.name());
    TransformMeta parsed = parseTransform(replace.transformXml(), provider);
    TransformMeta before = (TransformMeta) existing.clone();
    Point location =
        existing.getLocation() == null
            ? null
            : new Point(existing.getLocation().x, existing.getLocation().y);
    String name = existing.getName();
    // It isn't in the element: without it, the rows of its hop would be those that didn't fail
    TransformErrorMeta errorMeta = existing.getTransformErrorMeta();
    existing.replaceMeta(parsed);
    existing.setName(name);
    existing.setTransformErrorMeta(errorMeta);
    if (location != null) {
      existing.setLocation(location);
    }
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {existing},
        new int[] {pipelineMeta.indexOfTransform(existing)});
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void setTransformLocation(
      PipelineMeta pipelineMeta, SetTransformLocation move, EditUndoRecorder undo)
      throws HopException {
    TransformMeta transform = requireTransform(pipelineMeta, move.name());
    Point previous = new Point(transform.getLocation().x, transform.getLocation().y);
    transform.setLocation(new Point(move.x(), move.y()));
    undo.moved(
        new TransformMeta[] {transform},
        new int[] {pipelineMeta.indexOfTransform(transform)},
        new Point[] {previous},
        new Point[] {transform.getLocation()});
    pipelineMeta.setChanged();
  }

  private static void arrangeTransforms(
      PipelineMeta pipelineMeta, ArrangeTransforms arrange, EditUndoRecorder undo)
      throws HopException {
    List<TransformMeta> transforms = new ArrayList<>();
    for (String name : arrange.names()) {
      transforms.add(requireTransform(pipelineMeta, name));
    }
    undo.arranged(
        pipelineMeta.getTransforms(),
        pipelineMeta.getNotes(),
        () ->
            PipelineMetaLayout.layout(pipelineMeta, new LayeredGraphLayout.Options(), transforms));
    pipelineMeta.setChanged();
  }

  private static void addHop(PipelineMeta pipelineMeta, AddHop add, EditUndoRecorder undo)
      throws HopException {
    TransformMeta from = requireTransform(pipelineMeta, add.from());
    TransformMeta to = requireTransform(pipelineMeta, add.to());
    PipelineHopMeta hop = new PipelineHopMeta(from, to);
    hop.setEnabled(add.enabled());
    pipelineMeta.addPipelineHop(hop);
    refuseLoop(pipelineMeta, hop);
    undo.added(new PipelineHopMeta[] {hop}, new int[] {pipelineMeta.indexOfPipelineHop(hop)});
  }

  private static void deleteHop(PipelineMeta pipelineMeta, DeleteHop delete, EditUndoRecorder undo)
      throws HopException {
    PipelineHopMeta hop = requireHop(pipelineMeta, delete.from(), delete.to());
    int hopIndex = pipelineMeta.indexOfPipelineHop(hop);
    undo.deleted(new PipelineHopMeta[] {hop}, new int[] {hopIndex});
    pipelineMeta.removePipelineHop(hop);
    TransformMeta from = hop.getFromTransform();
    if (sendsErrorsTo(from, hop.getToTransform())) {
      TransformMeta before = (TransformMeta) from.clone();
      from.setTransformErrorMeta(null);
      undo.changed(
          new TransformMeta[] {before},
          new TransformMeta[] {from},
          new int[] {pipelineMeta.indexOfTransform(from)});
    }
  }

  /** Whether a transform sends the rows it fails on to this one, enabled or not. */
  private static boolean sendsErrorsTo(TransformMeta from, TransformMeta to) {
    TransformErrorMeta errorMeta = from.getTransformErrorMeta();
    return errorMeta != null && to != null && to.equals(errorMeta.getTargetTransform());
  }

  private static void setErrorHandling(
      PipelineMeta pipelineMeta, SetErrorHandling set, EditUndoRecorder undo) throws HopException {
    TransformMeta from = requireTransform(pipelineMeta, set.name());
    TransformMeta to = requireTransform(pipelineMeta, set.target());
    if (from.equals(to)) {
      throw new HopException(message("PipelineEditor.HopToItself"));
    }
    if (from.getTransform() == null || !from.supportsErrorHandling()) {
      throw new HopException(message("PipelineEditor.ErrorHandlingNotSupported", from.getName()));
    }
    String badLimit = badLimit(set.properties());
    if (badLimit != null) {
      throw new HopException(badLimit);
    }
    TransformMeta before = (TransformMeta) from.clone();
    TransformErrorMeta errorMeta = from.getTransformErrorMeta();
    TransformMeta previous = errorMeta == null ? null : errorMeta.getTargetTransform();
    if (previous != null
        && !previous.equals(to)
        && pipelineMeta.findPipelineHop(from, previous, true) != null) {
      deleteHop(pipelineMeta, new DeleteHop(from.getName(), previous.getName()), undo);
    }
    if (errorMeta == null) {
      errorMeta = new TransformErrorMeta(from);
    }
    errorMeta.setTargetTransform(to);
    errorMeta.setEnabled(true);
    setSettings(errorMeta, errorHandlingSettings(), set.properties());
    from.setTransformErrorMeta(errorMeta);
    PipelineHopMeta hop = pipelineMeta.findPipelineHop(from, to, true);
    if (hop == null) {
      addHop(pipelineMeta, new AddHop(from.getName(), to.getName(), true), undo);
    } else if (!hop.isEnabled()) {
      changeHop(pipelineMeta, new ChangeHop(from.getName(), to.getName(), true), undo);
    }
    // Names the fields that say what went wrong, as loading the pipeline does
    pipelineMeta.syncTransformErrorHandlingWithHops();
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {from},
        new int[] {pipelineMeta.indexOfTransform(from)});
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void configurePipeline(
      PipelineMeta pipelineMeta, ConfigurePipeline configure, EditUndoRecorder undo)
      throws HopException {
    if (MetadataPropertySetter.keysWithValue(configure.properties()).isEmpty()) {
      throw new HopException(message("PipelineEditor.NoProperties"));
    }
    setSettings(pipelineMeta.getInfo(), pipelineSettings(), configure.properties());
    pipelineChanged(pipelineMeta, undo);
  }

  private static void setParameter(
      PipelineMeta pipelineMeta, SetParameter set, EditUndoRecorder undo) throws HopException {
    if (Utils.isEmpty(trim(set.name()))) {
      throw new HopException(message("PipelineEditor.ParameterNameRequired"));
    }
    ParameterDefinitions.set(pipelineMeta, trim(set.name()), set.defaultValue(), set.description());
    pipelineChanged(pipelineMeta, undo);
  }

  private static void deleteParameter(
      PipelineMeta pipelineMeta, DeleteParameter delete, EditUndoRecorder undo)
      throws HopException {
    if (!ParameterDefinitions.delete(pipelineMeta, trim(delete.name()))) {
      throw new HopException(message("PipelineEditor.ParameterNotFound", delete.name()));
    }
    pipelineChanged(pipelineMeta, undo);
  }

  /** The pipeline itself changed, none of its transforms or hops. */
  private static void pipelineChanged(PipelineMeta pipelineMeta, EditUndoRecorder undo) {
    undo.changed(new Object[0], new Object[0], new int[0]);
    pipelineMeta.setChanged();
  }

  private static void changeHop(PipelineMeta pipelineMeta, ChangeHop change, EditUndoRecorder undo)
      throws HopException {
    PipelineHopMeta hop = requireHop(pipelineMeta, change.from(), change.to());
    PipelineHopMeta before = (PipelineHopMeta) hop.clone();
    if (change.enabled() != null) {
      hop.setEnabled(change.enabled());
    }
    refuseLoop(pipelineMeta, hop);
    if (sendsErrorsTo(hop.getFromTransform(), hop.getToTransform())) {
      hop.getFromTransform().getTransformErrorMeta().setEnabled(hop.isEnabled());
    }
    undo.changed(
        new PipelineHopMeta[] {before},
        new PipelineHopMeta[] {hop},
        new int[] {pipelineMeta.indexOfPipelineHop(hop)});
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void addNote(PipelineMeta pipelineMeta, AddNote add, EditUndoRecorder undo) {
    NotePadMeta note = new NotePadMeta();
    note.setNote(add.text().trim());
    note.setLocation(new Point(add.x(), add.y()));
    if (add.width() != null) {
      note.setWidth(add.width());
    }
    if (add.height() != null) {
      note.setHeight(add.height());
    }
    pipelineMeta.addNote(note);
    undo.added(new NotePadMeta[] {note}, new int[] {pipelineMeta.indexOfNote(note)});
  }

  /** An enabled hop must not close a loop, as in Hop GUI. The batch is rolled back. */
  private static void refuseLoop(PipelineMeta pipelineMeta, PipelineHopMeta hop)
      throws HopException {
    // Enabling a hop leaves the previous-transform cache alone, and hasLoop() only clears the
    // loop cache: an earlier edit in the batch may have filled it with the hops before this one.
    pipelineMeta.clearCaches();
    if (hop.isEnabled() && pipelineMeta.hasLoop(hop.getToTransform())) {
      throw new HopException(
          message(
              "PipelineEditor.HopLoop",
              hop.getFromTransform().getName() + " -> " + hop.getToTransform().getName()));
    }
  }

  /**
   * Set the properties of a transform. Keys that can't be set are left out; when there are
   * properties and none of them can be set, the edit fails.
   */
  private static void setProperties(
      TransformMeta transform, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> keys = MetadataPropertySetter.keysWithValue(properties);
    if (keys.isEmpty()) {
      return;
    }
    List<String> notSet = setAll(transform, properties, provider);
    if (notSet.size() == keys.size()) {
      throw new HopException(
          message("PipelineEditor.NoPropertySet", transform.getName(), String.join(", ", notSet)));
    }
    TransformSettings.requirePartitionSchema(transform, keys);
  }

  /**
   * Set the properties of the plugin of a transform, and with the keys it doesn't have the settings
   * every transform has. Returns the keys that were not set.
   */
  private static List<String> setAll(
      TransformMeta transform, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> notSet =
        MetadataPropertySetter.set(transform.getTransform(), properties, provider);
    if (notSet.isEmpty()) {
      return notSet;
    }
    Map<String, String> settings = new LinkedHashMap<>();
    notSet.forEach(key -> settings.put(key, properties.get(key)));
    return TransformSettings.set(transform, settings, provider);
  }

  /**
   * Set those of the properties that are in the settings. Returns the keys that were not set; when
   * there are properties and none of them can be set, the edit fails.
   */
  private static List<String> setSettings(
      Object target, List<Settable> settings, Map<String, String> properties) throws HopException {
    List<String> keys = MetadataPropertySetter.keysWithValue(properties);
    List<String> notSet = new ArrayList<>();
    Map<String, String> known = new LinkedHashMap<>();
    for (String key : keys) {
      if (settings.stream().anyMatch(setting -> setting.key().equalsIgnoreCase(key.trim()))) {
        known.put(key, properties.get(key));
      } else {
        notSet.add(key);
      }
    }
    notSet.addAll(MetadataPropertySetter.set(target, known));
    if (!keys.isEmpty() && notSet.size() == keys.size()) {
      throw new HopException(
          message(
              "PipelineEditor.NoSettingSet",
              String.join(", ", notSet),
              String.join(", ", settings.stream().map(Settable::key).toList())));
    }
    return notSet;
  }

  /** The message of an exception without the line breaks HopException puts around it. */
  private static String reason(HopException e) {
    return e.getMessage() == null ? "" : e.getMessage().trim();
  }

  private static TransformMeta requireTransform(PipelineMeta pipelineMeta, String name)
      throws HopException {
    TransformMeta transform = pipelineMeta.findTransform(trim(name));
    if (transform == null) {
      throw new HopException(message("PipelineEditor.TransformNotFound", name));
    }
    return transform;
  }

  private static PipelineHopMeta requireHop(PipelineMeta pipelineMeta, String from, String to)
      throws HopException {
    TransformMeta fromTransform = requireTransform(pipelineMeta, from);
    TransformMeta toTransform = requireTransform(pipelineMeta, to);
    PipelineHopMeta hop = pipelineMeta.findPipelineHop(fromTransform, toTransform, true);
    if (hop == null) {
      throw new HopException(
          message("PipelineEditor.HopNotFound", fromTransform.getName(), toTransform.getName()));
    }
    return hop;
  }

  // ---------------------------------------------------------------------------------------------
  // Transform plugins and XML
  // ---------------------------------------------------------------------------------------------

  /** A new transform of this plugin, with the plugin's defaults set. */
  public static ITransformMeta loadTransformMeta(String pluginId) throws HopException {
    ITransformMeta meta;
    try {
      meta =
          PluginRegistry.getInstance()
              .loadClass(TransformPluginType.class, pluginId, ITransformMeta.class);
    } catch (Exception e) {
      throw new HopException(message("PipelineEditor.CannotLoad", pluginId), e);
    }
    if (meta == null) {
      throw new HopException(message("PipelineEditor.UnknownPlugin", pluginId));
    }
    try {
      meta.setDefault();
    } catch (Exception e) {
      throw new HopException(message("PipelineEditor.CannotLoad", pluginId), e);
    }
    return meta;
  }

  /** The transform a {@code <transform>} element describes. */
  public static TransformMeta parseTransform(String transformXml, IHopMetadataProvider provider)
      throws HopException {
    Node node = transformNode(transformXml);
    try {
      return new TransformMeta(node, provider);
    } catch (Exception e) {
      throw new HopException(message("PipelineEditor.BadTransformXml"), e);
    }
  }

  private static Node transformNode(String transformXml) throws HopException {
    Node node;
    try {
      Document document = XmlHandler.loadXmlString(transformXml);
      node = XmlHandler.getSubNode(document, TransformMeta.XML_TAG);
    } catch (Exception e) {
      throw new HopException(message("PipelineEditor.BadTransformXml"), e);
    }
    if (node == null) {
      throw new HopException(message("PipelineEditor.BadTransformXml"));
    }
    return node;
  }

  private static String pluginIdOf(String transformXml) {
    try {
      return XmlHandler.getTagValue(transformNode(transformXml), "type");
    } catch (HopException e) {
      return null;
    }
  }

  /**
   * A name as the editor uses it: without leading or trailing spaces, so a name the caller pads
   * still finds the transform.
   */
  private static String trim(String name) {
    return name == null ? null : name.trim();
  }

  private static String message(String key, Object... parameters) {
    return BaseMessages.getString(PKG, key, parameters);
  }

  /**
   * The transforms and hops of the pipeline as they are while a batch is checked: each edit that
   * passes its check is applied to it, in the order {@link #apply} applies them. Names are matched
   * ignoring case, as Hop does.
   */
  private static final class BatchState {
    /** The transform names, with their plugin id. */
    private final Map<String, String> transforms = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private final List<Hop> hops = new ArrayList<>();

    /** Where a transform sends the rows it fails on. */
    private final Map<String, String> errorTargets = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    /** The names of the parameters, which are case-sensitive. */
    private final Set<String> parameters = new TreeSet<>();

    static final class Hop {
      private String from;
      private String to;
      private boolean enabled;

      Hop(String from, String to, boolean enabled) {
        this.from = from;
        this.to = to;
        this.enabled = enabled;
      }
    }

    static BatchState of(PipelineMeta pipelineMeta) {
      BatchState state = new BatchState();
      for (TransformMeta transform : pipelineMeta.getTransforms()) {
        if (transform.getName() != null) {
          state.transforms.putIfAbsent(transform.getName(), transform.getTransformPluginId());
          TransformErrorMeta errorMeta = transform.getTransformErrorMeta();
          if (errorMeta != null && errorMeta.getTargetTransform() != null) {
            state.errorTargets.put(transform.getName(), errorMeta.getTargetTransform().getName());
          }
        }
      }
      state.parameters.addAll(Arrays.asList(pipelineMeta.listParameters()));
      for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
        if (hop.getFromTransform() != null && hop.getToTransform() != null) {
          state.hops.add(
              new Hop(
                  hop.getFromTransform().getName(),
                  hop.getToTransform().getName(),
                  hop.isEnabled()));
        }
      }
      return state;
    }

    boolean exists(String name) {
      return name != null && transforms.containsKey(trim(name));
    }

    String pluginId(String name) {
      return name == null ? null : transforms.get(trim(name));
    }

    void addTransform(String name, String pluginId) {
      transforms.put(trim(name), pluginId);
    }

    /** A transform is deleted with its hops. */
    void removeTransform(String transformName) {
      String name = trim(transformName);
      transforms.remove(name);
      hops.removeIf(hop -> hop.from.equalsIgnoreCase(name) || hop.to.equalsIgnoreCase(name));
      errorTargets.remove(name);
      errorTargets.values().removeIf(name::equalsIgnoreCase);
    }

    String errorTarget(String name) {
      return errorTargets.get(trim(name));
    }

    void setErrorTarget(String name, String target) {
      errorTargets.put(trim(name), trim(target));
    }

    /** A renamed transform keeps its hops. */
    void renameTransform(String oldTransformName, String newTransformName) {
      String oldName = trim(oldTransformName);
      String newName = trim(newTransformName);
      String pluginId = transforms.remove(oldName);
      transforms.put(newName, pluginId);
      for (Hop hop : hops) {
        if (hop.from.equalsIgnoreCase(oldName)) {
          hop.from = newName;
        }
        if (hop.to.equalsIgnoreCase(oldName)) {
          hop.to = newName;
        }
      }
      String target = errorTargets.remove(oldName);
      if (target != null) {
        errorTargets.put(newName, target);
      }
      errorTargets.replaceAll((from, to) -> to.equalsIgnoreCase(oldName) ? newName : to);
    }

    /** The first hop from -> to, enabled or not, as Hop finds it; or null. */
    Hop findHop(String from, String to) {
      for (Hop hop : hops) {
        if (hop.from.equalsIgnoreCase(trim(from)) && hop.to.equalsIgnoreCase(trim(to))) {
          return hop;
        }
      }
      return null;
    }

    void addHop(String from, String to, boolean enabled) {
      hops.add(new Hop(trim(from), trim(to), enabled));
    }

    void removeHop(Hop hop) {
      if (hop == null) {
        return;
      }
      hops.remove(hop);
      if (hop.to.equalsIgnoreCase(errorTargets.get(hop.from))) {
        errorTargets.remove(hop.from);
      }
    }

    /**
     * The loop an enabled hop from -> to would close through the enabled hops, as from, to, ...,
     * from; or null when there is none.
     */
    List<String> loop(String fromName, String toName) {
      String from = trim(fromName);
      String to = trim(toName);
      Map<String, String> cameFrom = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      Deque<String> queue = new ArrayDeque<>();
      queue.add(to);
      cameFrom.put(to, null);
      while (!queue.isEmpty()) {
        String current = queue.poll();
        if (current.equalsIgnoreCase(from)) {
          List<String> path = new ArrayList<>();
          for (String at = current; at != null; at = cameFrom.get(at)) {
            path.add(at);
          }
          Collections.reverse(path);
          path.add(0, from);
          return path;
        }
        for (Hop hop : hops) {
          if (hop.enabled && hop.from.equalsIgnoreCase(current) && !cameFrom.containsKey(hop.to)) {
            cameFrom.put(hop.to, current);
            queue.add(hop.to);
          }
        }
      }
      return null;
    }
  }
}
