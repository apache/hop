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
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit.AddHop;
import org.apache.hop.pipeline.edit.PipelineEdit.AddNote;
import org.apache.hop.pipeline.edit.PipelineEdit.AddTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ChangeHop;
import org.apache.hop.pipeline.edit.PipelineEdit.ConfigureTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteHop;
import org.apache.hop.pipeline.edit.PipelineEdit.DeleteTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.RenameTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.ReplaceTransform;
import org.apache.hop.pipeline.edit.PipelineEdit.SetTransformLocation;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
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

  private PipelineEditor() {}

  // ---------------------------------------------------------------------------------------------
  // Check
  // ---------------------------------------------------------------------------------------------

  /**
   * Check every edit of a batch against the pipeline as it will be when the edits before it are
   * applied: a transform added or renamed earlier in the batch exists, a hop deleted in the batch
   * does not, and a new hop must not close a loop through the hops that remain.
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
    Set<String> reservedNames = new HashSet<>();
    for (PipelineEdit edit : edits) {
      if (edit instanceof DeleteHop delete) {
        reservedNames.add(deletedHop(delete.from(), delete.to()));
      }
    }
    HopGraph hops = HopGraph.of(pipelineMeta, reservedNames);
    for (PipelineEdit edit : edits) {
      results.add(checkOne(pipelineMeta, edit, reservedNames, hops, metadataProvider));
    }
    return results;
  }

  private static EditCheck checkOne(
      PipelineMeta pipelineMeta,
      PipelineEdit edit,
      Set<String> reservedNames,
      HopGraph hops,
      IHopMetadataProvider metadataProvider) {
    return switch (edit) {
      case AddTransform add -> checkAddTransform(pipelineMeta, add, reservedNames);
      case DeleteTransform delete -> hops.track(edit, checkExisting(pipelineMeta, delete.name()));
      case RenameTransform rename ->
          hops.track(edit, checkRenameTransform(pipelineMeta, rename, reservedNames));
      case ConfigureTransform configure ->
          checkConfigureTransform(pipelineMeta, configure, reservedNames);
      case ReplaceTransform replace -> checkReplaceTransform(pipelineMeta, replace);
      case SetTransformLocation move -> checkExisting(pipelineMeta, move.name());
      case AddHop add -> checkAddHop(pipelineMeta, add, reservedNames, hops);
      case DeleteHop delete -> checkExistingHop(pipelineMeta, delete.from(), delete.to(), null);
      case ChangeHop change ->
          checkExistingHop(pipelineMeta, change.from(), change.to(), reservedNames);
      case AddNote note ->
          Utils.isEmpty(note.text())
              ? EditCheck.blocked(message("PipelineEditor.NoteTextRequired"))
              : EditCheck.ok();
      case null -> EditCheck.blocked(message("PipelineEditor.NoEdit"));
    };
  }

  private static EditCheck checkAddTransform(
      PipelineMeta pipelineMeta, AddTransform add, Set<String> reservedNames) {
    if (Utils.isEmpty(add.pluginId())) {
      return EditCheck.blocked(message("PipelineEditor.PluginIdRequired"));
    }
    if (Utils.isEmpty(add.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (!isKnownPlugin(add.pluginId())) {
      return EditCheck.blocked(message("PipelineEditor.UnknownPlugin", add.pluginId()));
    }
    if (pipelineMeta.findTransform(add.name()) != null
        || reservedNames.contains(add.name().trim())) {
      return EditCheck.blocked(message("PipelineEditor.NameExists", add.name()));
    }
    reservedNames.add(add.name().trim());
    if (!Utils.isEmpty(add.transformXml())) {
      EditCheck xml = checkTransformXml(add.transformXml());
      if (xml.blocked()) {
        return xml;
      }
    }
    return EditCheck.ok();
  }

  private static EditCheck checkConfigureTransform(
      PipelineMeta pipelineMeta, ConfigureTransform configure, Set<String> reservedNames) {
    if (Utils.isEmpty(configure.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    // A transform added earlier in the same batch exists by the time this one is applied.
    if (pipelineMeta.findTransform(configure.name()) == null
        && !reservedNames.contains(configure.name().trim())) {
      return EditCheck.blocked(message("PipelineEditor.TransformNotFound", configure.name()));
    }
    if (configure.properties() == null || configure.properties().isEmpty()) {
      return EditCheck.blocked(message("PipelineEditor.NoProperties"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkExisting(PipelineMeta pipelineMeta, String name) {
    if (Utils.isEmpty(name)) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (pipelineMeta.findTransform(name) == null) {
      return EditCheck.blocked(message("PipelineEditor.TransformNotFound", name));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkRenameTransform(
      PipelineMeta pipelineMeta, RenameTransform rename, Set<String> reservedNames) {
    if (Utils.isEmpty(rename.name())) {
      return EditCheck.blocked(message("PipelineEditor.NameRequired"));
    }
    if (Utils.isEmpty(rename.newName())) {
      return EditCheck.blocked(message("PipelineEditor.NewNameRequired"));
    }
    EditCheck existing = checkExisting(pipelineMeta, rename.name());
    if (existing.blocked()) {
      return existing;
    }
    if (!rename.name().trim().equals(rename.newName().trim())
        && (pipelineMeta.findTransform(rename.newName()) != null
            || reservedNames.contains(rename.newName().trim()))) {
      return EditCheck.blocked(message("PipelineEditor.NameExists", rename.newName()));
    }
    reservedNames.add(rename.newName().trim());
    return EditCheck.ok();
  }

  private static EditCheck checkAddHop(
      PipelineMeta pipelineMeta, AddHop add, Set<String> reservedNames, HopGraph hops) {
    String fromName = add.from();
    String toName = add.to();
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("PipelineEditor.HopEndsRequired"));
    }
    if (!transformExists(pipelineMeta, fromName, reservedNames)) {
      return EditCheck.blocked(message("PipelineEditor.FromTransformNotFound", fromName));
    }
    if (!transformExists(pipelineMeta, toName, reservedNames)) {
      return EditCheck.blocked(message("PipelineEditor.ToTransformNotFound", toName));
    }
    if (fromName.trim().equals(toName.trim())) {
      return EditCheck.blocked(message("PipelineEditor.HopToItself"));
    }
    // A pipeline cannot loop, through any number of hops: those of the pipeline that the batch
    // keeps and those added earlier in it.
    List<String> loop = hops.pathBack(fromName.trim(), toName.trim());
    if (loop != null) {
      return EditCheck.blocked(message("PipelineEditor.HopLoop", String.join(" -> ", loop)));
    }
    hops.add(fromName.trim(), toName.trim());
    TransformMeta from = pipelineMeta.findTransform(fromName);
    TransformMeta to = pipelineMeta.findTransform(toName);
    if (from != null && to != null && pipelineMeta.findPipelineHop(from, to, true) != null) {
      return EditCheck.warning(message("PipelineEditor.HopExists"));
    }
    return EditCheck.ok();
  }

  /**
   * A hop between two transforms of the pipeline. With {@code reservedNames}, a hop the batch
   * deletes does not count: the deletes go first.
   */
  private static EditCheck checkExistingHop(
      PipelineMeta pipelineMeta, String fromName, String toName, Set<String> reservedNames) {
    if (Utils.isEmpty(fromName) || Utils.isEmpty(toName)) {
      return EditCheck.blocked(message("PipelineEditor.HopEndsRequired"));
    }
    TransformMeta from = pipelineMeta.findTransform(fromName);
    TransformMeta to = pipelineMeta.findTransform(toName);
    if (from == null || to == null) {
      return EditCheck.blocked(message("PipelineEditor.HopEndpointsNotFound"));
    }
    if (pipelineMeta.findPipelineHop(from, to, true) == null
        || (reservedNames != null && reservedNames.contains(deletedHop(fromName, toName)))) {
      return EditCheck.blocked(message("PipelineEditor.NoSuchHop"));
    }
    return EditCheck.ok();
  }

  private static EditCheck checkReplaceTransform(
      PipelineMeta pipelineMeta, ReplaceTransform replace) {
    EditCheck existingCheck = checkExisting(pipelineMeta, replace.name());
    if (existingCheck.blocked()) {
      return existingCheck;
    }
    TransformMeta existing = pipelineMeta.findTransform(replace.name());
    if (Utils.isEmpty(replace.transformXml())) {
      return EditCheck.blocked(message("PipelineEditor.XmlRequired"));
    }
    EditCheck xml = checkTransformXml(replace.transformXml());
    if (xml.blocked()) {
      return xml;
    }
    String pluginId = pluginIdOf(replace.transformXml());
    if (!Utils.isEmpty(pluginId)
        && !Utils.isEmpty(existing.getTransformPluginId())
        && !existing.getTransformPluginId().equals(pluginId)) {
      return EditCheck.blocked(
          message("PipelineEditor.PluginIdMismatch", pluginId, existing.getTransformPluginId()));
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

  private static boolean transformExists(
      PipelineMeta pipelineMeta, String name, Set<String> reservedNames) {
    return pipelineMeta.findTransform(name) != null || reservedNames.contains(name.trim());
  }

  private static boolean isKnownPlugin(String pluginId) {
    return PluginRegistry.getInstance().findPluginWithId(TransformPluginType.class, pluginId)
        != null;
  }

  private static String deletedHop(String fromName, String toName) {
    return "deleted-hop:"
        + (fromName == null ? "" : fromName.trim())
        + "->"
        + (toName == null ? "" : toName.trim());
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
   * @param undo hears every change, chained so the batch is undone in one step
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
      for (PipelineEdit edit : ordered) {
        applyOne(copy, edit, IEditUndoListener.NONE, false, provider);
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
      for (PipelineEdit edit : inApplyOrder(edits)) {
        applyOne(copy, edit, IEditUndoListener.NONE, false, provider);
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
    List<PipelineEdit> rest = new ArrayList<>();
    for (PipelineEdit edit : edits) {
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
      PipelineMeta pipelineMeta,
      String before,
      List<PipelineEdit> edits,
      IEditUndoListener undo,
      IHopMetadataProvider provider)
      throws HopException {
    boolean changedBefore = pipelineMeta.hasChanged();
    int applied = 0;
    try {
      for (int i = 0; i < edits.size(); i++) {
        applyOne(pipelineMeta, edits.get(i), undo, i < edits.size() - 1, provider);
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
      IEditUndoListener undo,
      boolean chain,
      IHopMetadataProvider provider)
      throws HopException {
    switch (edit) {
      case AddTransform add -> addTransform(pipelineMeta, add, undo, chain);
      case DeleteTransform delete -> deleteTransform(pipelineMeta, delete, undo, chain);
      case RenameTransform rename -> renameTransform(pipelineMeta, rename, undo, chain);
      case ConfigureTransform configure -> configureTransform(pipelineMeta, configure, undo, chain);
      case ReplaceTransform replace ->
          replaceTransform(pipelineMeta, replace, undo, chain, provider);
      case SetTransformLocation move -> setTransformLocation(pipelineMeta, move, undo, chain);
      case AddHop add -> addHop(pipelineMeta, add, undo, chain);
      case DeleteHop delete -> deleteHop(pipelineMeta, delete, undo, chain);
      case ChangeHop change -> changeHop(pipelineMeta, change, undo, chain);
      case AddNote note -> addNote(pipelineMeta, note, undo, chain);
      case null -> throw new HopException(message("PipelineEditor.NoEdit"));
    }
  }

  private static void addTransform(
      PipelineMeta pipelineMeta, AddTransform add, IEditUndoListener undo, boolean chain)
      throws HopException {
    String pluginId = add.pluginId();
    ITransformMeta meta;
    if (!Utils.isEmpty(add.transformXml())) {
      TransformMeta parsed = parseTransform(add.transformXml(), pipelineMeta.getMetadataProvider());
      meta = parsed.getTransform();
      if (Utils.isEmpty(pluginId) && parsed.getTransformPluginId() != null) {
        pluginId = parsed.getTransformPluginId();
      }
    } else {
      meta = loadTransformMeta(pluginId);
    }
    MetadataPropertySetter.set(meta, add.properties());
    TransformMeta transformMeta = new TransformMeta(pluginId, add.name(), meta);
    transformMeta.setLocation(new Point(add.x(), add.y()));
    pipelineMeta.addTransform(transformMeta);
    undo.added(
        new TransformMeta[] {transformMeta},
        new int[] {pipelineMeta.indexOfTransform(transformMeta)},
        chain);
  }

  private static void deleteTransform(
      PipelineMeta pipelineMeta, DeleteTransform delete, IEditUndoListener undo, boolean chain)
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
      undo.deleted(new PipelineHopMeta[] {hop}, new int[] {hopIndex}, chain);
      pipelineMeta.removePipelineHop(hop);
    }
    int transformIndex = pipelineMeta.indexOfTransform(transform);
    undo.deleted(new TransformMeta[] {transform}, new int[] {transformIndex}, chain);
    pipelineMeta.removeTransform(transformIndex);
  }

  private static void renameTransform(
      PipelineMeta pipelineMeta, RenameTransform rename, IEditUndoListener undo, boolean chain)
      throws HopException {
    TransformMeta transform = requireTransform(pipelineMeta, rename.name());
    TransformMeta before = (TransformMeta) transform.clone();
    transform.setName(rename.newName());
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {transform},
        new int[] {pipelineMeta.indexOfTransform(transform)},
        chain);
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void configureTransform(
      PipelineMeta pipelineMeta,
      ConfigureTransform configure,
      IEditUndoListener undo,
      boolean chain)
      throws HopException {
    TransformMeta existing = requireTransform(pipelineMeta, configure.name());
    if (existing.getTransform() == null) {
      throw new HopException(message("PipelineEditor.NoMetadata", existing.getName()));
    }
    TransformMeta before = (TransformMeta) existing.clone();
    MetadataPropertySetter.set(existing.getTransform(), configure.properties());
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {existing},
        new int[] {pipelineMeta.indexOfTransform(existing)},
        chain);
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void replaceTransform(
      PipelineMeta pipelineMeta,
      ReplaceTransform replace,
      IEditUndoListener undo,
      boolean chain,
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
    existing.replaceMeta(parsed);
    existing.setName(name);
    if (location != null) {
      existing.setLocation(location);
    }
    undo.changed(
        new TransformMeta[] {before},
        new TransformMeta[] {existing},
        new int[] {pipelineMeta.indexOfTransform(existing)},
        chain);
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void setTransformLocation(
      PipelineMeta pipelineMeta, SetTransformLocation move, IEditUndoListener undo, boolean chain)
      throws HopException {
    TransformMeta transform = requireTransform(pipelineMeta, move.name());
    Point previous = new Point(transform.getLocation().x, transform.getLocation().y);
    transform.setLocation(new Point(move.x(), move.y()));
    undo.moved(
        new TransformMeta[] {transform},
        new int[] {pipelineMeta.indexOfTransform(transform)},
        new Point[] {previous},
        new Point[] {transform.getLocation()},
        chain);
    pipelineMeta.setChanged();
  }

  private static void addHop(
      PipelineMeta pipelineMeta, AddHop add, IEditUndoListener undo, boolean chain)
      throws HopException {
    TransformMeta from = requireTransform(pipelineMeta, add.from());
    TransformMeta to = requireTransform(pipelineMeta, add.to());
    PipelineHopMeta hop = new PipelineHopMeta(from, to);
    hop.setEnabled(add.enabled());
    pipelineMeta.addPipelineHop(hop);
    undo.added(
        new PipelineHopMeta[] {hop}, new int[] {pipelineMeta.indexOfPipelineHop(hop)}, chain);
  }

  private static void deleteHop(
      PipelineMeta pipelineMeta, DeleteHop delete, IEditUndoListener undo, boolean chain)
      throws HopException {
    PipelineHopMeta hop = requireHop(pipelineMeta, delete.from(), delete.to());
    int hopIndex = pipelineMeta.indexOfPipelineHop(hop);
    undo.deleted(new PipelineHopMeta[] {hop}, new int[] {hopIndex}, chain);
    pipelineMeta.removePipelineHop(hop);
  }

  private static void changeHop(
      PipelineMeta pipelineMeta, ChangeHop change, IEditUndoListener undo, boolean chain)
      throws HopException {
    PipelineHopMeta hop = requireHop(pipelineMeta, change.from(), change.to());
    PipelineHopMeta before = (PipelineHopMeta) hop.clone();
    if (change.enabled() != null) {
      hop.setEnabled(change.enabled());
    }
    undo.changed(
        new PipelineHopMeta[] {before},
        new PipelineHopMeta[] {hop},
        new int[] {pipelineMeta.indexOfPipelineHop(hop)},
        chain);
    pipelineMeta.clearCaches();
    pipelineMeta.setChanged();
  }

  private static void addNote(
      PipelineMeta pipelineMeta, AddNote add, IEditUndoListener undo, boolean chain) {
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
    undo.added(new NotePadMeta[] {note}, new int[] {pipelineMeta.indexOfNote(note)}, chain);
  }

  private static TransformMeta requireTransform(PipelineMeta pipelineMeta, String name)
      throws HopException {
    TransformMeta transform = pipelineMeta.findTransform(name);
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

  private static String message(String key, Object... parameters) {
    return BaseMessages.getString(PKG, key, parameters);
  }

  /**
   * The hops between transform names as they will be once the batch is applied up to the edit being
   * checked: the pipeline's hops without those the batch deletes, with the transforms the batch
   * renames or deletes so far, and the hops it adds so far.
   */
  private static final class HopGraph {
    private final Map<String, Set<String>> next = new HashMap<>();

    static HopGraph of(PipelineMeta pipelineMeta, Set<String> reservedNames) {
      HopGraph graph = new HopGraph();
      for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
        if (hop.getFromTransform() == null || hop.getToTransform() == null) {
          continue;
        }
        String from = hop.getFromTransform().getName().trim();
        String to = hop.getToTransform().getName().trim();
        if (!reservedNames.contains(deletedHop(from, to))) {
          graph.add(from, to);
        }
      }
      return graph;
    }

    void add(String from, String to) {
      next.computeIfAbsent(from, k -> new LinkedHashSet<>()).add(to);
    }

    /** Follow a rename or delete that passed its check. */
    EditCheck track(PipelineEdit edit, EditCheck check) {
      if (check.blocked()) {
        return check;
      }
      if (edit instanceof DeleteTransform delete) {
        rename(delete.name().trim(), null);
      } else if (edit instanceof RenameTransform rename) {
        rename(rename.name().trim(), rename.newName().trim());
      }
      return check;
    }

    private void rename(String oldName, String newName) {
      Set<String> out = next.remove(oldName);
      if (newName != null && out != null) {
        next.computeIfAbsent(newName, k -> new LinkedHashSet<>()).addAll(out);
      }
      for (Set<String> targets : next.values()) {
        if (targets.remove(oldName) && newName != null) {
          targets.add(newName);
        }
      }
    }

    /**
     * The loop a new hop from -> to would close, as from, to, ..., from; or null when there is
     * none.
     */
    List<String> pathBack(String from, String to) {
      Map<String, String> cameFrom = new LinkedHashMap<>();
      Deque<String> queue = new ArrayDeque<>();
      queue.add(to);
      cameFrom.put(to, null);
      while (!queue.isEmpty()) {
        String current = queue.poll();
        if (current.equals(from)) {
          List<String> path = new ArrayList<>();
          for (String at = current; at != null; at = cameFrom.get(at)) {
            path.add(at);
          }
          Collections.reverse(path);
          path.add(0, from);
          return path;
        }
        for (String target : next.getOrDefault(current, Set.of())) {
          if (!cameFrom.containsKey(target)) {
            cameFrom.put(target, current);
            queue.add(target);
          }
        }
      }
      return null;
    }
  }
}
