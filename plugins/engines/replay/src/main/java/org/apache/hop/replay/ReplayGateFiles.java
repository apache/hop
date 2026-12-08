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

package org.apache.hop.replay;

import java.io.InputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.file.IHasFilename;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.CurrentDirectoryResolver;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.engine.IWorkflowEngine;

/**
 * The files a Pipeline or Workflow action runs, each with a SHA-256 of its bytes: its pipeline or
 * workflow, and the pipelines and workflows that one runs in turn through Pipeline and Workflow
 * actions, mappings and executors. Any change to a file changes its hash, a save that only changes
 * the layout too.
 *
 * <p>Other actions, such as an SQL or Shell action with a script file, are not followed. A file
 * name that only resolves while the action runs, such as one built from a parameter of a child
 * pipeline, can't be followed either: it is left out, and logged at the detailed level.
 */
public final class ReplayGateFiles {

  /** The actions whose files are followed: Pipeline and Workflow. */
  private static final Set<String> FILE_ACTIONS = Set.of("PIPELINE", "WORKFLOW");

  private static final String SNAPSHOT_PREFIX = "replay-gate-files:";
  private static final int MAX_DEPTH = 20;

  /** Loads the object a transform or action refers to. */
  @FunctionalInterface
  private interface ReferenceLoader {
    IHasFilename load(int index, IVariables variables) throws Exception;
  }

  private ReplayGateFiles() {}

  /**
   * The files the action runs, by file name, with the SHA-256 of each. Empty for an action that
   * isn't a Pipeline or Workflow action. The variables are copied: loading a file doesn't change
   * the running workflow.
   *
   * @throws HopException when the files can't be worked out at all
   */
  public static Map<String, String> hashes(
      ActionMeta actionMeta,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      ILogChannel log)
      throws HopException {
    Map<String, String> hashes = new TreeMap<>();
    if (actionMeta == null || !runsFiles(actionMeta.getAction())) {
      return hashes;
    }
    try {
      IVariables copy = new Variables();
      copy.initializeFrom(variables);
      IAction action = actionMeta.getAction();
      visit(
          action.getReferencedObjectDescriptions(),
          action.isReferencedObjectEnabled(),
          (index, v) -> action.loadReferencedObject(index, metadataProvider, v),
          metadataProvider,
          copy,
          log,
          hashes,
          new HashSet<>(),
          0);
      return hashes;
    } catch (Throwable e) {
      throw new HopException(
          "Unable to work out the files that action '" + actionMeta.getName() + "' runs", e);
    }
  }

  /**
   * Keeps the hashes of the files a gated action runs, just before it runs, for its seal: a file
   * changed while the action runs then counts as a change. Does nothing for a gate without the
   * option.
   */
  public static void snapshot(IWorkflowEngine<?> workflow, ActionMeta actionMeta, ILogChannel log) {
    if (workflow == null || actionMeta == null || workflow.getExtensionDataMap() == null) {
      return;
    }
    ReplayGate gate = ReplayGateUtil.getReplayGate(actionMeta);
    if (gate == null || !gate.isEnabled() || !gate.isRerunWhenFilesChanged()) {
      return;
    }
    try {
      Map<String, String> hashes =
          hashes(actionMeta, workflow.getMetadataProvider(), workflow, log);
      synchronized (workflow.getExtensionDataMap()) {
        workflow.getExtensionDataMap().put(snapshotKey(actionMeta), hashes);
      }
    } catch (HopException e) {
      if (log != null) {
        log.logError(e.getMessage(), e);
      }
    }
  }

  /** The hashes {@link #snapshot} kept for the action, or null when there are none. */
  @SuppressWarnings("unchecked")
  public static Map<String, String> takeSnapshot(
      IWorkflowEngine<?> workflow, ActionMeta actionMeta) {
    if (workflow == null || actionMeta == null || workflow.getExtensionDataMap() == null) {
      return null;
    }
    Object stored;
    synchronized (workflow.getExtensionDataMap()) {
      stored = workflow.getExtensionDataMap().remove(snapshotKey(actionMeta));
    }
    return stored instanceof Map<?, ?> map ? (Map<String, String>) map : null;
  }

  /**
   * The files that changed since the sealed hashes: with another hash, gone, or new, sorted by
   * name. Empty when nothing changed.
   */
  public static List<String> changedFiles(Map<String, String> sealed, Map<String, String> now) {
    List<String> changed = new ArrayList<>();
    for (Map.Entry<String, String> entry : sealed.entrySet()) {
      if (!Objects.equals(entry.getValue(), now.get(entry.getKey()))) {
        changed.add(entry.getKey());
      }
    }
    for (String file : now.keySet()) {
      if (!sealed.containsKey(file)) {
        changed.add(file);
      }
    }
    Collections.sort(changed);
    return changed;
  }

  /** Whether the action is a Pipeline or Workflow action. */
  private static boolean runsFiles(IAction action) {
    return action != null
        && action.getPluginId() != null
        && FILE_ACTIONS.contains(action.getPluginId());
  }

  private static String snapshotKey(ActionMeta actionMeta) {
    return SNAPSHOT_PREFIX + actionMeta.getName();
  }

  private static void visit(
      String[] descriptions,
      boolean[] enabled,
      ReferenceLoader loader,
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      ILogChannel log,
      Map<String, String> hashes,
      Set<String> visited,
      int depth) {
    if (descriptions == null || depth > MAX_DEPTH) {
      return;
    }
    for (int index = 0; index < descriptions.length; index++) {
      if (enabled != null && index < enabled.length && !enabled[index]) {
        continue;
      }
      IHasFilename referenced;
      try {
        referenced = loader.load(index, variables);
      } catch (Exception e) {
        skipped(log, descriptions[index], e.getMessage());
        continue;
      }
      if (!(referenced instanceof PipelineMeta) && !(referenced instanceof WorkflowMeta)) {
        continue;
      }
      String filename = referenced.getFilename();
      if (StringUtils.isEmpty(filename) || !visited.add(filename)) {
        continue;
      }
      String hash = sha256(filename, variables);
      if (hash == null) {
        skipped(log, filename, "the file can't be read");
        continue;
      }
      hashes.put(filename, hash);
      // What the file runs resolves its file names from the folder of that file
      IVariables fileVariables =
          new CurrentDirectoryResolver().resolveCurrentDirectory(variables, filename);
      if (referenced instanceof PipelineMeta pipelineMeta) {
        for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
          ITransformMeta transform = transformMeta.getTransform();
          if (transform == null) {
            continue;
          }
          visitSafely(
              log,
              transformMeta.getName(),
              () ->
                  visit(
                      transform.getReferencedObjectDescriptions(),
                      transform.isReferencedObjectEnabled(),
                      (i, v) -> transform.loadReferencedObject(i, metadataProvider, v),
                      metadataProvider,
                      fileVariables,
                      log,
                      hashes,
                      visited,
                      depth + 1));
        }
      } else {
        for (ActionMeta child : ((WorkflowMeta) referenced).getActions()) {
          IAction action = child.getAction();
          if (!runsFiles(action)) {
            continue;
          }
          visitSafely(
              log,
              child.getName(),
              () ->
                  visit(
                      action.getReferencedObjectDescriptions(),
                      action.isReferencedObjectEnabled(),
                      (i, v) -> action.loadReferencedObject(i, metadataProvider, v),
                      metadataProvider,
                      fileVariables,
                      log,
                      hashes,
                      visited,
                      depth + 1));
        }
      }
    }
  }

  /** A transform or action that fails to list its references doesn't stop the others. */
  private static void visitSafely(ILogChannel log, String name, Runnable visit) {
    try {
      visit.run();
    } catch (RuntimeException e) {
      skipped(log, name, e.getMessage());
    }
  }

  private static void skipped(ILogChannel log, String what, String why) {
    if (log != null && log.isDetailed()) {
      log.logDetailed(
          "Replay Gate: the files of "
              + what
              + " are not checked for changes"
              + (StringUtils.isEmpty(why) ? "" : ": " + why));
    }
  }

  /** The SHA-256 of the bytes of a file, or null when it can't be read. */
  static String sha256(String filename, IVariables variables) {
    try (InputStream in = HopVfs.getInputStream(filename, variables)) {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] buffer = new byte[8192];
      int read;
      while ((read = in.read(buffer)) > 0) {
        digest.update(buffer, 0, read);
      }
      StringBuilder hex = new StringBuilder();
      for (byte value : digest.digest()) {
        hex.append(String.format("%02x", value));
      }
      return hex.toString();
    } catch (Exception e) {
      return null;
    }
  }
}
