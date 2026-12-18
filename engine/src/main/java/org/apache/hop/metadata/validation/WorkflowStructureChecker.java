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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.ICheckResultSource;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.missing.MissingAction;

/**
 * Checks how the actions of a workflow fit together: hops that lead to an action the workflow does
 * not have, actions that share a name, and actions whose plugin is not installed.
 *
 * <p>The checks only look at the workflow itself. They run no action {@code check()}, open no
 * database connection and need no metadata, so they are as cheap on a server as in Hop GUI.
 */
public final class WorkflowStructureChecker {

  public static final String ERROR_HOP_TO_UNKNOWN_ACTION = "HOP_TO_UNKNOWN_ACTION";
  public static final String ERROR_DUPLICATE_ACTION_NAME = "DUPLICATE_ACTION_NAME";

  private static final Class<?> PKG = WorkflowStructureChecker.class;

  private WorkflowStructureChecker() {}

  /**
   * Check the structure of a workflow.
   *
   * @param workflowMeta the workflow, may be null
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkWorkflow(WorkflowMeta workflowMeta) {
    List<ICheckResult> remarks = checkHopsAndNames(workflowMeta);
    if (workflowMeta == null) {
      return remarks;
    }
    for (ActionMeta actionMeta : workflowMeta.getActions()) {
      ICheckResult remark = checkPlugin(actionMeta);
      if (remark != null) {
        remarks.add(remark);
      }
    }
    return remarks;
  }

  /**
   * Check the hops and the names of a workflow, leaving out the plugins. Verify reports missing
   * plugins per action, as it always has, and adds these.
   *
   * @param workflowMeta the workflow, may be null
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkHopsAndNames(WorkflowMeta workflowMeta) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (workflowMeta == null) {
      return remarks;
    }
    checkHopsDroppedOnLoad(workflowMeta, remarks);
    checkHops(workflowMeta, remarks);
    checkDuplicateNames(workflowMeta, remarks);
    return remarks;
  }

  /**
   * Whether an action plugin with this id is installed.
   *
   * @param pluginId the plugin id, as stored in a workflow
   * @return true when the plugin registry knows the id
   */
  public static boolean isKnownActionPlugin(String pluginId) {
    return !Utils.isEmpty(pluginId)
        && PluginRegistry.getInstance().findPluginWithId(ActionPluginType.class, pluginId) != null;
  }

  /**
   * An action whose plugin is not installed. Loading turns such an action into a {@link
   * MissingAction} placeholder, which keeps its settings so the workflow can be saved again
   * unchanged.
   *
   * @param actionMeta the action
   * @return the remark, or null when the plugin is installed
   */
  public static ICheckResult checkPlugin(ActionMeta actionMeta) {
    if (actionMeta == null || !(actionMeta.getAction() instanceof MissingAction missing)) {
      return null;
    }
    // This is the remark Hop's verify has always made, word for word and without an error code, so
    // translations, lint rules and lint reports that name it keep working.
    return new CheckResult(
        ICheckResult.TYPE_RESULT_ERROR,
        BaseMessages.getString(
            WorkflowMeta.class,
            "WorkflowMeta.CheckResult.ActionPluginNotFound.Description",
            missing.getMissingPluginId()),
        missing);
  }

  /** Loading leaves out a hop with an end it cannot find: report what it left out. */
  private static void checkHopsDroppedOnLoad(
      WorkflowMeta workflowMeta, List<ICheckResult> remarks) {
    for (WorkflowMeta.DroppedHop dropped : workflowMeta.getHopsDroppedOnLoad()) {
      ActionMeta action = dropped.action();
      String message;
      if (action == null) {
        message = BaseMessages.getString(PKG, "WorkflowStructureChecker.HopDroppedOnLoad.NoEnd");
      } else {
        message =
            BaseMessages.getString(
                PKG,
                dropped.actionIsSource()
                    ? "WorkflowStructureChecker.HopDroppedOnLoad.From"
                    : "WorkflowStructureChecker.HopDroppedOnLoad.To",
                action.getName());
      }
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              ERROR_HOP_TO_UNKNOWN_ACTION,
              message,
              source(action)));
    }
  }

  /** A hop built in code can still point at an action that was never added, or was removed. */
  private static void checkHops(WorkflowMeta workflowMeta, List<ICheckResult> remarks) {
    for (WorkflowHopMeta hop : workflowMeta.getWorkflowHops()) {
      ActionMeta from = hop.getFromAction();
      ActionMeta to = hop.getToAction();
      boolean fromKnown = isInWorkflow(workflowMeta, from);
      boolean toKnown = isInWorkflow(workflowMeta, to);
      if (fromKnown && toKnown) {
        continue;
      }
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              ERROR_HOP_TO_UNKNOWN_ACTION,
              BaseMessages.getString(
                  PKG, "WorkflowStructureChecker.HopToUnknownAction", name(from), name(to)),
              source(fromKnown ? from : (toKnown ? to : null))));
    }
  }

  /**
   * Hops find their actions by name, ignoring case, and take the first match. A second action with
   * the same name is never reached that way.
   */
  private static void checkDuplicateNames(WorkflowMeta workflowMeta, List<ICheckResult> remarks) {
    Map<String, List<ActionMeta>> byName = new LinkedHashMap<>();
    for (ActionMeta actionMeta : workflowMeta.getActions()) {
      if (Utils.isEmpty(actionMeta.getName())) {
        continue;
      }
      byName
          .computeIfAbsent(actionMeta.getName().toLowerCase(Locale.ROOT), k -> new ArrayList<>())
          .add(actionMeta);
    }
    for (List<ActionMeta> sameName : byName.values()) {
      for (int i = 1; i < sameName.size(); i++) {
        ActionMeta duplicate = sameName.get(i);
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                ERROR_DUPLICATE_ACTION_NAME,
                BaseMessages.getString(
                    PKG, "WorkflowStructureChecker.DuplicateActionName", duplicate.getName()),
                source(duplicate)));
      }
    }
  }

  /** Hops are saved by name, so an action is in the workflow by name. */
  private static boolean isInWorkflow(WorkflowMeta workflowMeta, ActionMeta actionMeta) {
    return actionMeta != null
        && !Utils.isEmpty(actionMeta.getName())
        && workflowMeta.findAction(actionMeta.getName()) != null;
  }

  /** Verify reports an action's remarks against the action itself, so these do too. */
  private static ICheckResultSource source(ActionMeta actionMeta) {
    return actionMeta == null ? null : actionMeta.getAction();
  }

  private static String name(ActionMeta actionMeta) {
    return actionMeta == null || actionMeta.getName() == null ? "?" : actionMeta.getName();
  }
}
