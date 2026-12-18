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

import org.apache.hop.core.Const;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.workflow.action.ActionDialog;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.IAction;
import org.eclipse.swt.widgets.Shell;

/**
 * Edits a {@link ActionQlikView}: the QMS, the task and the password of its EDX trigger, the
 * distribution service, and whether to wait for the end of the task. The widgets are built from the
 * annotated fields of the action.
 */
public class ActionQlikViewDialog extends ActionDialog {

  private static final Class<?> PKG = ActionQlikView.class;

  private ActionQlikView action;

  private boolean changed;

  private GuiCompositeWidgets widgets;

  /**
   * Creates the dialog, as Hop GUI does for the action.
   *
   * @param parent the parent shell
   * @param action the action to edit
   * @param workflowMeta the workflow of the action
   * @param variables resolves the variables of the fields
   */
  public ActionQlikViewDialog(
      Shell parent, IAction action, WorkflowMeta workflowMeta, IVariables variables) {
    super(parent, workflowMeta, variables);
    this.action = (ActionQlikView) action;
  }

  /** {@inheritDoc} */
  @Override
  public IAction open() {
    createShell(BaseMessages.getString(PKG, "ActionQlikView.Name"), action);
    shell.setMinimumSize(600, 400);
    changed = action.hasChanged();
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();
    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell, variables, wName, wOk, ActionQlikView.GUI_PLUGIN_ELEMENT_PARENT_ID, action);
    // The name isn't an annotated widget
    wName.setText(Const.NVL(action.getName(), ""));
    action.setChanged(changed);
    focusActionName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return action;
  }

  /** {@inheritDoc} */
  @Override
  protected void onActionNameModified() {
    action.setChanged();
  }

  private void cancel() {
    action.setChanged(changed);
    action = null;
    dispose();
  }

  private void ok() {
    action.setName(wName.getText());
    widgets.getWidgetsContents(action, ActionQlikView.GUI_PLUGIN_ELEMENT_PARENT_ID);
    action.setChanged();
    dispose();
  }
}
