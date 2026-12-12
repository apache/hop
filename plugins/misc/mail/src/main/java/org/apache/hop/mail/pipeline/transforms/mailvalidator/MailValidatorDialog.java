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

package org.apache.hop.mail.pipeline.transforms.mailvalidator;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;

public class MailValidatorDialog extends BaseTransformDialog {

  private static final Class<?> PKG = MailValidatorMeta.class;

  private final MailValidatorMeta input;
  private GuiCompositeWidgets widgets;
  private boolean loading;
  private String[] inputFields;

  public MailValidatorDialog(
      Shell parent,
      IVariables variables,
      MailValidatorMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(BaseMessages.getString(PKG, "MailValidatorDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            MailValidatorMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input);
    widgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            if (!loading) {
              input.setChanged();
            }
            enableWidgets();
          }
        });

    listInputFieldsOnFocus(MailValidatorMeta.WIDGET_EMAIL_FIELD);
    listInputFieldsOnFocus(MailValidatorMeta.WIDGET_SMTP_SERVER_FIELD);
    enableWidgets();

    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  /** The option widgets, for tests. */
  GuiCompositeWidgets getWidgets() {
    return widgets;
  }

  /** Greys out the settings that the chosen options don't use. */
  private void enableWidgets() {
    boolean asString = isChecked(MailValidatorMeta.WIDGET_RESULT_AS_STRING);
    enable(MailValidatorMeta.WIDGET_VALID_MESSAGE, asString);
    enable(MailValidatorMeta.WIDGET_NOT_VALID_MESSAGE, asString);

    boolean mailbox = isMailboxLevel();
    boolean fromField = isChecked(MailValidatorMeta.WIDGET_SMTP_SERVER_FROM_FIELD);
    enable(MailValidatorMeta.WIDGET_SENDER, mailbox);
    enable(MailValidatorMeta.WIDGET_HELO_NAME, mailbox);
    enable(MailValidatorMeta.WIDGET_TIMEOUT, mailbox);
    enable(MailValidatorMeta.WIDGET_SMTP_SERVER_FROM_FIELD, mailbox);
    enable(MailValidatorMeta.WIDGET_SMTP_SERVER, mailbox && !fromField);
    enable(MailValidatorMeta.WIDGET_SMTP_SERVER_FIELD, mailbox && fromField);
  }

  private boolean isMailboxLevel() {
    return MailValidationLevel.MAILBOX
        .getDescription()
        .equals(textOf(MailValidatorMeta.WIDGET_VALIDATION_LEVEL));
  }

  private boolean isChecked(String widgetId) {
    return widgets.getWidgetsMap().get(widgetId) instanceof Button button && button.getSelection();
  }

  private void enable(String widgetId, boolean enabled) {
    Control widget = widgets.getWidgetsMap().get(widgetId);
    if (widget != null && !widget.isDisposed()) {
      widget.setEnabled(enabled);
    }
    Control label = widgets.getLabelsMap().get(widgetId);
    if (label != null && !label.isDisposed()) {
      label.setEnabled(enabled);
    }
  }

  /**
   * Lists the input fields when the combo gets focus. Looking them up when the dialog opens would
   * make it wait for whatever the upstream transforms need to describe their fields.
   */
  private void listInputFieldsOnFocus(String widgetId) {
    Control control = widgets.getWidgetsMap().get(widgetId);
    Control focusControl =
        control instanceof ComboVar comboVar ? comboVar.getCComboWidget() : control;
    if (focusControl != null) {
      focusControl.addListener(SWT.FocusIn, e -> setComboItems(widgetId, inputFields()));
    }
  }

  private String[] inputFields() {
    if (inputFields == null) {
      shell.setCursor(shell.getDisplay().getSystemCursor(SWT.CURSOR_WAIT));
      try {
        IRowMeta fields = pipelineMeta.getPrevTransformFields(variables, transformName);
        inputFields = fields == null ? new String[0] : fields.getFieldNames();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "MailValidatorDialog.Log.UnableToGetFields"), e);
        inputFields = new String[0];
      } finally {
        shell.setCursor(null);
      }
    }
    return inputFields;
  }

  /** Fills a combo without losing the text it holds. */
  private void setComboItems(String widgetId, String[] items) {
    String text = textOf(widgetId);
    boolean wasLoading = loading;
    loading = true;
    try {
      widgets.setComboValues(widgetId, items);
      setText(widgetId, text);
    } finally {
      loading = wasLoading;
    }
  }

  private String textOf(String widgetId) {
    Control control = widgets.getWidgetsMap().get(widgetId);
    if (control instanceof ComboVar comboVar && !comboVar.isDisposed()) {
      return comboVar.getText();
    }
    if (control instanceof Combo combo && !combo.isDisposed()) {
      return combo.getText();
    }
    return "";
  }

  private void setText(String widgetId, String text) {
    if (Utils.isEmpty(text)) {
      return;
    }
    Control control = widgets.getWidgetsMap().get(widgetId);
    if (control instanceof ComboVar comboVar && !comboVar.isDisposed()) {
      comboVar.setText(text);
    } else if (control instanceof Combo combo && !combo.isDisposed()) {
      combo.setText(text);
    }
  }

  private void cancel() {
    transformName = null;
    input.setChanged(changed);
    dispose();
  }

  private void ok() {
    if (Utils.isEmpty(wTransformName.getText())) {
      return;
    }
    widgets.getWidgetsContents(input, MailValidatorMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    // An edited option already marked the transform changed: OK alone does not.
    transformName = wTransformName.getText();
    dispose();
  }
}
