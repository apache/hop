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

package org.apache.hop.pipeline.transforms.mqtt;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transforms.mqtt.ssl.MqttSslSettings;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;

/**
 * The dialog of the MQTT Publisher and Subscriber: the annotated options of the transform, plus a
 * TLS tab with the annotated {@link MqttSslSettings}.
 */
public abstract class BaseMqttDialog extends BaseTransformDialog {

  private static final Class<?> PKG = BaseMqttDialog.class;

  private final BaseMqttMeta<?, ?> input;
  private GuiCompositeWidgets widgets;
  private GuiCompositeWidgets sslWidgets;
  private boolean loading;
  private String[] inputFields;

  protected BaseMqttDialog(
      Shell parent, IVariables variables, BaseMqttMeta<?, ?> meta, PipelineMeta pipelineMeta) {
    super(parent, variables, meta, pipelineMeta);
    this.input = meta;
  }

  /**
   * @return the title of the dialog
   */
  protected abstract String getTitle();

  /** Called once the widgets exist, for example to list the input fields in a combo. */
  protected void widgetsCreated() {}

  /** Greys out the settings that the chosen options don't use. */
  protected void enableWidgets() {
    boolean auth = isChecked(BaseMqttMeta.WIDGET_REQUIRES_AUTH);
    enable(BaseMqttMeta.WIDGET_USERNAME, auth);
    enable(BaseMqttMeta.WIDGET_PASSWORD, auth);
  }

  @Override
  public String open() {
    createShell(getTitle());
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            BaseMqttMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input,
            w ->
                w.registerExtraGroup(
                    BaseMessages.getString(PKG, "BaseMqttMeta.Tab.Tls"),
                    BaseMqttMeta.TAB_TLS_ORDER,
                    null,
                    this::addTlsWidgets));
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

    widgetsCreated();
    enableWidgets();

    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  private void addTlsWidgets(Composite composite) {
    sslWidgets = new GuiCompositeWidgets(variables);
    sslWidgets.createCompositeWidgets(
        input.getSsl(), null, composite, MqttSslSettings.GUI_PLUGIN_ELEMENT_PARENT_ID, null);
    sslWidgets.setWidgetsContents(
        input.getSsl(), composite, MqttSslSettings.GUI_PLUGIN_ELEMENT_PARENT_ID);
    sslWidgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            if (!loading) {
              input.setChanged();
            }
          }
        });
  }

  /** The option widgets, for tests. */
  protected GuiCompositeWidgets getWidgets() {
    return widgets;
  }

  /** The TLS widgets, for tests. */
  protected GuiCompositeWidgets getSslWidgets() {
    return sslWidgets;
  }

  protected boolean isChecked(String widgetId) {
    return widgets.getWidgetsMap().get(widgetId) instanceof Button button && button.getSelection();
  }

  protected void enable(String widgetId, boolean enabled) {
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
  protected void listInputFieldsOnFocus(String widgetId) {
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
        logError(BaseMessages.getString(PKG, "BaseMqttDialog.Log.UnableToGetFields"), e);
        inputFields = new String[0];
      } finally {
        shell.setCursor(null);
      }
    }
    return inputFields;
  }

  /** Fills a combo without losing the text it holds. */
  private void setComboItems(String widgetId, String[] items) {
    Control control = widgets.getWidgetsMap().get(widgetId);
    boolean wasLoading = loading;
    loading = true;
    try {
      if (control instanceof ComboVar comboVar && !comboVar.isDisposed()) {
        String text = comboVar.getText();
        comboVar.setItems(items);
        comboVar.setText(Utils.isEmpty(text) ? "" : text);
      } else if (control instanceof Combo combo && !combo.isDisposed()) {
        String text = combo.getText();
        combo.setItems(items);
        combo.setText(Utils.isEmpty(text) ? "" : text);
      }
    } finally {
      loading = wasLoading;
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
    widgets.getWidgetsContents(input, BaseMqttMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    if (sslWidgets != null) {
      sslWidgets.getWidgetsContents(input.getSsl(), MqttSslSettings.GUI_PLUGIN_ELEMENT_PARENT_ID);
    }
    // An edited option already marked the transform changed: OK alone does not.
    transformName = wTransformName.getText();
    dispose();
  }
}
