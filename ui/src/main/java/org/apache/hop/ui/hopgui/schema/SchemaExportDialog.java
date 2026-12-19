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

package org.apache.hop.ui.hopgui.schema;

import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.schema.HopSchemaExportOptions;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Shell;

/** Asks where to export the schemas to, and which. */
public class SchemaExportDialog {
  private static final Class<?> PKG = HopGuiSchemaPlugin.class;

  private final Shell parent;
  private final IVariables variables;
  private final HopSchemaExportOptions options;
  private Shell shell;
  private boolean ok;

  /**
   * @param parent the parent shell
   * @param variables to offer in the folder field
   * @param options what to export; changed when the user presses OK
   */
  public SchemaExportDialog(Shell parent, IVariables variables, HopSchemaExportOptions options) {
    this.parent = parent;
    this.variables = variables;
    this.options = options;
  }

  /**
   * @return true when the user pressed OK
   */
  public boolean open() {
    ok = false;
    shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);
    PropsUi.setLook(shell);
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    shell.setText(BaseMessages.getString(PKG, "SchemaExportDialog.Shell.Title"));
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    shell.setLayout(layout);

    Button wOk = new Button(shell, SWT.PUSH);
    wOk.setText(BaseMessages.getString("System.Button.OK"));
    Button wCancel = new Button(shell, SWT.PUSH);
    wCancel.setText(BaseMessages.getString("System.Button.Cancel"));
    BaseTransformDialog.positionBottomButtons(
        shell, new Button[] {wOk, wCancel}, PropsUi.getMargin(), null);

    GuiCompositeWidgets widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            null,
            wOk,
            HopSchemaExportOptions.GUI_PLUGIN_ELEMENT_PARENT_ID,
            options);

    wOk.addListener(
        SWT.Selection,
        e -> {
          widgets.getWidgetsContents(options, HopSchemaExportOptions.GUI_PLUGIN_ELEMENT_PARENT_ID);
          ok = true;
          shell.dispose();
        });
    wCancel.addListener(SWT.Selection, e -> shell.dispose());

    BaseTransformDialog.setSize(shell);
    shell.setSize(Math.max(shell.getSize().x, 640), Math.max(shell.getSize().y, 300));
    shell.open();
    Display display = parent.getDisplay();
    while (!shell.isDisposed()) {
      if (!display.readAndDispatch()) {
        display.sleep();
      }
    }
    return ok;
  }
}
