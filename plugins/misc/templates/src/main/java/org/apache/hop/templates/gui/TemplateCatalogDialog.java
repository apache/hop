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

package org.apache.hop.templates.gui;

import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Shell;

/** Edits one template catalog. The caller checks and saves what comes back. */
public class TemplateCatalogDialog {
  private static final Class<?> PKG = TemplatesGuiPlugin.class;

  private final Shell parent;
  private final IVariables variables;
  private final TemplateCatalogSource source;
  private boolean ok;

  /**
   * @param parent the parent shell
   * @param variables to offer in the fields
   * @param source the catalog to edit; changed when the user presses OK
   */
  public TemplateCatalogDialog(Shell parent, IVariables variables, TemplateCatalogSource source) {
    this.parent = parent;
    this.variables = variables;
    this.source = source;
  }

  /**
   * @return true when the user pressed OK
   */
  public boolean open() {
    Shell shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);
    PropsUi.setLook(shell);
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    shell.setText(BaseMessages.getString(PKG, "TemplateCatalogDialog.Shell.Title"));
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
            TemplateCatalogSource.GUI_PLUGIN_ELEMENT_PARENT_ID,
            source);

    wOk.addListener(
        SWT.Selection,
        e -> {
          widgets.getWidgetsContents(source, TemplateCatalogSource.GUI_PLUGIN_ELEMENT_PARENT_ID);
          ok = true;
          shell.dispose();
        });
    wCancel.addListener(SWT.Selection, e -> shell.dispose());

    BaseTransformDialog.setSize(shell);
    shell.setSize(Math.max(shell.getSize().x, 640), Math.max(shell.getSize().y, 420));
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
