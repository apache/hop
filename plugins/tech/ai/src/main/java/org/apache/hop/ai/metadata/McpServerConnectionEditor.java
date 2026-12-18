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
package org.apache.hop.ai.metadata;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.ai.engine.AiMcpTools;
import org.apache.hop.core.Const;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.BusyIndicator;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;

/**
 * The editor of an MCP server connection, with a button that connects and lists the tools the
 * connection offers. Found through the name of {@link McpServerConnection}: don't move it.
 */
public class McpServerConnectionEditor extends MetadataEditor<McpServerConnection> {
  private static final Class<?> PKG = McpServerConnectionEditor.class;

  private TextVar wName;
  private Composite wWidgetsComposite;
  private GuiCompositeWidgets guiCompositeWidgets;

  public McpServerConnectionEditor(
      HopGui hopGui, MetadataManager<McpServerConnection> manager, McpServerConnection metadata) {
    super(hopGui, manager, metadata);
  }

  @Override
  public void createControl(Composite parent) {
    PropsUi props = PropsUi.getInstance();
    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin();

    wName =
        createNameField(
            parent,
            BaseMessages.getString(PKG, "McpServerConnectionEditor.Name.Label"),
            middle,
            margin);

    wWidgetsComposite = new Composite(parent, SWT.NONE);
    PropsUi.setLook(wWidgetsComposite);
    wWidgetsComposite.setLayout(new FormLayout());
    FormData fdWidgetsComposite = new FormData();
    fdWidgetsComposite.top = new FormAttachment(wName, margin);
    fdWidgetsComposite.left = new FormAttachment(0, 0);
    fdWidgetsComposite.right = new FormAttachment(100, 0);
    fdWidgetsComposite.bottom = new FormAttachment(100, 0);
    wWidgetsComposite.setLayoutData(fdWidgetsComposite);

    guiCompositeWidgets = new GuiCompositeWidgets(manager.getVariables());
    guiCompositeWidgets.createCompositeWidgets(
        metadata, null, wWidgetsComposite, McpServerConnection.GUI_WIDGETS_PARENT_ID, null);
    guiCompositeWidgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            setChanged();
          }
        });

    if (EnvironmentUtils.getInstance().isWeb()) {
      // Hop Web doesn't start server processes: Streamable HTTP only.
      Control transport =
          guiCompositeWidgets.getWidgetsMap().get(McpServerConnection.WIDGET_TRANSPORT);
      String stdio = McpTransportType.STDIO.getDescription();
      if (transport instanceof Combo combo && combo.indexOf(stdio) >= 0) {
        combo.remove(stdio);
      }
    }

    setWidgetsContent();
    resetChanged();
    wName.addListener(SWT.Modify, e -> setChanged());
  }

  @Override
  public void setWidgetsContent() {
    wName.setText(Const.NVL(metadata.getName(), ""));
    guiCompositeWidgets.setWidgetsContents(
        metadata, wWidgetsComposite, McpServerConnection.GUI_WIDGETS_PARENT_ID);
  }

  @Override
  public void getWidgetsContent(McpServerConnection meta) {
    meta.setName(wName.getText());
    guiCompositeWidgets.getWidgetsContents(meta, McpServerConnection.GUI_WIDGETS_PARENT_ID);
  }

  @Override
  public Button[] createButtonsForButtonBar(Composite composite) {
    Button wTest = new Button(composite, SWT.PUSH);
    wTest.setText(BaseMessages.getString(PKG, "McpServerConnectionEditor.Test.Button"));
    wTest.addListener(SWT.Selection, e -> test());
    return new Button[] {wTest};
  }

  /** Connect with what the editor shows, saved or not, and list the tools it would offer. */
  private void test() {
    McpServerConnection connection = new McpServerConnection();
    getWidgetsContent(connection);
    List<String> lines = new ArrayList<>();
    Exception[] error = new Exception[1];
    BusyIndicator.showWhile(
        getShell().getDisplay(),
        () -> {
          try (AiMcpTools tools = AiMcpTools.open(connection, manager.getVariables())) {
            for (AiMcpTools.Tool tool : tools.tools().values()) {
              lines.add(
                  BaseMessages.getString(
                      PKG,
                      tool.readOnly()
                          ? "McpServerConnectionEditor.Test.Tool.ReadOnly"
                          : "McpServerConnectionEditor.Test.Tool.MayChange",
                      tool.specification().name()));
            }
          } catch (Exception e) {
            error[0] = e;
          }
        });
    if (error[0] != null) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "McpServerConnectionEditor.Test.Error.Title"),
          BaseMessages.getString(
              PKG, "McpServerConnectionEditor.Test.Error.Message", connection.getName()),
          error[0]);
      return;
    }
    MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
    box.setText(BaseMessages.getString(PKG, "McpServerConnectionEditor.Test.Success.Title"));
    box.setMessage(
        lines.isEmpty()
            ? BaseMessages.getString(PKG, "McpServerConnectionEditor.Test.NoTools")
            : BaseMessages.getString(
                PKG,
                "McpServerConnectionEditor.Test.Success.Message",
                Integer.toString(lines.size()),
                String.join("\n", lines)));
    box.open();
  }

  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }
}
