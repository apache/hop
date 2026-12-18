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

package org.apache.hop.mcp.config;

import org.apache.hop.core.Const;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.BusyIndicator;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;

/**
 * The editor of an MCP configuration, with a button that harvests the active project with it. Found
 * through the name of {@link McpConfiguration}: don't move it.
 */
@GuiPlugin(description = "Editor for MCP configuration metadata")
public class McpConfigurationEditor extends MetadataEditor<McpConfiguration> {
  private static final Class<?> PKG = McpConfigurationEditor.class;

  private TextVar wName;
  private Composite wWidgetsComposite;
  private GuiCompositeWidgets guiCompositeWidgets;

  public McpConfigurationEditor(
      HopGui hopGui, MetadataManager<McpConfiguration> manager, McpConfiguration metadata) {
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
            BaseMessages.getString(PKG, "McpConfigurationEditor.Name.Label"),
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
        metadata, null, wWidgetsComposite, McpConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID, null);
    guiCompositeWidgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            setChanged();
          }
        });

    setWidgetsContent();
    resetChanged();
    wName.addListener(SWT.Modify, e -> setChanged());
  }

  @Override
  public void setWidgetsContent() {
    wName.setText(Const.NVL(metadata.getName(), ""));
    guiCompositeWidgets.setWidgetsContents(
        metadata, wWidgetsComposite, McpConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  @Override
  public void getWidgetsContent(McpConfiguration meta) {
    meta.setName(wName.getText());
    guiCompositeWidgets.getWidgetsContents(meta, McpConfiguration.GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  @Override
  public Button[] createButtonsForButtonBar(Composite composite) {
    Button wHarvest = new Button(composite, SWT.PUSH);
    wHarvest.setText(BaseMessages.getString(PKG, "McpConfigurationEditor.Harvest.Button"));
    wHarvest.addListener(SWT.Selection, e -> harvest());
    return new Button[] {wHarvest};
  }

  /** Harvest with what the editor shows, saved or not, into the configured knowledge store. */
  private void harvest() {
    McpConfiguration configuration = new McpConfiguration();
    getWidgetsContent(configuration);
    McpHarvester harvester =
        new McpHarvester(LogChannel.UI, manager.getVariables(), manager.getMetadataProvider());
    McpHarvester.Result[] result = new McpHarvester.Result[1];
    Exception[] error = new Exception[1];
    BusyIndicator.showWhile(
        getShell().getDisplay(),
        () -> {
          try {
            result[0] = harvester.harvest(configuration);
          } catch (Exception e) {
            error[0] = e;
          }
        });
    if (error[0] != null) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "McpConfigurationEditor.Harvest.Error.Title"),
          BaseMessages.getString(
              PKG, "McpConfigurationEditor.Harvest.Error.Message", configuration.getName()),
          error[0]);
      return;
    }
    MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
    box.setText(BaseMessages.getString(PKG, "McpConfigurationEditor.Harvest.Success.Title"));
    box.setMessage(
        BaseMessages.getString(
            PKG,
            "McpConfigurationEditor.Harvest.Success.Message",
            Integer.toString(result[0].added()),
            Integer.toString(result[0].updated()),
            Integer.toString(result[0].removed()),
            Integer.toString(result[0].unchanged())));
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
