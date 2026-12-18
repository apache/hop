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

package org.apache.hop.mcp.store;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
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
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;

/**
 * The editor of an MCP knowledge store: a name, the store type and the widgets of that type. Found
 * through the name of {@link McpKnowledgeStoreMeta}: don't move it.
 */
@GuiPlugin(description = "Editor for MCP knowledge store metadata")
public class McpKnowledgeStoreMetaEditor extends MetadataEditor<McpKnowledgeStoreMeta> {
  private static final Class<?> PKG = McpKnowledgeStoreMetaEditor.class;

  private final McpKnowledgeStoreMeta workingMeta;

  /** The settings per type name, so switching back and forth between types loses nothing. */
  private final Map<String, IMcpKnowledgeStore> typeMap = new HashMap<>();

  private TextVar wName;
  private CCombo wType;
  private Composite wTypeComp;
  private GuiCompositeWidgets guiCompositeWidgets;
  private boolean changingType;

  public McpKnowledgeStoreMetaEditor(
      HopGui hopGui,
      MetadataManager<McpKnowledgeStoreMeta> manager,
      McpKnowledgeStoreMeta metadata) {
    super(hopGui, manager, metadata);
    this.workingMeta = new McpKnowledgeStoreMeta(metadata);
    if (workingMeta.getStore() == null) {
      // A new knowledge store starts as the SQLite store that comes with this plugin.
      try {
        workingMeta.setStore(McpKnowledgeStoreMeta.createStore(SqliteMcpKnowledgeStore.PLUGIN_ID));
      } catch (HopException e) {
        hopGui.getLog().logError("Unable to create a SQLite MCP knowledge store", e);
      }
    }
    if (workingMeta.getStore() != null) {
      typeMap.put(workingMeta.getStore().getPluginName(), workingMeta.getStore());
    }
  }

  @Override
  public void createControl(Composite parent) {
    PropsUi props = PropsUi.getInstance();
    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin();

    wName =
        createNameField(
            parent,
            BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.Name.Label"),
            middle,
            margin);

    Label wlType = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlType);
    wlType.setText(BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.Type.Label"));
    FormData fdlType = new FormData();
    fdlType.top = new FormAttachment(wName, margin);
    fdlType.left = new FormAttachment(0, 0);
    fdlType.right = new FormAttachment(middle, -margin);
    wlType.setLayoutData(fdlType);
    wType = new CCombo(parent, SWT.READ_ONLY | SWT.BORDER);
    PropsUi.setLook(wType);
    wType.setItems(getTypeNames());
    FormData fdType = new FormData();
    fdType.top = new FormAttachment(wlType, 0, SWT.CENTER);
    fdType.left = new FormAttachment(middle, 0);
    fdType.right = new FormAttachment(100, 0);
    wType.setLayoutData(fdType);

    // The widgets of the selected type go here. With groups on the type's fields the composite
    // widgets add their own scrolled area.
    //
    wTypeComp = new Composite(parent, SWT.NONE);
    PropsUi.setLook(wTypeComp);
    wTypeComp.setLayout(new FormLayout());
    FormData fdTypeComp = new FormData();
    fdTypeComp.top = new FormAttachment(wType, margin);
    fdTypeComp.left = new FormAttachment(0, 0);
    fdTypeComp.right = new FormAttachment(100, 0);
    fdTypeComp.bottom = new FormAttachment(100, 0);
    wTypeComp.setLayoutData(fdTypeComp);

    addTypeWidgets();
    setWidgetsContent();
    resetChanged();

    wName.addListener(SWT.Modify, e -> setChanged());
    wType.addListener(SWT.Selection, e -> changeType());
  }

  private String[] getTypeNames() {
    List<String> names = new ArrayList<>();
    try {
      McpKnowledgeStorePluginType.registerWithHop();
    } catch (HopException e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.ChangeType.Error.Title"),
          BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.ChangeType.Error.Message"),
          e);
    }
    for (IPlugin plugin :
        PluginRegistry.getInstance().getPlugins(McpKnowledgeStorePluginType.class)) {
      names.add(plugin.getName());
    }
    names.sort(String.CASE_INSENSITIVE_ORDER);
    return names.toArray(new String[0]);
  }

  private void addTypeWidgets() {
    for (Control child : wTypeComp.getChildren()) {
      child.dispose();
    }
    guiCompositeWidgets = null;
    IMcpKnowledgeStore store = workingMeta.getStore();
    if (store == null && wType.getItemCount() == 0) {
      //
      Label wlNoTypes = new Label(wTypeComp, SWT.WRAP);
      PropsUi.setLook(wlNoTypes);
      wlNoTypes.setText(BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.NoTypes.Message"));
      FormData fdlNoTypes = new FormData();
      fdlNoTypes.top = new FormAttachment(0, PropsUi.getMargin());
      fdlNoTypes.left = new FormAttachment(0, 0);
      fdlNoTypes.right = new FormAttachment(100, 0);
      wlNoTypes.setLayoutData(fdlNoTypes);
    } else if (store != null) {
      guiCompositeWidgets = new GuiCompositeWidgets(manager.getVariables());
      guiCompositeWidgets.createCompositeWidgets(
          store, null, wTypeComp, McpKnowledgeStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID, null);
      guiCompositeWidgets.setWidgetsListener(
          new GuiCompositeWidgetsAdapter() {
            @Override
            public void widgetModified(
                GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
              setChanged();
            }
          });
    }
    wTypeComp.layout(true, true);
  }

  private void changeType() {
    if (changingType) {
      return;
    }
    changingType = true;
    try {
      getWidgetsContent(workingMeta);
      String typeName = wType.getText();
      IMcpKnowledgeStore store = typeMap.get(typeName);
      if (store == null) {
        IPlugin plugin =
            PluginRegistry.getInstance()
                .findPluginWithName(McpKnowledgeStorePluginType.class, typeName);
        if (plugin == null) {
          return;
        }
        store = McpKnowledgeStoreMeta.createStore(plugin.getIds()[0]);
        typeMap.put(typeName, store);
      }
      workingMeta.setStore(store);
      addTypeWidgets();
      setWidgetsContent();
      setChanged();
    } catch (HopException e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.ChangeType.Error.Title"),
          BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.ChangeType.Error.Message"),
          e);
    } finally {
      changingType = false;
    }
  }

  @Override
  public void setWidgetsContent() {
    wName.setText(Const.NVL(workingMeta.getName(), ""));
    IMcpKnowledgeStore store = workingMeta.getStore();
    if (store == null) {
      wType.setText("");
      return;
    }
    wType.setText(Const.NVL(store.getPluginName(), ""));
    if (guiCompositeWidgets != null) {
      guiCompositeWidgets.setWidgetsContents(
          store, wTypeComp, McpKnowledgeStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    }
  }

  @Override
  public void getWidgetsContent(McpKnowledgeStoreMeta meta) {
    meta.setName(wName.getText());
    meta.setStore(workingMeta.getStore());
    if (meta.getStore() != null && guiCompositeWidgets != null) {
      guiCompositeWidgets.getWidgetsContents(
          meta.getStore(), McpKnowledgeStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    }
  }

  @Override
  public Button[] createButtonsForButtonBar(Composite composite) {
    Button wTest = new Button(composite, SWT.PUSH);
    wTest.setText(BaseMessages.getString(PKG, "System.Button.Test"));
    wTest.addListener(SWT.Selection, e -> test());
    return new Button[] {wTest};
  }

  private void test() {
    McpKnowledgeStoreMeta meta = new McpKnowledgeStoreMeta(workingMeta);
    getWidgetsContent(meta);
    try (IMcpKnowledgeStoreConnection connection =
        meta.connect(LogChannel.UI, manager.getVariables(), manager.getMetadataProvider())) {
      connection.initialize();
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.Test.Success.Title"));
      box.setMessage(
          BaseMessages.getString(
              PKG, "McpKnowledgeStoreMetaEditor.Test.Success.Message", meta.getName()));
      box.open();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "McpKnowledgeStoreMetaEditor.Test.Error.Title"),
          BaseMessages.getString(
              PKG, "McpKnowledgeStoreMetaEditor.Test.Error.Message", meta.getName()),
          e);
    }
  }

  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }
}
