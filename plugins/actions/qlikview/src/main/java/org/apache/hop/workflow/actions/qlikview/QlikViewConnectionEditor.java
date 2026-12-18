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
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.MessageBox;

/**
 * Edits a {@link QlikViewConnection}: its name, then the widgets built from the annotated fields.
 * The buttons at the bottom test the connection with the QMS and find the id of its distribution
 * service.
 */
@GuiPlugin(description = "Editor for QlikView connection metadata")
public class QlikViewConnectionEditor extends MetadataEditor<QlikViewConnection> {

  private static final Class<?> PKG = QlikViewConnection.class;

  /** The parent of the widgets built from the annotated fields of the connection. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID =
      "QlikViewConnectionEditor-GuiWidgetsParent";

  private TextVar wName;

  private Composite wWidgetsComposite;

  private GuiCompositeWidgets guiCompositeWidgets;

  /**
   * Creates the editor, as the metadata perspective does.
   *
   * @param hopGui the Hop GUI
   * @param manager the manager of the QlikView connections
   * @param metadata the connection to edit
   */
  public QlikViewConnectionEditor(
      HopGui hopGui, MetadataManager<QlikViewConnection> manager, QlikViewConnection metadata) {
    super(hopGui, manager, metadata);
  }

  /** {@inheritDoc} */
  @Override
  public void createControl(Composite parent) {
    PropsUi props = PropsUi.getInstance();
    int middle = props.getMiddlePct();
    int margin = PropsUi.getMargin() + 2;

    Label wIcon = new Label(parent, SWT.RIGHT);
    wIcon.setImage(getImage());
    FormData fdlIcon = new FormData();
    fdlIcon.top = new FormAttachment(0, 0);
    fdlIcon.right = new FormAttachment(100, 0);
    wIcon.setLayoutData(fdlIcon);
    PropsUi.setLook(wIcon);

    Label wlName = new Label(parent, SWT.RIGHT);
    PropsUi.setLook(wlName);
    wlName.setText(BaseMessages.getString(PKG, "QlikViewConnection.Name.Label"));
    FormData fdlName = new FormData();
    fdlName.top = new FormAttachment(0, margin);
    fdlName.left = new FormAttachment(0, 0);
    fdlName.right = new FormAttachment(middle, -margin);
    wlName.setLayoutData(fdlName);
    wName =
        new TextVar(hopGui.getVariables(), parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .asNameField(NamingSchemeTypes.HOP_METADATA);
    PropsUi.setLook(wName);
    FormData fdName = new FormData();
    fdName.top = new FormAttachment(wlName, 0, SWT.CENTER);
    fdName.left = new FormAttachment(middle, 0);
    fdName.right = new FormAttachment(wIcon, -margin);
    wName.setLayoutData(fdName);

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
        metadata, null, wWidgetsComposite, GUI_PLUGIN_ELEMENT_PARENT_ID, wName);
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
    wName.addModifyListener(e -> setChanged());
  }

  /** {@inheritDoc} */
  @Override
  public void setWidgetsContent() {
    wName.setText(Const.NVL(getMetadata().getName(), ""));
    guiCompositeWidgets.setWidgetsContents(
        metadata, wWidgetsComposite, GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  /** {@inheritDoc} */
  @Override
  public void getWidgetsContent(QlikViewConnection meta) {
    meta.setName(wName.getText());
    guiCompositeWidgets.getWidgetsContents(meta, GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  /** {@inheritDoc} Tests the connection, and finds the id of the distribution service. */
  @Override
  public Button[] createButtonsForButtonBar(Composite parent) {
    Button wTest = new Button(parent, SWT.PUSH);
    wTest.setText(BaseMessages.getString(PKG, "QlikViewConnectionEditor.Test.Label"));
    wTest.setToolTipText(BaseMessages.getString(PKG, "QlikViewConnectionEditor.Test.Tooltip"));
    wTest.addListener(SWT.Selection, e -> test());

    Button wFindQdsId = new Button(parent, SWT.PUSH);
    wFindQdsId.setText(BaseMessages.getString(PKG, "QlikViewConnectionEditor.FindQdsId.Label"));
    wFindQdsId.setToolTipText(
        BaseMessages.getString(PKG, "QlikViewConnectionEditor.FindQdsId.Tooltip"));
    wFindQdsId.addListener(SWT.Selection, e -> findQdsId());

    return new Button[] {wTest, wFindQdsId};
  }

  /** Asks the QMS for a service key, as the action does before each call. */
  private void test() {
    String title = BaseMessages.getString(PKG, "QlikViewConnectionEditor.Test.Title");
    try {
      QmsClient qms = createClient();
      qms.testConnection();
      MessageBox box = new MessageBox(hopGui.getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(title);
      box.setMessage(
          BaseMessages.getString(PKG, "QlikViewConnectionEditor.Test.Success", qms.getUrl()));
      box.open();
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getShell(),
          title,
          BaseMessages.getString(PKG, "QlikViewConnectionEditor.Test.Error"),
          e);
    }
  }

  /**
   * Asks the QMS for the id of its distribution service and sets it in the editor. Needs the
   * account to be a member of the QlikView Management API group.
   */
  private void findQdsId() {
    try {
      String id = createClient().findDistributionServiceId();
      if (guiCompositeWidgets.getWidgetsMap().get(QlikViewConnection.WIDGET_QDS_ID)
          instanceof TextVar wQdsId) {
        wQdsId.setText(id);
        setChanged();
      }
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getShell(),
          BaseMessages.getString(PKG, "QlikViewConnectionEditor.FindQdsId.Title"),
          BaseMessages.getString(PKG, "QlikViewConnectionEditor.FindQdsId.Error"),
          e);
    }
  }

  /** A client of the QMS, with the connection as it is in the editor, not saved yet. */
  private QmsClient createClient() throws HopException {
    QlikViewConnection connection = new QlikViewConnection();
    getWidgetsContent(connection);
    return connection.createClient(manager.getVariables(), LogChannel.UI);
  }

  /** {@inheritDoc} */
  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }
}
