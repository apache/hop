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

package org.apache.hop.vectorstore.transforms.upsert;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.vectorstore.util.VectorStoreDialogs;
import org.apache.hop.vectorstore.util.VectorStoreFieldMapping;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;

public class VectorStoreUpsertDialog extends BaseTransformDialog {

  private static final Class<?> PKG = VectorStoreUpsertMeta.class;

  private final VectorStoreUpsertMeta input;
  private GuiCompositeWidgets widgets;
  private TableView wMappings;
  private boolean loading;

  public VectorStoreUpsertDialog(
      Shell parent,
      IVariables variables,
      VectorStoreUpsertMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            VectorStoreUpsertMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input,
            w -> {
              // Extra-group builders run before addScrolledComposite returns.
              widgets = w;
              w.registerExtraGroup(
                  BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Label"),
                  "0200",
                  null,
                  this::addMappingsTable);
            });
    widgets.setWidgetsListener(
        new GuiCompositeWidgetsAdapter() {
          @Override
          public void widgetModified(
              GuiCompositeWidgets compositeWidgets, Control changedWidget, String widgetId) {
            if (!loading) {
              input.setChanged();
            }
          }

          @Override
          public void persistContents(GuiCompositeWidgets compositeWidgets) {
            input.setFieldMappings(readMappings());
          }
        });

    setFieldComboValues();
    populateMappings();
    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  private void addMappingsTable(Composite parent) {
    ColumnInfo[] columns = {
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Column.Field"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Column.Stream"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          new String[] {},
          true),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Column.Indexed"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          new String[] {VectorStoreDialogs.yes(), VectorStoreDialogs.no()},
          true)
    };
    columns[0].setToolTip(
        BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Column.Field.Tooltip"));
    columns[2].setToolTip(
        BaseMessages.getString(PKG, "VectorStoreUpsertDialog.Mappings.Column.Indexed.Tooltip"));
    int rows = input.getFieldMappings() != null ? input.getFieldMappings().size() : 0;
    wMappings =
        VectorStoreDialogs.createTable(
            variables, parent, columns, rows, () -> input.setChanged(), props);
  }

  private void setFieldComboValues() {
    try {
      IRowMeta fields = pipelineMeta.getPrevTransformFields(variables, transformName);
      String[] names = fields == null ? new String[0] : fields.getFieldNames();
      for (String widgetId :
          new String[] {
            VectorStoreUpsertMeta.WIDGET_ID_FIELD,
            VectorStoreUpsertMeta.WIDGET_DOCUMENT_ID_FIELD,
            VectorStoreUpsertMeta.WIDGET_CHUNK_INDEX_FIELD,
            VectorStoreUpsertMeta.WIDGET_CONTENT_FIELD,
            VectorStoreUpsertMeta.WIDGET_EMBEDDING_FIELD
          }) {
        VectorStoreDialogs.setComboItems(widgets, widgetId, names);
      }
      if (wMappings != null && !wMappings.isDisposed()) {
        wMappings.setColumnInfo(1, new ColumnInfo("", ColumnInfo.COLUMN_TYPE_CCOMBO, names, true));
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error getting source fields", e);
    }
  }

  private void populateMappings() {
    if (wMappings == null || input.getFieldMappings() == null) {
      return;
    }
    for (VectorStoreFieldMapping mapping : input.getFieldMappings()) {
      TableItem item = new TableItem(wMappings.table, SWT.NONE);
      item.setText(1, Const.NVL(mapping.getFieldName(), ""));
      item.setText(2, Const.NVL(mapping.getStreamField(), ""));
      item.setText(3, VectorStoreDialogs.yesNo(mapping.isIndexed()));
    }
    wMappings.removeEmptyRows();
    wMappings.setRowNums();
  }

  private List<VectorStoreFieldMapping> readMappings() {
    List<VectorStoreFieldMapping> mappings = new ArrayList<>();
    if (wMappings == null || wMappings.isDisposed()) {
      return mappings;
    }
    for (TableItem item : wMappings.getNonEmptyItems()) {
      String fieldName = item.getText(1);
      String streamField = item.getText(2);
      if (!Utils.isEmpty(fieldName) || !Utils.isEmpty(streamField)) {
        mappings.add(
            new VectorStoreFieldMapping(
                fieldName, streamField, VectorStoreDialogs.isYes(item.getText(3))));
      }
    }
    return mappings;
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
    widgets.getWidgetsContents(input, VectorStoreUpsertMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    input.setFieldMappings(readMappings());
    transformName = wTransformName.getText();
    input.setChanged();
    dispose();
  }
}
