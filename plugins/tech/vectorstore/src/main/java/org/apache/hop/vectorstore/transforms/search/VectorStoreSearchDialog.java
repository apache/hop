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

package org.apache.hop.vectorstore.transforms.search;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vectorstore.VectorFieldType;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.vectorstore.util.VectorStoreDialogs;
import org.apache.hop.vectorstore.util.VectorStoreReturnField;
import org.apache.hop.vectorstore.util.VectorStoreSearchFilter;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;

public class VectorStoreSearchDialog extends BaseTransformDialog {

  private static final Class<?> PKG = VectorStoreSearchMeta.class;

  private final VectorStoreSearchMeta input;
  private GuiCompositeWidgets widgets;
  private TableView wFilters;
  private TableView wReturnFields;
  private boolean loading;

  public VectorStoreSearchDialog(
      Shell parent,
      IVariables variables,
      VectorStoreSearchMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(BaseMessages.getString(PKG, "VectorStoreSearchDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            VectorStoreSearchMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input,
            w -> {
              // Extra-group builders run before addScrolledComposite returns.
              widgets = w;
              w.registerExtraGroup(
                  BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Label"),
                  "0200",
                  null,
                  this::addFiltersTable);
              w.registerExtraGroup(
                  BaseMessages.getString(PKG, "VectorStoreSearchDialog.ReturnFields.Label"),
                  "0300",
                  null,
                  this::addReturnFieldsTable);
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
            input.setFilters(readFilters());
            input.setReturnFields(readReturnFields());
          }
        });

    setFieldComboValues();
    populateTables();
    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  private void addFiltersTable(Composite parent) {
    ColumnInfo[] columns = {
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.Field"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.Stream"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          new String[] {},
          true),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.SkipIfEmpty"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          new String[] {VectorStoreDialogs.yes(), VectorStoreDialogs.no()},
          true),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.Type"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          filterTypes(),
          true)
    };
    columns[0].setToolTip(
        BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.Field.Tooltip"));
    columns[2].setToolTip(
        BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.SkipIfEmpty.Tooltip"));
    columns[3].setToolTip(
        BaseMessages.getString(PKG, "VectorStoreSearchDialog.Filters.Column.Type.Tooltip"));
    int rows = input.getFilters() != null ? input.getFilters().size() : 0;
    wFilters =
        VectorStoreDialogs.createTable(
            variables, parent, columns, rows, () -> input.setChanged(), props);
  }

  /** Empty (the type of the stream field) and the types. */
  private static String[] filterTypes() {
    String[] descriptions = IEnumHasCodeAndDescription.getDescriptions(VectorFieldType.class);
    String[] types = new String[descriptions.length + 1];
    types[0] = "";
    System.arraycopy(descriptions, 0, types, 1, descriptions.length);
    return types;
  }

  private void addReturnFieldsTable(Composite parent) {
    ColumnInfo[] columns = {
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.ReturnFields.Column.Field"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.ReturnFields.Column.Output"),
          ColumnInfo.COLUMN_TYPE_TEXT,
          false),
      new ColumnInfo(
          BaseMessages.getString(PKG, "VectorStoreSearchDialog.ReturnFields.Column.Type"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          IEnumHasCodeAndDescription.getDescriptions(VectorFieldType.class),
          true)
    };
    int rows = input.getReturnFields() != null ? input.getReturnFields().size() : 0;
    wReturnFields =
        VectorStoreDialogs.createTable(
            variables, parent, columns, rows, () -> input.setChanged(), props);
  }

  private void setFieldComboValues() {
    try {
      IRowMeta fields = pipelineMeta.getPrevTransformFields(variables, transformName);
      String[] names = fields == null ? new String[0] : fields.getFieldNames();
      VectorStoreDialogs.setComboItems(
          widgets, VectorStoreSearchMeta.WIDGET_EMBEDDING_FIELD, names);
      if (wFilters != null && !wFilters.isDisposed()) {
        wFilters.setColumnInfo(1, new ColumnInfo("", ColumnInfo.COLUMN_TYPE_CCOMBO, names, true));
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error getting source fields", e);
    }
  }

  private void populateTables() {
    if (wFilters != null && input.getFilters() != null) {
      for (VectorStoreSearchFilter filter : input.getFilters()) {
        TableItem item = new TableItem(wFilters.table, SWT.NONE);
        item.setText(1, Const.NVL(filter.getFieldName(), ""));
        item.setText(2, Const.NVL(filter.getStreamField(), ""));
        item.setText(3, VectorStoreDialogs.yesNo(filter.isSkipIfEmpty()));
        item.setText(4, filter.getType() == null ? "" : filter.getType().getDescription());
      }
      wFilters.removeEmptyRows();
      wFilters.setRowNums();
    }
    if (wReturnFields != null && input.getReturnFields() != null) {
      for (VectorStoreReturnField returnField : input.getReturnFields()) {
        TableItem item = new TableItem(wReturnFields.table, SWT.NONE);
        item.setText(1, Const.NVL(returnField.getFieldName(), ""));
        item.setText(2, Const.NVL(returnField.getOutputField(), ""));
        VectorFieldType type =
            returnField.getType() == null ? VectorFieldType.STRING : returnField.getType();
        item.setText(3, type.getDescription());
      }
      wReturnFields.removeEmptyRows();
      wReturnFields.setRowNums();
    }
  }

  private List<VectorStoreSearchFilter> readFilters() {
    List<VectorStoreSearchFilter> filters = new ArrayList<>();
    if (wFilters == null || wFilters.isDisposed()) {
      return filters;
    }
    for (TableItem item : wFilters.getNonEmptyItems()) {
      String fieldName = item.getText(1);
      String streamField = item.getText(2);
      if (!Utils.isEmpty(fieldName) || !Utils.isEmpty(streamField)) {
        String typeText = item.getText(4);
        VectorFieldType type =
            Utils.isEmpty(typeText)
                ? null
                : IEnumHasCodeAndDescription.lookupDescription(
                    VectorFieldType.class, typeText, null);
        filters.add(
            new VectorStoreSearchFilter(
                fieldName, streamField, VectorStoreDialogs.isYes(item.getText(3)), type));
      }
    }
    return filters;
  }

  private List<VectorStoreReturnField> readReturnFields() {
    List<VectorStoreReturnField> returnFields = new ArrayList<>();
    if (wReturnFields == null || wReturnFields.isDisposed()) {
      return returnFields;
    }
    for (TableItem item : wReturnFields.getNonEmptyItems()) {
      String fieldName = item.getText(1);
      if (Utils.isEmpty(fieldName)) {
        continue;
      }
      VectorFieldType type =
          IEnumHasCodeAndDescription.lookupDescription(
              VectorFieldType.class, item.getText(3), VectorFieldType.STRING);
      returnFields.add(new VectorStoreReturnField(fieldName, item.getText(2), type));
    }
    return returnFields;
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
    widgets.getWidgetsContents(input, VectorStoreSearchMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    input.setFilters(readFilters());
    input.setReturnFields(readReturnFields());
    transformName = wTransformName.getText();
    input.setChanged();
    dispose();
  }
}
