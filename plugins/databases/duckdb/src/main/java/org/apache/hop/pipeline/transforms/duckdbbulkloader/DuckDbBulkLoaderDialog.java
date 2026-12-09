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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.gui.GuiCompositeWidgets;
import org.apache.hop.ui.core.gui.GuiCompositeWidgetsAdapter;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;

public class DuckDbBulkLoaderDialog extends BaseTransformDialog {
  private static final Class<?> PKG = DuckDbBulkLoaderMeta.class;

  private final DuckDbBulkLoaderMeta input;
  private GuiCompositeWidgets widgets;
  private TableView wFields;
  private IRowMeta inputFields;
  private String[] inputFieldNames = new String[0];
  private boolean loading;

  public DuckDbBulkLoaderDialog(
      Shell parent,
      IVariables variables,
      DuckDbBulkLoaderMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).cancel(e -> cancel()).build();

    changed = input.hasChanged();
    loading = true;
    readInputFieldNames();

    widgets =
        GuiCompositeWidgets.addScrolledComposite(
            shell,
            variables,
            wTransformName,
            wOk,
            DuckDbBulkLoaderMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
            input,
            w -> {
              widgets = w;
              w.registerExtraGroup(
                  BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.Fields.Group"),
                  "0200",
                  null,
                  this::addFieldsTable);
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
            input.setFields(readFields());
          }
        });

    populateFields();
    loading = false;
    input.setChanged(changed);

    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());
    return transformName;
  }

  private void readInputFieldNames() {
    try {
      inputFields = pipelineMeta.getPrevTransformFields(variables, transformName);
      inputFieldNames = inputFields == null ? new String[0] : inputFields.getFieldNames();
    } catch (Exception e) {
      LogChannel.UI.logError(
          BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.Error.InputFields"), e);
    }
  }

  /** The field mapping, with a button that fills it with every input field. */
  private void addFieldsTable(Composite parent) {
    Button wGetFields = new Button(parent, SWT.PUSH);
    wGetFields.setText(BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.GetFields.Button"));
    wGetFields.setToolTipText(
        BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.GetFields.Tooltip"));
    PropsUi.setLook(wGetFields);
    FormData fdGetFields = new FormData();
    fdGetFields.left = new FormAttachment(0, 0);
    fdGetFields.bottom = new FormAttachment(100, 0);
    wGetFields.setLayoutData(fdGetFields);
    wGetFields.addListener(SWT.Selection, e -> getFields());

    ColumnInfo tableColumn =
        new ColumnInfo(
            BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.Fields.Column"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[0],
            false);
    // The columns of the table entered at the moment the list opens.
    tableColumn.setComboValuesSelectionListener((tableItem, rowNr, colNr) -> readTableColumns());
    ColumnInfo[] columns = {
      tableColumn,
      new ColumnInfo(
          BaseMessages.getString(PKG, "DuckDbBulkLoaderDialog.Fields.StreamField"),
          ColumnInfo.COLUMN_TYPE_CCOMBO,
          inputFieldNames,
          true)
    };
    wFields =
        new TableView(
            variables,
            parent,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI,
            columns,
            input.getFields().size(),
            e -> input.setChanged(),
            props);
    FormData fdFields = new FormData();
    fdFields.left = new FormAttachment(0, 0);
    fdFields.right = new FormAttachment(100, 0);
    fdFields.top = new FormAttachment(0, 0);
    fdFields.bottom = new FormAttachment(wGetFields, -PropsUi.getMargin());
    wFields.setLayoutData(fdFields);
  }

  /**
   * Adds the input fields, each loaded into the column with its name. Asks whether to add them to
   * the fields already listed or to replace those, and skips fields that are listed already.
   */
  private void getFields() {
    if (inputFields == null || inputFields.isEmpty()) {
      return;
    }
    getFieldsFromPrevious(inputFields, wFields, 2, new int[] {1, 2}, new int[] {}, -1, -1, null);
    input.setChanged();
  }

  /** The column names of the table the transform is set to load, or none when it can't be read. */
  private String[] readTableColumns() {
    DuckDbBulkLoaderMeta entered = new DuckDbBulkLoaderMeta();
    widgets.getWidgetsContents(entered, DuckDbBulkLoaderMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    if (Utils.isEmpty(entered.getConnection()) || Utils.isEmpty(entered.getTableName())) {
      return new String[0];
    }
    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(entered.getConnection(), variables);
    if (databaseMeta == null) {
      return new String[0];
    }
    DuckDbTarget target =
        DuckDbTarget.of(
            variables.resolve(entered.getSchemaName()), variables.resolve(entered.getTableName()));
    try (Database db = new Database(loggingObject, variables, databaseMeta)) {
      db.connect();
      return target.readColumns(db.getConnection()).stream()
          .map(DuckDbTarget.Column::name)
          .toArray(String[]::new);
    } catch (Exception e) {
      LogChannel.UI.logError(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoaderDialog.Error.TableColumns", target.qualifiedName()),
          e);
      return new String[0];
    }
  }

  private void populateFields() {
    if (wFields == null) {
      return;
    }
    for (int i = 0; i < input.getFields().size(); i++) {
      DuckDbBulkLoaderField field = input.getFields().get(i);
      TableItem item = wFields.table.getItem(i);
      item.setText(1, Const.NVL(field.getColumnName(), ""));
      item.setText(2, Const.NVL(field.getStreamField(), ""));
    }
    wFields.removeEmptyRows();
    wFields.setRowNums();
    wFields.optWidth(true);
  }

  private List<DuckDbBulkLoaderField> readFields() {
    List<DuckDbBulkLoaderField> fields = new ArrayList<>();
    if (wFields == null || wFields.isDisposed()) {
      return fields;
    }
    for (TableItem item : wFields.getNonEmptyItems()) {
      String column = item.getText(1);
      String streamField = item.getText(2);
      if (!Utils.isEmpty(column) || !Utils.isEmpty(streamField)) {
        fields.add(new DuckDbBulkLoaderField(column, streamField));
      }
    }
    return fields;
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
    widgets.getWidgetsContents(input, DuckDbBulkLoaderMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    input.setFields(readFields());
    transformName = wTransformName.getText();
    input.setChanged();
    dispose();
  }
}
