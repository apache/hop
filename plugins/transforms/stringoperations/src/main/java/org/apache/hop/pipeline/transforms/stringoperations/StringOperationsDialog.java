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

package org.apache.hop.pipeline.transforms.stringoperations;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.hopgui.BackgroundThreadFacade;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.ui.pipeline.transform.ITableItemInsertListener;
import org.eclipse.swt.SWT;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;

public class StringOperationsDialog extends BaseTransformDialog {

  private static final Class<?> PKG = StringOperationsMeta.class;

  private TableView wFields;

  private final StringOperationsMeta input;

  // holds the names of the fields entering this transform
  private final List<String> inputFields = new ArrayList<>();

  private ColumnInfo[] ciKey;

  public StringOperationsDialog(
      Shell parent,
      IVariables variables,
      StringOperationsMeta transformMeta,
      PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  @Override
  public String open() {
    createShell(BaseMessages.getString(PKG, "StringOperationsDialog.Shell.Title"));
    buildButtonBar().ok(e -> ok()).get(e -> get()).cancel(e -> cancel()).build();

    Shell parent = getParent();
    Display display = parent.getDisplay();

    ModifyListener lsMod = e -> input.setChanged();
    changed = input.hasChanged();

    Label wlKey = new Label(shell, SWT.NONE);
    wlKey.setText(BaseMessages.getString(PKG, "StringOperationsDialog.Fields.Label"));
    PropsUi.setLook(wlKey);
    FormData fdlKey = new FormData();
    fdlKey.left = new FormAttachment(0, 0);
    fdlKey.top = new FormAttachment(wSpacer, margin);
    wlKey.setLayoutData(fdlKey);

    buildColumnsForFields();

    wFields =
        new TableView(
            variables,
            shell,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI | SWT.V_SCROLL | SWT.H_SCROLL,
            ciKey,
            input.getOperations().size(),
            lsMod,
            props);

    FormData fdKey = new FormData();
    fdKey.left = new FormAttachment(0, 0);
    fdKey.top = new FormAttachment(wlKey, margin);
    fdKey.right = new FormAttachment(100, -margin);
    fdKey.bottom = new FormAttachment(wOk, -margin);
    wFields.setLayoutData(fdKey);

    getData();

    findFieldsInBackground(display);

    input.setChanged(changed);
    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());

    return transformName;
  }

  private void findFieldsInBackground(Display display) {
    final Runnable runnable =
        () -> {
          TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
          if (transformMeta == null) {
            return;
          }
          try {
            IRowMeta row = pipelineMeta.getPrevTransformFields(variables, transformMeta);
            if (row != null) {
              // Remember these fields...
              for (int i = 0; i < row.size(); i++) {
                inputFields.add(row.getValueMeta(i).getName());
              }

              setComboBoxes();
            }

            // Dislay in red missing field names
            display.asyncExec(
                () -> {
                  if (!wFields.isDisposed()) {
                    for (int i = 0; i < wFields.table.getItemCount(); i++) {
                      TableItem it = wFields.table.getItem(i);
                      if (!Utils.isEmpty(it.getText(1)) && (!inputFields.contains(it.getText(1)))) {
                        it.setBackground(GuiResource.getInstance().getColorRed());
                      }
                    }
                  }
                });
          } catch (HopException e) {
            logError("Error getting fields from incoming stream!", e);
          }
        };
    BackgroundThreadFacade.start(runnable);
  }

  private void buildColumnsForFields() {
    int nrFieldCols = 13;

    ciKey = new ColumnInfo[nrFieldCols];
    ciKey[0] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.InStreamField"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciKey[1] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.OutStreamField"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false);
    ciKey[2] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.Trim"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.TrimType.getDescriptions(),
            true);
    ciKey[3] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.TrimCharacters"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.TrimCharacters.getDescriptions(),
            true);
    ciKey[4] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.TrimCustomCharacters"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false);
    ciKey[5] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.LowerUpper"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.LowerUpper.getDescriptions(),
            true);
    ciKey[6] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.Padding"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.Padding.getDescriptions(),
            true);
    ciKey[7] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.CharPad"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false);
    ciKey[8] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.LenPad"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false);
    ciKey[9] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.InitCap"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.InitCap.getDescriptions());
    ciKey[10] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.MaskXML"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.MaskXml.getDescriptions());
    ciKey[11] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.Digits"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.Digits.getDescriptions());
    ciKey[12] =
        new ColumnInfo(
            BaseMessages.getString(
                PKG, "StringOperationsDialog.ColumnInfo.RemoveSpecialCharacters"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            StringOperationsMeta.RemoveSpecialChars.getDescriptions());

    ciKey[1].setToolTip(
        BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.OutStreamField.Tooltip"));
    ciKey[1].setUsingVariables(true);
    ciKey[3].setToolTip(
        BaseMessages.getString(PKG, "StringOperationsDialog.ColumnInfo.TrimCharacters.Tooltip"));
    ciKey[4].setToolTip(
        BaseMessages.getString(
            PKG, "StringOperationsDialog.ColumnInfo.TrimCustomCharacters.Tooltip"));
    ciKey[4].setUsingVariables(true);
    ciKey[6].setUsingVariables(true);
    ciKey[7].setUsingVariables(true);
    ciKey[8].setUsingVariables(true);
    ciKey[9].setUsingVariables(true);
  }

  protected void setComboBoxes() {
    String[] fieldNames = ConstUi.sortFieldNames(inputFields);
    ciKey[0].setComboValues(fieldNames);
  }

  /** Copy information from the meta-data input to the dialog fields. */
  public void getData() {
    for (StringOperationsMeta.StringOperation operation : input.getOperations()) {
      TableItem item = new TableItem(wFields.table, SWT.NONE);
      item.setText(1, Const.NVL(operation.getFieldInStream(), ""));
      item.setText(2, Const.NVL(operation.getFieldOutStream(), ""));
      item.setText(3, operation.getTrimType().getDescription());
      item.setText(4, trimCharacters(operation).getDescription());
      item.setText(5, Const.NVL(operation.getTrimCustomCharacters(), ""));
      item.setText(6, operation.getLowerUpper().getDescription());
      item.setText(7, operation.getPaddingType().getDescription());
      item.setText(8, Const.NVL(operation.getPadChar(), ""));
      item.setText(9, Const.NVL(operation.getPadLen(), ""));
      item.setText(10, operation.getInitCap().getDescription());
      item.setText(11, operation.getMaskXml().getDescription());
      item.setText(12, operation.getDigits().getDescription());
      item.setText(13, operation.getRemoveSpecialChars().getDescription());
    }

    wFields.removeEmptyRows();
    wFields.setRowNums();
    wFields.optWidth(true);
  }

  /** A transform saved before the choice existed has none: it trims whitespace. */
  private static StringOperationsMeta.TrimCharacters trimCharacters(
      StringOperationsMeta.StringOperation operation) {
    return operation.getTrimCharacters() == null
        ? StringOperationsMeta.TrimCharacters.WHITESPACE
        : operation.getTrimCharacters();
  }

  private void cancel() {
    transformName = null;
    input.setChanged(changed);
    dispose();
  }

  private void getInfo(StringOperationsMeta m) {
    m.getOperations().clear();
    for (TableItem item : wFields.getNonEmptyItems()) {
      StringOperationsMeta.StringOperation o = new StringOperationsMeta.StringOperation();
      o.setFieldInStream(item.getText(1));
      o.setFieldOutStream(item.getText(2));
      o.setTrimType(StringOperationsMeta.TrimType.lookupDescription(item.getText(3)));
      o.setTrimCharacters(StringOperationsMeta.TrimCharacters.lookupDescription(item.getText(4)));
      o.setTrimCustomCharacters(item.getText(5));
      o.setLowerUpper(StringOperationsMeta.LowerUpper.lookupDescription(item.getText(6)));
      o.setPaddingType(StringOperationsMeta.Padding.lookupDescription(item.getText(7)));
      o.setPadChar(item.getText(8));
      o.setPadLen(item.getText(9));
      o.setInitCap(StringOperationsMeta.InitCap.lookupDescription(item.getText(10)));
      o.setMaskXml(StringOperationsMeta.MaskXml.lookupDescription(item.getText(11)));
      o.setDigits(StringOperationsMeta.Digits.lookupDescription(item.getText(12)));
      o.setRemoveSpecialChars(
          StringOperationsMeta.RemoveSpecialChars.lookupDescription(item.getText(13)));
      m.getOperations().add(o);
    }

    transformName = wTransformName.getText(); // return value
  }

  private void ok() {
    if (Utils.isEmpty(wTransformName.getText())) {
      return;
    }

    // Get the information for the dialog into the input structure.
    getInfo(input);

    dispose();
  }

  private void get() {
    try {
      IRowMeta r = pipelineMeta.getPrevTransformFields(variables, transformName);
      if (r != null) {
        ITableItemInsertListener listener =
            (tableItem, v) -> {
              if (v.getType() == IValueMeta.TYPE_STRING) {
                // Only process strings
                tableItem.setText(
                    3, BaseMessages.getString(PKG, "StringOperationsMeta.TrimType.None"));
                tableItem.setText(
                    4, StringOperationsMeta.TrimCharacters.WHITESPACE.getDescription());
                tableItem.setText(
                    6, BaseMessages.getString(PKG, "StringOperationsMeta.LowerUpper.None"));
                tableItem.setText(
                    7, BaseMessages.getString(PKG, "StringOperationsMeta.Padding.None"));
                tableItem.setText(10, BaseMessages.getString(PKG, "System.Combo.No"));
                tableItem.setText(
                    11, BaseMessages.getString(PKG, "StringOperationsMeta.MaskXML.None"));
                tableItem.setText(
                    12, BaseMessages.getString(PKG, "StringOperationsMeta.Digits.None"));
                tableItem.setText(
                    13,
                    BaseMessages.getString(
                        PKG, "StringOperationsMeta.RemoveSpecialCharacters.None"));
                return true;
              } else {
                return false;
              }
            };

        BaseTransformDialog.getFieldsFromPrevious(
            r, wFields, 1, new int[] {1}, new int[] {}, -1, -1, listener);
      }
    } catch (HopException ke) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "StringOperationsDialog.FailedToGetFields.DialogTitle"),
          BaseMessages.getString(PKG, "StringOperationsDialog.FailedToGetFields.DialogMessage"),
          ke);
    }
  }
}
