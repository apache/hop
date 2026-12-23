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

package org.apache.hop.pipeline.transforms.update;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.SourceToTargetMapping;
import org.apache.hop.core.SqlStatement;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.FormDataBuilder;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.database.dialog.DatabaseExplorerDialog;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.EnterMappingDialog;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.widget.CheckBoxVar;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.MetaSelectionLine;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.BackgroundThreadFacade;
import org.apache.hop.ui.hopgui.perspective.database.DatabaseWorkbenchDialog;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.ui.pipeline.transform.ITableItemInsertListener;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.events.SelectionAdapter;
import org.eclipse.swt.events.SelectionEvent;
import org.eclipse.swt.events.SelectionListener;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;

public class UpdateDialog extends BaseTransformDialog {
  private static final Class<?> PKG = UpdateMeta.class;

  private MetaSelectionLine<DatabaseMeta> wConnection;

  private TableView wKey;

  private TextVar wSchema;

  private TextVar wTable;

  private TableView wReturn;

  private TextVar wCommit;

  private Button wBatch;

  private Label wlRowsPerStatement;

  private TextVar wRowsPerStatement;

  private Label wlErrorIgnored;
  private Button wErrorIgnored;

  private Label wlIgnoreFlagField;
  private Text wIgnoreFlagField;

  private final UpdateMeta input;

  private ColumnInfo[] ciKey;

  private ColumnInfo[] ciReturn;

  private final List<String> inputFields = new ArrayList<>();

  private CheckBoxVar wSkipLookup;

  private Button wCompareInDatabase;

  /**
   * "Ignore lookup failure" and the flag field as they were before the user switched on "compare in
   * database", to put back when it is switched off again; null while nothing is kept.
   */
  private Boolean errorIgnoredBeforeCompare;

  private String flagFieldBeforeCompare;

  /** List of ColumnInfo that should have the field names of the selected database table */
  private final List<ColumnInfo> tableFieldColumns = new ArrayList<>();

  public UpdateDialog(
      Shell parent, IVariables variables, UpdateMeta transformMeta, PipelineMeta pipelineMeta) {
    super(parent, variables, transformMeta, pipelineMeta);
    input = transformMeta;
  }

  public String open() {
    createShell(BaseMessages.getString(PKG, "UpdateDialog.Shell.Title"));

    buildButtonBar().ok(e -> ok()).sql(e -> create()).cancel(e -> cancel()).build();

    ModifyListener lsMod = e -> input.setChanged();

    changed = input.hasChanged();

    CTabFolder wTabFolder = new CTabFolder(shell, SWT.BORDER);
    PropsUi.setLook(wTabFolder, Props.WIDGET_STYLE_TAB);

    addGeneralTab(wTabFolder, lsMod);
    addKeysTab(wTabFolder, lsMod);
    addFieldsTab(wTabFolder, lsMod);

    wTabFolder.setLayoutData(
        FormDataBuilder.builder()
            .left()
            .top(wSpacer, margin)
            .right()
            .bottom(wOk, -margin)
            .result());
    wTabFolder.setSelection(0);

    //
    // Search the fields in the background
    //

    final Runnable runnable =
        () -> {
          TransformMeta transformMeta = pipelineMeta.findTransform(transformName);
          if (transformMeta != null) {
            try {
              IRowMeta row = pipelineMeta.getPrevTransformFields(variables, transformMeta);

              // Remember these fields...
              for (int i = 0; i < row.size(); i++) {
                inputFields.add(row.getValueMeta(i).getName());
              }

              setComboBoxes();
            } catch (HopException e) {
              logError(BaseMessages.getString(PKG, "System.Dialog.GetFieldsFailed.Message"));
            }
          }
        };
    BackgroundThreadFacade.start(runnable);

    getData();
    setActiveIgnoreLookup();
    setTableFieldCombo();
    input.setChanged(changed);
    focusTransformName();
    BaseDialog.defaultShellHandling(shell, c -> ok(), c -> cancel());

    return transformName;
  }

  private void addGeneralTab(CTabFolder wTabFolder, ModifyListener lsMod) {

    Composite composite = new Composite(wTabFolder, SWT.NONE);
    composite.setLayout(props.createFormLayout());
    PropsUi.setLook(composite);

    CTabItem tabItem = new CTabItem(wTabFolder, SWT.NONE);
    tabItem.setFont(GuiResource.getInstance().getFontDefault());
    tabItem.setText(BaseMessages.getString(PKG, "UpdateDialog.GeneralTab.Title"));
    tabItem.setControl(composite);

    SelectionListener lsSelection =
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            input.setChanged();
            setTableFieldCombo();
          }
        };
    ModifyListener lsTableMod =
        event -> {
          input.setChanged();
          setTableFieldCombo();
        };

    // Connection line
    wConnection = addConnectionLine(composite, null, input.getConnection(), lsMod);
    wConnection.addSelectionListener(lsSelection);

    // Schema line...
    Label wlSchema = new Label(composite, SWT.RIGHT);
    wlSchema.setText(BaseMessages.getString(PKG, "UpdateDialog.TargetSchema.Label"));
    PropsUi.setLook(wlSchema);
    FormData fdlSchema = new FormData();
    fdlSchema.left = new FormAttachment(0, 0);
    fdlSchema.right = new FormAttachment(middle, -margin);
    fdlSchema.top = new FormAttachment(wConnection, margin);
    wlSchema.setLayoutData(fdlSchema);

    Button wbSchema = new Button(composite, SWT.PUSH | SWT.CENTER);
    PropsUi.setLook(wbSchema);
    wbSchema.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    FormData fdbSchema = new FormData();
    fdbSchema.top = new FormAttachment(wConnection, margin);
    fdbSchema.right = new FormAttachment(100, 0);
    wbSchema.setLayoutData(fdbSchema);
    wbSchema.addListener(SWT.Selection, e -> getSchemaNames());

    wSchema =
        new TextVar(variables, composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .enableNamingSchemes(NamingSchemeTypes.DATABASE_TABLE);
    PropsUi.setLook(wSchema);
    wSchema.addModifyListener(lsTableMod);
    FormData fdSchema = new FormData();
    fdSchema.left = new FormAttachment(middle, 0);
    fdSchema.top = new FormAttachment(wConnection, margin);
    fdSchema.right = new FormAttachment(wbSchema, -margin);
    wSchema.setLayoutData(fdSchema);

    // Table line...
    Label wlTable = new Label(composite, SWT.RIGHT);
    wlTable.setText(BaseMessages.getString(PKG, "UpdateDialog.TargetTable.Label"));
    PropsUi.setLook(wlTable);
    FormData fdlTable = new FormData();
    fdlTable.left = new FormAttachment(0, 0);
    fdlTable.right = new FormAttachment(middle, -margin);
    fdlTable.top = new FormAttachment(wbSchema, margin);
    wlTable.setLayoutData(fdlTable);

    Button wbTable = new Button(composite, SWT.PUSH | SWT.CENTER);
    PropsUi.setLook(wbTable);
    wbTable.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    FormData fdbTable = new FormData();
    fdbTable.right = new FormAttachment(100, 0);
    fdbTable.top = new FormAttachment(wbSchema, margin);
    wbTable.setLayoutData(fdbTable);
    wbTable.addListener(SWT.Selection, e -> getTableName());

    wTable =
        new TextVar(variables, composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .enableNamingSchemes(NamingSchemeTypes.DATABASE_TABLE);
    PropsUi.setLook(wTable);
    wTable.addModifyListener(lsTableMod);
    FormData fdTable = new FormData();
    fdTable.left = new FormAttachment(middle, 0);
    fdTable.top = new FormAttachment(wbSchema, margin);
    fdTable.right = new FormAttachment(wbTable, -margin);
    wTable.setLayoutData(fdTable);

    // Commit line
    Label wlCommit = new Label(composite, SWT.RIGHT);
    wlCommit.setText(BaseMessages.getString(PKG, "UpdateDialog.Commit.Label"));
    PropsUi.setLook(wlCommit);
    FormData fdlCommit = new FormData();
    fdlCommit.left = new FormAttachment(0, 0);
    fdlCommit.top = new FormAttachment(wTable, margin);
    fdlCommit.right = new FormAttachment(middle, -margin);
    wlCommit.setLayoutData(fdlCommit);
    wCommit = new TextVar(variables, composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    wCommit.enableExpandedInteger();
    PropsUi.setLook(wCommit);
    wCommit.addModifyListener(lsMod);
    FormData fdCommit = new FormData();
    fdCommit.left = new FormAttachment(middle, 0);
    fdCommit.top = new FormAttachment(wTable, margin);
    fdCommit.right = new FormAttachment(100, 0);
    wCommit.setLayoutData(fdCommit);

    // Batch update
    Label wlBatch = new Label(composite, SWT.RIGHT);
    wlBatch.setText(BaseMessages.getString(PKG, "UpdateDialog.Batch.Label"));
    PropsUi.setLook(wlBatch);
    FormData fdlBatch = new FormData();
    fdlBatch.left = new FormAttachment(0, 0);
    fdlBatch.top = new FormAttachment(wCommit, margin);
    fdlBatch.right = new FormAttachment(middle, -margin);
    wlBatch.setLayoutData(fdlBatch);
    wBatch = new Button(composite, SWT.CHECK);
    PropsUi.setLook(wBatch);
    FormData fdBatch = new FormData();
    fdBatch.left = new FormAttachment(middle, 0);
    fdBatch.top = new FormAttachment(wlBatch, 0, SWT.CENTER);
    fdBatch.right = new FormAttachment(100, 0);
    wBatch.setLayoutData(fdBatch);
    wBatch.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent arg0) {
            setFlags();
            input.setChanged();
          }
        });

    // Rows per statement, with batch updates
    wlRowsPerStatement = new Label(composite, SWT.RIGHT);
    wlRowsPerStatement.setText(BaseMessages.getString(PKG, "UpdateDialog.RowsPerStatement.Label"));
    wlRowsPerStatement.setToolTipText(
        BaseMessages.getString(PKG, "UpdateDialog.RowsPerStatement.Tooltip"));
    PropsUi.setLook(wlRowsPerStatement);
    FormData fdlRowsPerStatement = new FormData();
    fdlRowsPerStatement.left = new FormAttachment(0, 0);
    fdlRowsPerStatement.top = new FormAttachment(wBatch, margin);
    fdlRowsPerStatement.right = new FormAttachment(middle, -margin);
    wlRowsPerStatement.setLayoutData(fdlRowsPerStatement);
    wRowsPerStatement = new TextVar(variables, composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    wRowsPerStatement.enableExpandedInteger();
    wRowsPerStatement.setToolTipText(
        BaseMessages.getString(PKG, "UpdateDialog.RowsPerStatement.Tooltip"));
    PropsUi.setLook(wRowsPerStatement);
    wRowsPerStatement.addModifyListener(lsMod);
    FormData fdRowsPerStatement = new FormData();
    fdRowsPerStatement.left = new FormAttachment(middle, 0);
    fdRowsPerStatement.top = new FormAttachment(wlRowsPerStatement, 0, SWT.CENTER);
    fdRowsPerStatement.right = new FormAttachment(100, 0);
    wRowsPerStatement.setLayoutData(fdRowsPerStatement);

    // UsePart update
    Label wlSkipLookup = new Label(composite, SWT.RIGHT);
    wlSkipLookup.setText(BaseMessages.getString(PKG, "UpdateDialog.SkipLookup.Label"));
    PropsUi.setLook(wlSkipLookup);
    FormData fdlSkipLookup = new FormData();
    fdlSkipLookup.left = new FormAttachment(0, 0);
    fdlSkipLookup.top = new FormAttachment(wRowsPerStatement, margin);
    fdlSkipLookup.right = new FormAttachment(middle, -margin);
    wlSkipLookup.setLayoutData(fdlSkipLookup);
    wSkipLookup = new CheckBoxVar(variables, composite, SWT.CHECK, "");
    wSkipLookup.setToolTipText(BaseMessages.getString(PKG, "UpdateDialog.SkipLookup.Tooltip"));
    PropsUi.setLook(wSkipLookup);
    FormData fdSkipLookup = new FormData();
    fdSkipLookup.left = new FormAttachment(middle, 0);
    fdSkipLookup.top = new FormAttachment(wlSkipLookup, 0, SWT.CENTER);
    fdSkipLookup.right = new FormAttachment(100, 0);
    wSkipLookup.setLayoutData(fdSkipLookup);
    wSkipLookup.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            input.setChanged();
            lookupOptionChanged();
          }
        });

    Label wlCompareInDatabase = new Label(composite, SWT.RIGHT);
    wlCompareInDatabase.setText(
        BaseMessages.getString(PKG, "UpdateDialog.CompareInDatabase.Label"));
    PropsUi.setLook(wlCompareInDatabase);
    FormData fdlCompareInDatabase = new FormData();
    fdlCompareInDatabase.left = new FormAttachment(0, 0);
    fdlCompareInDatabase.top = new FormAttachment(wSkipLookup, margin);
    fdlCompareInDatabase.right = new FormAttachment(middle, -margin);
    wlCompareInDatabase.setLayoutData(fdlCompareInDatabase);
    wCompareInDatabase = new Button(composite, SWT.CHECK);
    wCompareInDatabase.setToolTipText(
        BaseMessages.getString(PKG, "UpdateDialog.CompareInDatabase.Tooltip"));
    PropsUi.setLook(wCompareInDatabase);
    FormData fdCompareInDatabase = new FormData();
    fdCompareInDatabase.left = new FormAttachment(middle, 0);
    fdCompareInDatabase.top = new FormAttachment(wlCompareInDatabase, 0, SWT.CENTER);
    fdCompareInDatabase.right = new FormAttachment(100, 0);
    wCompareInDatabase.setLayoutData(fdCompareInDatabase);
    wCompareInDatabase.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            input.setChanged();
            lookupOptionChanged();
          }
        });

    wlErrorIgnored = new Label(composite, SWT.RIGHT);
    wlErrorIgnored.setText(BaseMessages.getString(PKG, "UpdateDialog.ErrorIgnored.Label"));
    PropsUi.setLook(wlErrorIgnored);
    FormData fdlErrorIgnored = new FormData();
    fdlErrorIgnored.left = new FormAttachment(0, 0);
    fdlErrorIgnored.top = new FormAttachment(wCompareInDatabase, margin);
    fdlErrorIgnored.right = new FormAttachment(middle, -margin);
    wlErrorIgnored.setLayoutData(fdlErrorIgnored);
    wErrorIgnored = new Button(composite, SWT.CHECK);
    PropsUi.setLook(wErrorIgnored);
    wErrorIgnored.setToolTipText(BaseMessages.getString(PKG, "UpdateDialog.ErrorIgnored.ToolTip"));
    FormData fdErrorIgnored = new FormData();
    fdErrorIgnored.left = new FormAttachment(middle, 0);
    fdErrorIgnored.top = new FormAttachment(wlErrorIgnored, 0, SWT.CENTER);
    wErrorIgnored.setLayoutData(fdErrorIgnored);
    wErrorIgnored.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            input.setChanged();
            setFlags();
          }
        });

    wlIgnoreFlagField = new Label(composite, SWT.LEFT);
    wlIgnoreFlagField.setText(BaseMessages.getString(PKG, "UpdateDialog.FlagField.Label"));
    PropsUi.setLook(wlIgnoreFlagField);
    FormData fdlIgnoreFlagField = new FormData();
    fdlIgnoreFlagField.left = new FormAttachment(wErrorIgnored, margin);
    fdlIgnoreFlagField.top = new FormAttachment(wCompareInDatabase, margin);
    wlIgnoreFlagField.setLayoutData(fdlIgnoreFlagField);
    wIgnoreFlagField = new Text(composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wIgnoreFlagField);
    wIgnoreFlagField.addModifyListener(lsMod);
    FormData fdIgnoreFlagField = new FormData();
    fdIgnoreFlagField.left = new FormAttachment(wlIgnoreFlagField, margin);
    fdIgnoreFlagField.top = new FormAttachment(wCompareInDatabase, margin);
    fdIgnoreFlagField.right = new FormAttachment(100, 0);
    wIgnoreFlagField.setLayoutData(fdIgnoreFlagField);
  }

  private void addKeysTab(CTabFolder wTabFolder, ModifyListener lsMod) {
    Composite composite = new Composite(wTabFolder, SWT.NONE);
    composite.setLayout(props.createFormLayout());
    PropsUi.setLook(composite);

    CTabItem tabItem = new CTabItem(wTabFolder, SWT.NONE);
    tabItem.setFont(GuiResource.getInstance().getFontDefault());
    tabItem.setText(BaseMessages.getString(PKG, "UpdateDialog.KeysTab.Title"));
    tabItem.setControl(composite);

    Label wlKey = new Label(composite, SWT.NONE);
    wlKey.setText(BaseMessages.getString(PKG, "UpdateDialog.Key.Label"));
    wlKey.setLayoutData(FormDataBuilder.builder().left().top().result());
    PropsUi.setLook(wlKey);

    int nrKeyCols = 4;
    int nrKeyRows =
        (input.getLookupField().getLookupKeys() != null
            ? input.getLookupField().getLookupKeys().size()
            : 1);

    ciKey = new ColumnInfo[nrKeyCols];
    ciKey[0] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.TableField"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciKey[1] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.Comparator"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {
              "=",
              "= ~NULL",
              "<>",
              "<",
              "<=",
              ">",
              ">=",
              "LIKE",
              "BETWEEN",
              "IS NULL",
              "IS NOT NULL"
            });
    ciKey[2] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.StreamField1"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciKey[3] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.StreamField2"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciKey[0].setNamingSchemeType(NamingSchemeTypes.DATABASE_COLUMN);
    tableFieldColumns.add(ciKey[0]);
    wKey =
        new TableView(
            variables,
            composite,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI | SWT.V_SCROLL | SWT.H_SCROLL,
            ciKey,
            nrKeyRows,
            lsMod,
            props);

    wGet = new Button(composite, SWT.PUSH);
    wGet.setText(BaseMessages.getString(PKG, "UpdateDialog.GetFields.Button"));
    wGet.addListener(SWT.Selection, e -> getKeysFields());
    setButtonPositions(new Button[] {wGet}, margin, null);

    wKey.setLayoutData(
        FormDataBuilder.builder().top(wlKey, margin).bottom(wGet, -margin).fullWidth().result());
  }

  private void addFieldsTab(CTabFolder wTabFolder, ModifyListener lsMod) {
    Composite composite = new Composite(wTabFolder, SWT.NONE);
    composite.setLayout(props.createFormLayout());
    PropsUi.setLook(composite);

    CTabItem tabItem = new CTabItem(wTabFolder, SWT.NONE);
    tabItem.setFont(GuiResource.getInstance().getFontDefault());
    tabItem.setText(BaseMessages.getString(PKG, "UpdateDialog.FieldsTab.Title"));
    tabItem.setControl(composite);

    // The update field Table
    Label wlReturn = new Label(composite, SWT.NONE);
    wlReturn.setText(BaseMessages.getString(PKG, "UpdateDialog.Return.Label"));
    wlReturn.setLayoutData(FormDataBuilder.builder().left().top().result());
    PropsUi.setLook(wlReturn);

    int upInsCols = 2;
    int upInsRows =
        (input.getLookupField().getUpdateFields() != null
            ? input.getLookupField().getUpdateFields().size()
            : 1);

    ciReturn = new ColumnInfo[upInsCols];
    ciReturn[0] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.TableField"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciReturn[1] =
        new ColumnInfo(
            BaseMessages.getString(PKG, "UpdateDialog.ColumnInfo.StreamField"),
            ColumnInfo.COLUMN_TYPE_CCOMBO,
            new String[] {""},
            false);
    ciReturn[0].setNamingSchemeType(NamingSchemeTypes.DATABASE_COLUMN);
    tableFieldColumns.add(ciReturn[0]);
    wReturn =
        new TableView(
            variables,
            composite,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI | SWT.V_SCROLL | SWT.H_SCROLL,
            ciReturn,
            upInsRows,
            lsMod,
            props);

    Button wGetUpdateFields = new Button(composite, SWT.PUSH);
    wGetUpdateFields.setText(BaseMessages.getString(PKG, "UpdateDialog.GetAndUpdateFields"));
    wGetUpdateFields.addListener(SWT.Selection, e -> getUpdateFields());
    PropsUi.setLook(wGetUpdateFields);

    Button wDoMapping = new Button(composite, SWT.PUSH);
    wDoMapping.setText(BaseMessages.getString(PKG, "UpdateDialog.DoMapping.Button"));
    wDoMapping.addListener(SWT.Selection, e -> generateMappings());
    PropsUi.setLook(wDoMapping);

    setButtonPositions(new Button[] {wGetUpdateFields, wDoMapping}, margin, null);

    wReturn.setLayoutData(
        FormDataBuilder.builder()
            .top(wlReturn, margin)
            .bottom(wGetUpdateFields, -margin)
            .fullWidth()
            .result());
  }

  /**
   * Reads in the fields from the previous transforms and from the target table and opens an
   * EnterMappingDialog with this information. After the user did the mapping, that information is
   * put into the update fields table.
   */
  private void generateMappings() {

    // Determine the source and target fields...
    //
    IRowMeta sourceFields;
    IRowMeta targetFields;

    try {
      sourceFields = pipelineMeta.getPrevTransformFields(variables, transformMeta);
    } catch (HopException e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindSourceFields.Title"),
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindSourceFields.Message"),
          e);
      return;
    }

    // Load target table fields from the currently selected connection/schema/table
    // without mutating the transform meta (so Cancel still discards dialog edits).
    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(wConnection.getText(), variables);
    if (databaseMeta == null) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindTargetFields.Title"),
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindTargetFields.Message"),
          new HopException(
              BaseMessages.getString(PKG, "UpdateMeta.Exception.ConnectionNotDefined")));
      return;
    }
    try (Database db = new Database(loggingObject, variables, databaseMeta)) {
      db.connect();
      String realSchemaName = variables.resolve(wSchema.getText());
      String realTableName = variables.resolve(wTable.getText());
      if (Utils.isEmpty(realTableName)) {
        throw new HopException(
            BaseMessages.getString(PKG, "UpdateMeta.Exception.TableNotSpecified"));
      }
      targetFields = db.getTableFieldsMeta(realSchemaName, realTableName);
      if (targetFields == null) {
        throw new HopException(BaseMessages.getString(PKG, "UpdateMeta.Exception.TableNotFound"));
      }
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindTargetFields.Title"),
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.UnableToFindTargetFields.Message"),
          e);
      return;
    }

    // Create the existing mapping list...
    //
    List<SourceToTargetMapping> mappings = new ArrayList<>();
    StringBuilder missingSourceFields = new StringBuilder();
    StringBuilder missingTargetFields = new StringBuilder();

    int nrFields = wReturn.nrNonEmpty();
    for (int i = 0; i < nrFields; i++) {
      TableItem item = wReturn.getNonEmpty(i);
      String source = item.getText(2);
      String target = item.getText(1);

      int sourceIndex = sourceFields.indexOfValue(source);
      if (sourceIndex < 0) {
        missingSourceFields
            .append(Const.CR)
            .append("   ")
            .append(source)
            .append(" --> ")
            .append(target);
      }
      int targetIndex = targetFields.indexOfValue(target);
      if (targetIndex < 0) {
        missingTargetFields
            .append(Const.CR)
            .append("   ")
            .append(source)
            .append(" --> ")
            .append(target);
      }
      if (sourceIndex < 0 || targetIndex < 0) {
        continue;
      }

      SourceToTargetMapping mapping = new SourceToTargetMapping(sourceIndex, targetIndex);
      mappings.add(mapping);
    }

    // show a confirm dialog if some missing field was found
    //
    if (!missingSourceFields.isEmpty() || !missingTargetFields.isEmpty()) {

      String message = "";
      if (!missingSourceFields.isEmpty()) {
        message +=
            BaseMessages.getString(
                    PKG,
                    "UpdateDialog.DoMapping.SomeSourceFieldsNotFound",
                    missingSourceFields.toString())
                + Const.CR;
      }
      if (!missingTargetFields.isEmpty()) {
        message +=
            BaseMessages.getString(
                    PKG,
                    "UpdateDialog.DoMapping.SomeTargetFieldsNotFound",
                    missingTargetFields.toString())
                + Const.CR;
      }
      message += Const.CR;
      message +=
          BaseMessages.getString(PKG, "UpdateDialog.DoMapping.SomeFieldsNotFoundContinue")
              + Const.CR;
      int answer =
          BaseDialog.openMessageBox(
              shell,
              BaseMessages.getString(PKG, "UpdateDialog.DoMapping.SomeFieldsNotFoundTitle"),
              message,
              SWT.ICON_QUESTION | SWT.YES | SWT.NO);
      boolean goOn = (answer & SWT.YES) != 0;
      if (!goOn) {
        return;
      }
    }
    EnterMappingDialog d =
        new EnterMappingDialog(
            UpdateDialog.this.shell,
            sourceFields.getFieldNames(),
            targetFields.getFieldNames(),
            mappings);
    mappings = d.open();

    // mappings == null if the user pressed cancel
    //
    if (mappings != null) {
      // Clear and re-populate!
      //
      wReturn.table.removeAll();
      wReturn.table.setItemCount(mappings.size());
      for (int i = 0; i < mappings.size(); i++) {
        SourceToTargetMapping mapping = mappings.get(i);
        TableItem item = wReturn.table.getItem(i);
        item.setText(2, sourceFields.getValueMeta(mapping.getSourcePosition()).getName());
        item.setText(1, targetFields.getValueMeta(mapping.getTargetPosition()).getName());
      }
      wReturn.setRowNums();
      wReturn.optWidth(true);
      input.setChanged();
    }
  }

  /**
   * The user switched "skip lookup" or "compare in database" on or off. "Compare in database" can't
   * tell a key that is not found from an unchanged row, so while it is used it switches "ignore
   * lookup failure" on and clears the flag field, the only combination {@link
   * UpdateMeta#getCompareInDatabaseConflict()} accepts. The values the user had are kept and put
   * back when it is no longer used.
   */
  private void lookupOptionChanged() {
    boolean comparing = wCompareInDatabase.getSelection() && !wSkipLookup.getSelection();
    if (comparing && errorIgnoredBeforeCompare == null) {
      errorIgnoredBeforeCompare = wErrorIgnored.getSelection();
      flagFieldBeforeCompare = wIgnoreFlagField.getText();
      wErrorIgnored.setSelection(true);
      wIgnoreFlagField.setText("");
    } else if (!comparing && errorIgnoredBeforeCompare != null) {
      wErrorIgnored.setSelection(errorIgnoredBeforeCompare);
      wIgnoreFlagField.setText(flagFieldBeforeCompare);
      errorIgnoredBeforeCompare = null;
      flagFieldBeforeCompare = null;
    }
    setActiveIgnoreLookup();
  }

  /**
   * Without a lookup the lookup failure options don't apply. "Skip lookup" clears them. With
   * "compare in database" they are disabled, unless they hold a combination it doesn't accept, as a
   * transform saved elsewhere can: they stay as they are and can be edited, and the transform check
   * says what is wrong. Opening the dialog changes nothing.
   */
  public void setActiveIgnoreLookup() {
    if (wSkipLookup.getSelection()) {
      wErrorIgnored.setSelection(false);
      wIgnoreFlagField.setText("");
    }
    boolean editable = isLookupFailureEditable();
    wErrorIgnored.setEnabled(editable);
    wlErrorIgnored.setEnabled(editable);
    wlIgnoreFlagField.setEnabled(editable && wErrorIgnored.getSelection());
    wIgnoreFlagField.setEnabled(editable && wErrorIgnored.getSelection());
  }

  /**
   * True when "ignore lookup failure" and the flag field can be edited: every row is looked up, or
   * "compare in database" is used with values it doesn't accept, which the user has to change.
   */
  private boolean isLookupFailureEditable() {
    if (wSkipLookup.getSelection()) {
      return false;
    }
    if (!wCompareInDatabase.getSelection()) {
      return true;
    }
    return !wErrorIgnored.getSelection() || !Utils.isEmpty(wIgnoreFlagField.getText());
  }

  protected void setComboBoxes() {
    // Something was changed in the row.
    //
    String[] fieldNames = ConstUi.sortFieldNames(inputFields);
    // Key fields
    ciKey[2].setComboValues(fieldNames);
    ciKey[3].setComboValues(fieldNames);
    // return fields
    ciReturn[1].setComboValues(fieldNames);
  }

  public void setFlags() {
    boolean editable = isLookupFailureEditable();
    wErrorIgnored.setEnabled(editable);
    wlErrorIgnored.setEnabled(editable);
    wlIgnoreFlagField.setEnabled(editable && wErrorIgnored.getSelection());
    wIgnoreFlagField.setEnabled(editable && wErrorIgnored.getSelection());

    // Rows per statement only apply to batch updates.
    wlRowsPerStatement.setEnabled(wBatch.getSelection());
    wRowsPerStatement.setEnabled(wBatch.getSelection());

    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(wConnection.getText(), variables);
    boolean hasErrorHandling = pipelineMeta.findTransform(transformName).isDoingErrorHandling();

    // Can't use batch yet when grabbing auto-generated keys...
    // Only enable batch option when not returning keys.
    // If we are on PostgreSQL (and look-a-likes), error handling is not supported.
    //
    boolean enableBatch = wBatch.getSelection();
    enableBatch =
        enableBatch
            && !(databaseMeta != null
                && databaseMeta.supportsErrorHandlingOnBatchUpdates()
                && hasErrorHandling);
  }

  private void setTableFieldCombo() {
    Runnable fieldLoader =
        () -> {
          if (!wTable.isDisposed() && !wConnection.isDisposed() && !wSchema.isDisposed()) {
            final String tableName = wTable.getText();
            final String connectionName = wConnection.getText();
            final String schemaName = wSchema.getText();

            // clear
            for (ColumnInfo colInfo : tableFieldColumns) {
              colInfo.setComboValues(new String[] {});
            }
            if (!Utils.isEmpty(tableName)) {
              DatabaseMeta databaseMeta = pipelineMeta.findDatabase(connectionName, variables);
              if (databaseMeta != null) {
                Database db = new Database(loggingObject, variables, databaseMeta);
                try {
                  db.connect();

                  IRowMeta r =
                      db.getTableFieldsMeta(
                          variables.resolve(schemaName), variables.resolve(tableName));
                  if (null != r) {
                    String[] fieldNames = r.getFieldNames();
                    if (null != fieldNames) {
                      for (ColumnInfo colInfo : tableFieldColumns) {
                        colInfo.setComboValues(fieldNames);
                      }
                    }
                  }
                } catch (Exception e) {
                  for (ColumnInfo colInfo : tableFieldColumns) {
                    colInfo.setComboValues(new String[] {});
                  }
                  // ignore any errors here. drop downs will not be
                  // filled, but no problem for the user
                } finally {
                  try {
                    if (db != null) {
                      db.disconnect();
                    }
                  } catch (Exception ignored) {
                    // ignore any errors here.
                    db = null;
                  }
                }
              }
            }
          }
        };
    shell.getDisplay().asyncExec(fieldLoader);
  }

  /** Copy information from the meta-data input to the dialog fields. */
  public void getData() {
    if (log.isDebug()) {
      logDebug(BaseMessages.getString(PKG, "UpdateDialog.Log.GettingKeyInfo"));
    }

    wCommit.setText(input.getCommitSizeVar());
    wBatch.setSelection(input.isUseBatchUpdate());
    wRowsPerStatement.setText(Const.NVL(input.getRowsPerStatement(), ""));
    wSkipLookup.setSelection(input.isSkipLookup());
    wSkipLookup.setVariableName(input.getSkipLookupVariable());
    wCompareInDatabase.setSelection(input.isCompareInDatabase());
    wErrorIgnored.setSelection(input.isErrorIgnored());
    if (input.getIgnoreFlagField() != null) {
      wIgnoreFlagField.setText(input.getIgnoreFlagField());
    }

    wKey.table.clearAll();
    if (input.getLookupField().getLookupKeys() != null
        && !input.getLookupField().getLookupKeys().isEmpty()) {
      for (int i = 0; i < input.getLookupField().getLookupKeys().size(); i++) {
        UpdateKeyField keyField = input.getLookupField().getLookupKeys().get(i);
        TableItem item = wKey.table.getItem(i);
        if (keyField.getKeyLookup() != null) {
          item.setText(1, keyField.getKeyLookup());
        }
        if (keyField.getKeyCondition() != null) {
          item.setText(2, keyField.getKeyCondition());
        }
        if (keyField.getKeyStream() != null) {
          item.setText(3, keyField.getKeyStream());
        }
        if (keyField.getKeyStream2() != null) {
          item.setText(4, keyField.getKeyStream2());
        }
      }
    }

    if (input.getLookupField().getUpdateFields() != null
        && !input.getLookupField().getUpdateFields().isEmpty()) {
      wReturn.table.clearAll();
      for (int i = 0; i < input.getLookupField().getUpdateFields().size(); i++) {
        UpdateField fieldItem = input.getLookupField().getUpdateFields().get(i);
        TableItem item = wReturn.table.getItem(i);
        if (fieldItem.getUpdateLookup() != null) {
          item.setText(1, fieldItem.getUpdateLookup());
        }
        if (fieldItem.getUpdateStream() != null) {
          item.setText(2, fieldItem.getUpdateStream());
        }
      }
    }

    if (input.getLookupField().getSchemaName() != null) {
      wSchema.setText(input.getLookupField().getSchemaName());
    }
    if (input.getLookupField().getTableName() != null) {
      wTable.setText(input.getLookupField().getTableName());
    }

    if (input.getConnection() != null) {
      wConnection.setText(input.getConnection());
    }

    wKey.setRowNums();
    wKey.optWidth(true);
    wReturn.setRowNums();
    wReturn.optWidth(true);

    setFlags();
  }

  private void cancel() {
    transformName = null;
    input.setChanged(changed);
    dispose();
  }

  private void getInfo(UpdateMeta inf) {
    int nrkeys = wKey.nrNonEmpty();
    int nrFields = wReturn.nrNonEmpty();

    inf.setConnection(wConnection.getText());
    inf.setCommitSize(wCommit.getText());
    inf.setUseBatchUpdate(wBatch.getSelection());
    inf.setRowsPerStatement(wRowsPerStatement.getText());
    inf.setSkipLookup(wSkipLookup.getSelection());
    inf.setSkipLookupVariable(wSkipLookup.getVariableName());
    inf.setCompareInDatabase(wCompareInDatabase.getSelection());

    if (log.isDebug()) {
      logDebug(BaseMessages.getString(PKG, "UpdateDialog.Log.FoundKeys", nrkeys + ""));
    }

    inf.getLookupField().getLookupKeys().clear();

    for (int i = 0; i < nrkeys; i++) {
      TableItem item = wKey.getNonEmpty(i);
      UpdateKeyField keyItem =
          new UpdateKeyField(item.getText(3), item.getText(1), item.getText(2), item.getText(4));

      inf.getLookupField().getLookupKeys().add(keyItem);
    }

    logDebug(BaseMessages.getString(PKG, "UpdateDialog.Log.FoundFields", nrFields + ""));

    inf.getLookupField().getUpdateFields().clear();
    for (int i = 0; i < nrFields; i++) {
      TableItem item = wReturn.getNonEmpty(i);
      UpdateField fieldItem = new UpdateField(item.getText(1), item.getText(2));
      inf.getLookupField().getUpdateFields().add(fieldItem);
    }

    inf.getLookupField().setSchemaName(wSchema.getText());
    inf.getLookupField().setTableName(wTable.getText());

    inf.setErrorIgnored(wErrorIgnored.getSelection());
    inf.setIgnoreFlagField(wIgnoreFlagField.getText());

    transformName = wTransformName.getText(); // return value
  }

  private void ok() {
    if (Utils.isEmpty(wTransformName.getText())) {
      return;
    }

    if (Utils.isEmpty(wConnection.getText())) {
      MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR);
      mb.setMessage(BaseMessages.getString(PKG, "UpdateDialog.InvalidConnection.DialogMessage"));
      mb.setText(BaseMessages.getString(PKG, "UpdateDialog.InvalidConnection.DialogTitle"));
      mb.open();
      return;
    }

    // Get the information for the dialog into the input structure.
    getInfo(input);
    dispose();
  }

  private void getTableName() {
    String connectionName = wConnection.getText();
    if (StringUtils.isEmpty(connectionName)) {
      return;
    }
    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(connectionName, variables);
    if (databaseMeta != null) {
      if (log.isDebug()) {
        logDebug(
            BaseMessages.getString(PKG, "UpdateDialog.Log.LookingAtConnection")
                + databaseMeta.toString());
      }

      DatabaseExplorerDialog std =
          new DatabaseExplorerDialog(
              shell, SWT.NONE, variables, databaseMeta, pipelineMeta.getDatabases());
      std.setSelectedSchemaAndTable(wSchema.getText(), wTable.getText());
      if (std.open()) {
        wSchema.setText(Const.NVL(std.getSchemaName(), ""));
        wTable.setText(Const.NVL(std.getTableName(), ""));
        setTableFieldCombo();
      }
    } else {
      MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR);
      mb.setMessage(BaseMessages.getString(PKG, "UpdateDialog.InvalidConnection.DialogMessage"));
      mb.setText(BaseMessages.getString(PKG, "UpdateDialog.InvalidConnection.DialogTitle"));
      mb.open();
    }
  }

  private void getKeysFields() {
    try {
      IRowMeta r = pipelineMeta.getPrevTransformFields(variables, transformName);
      if (r != null && !r.isEmpty()) {
        ITableItemInsertListener listener =
            (tableItem, v) -> {
              tableItem.setText(2, "=");
              return true;
            };
        BaseTransformDialog.getFieldsFromPrevious(
            r, wKey, 1, new int[] {1, 3}, new int[] {}, -1, -1, listener);
      }
    } catch (HopException ke) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.FailedToGetFields.DialogTitle"),
          BaseMessages.getString(PKG, "UpdateDialog.FailedToGetFields.DialogMessage"),
          ke);
    }
  }

  private void getUpdateFields() {
    try {
      IRowMeta r = pipelineMeta.getPrevTransformFields(variables, transformName);
      if (r != null && !r.isEmpty()) {
        BaseTransformDialog.getFieldsFromPrevious(
            r, wReturn, 1, new int[] {1, 2}, new int[] {}, -1, -1, null);
      }
    } catch (HopException ke) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.FailedToGetFields.DialogTitle"),
          BaseMessages.getString(PKG, "UpdateDialog.FailedToGetFields.DialogMessage"),
          ke);
    }
  }

  // Generate code for create table...
  // Conversions done by Database
  private void create() {
    try {
      DatabaseMeta databaseMeta = pipelineMeta.findDatabase(input.getConnection(), variables);
      UpdateMeta info = new UpdateMeta();
      getInfo(info);

      String name = transformName; // new name might not yet be linked to other transforms!
      TransformMeta transforminfo =
          new TransformMeta(
              BaseMessages.getString(PKG, "UpdateDialog.TransformMeta.Title"), name, info);
      IRowMeta prev = pipelineMeta.getPrevTransformFields(variables, transformName);

      SqlStatement sql =
          info.getSqlStatements(variables, pipelineMeta, transforminfo, prev, metadataProvider);
      if (!sql.hasError()) {
        if (sql.hasSql()) {
          DatabaseWorkbenchDialog.openSql(databaseMeta, sql.getSql());
        } else {
          MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_INFORMATION);
          mb.setMessage(BaseMessages.getString(PKG, "UpdateDialog.NoSQLNeeds.DialogMessage"));
          mb.setText(BaseMessages.getString(PKG, "UpdateDialog.NoSQLNeeds.DialogTitle"));
          mb.open();
        }
      } else {
        MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR);
        mb.setMessage(sql.getError());
        mb.setText(BaseMessages.getString(PKG, "UpdateDialog.SQLError.DialogTitle"));
        mb.open();
      }
    } catch (HopException ke) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "UpdateDialog.CouldNotBuildSQL.DialogTitle"),
          BaseMessages.getString(PKG, "UpdateDialog.CouldNotBuildSQL.DialogMessage"),
          ke);
    }
  }

  private void getSchemaNames() {
    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(wConnection.getText(), variables);
    if (databaseMeta != null) {
      Database database = new Database(loggingObject, variables, databaseMeta);
      try {
        database.connect();
        String[] schemas = database.getSchemas();

        if (null != schemas && schemas.length > 0) {
          schemas = Const.sortStrings(schemas);
          EnterSelectionDialog dialog =
              new EnterSelectionDialog(
                  shell,
                  schemas,
                  BaseMessages.getString(
                      PKG, "UpdateDialog.AvailableSchemas.Title", wConnection.getText()),
                  BaseMessages.getString(
                      PKG, "UpdateDialog.AvailableSchemas.Message", wConnection.getText()));
          String d = dialog.open();
          if (d != null) {
            wSchema.setText(Const.NVL(d, ""));
            setTableFieldCombo();
          }

        } else {
          MessageBox mb = new MessageBox(shell, SWT.OK | SWT.ICON_ERROR);
          mb.setMessage(BaseMessages.getString(PKG, "UpdateDialog.NoSchema.Error"));
          mb.setText(BaseMessages.getString(PKG, "UpdateDialog.GetSchemas.Error"));
          mb.open();
        }
      } catch (Exception e) {
        new ErrorDialog(
            shell,
            BaseMessages.getString(PKG, "System.Dialog.Error.Title"),
            BaseMessages.getString(PKG, "UpdateDialog.ErrorGettingSchemas"),
            e);
      } finally {
        database.close();
      }
    }
  }
}
