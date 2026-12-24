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

package org.apache.hop.ui.core.widget;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Condition;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.undo.ChangeAction;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.EnterConditionDialog;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.TableViewColumnViewDialog;
import org.apache.hop.ui.core.dialog.TableViewFindDialog;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.hopgui.TextSizeUtilFacade;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.SWTException;
import org.eclipse.swt.custom.TableEditor;
import org.eclipse.swt.dnd.Clipboard;
import org.eclipse.swt.dnd.TextTransfer;
import org.eclipse.swt.dnd.Transfer;
import org.eclipse.swt.events.FocusAdapter;
import org.eclipse.swt.events.FocusEvent;
import org.eclipse.swt.events.FocusListener;
import org.eclipse.swt.events.KeyAdapter;
import org.eclipse.swt.events.KeyEvent;
import org.eclipse.swt.events.KeyListener;
import org.eclipse.swt.events.ModifyEvent;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.events.MouseAdapter;
import org.eclipse.swt.events.MouseEvent;
import org.eclipse.swt.events.MouseListener;
import org.eclipse.swt.events.SelectionEvent;
import org.eclipse.swt.events.SelectionListener;
import org.eclipse.swt.events.TraverseListener;
import org.eclipse.swt.graphics.Color;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.ScrollBar;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Table;
import org.eclipse.swt.widgets.TableColumn;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;
import org.jspecify.annotations.NonNull;

/** Widget to display or modify data, displayed in a Table format. */
@GuiPlugin
public class TableView extends Composite {

  private static final Class<?> PKG = TableView.class;

  private static final int EXTRA_COLUMN_WIDTH_MARGIN =
      Const.toInt(HopConfig.readStringVariable(Const.HOP_TABLE_VIEW_EXTRA_COLUMN_MARGIN, ""), 0);

  /**
   * Key of the {@link TableItem} data holding a row's values as {@code [full][displayed]}, both
   * indexed by column. See {@link #setCellValue(TableItem, int, String)}.
   */
  private static final String CELL_VALUES_KEY = "TableView.CellValues";

  /** Index of the complete value, and of the shortened text put in the cell, in that data. */
  private static final int FULL = 0;

  private static final int DISPLAYED = 1;

  /** Default minimum height hint in pixels for all TableView instances. */
  public static final int HEIGHT_HINT_PX = 200;

  /** Default maximum height hint in pixels for all TableView instances. */
  public static final int HEIGHT_HINT_MAX_PX = 350;

  /**
   * Default minimum width hint in pixels for all TableView instances (matches typical shell width).
   */
  public static final int WIDTH_HINT_PX = 400;

  @Override
  public void setEnabled(boolean enabled) {
    super.setEnabled(enabled);

    if (toolbar != null) {
      toolbar.setEnabled(enabled);
    }

    this.table.setEnabled(enabled);
  }

  public static final String ID_TOOLBAR = "TableView-Toolbar";
  public static final String ID_TOOLBAR_INSERT_ROW_BEFORE =
      "tableview-toolbar-10000-insert-row-before";
  public static final String ID_TOOLBAR_INSERT_ROW_AFTER =
      "tableview-toolbar-10010-insert-row-after";
  public static final String ID_TOOLBAR_MOVE_ROWS_UP = "tableview-toolbar-10100-move-rows-up";
  public static final String ID_TOOLBAR_MOVE_ROWS_DOWN = "tableview-toolbar-10110-move-rows-down";
  public static final String ID_TOOLBAR_CLEAR_ALL = "tableview-toolbar-10200-clear-all";
  public static final String ID_TOOLBAR_SELECT_ALL_ROWS = "tableview-toolbar-10300-select-all-rows";
  public static final String ID_TOOLBAR_CLEAR_SELECTION = "tableview-toolbar-10310-clear-selection";
  public static final String ID_TOOLBAR_FILTERED_SELECTION =
      "tableview-toolbar-10320-filtered-selection";
  public static final String ID_TOOLBAR_NAVIGATE_TO_COLUMN =
      "tableview-toolbar-10330-navigate-to-column";
  public static final String ID_TOOLBAR_TABLE_VIEWS = "tableview-toolbar-10340-table-views";
  public static final String ID_TOOLBAR_COPY_SELECTED = "tableview-toolbar-10400-copy-selected";
  public static final String ID_TOOLBAR_PASTE_TO_TABLE = "tableview-toolbar-10410-paste-to-table";
  public static final String ID_TOOLBAR_CUT_SELECTED = "tableview-toolbar-10420-cut-selected";
  public static final String ID_TOOLBAR_DELETE_SELECTED = "tableview-toolbar-10430-delete-selected";
  public static final String ID_TOOLBAR_KEEP_SELECTED = "tableview-toolbar-10440-keep-selected";
  public static final String ID_TOOLBAR_COPY_TO_ALL_ROWS =
      "tableview-toolbar-10500-copy-to-all-rows";
  public static final String ID_TOOLBAR_UNDO = "tableview-toolbar-10600-undo";
  public static final String ID_TOOLBAR_REDO = "tableview-toolbar-10610-redo";

  // define CANCEL_KEYS here so that RWT needs not to be imported.
  //
  private static final String CANCEL_KEYS = "org.eclipse.rap.rwt.cancelKeys";

  /** Ask before listing this many distinct values for one column. */
  private static final int FILTER_VALUE_LIST_WARN_LIMIT = 500;

  public static final String CONST_SHIFT_TAB = "SHIFT+TAB";
  private final Composite composite;
  private final ColumnInfo[] columns;
  @Getter @Setter private boolean readonly;

  /**
   * Where the row context menu was last opened with the mouse, in table coordinates, or null when
   * it was opened from the keyboard. Set on every {@link SWT#MenuDetect}, whatever the modifiers.
   */
  private Point contextMenuPoint;

  /**
   * Draw long / multi-line text cells shortened and single-lined (see {@link
   * #formatCellValueForDisplay(String)}). Off by default: it was added to keep the data-heavy grids
   * responsive — the row preview and the data grids — and elsewhere it only changes how a
   * configuration value looks. Switch it on per grid with {@link
   * #setShortenDisplayedValues(boolean)}.
   */
  private boolean shortenDisplayedValues;

  /** Layout of the table itself, kept so the web footnote can be inserted underneath it later. */
  private final FormData fdTable;

  /** Hop Web only, and only for grids that shorten values: see {@link #addWebNewlineHint()}. */
  private Label webNewlineHint;

  private int buttonRowNr;
  private int buttonColNr;
  private String buttonContent;
  private boolean previousShift;
  private int selectionStart;
  @Getter public final Table table;
  @Getter @Setter private TableEditor editor;
  private final TableColumn[] tableColumn;
  private final PropsUi props;
  @Getter private final boolean toolbarEnabled;
  @Getter @Setter private Control toolbar;
  @Getter @Setter private GuiToolbarWidgets toolbarWidgets;
  private Control text;
  private Combo combo;
  private ComboVar comboVar;
  private Button button;
  @Getter private TableItem activeTableItem;
  @Getter private int activeTableColumn;
  private int activeTableRow;

  /**
   * The wrapper the inline editor lives in when the cell carries the "expand" icon, or null when
   * the editor sits in the cell directly. Disposed together with {@link #text}.
   */
  private Composite inlineEditorHolder;

  /** The currently open multi-line pop-out editor, if any (guards against stacking two). */
  private Shell multilineShell;

  private final KeyListener lsKeyText;
  private final KeyListener lsKeyCombo;
  private final FocusListener lsFocusText;
  private final FocusListener lsFocusCombo;
  private final ModifyListener lsModCombo;
  private final TraverseListener lsTraverse;
  private final Listener lsFocusInTabItem;
  private final Listener lsKeyUp;
  @Getter private int sortField;
  private int sortFieldLast;
  @Setter @Getter private boolean sortingDescending;
  private Boolean sortingDescendingLast;
  @Getter private boolean sortable;
  private int lastRowCount;
  private boolean fieldChanged;
  @Getter @Setter private boolean undoEnabled;
  private ModifyListener lsMod;
  private final ModifyListener lsUndo;
  private ModifyListener lsContent;
  private Clipboard clipboard;
  private ArrayList<ChangeAction> undo;
  private int undoPosition;
  private String[] beforeEdit;
  private MenuItem miEditUndo;
  private MenuItem miEditRedo;
  private static final String CLIPBOARD_DELIMITER = "\t";
  private Condition condition;
  private final Color defaultBackgroundColor;
  private final Map<String, Color> usedColors;
  @Getter @Setter private ColumnInfo numberColumn;
  protected int textWidgetCaretPosition;
  private final IVariables variables;
  @Getter @Setter private boolean showingBlueNullValues;
  @Getter private boolean showingConversionErrorsInline;
  private boolean isTextButton = false;
  private boolean addIndexColumn = true;
  private final Color nullTextColor;
  private final List<String> removeToolItems;
  private final Set<Integer> hiddenDataColumns = new HashSet<>();
  private int[] rememberedWidths;

  /**
   * Off by default. A configuration dialog saves the rows that are still visible, so a filter would
   * drop the hidden ones. Turn it on for grids that only display data.
   */
  @Getter private boolean filtersSupported;

  /** Header-menu entries for {@link #filtersSupported}. Null while the option is off. */
  private Menu headerContextMenu;

  private MenuItem miHeaderAddFilter;

  private MenuItem miHeaderRemoveFilter;

  /** Data column under the header context menu, or -1 for the row-number column. */
  private final int[] headerDataColumn = {-1};

  /**
   * The filters of the column view that is applied right now. Empty when no filters are active,
   * even when a column view is.
   */
  private List<TableViewColumnFilter> columnViewFilters = new ArrayList<>();

  /** See {@link #addSelectionChangedListener(Runnable)}. */
  private final List<Runnable> selectionChangedListeners = new ArrayList<>();

  /**
   * The rows the column-view filters took out of the table, kept aside so {@link
   * #resetColumnView()} can put them back. Null while no rows are hidden. Each index is the row's
   * place in the unfiltered table.
   */
  private List<HiddenRow> hiddenRows;

  /**
   * True while a sort, delete or paste is changing the unfiltered rows and the filter will be put
   * back at the end. Nested table removes must not start another round.
   */
  private boolean filterMutationBatch;

  /** A row a column-view filter took out of the table, with everything needed to put it back. */
  private static final class HiddenRow {
    final int index;
    final String rowNumber;
    final String[] displayed;
    final String[][] cellValues;
    final Object data;
    final Color background;
    final boolean[] blueForeground;

    HiddenRow(
        int index,
        String rowNumber,
        String[] displayed,
        String[][] cellValues,
        Object data,
        Color background,
        boolean[] blueForeground) {
      this.index = index;
      this.rowNumber = rowNumber;
      this.displayed = displayed;
      this.cellValues = cellValues;
      this.data = data;
      this.background = background;
      this.blueForeground = blueForeground;
    }
  }

  /**
   * Last width we asked each native column to take during {@link #optWidth}. Win32/DPI often
   * returns a slightly different {@code getWidth()} than the value passed to {@code setWidth}, so
   * grow-only mode uses this to avoid applying the same target again every refresh.
   */
  private int[] lastOptWidthApplied;

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      ModifyListener lsm,
      PropsUi pr) {
    this(variables, composite, style, columnInfo, nrRows, false, lsm, pr);
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr) {
    this(variables, composite, style, columnInfo, nrRows, readOnly, lsm, pr, true);
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   * @param addIndexColumn first column containing row number
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr,
      final boolean addIndexColumn) {
    this(variables, composite, style, columnInfo, nrRows, readOnly, lsm, pr, addIndexColumn, null);
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   * @param addIndexColumn first column containing row number
   * @param listener Listener that will be triggered on changes
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr,
      final boolean addIndexColumn,
      Listener listener) {
    this(
        variables,
        composite,
        style,
        columnInfo,
        nrRows,
        readOnly,
        lsm,
        pr,
        addIndexColumn,
        listener,
        true);
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   * @param addIndexColumn first column containing row number
   * @param listener Listener that will be triggered on changes
   * @param undoEnabled Enable undo actions
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr,
      final boolean addIndexColumn,
      Listener listener,
      boolean undoEnabled) {
    this(
        variables,
        composite,
        style,
        columnInfo,
        nrRows,
        readOnly,
        lsm,
        pr,
        addIndexColumn,
        listener,
        undoEnabled,
        true);
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   * @param addIndexColumn first column containing row number
   * @param listener Listener that will be triggered on changes
   * @param undoEnabled Enable undo actions
   * @param toolbarEnabled Enable or disable the toolbar above the table
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr,
      final boolean addIndexColumn,
      Listener listener,
      boolean undoEnabled,
      boolean toolbarEnabled) {
    this(
        variables,
        composite,
        style,
        columnInfo,
        nrRows,
        readOnly,
        lsm,
        pr,
        addIndexColumn,
        listener,
        undoEnabled,
        toolbarEnabled,
        new ArrayList<>());
  }

  /**
   * Create a table to add to a dialog
   *
   * @param variables IVariables for variable resolution inside the table
   * @param composite Composite to attach the table to
   * @param style SWT style attributes
   * @param columnInfo the column information (types)
   * @param nrRows number of rows for the table
   * @param readOnly Should the table be read-only
   * @param lsm Listener that will be triggered on changes
   * @param pr PropsUI
   * @param addIndexColumn first column containing row number
   * @param listener Listener that will be triggered on changes
   * @param undoEnabled Enable undo actions
   * @param toolbarEnabled Enable or disable the toolbar above the table
   * @param removeToolItems List of tool item names that have to be removed
   */
  public TableView(
      IVariables variables,
      Composite composite,
      int style,
      ColumnInfo[] columnInfo,
      int nrRows,
      boolean readOnly,
      ModifyListener lsm,
      PropsUi pr,
      final boolean addIndexColumn,
      Listener listener,
      boolean undoEnabled,
      boolean toolbarEnabled,
      List<String> removeToolItems) {
    super(composite, SWT.NO_BACKGROUND | SWT.NO_FOCUS | SWT.NO_MERGE_PAINTS | SWT.NO_RADIO_GROUP);
    this.composite = composite;
    this.columns = columnInfo;
    this.props = pr;
    this.readonly = readOnly;
    this.clipboard = null;
    this.variables = variables;
    this.addIndexColumn = addIndexColumn;
    this.lsFocusInTabItem = listener;
    this.undoEnabled = undoEnabled;
    this.toolbarEnabled = toolbarEnabled;
    this.removeToolItems = removeToolItems;

    sortField = 0;
    sortFieldLast = -1;
    sortingDescending = false;
    sortingDescendingLast = null;

    nullTextColor = GuiResource.getInstance().getColorBlue();

    sortable = true;

    selectionStart = -1;
    previousShift = false;

    usedColors = new Hashtable<>();

    condition = null;

    lsMod = lsm;

    clearUndo();

    numberColumn = new ColumnInfo("#", ColumnInfo.COLUMN_TYPE_TEXT, true, true);
    IValueMeta numberColumnValueMeta = new ValueMetaInteger("#");
    numberColumnValueMeta.setConversionMask("####0.###");
    numberColumn.setValueMeta(numberColumnValueMeta);

    lsUndo = arg0 -> fieldChanged = true;

    FormLayout controlLayout = new FormLayout();
    controlLayout.marginLeft = 0;
    controlLayout.marginRight = 0;
    controlLayout.marginTop = 0;
    controlLayout.marginBottom = 0;
    setLayout(controlLayout);

    // Add a toolbar at the top
    //
    addToolbar();

    // Create table, add columns & rows...
    // Removes go through this subclass so a filter's hidden rows are not restored by a stale index
    // after the table is rebuilt or a row is deleted.
    table =
        new Table(this, style | SWT.MULTI) {
          @Override
          protected void checkSubclass() {
            // Remove is intercepted below so a column filter is not restored by a stale index.
          }

          @Override
          public void removeAll() {
            if (!filterMutationBatch) {
              // The content is being replaced: the rows kept aside belong to the old content.
              clearColumnViewFilters();
            }
            super.removeAll();
          }

          @Override
          public void remove(int index) {
            if (filterMutationBatch || hiddenRows == null || hiddenRows.isEmpty()) {
              super.remove(index);
              return;
            }
            int fullIndex = fullIndexOfVisible(index);
            List<TableViewColumnFilter> filters = beginFilterMutation();
            super.remove(filters == null ? index : fullIndex);
            endFilterMutation(filters);
          }

          @Override
          public void remove(int[] indices) {
            if (filterMutationBatch
                || indices == null
                || hiddenRows == null
                || hiddenRows.isEmpty()) {
              super.remove(indices);
              return;
            }
            int[] fullIndexes = new int[indices.length];
            for (int i = 0; i < indices.length; i++) {
              fullIndexes[i] = fullIndexOfVisible(indices[i]);
            }
            List<TableViewColumnFilter> filters = beginFilterMutation();
            super.remove(filters == null ? indices : fullIndexes);
            endFilterMutation(filters);
          }

          @Override
          public void remove(int start, int end) {
            if (filterMutationBatch || hiddenRows == null || hiddenRows.isEmpty()) {
              super.remove(start, end);
              return;
            }
            int count = end - start + 1;
            int[] indices = new int[Math.max(count, 0)];
            for (int i = 0; i < indices.length; i++) {
              indices[i] = start + i;
            }
            remove(indices);
          }
        };
    PropsUi.setLook(table);
    table.setLinesVisible(true);

    fdTable = new FormData();
    fdTable.left = new FormAttachment(0, 0);
    fdTable.right = new FormAttachment(100, 0);
    fdTable.width = WIDTH_HINT_PX;
    if (props.isShowTableViewToolbar()) {
      fdTable.top = new FormAttachment(toolbar, 0);
    } else {
      fdTable.top = new FormAttachment(0, 0);
    }
    fdTable.bottom = new FormAttachment(100, 0);
    table.setLayoutData(fdTable);

    tableColumn = new TableColumn[columns.length + 1];
    tableColumn[0] = new TableColumn(table, SWT.RIGHT);
    tableColumn[0].setResizable(true);
    tableColumn[0].setText("#");
    tableColumn[0].setWidth(addIndexColumn ? 25 : 0);
    tableColumn[0].setAlignment(SWT.RIGHT);

    for (int i = 0; i < columns.length; i++) {
      int alignment = columns[i].getAlignment();
      tableColumn[i + 1] = new TableColumn(table, alignment);
      tableColumn[i + 1].setResizable(true);
      String columnName = columns[i].getName();
      if (columnName != null) {
        if (Const.isWindows() || Const.isLinux()) {
          columnName = columnName.replace("&", "&&");
        }
        tableColumn[i + 1].setText(columnName);
      }
      if (columns[i].getToolTip() != null) {
        tableColumn[i + 1].setToolTipText(columns[i].getToolTip());
      }
      if (columns[i].getImage() != null) {
        tableColumn[i + 1].setImage(columns[i].getImage());
      }
      IValueMeta valueMeta = columns[i].getValueMeta();
      if (valueMeta != null && valueMeta.isNumeric()) {
        tableColumn[i + 1].setAlignment(SWT.RIGHT);
      }
      tableColumn[i + 1].pack();
      if (!EnvironmentUtils.getInstance().isWeb()) {
        tableColumn[i + 1].setMoveable(true);
      }
    }

    table.setHeaderVisible(true);
    table.setLinesVisible(true);

    // Set the default values...
    if (nrRows > 0) {
      table.setItemCount(nrRows);
    } else {
      table.setItemCount(1);
    }

    // Get the background color of item 0, before anything happened with it,
    // that's the default color.
    defaultBackgroundColor = table.getItem(0).getBackground();

    setRowNums();

    // Set the sort sign on the first column. (0)
    table.setSortColumn(table.getColumn(sortField));
    table.setSortDirection(sortingDescending ? SWT.DOWN : SWT.UP);

    // create a ControlEditor field to edit the contents of a cell
    editor = new TableEditor(table);
    editor.grabHorizontal = true;
    editor.grabVertical = true;

    addRightClickMenu(undoEnabled);

    lsFocusText = createTextFocusListener();
    lsFocusCombo = createComboFocusListener();
    lsModCombo = createComboModifyListener();

    // Catch the keys pressed when editing a Text-field...
    lsKeyText = createTextKeyListener();

    // Catch the keys pressed when editing a Combo field
    lsKeyCombo = createComboKeyListener();

    /*
     * It seems there is an other keyListener active to help control the cursor. There is support for keys like
     * LEFT/RIGHT/UP/DOWN/HOME/END/etc. It presents us with a problem because we only get the position of the row/column
     * AFTER the other listener did its workflow. Therefor we added global variables prevRowNr and prevColNr
     */
    table.addKeyListener(createTableKeyListener());

    // KeyUp Listener for OsX
    lsKeyUp = createKeyUpListener();

    // Table listens to the mouse:
    table.addMouseListener(createTableMouseListener());

    // Double-click is deliberately NOT bound here: it belongs to the text editor, where it selects
    // a word. The multi-line editor is reached through the expand icon on the inline editor, and
    // opens on its own for values that already contain line breaks.

    // Desktop only: draw long / multi-line text cells shortened & single-lined, while getText()
    // keeps returning the full value. RWT does not deliver the custom item-draw events, so in
    // hop-web these are inert and the cell falls back to RWT's native rendering (which collapses
    // line breaks); the value itself stays intact and is shown in full by the multi-line editor.
    if (!EnvironmentUtils.getInstance().isWeb()) {
      table.addListener(SWT.EraseItem, this::eraseCell);
      table.addListener(SWT.PaintItem, this::paintCell);
    }

    // Add support for sorted columns!
    //
    final int nrcols = tableColumn.length;
    for (int i = 0; i < nrcols; i++) {
      final int colNr = i;
      tableColumn[i].addListener(
          SWT.Selection,
          e -> {
            // Sorting means: clear undo information!
            clearUndo();

            sortTable(colNr);
          });
    }

    lsTraverse = e -> e.doit = false;
    table.addTraverseListener(lsTraverse);
    table.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});

    // See what is selected in the table.
    //
    table.addListener(
        SWT.Selection,
        e -> {
          enableToolbarButtons();
          fireSelectionChanged();
        });

    // Clean up the clipboard
    addDisposeListener(
        e -> {
          if (clipboard != null) {
            clipboard.dispose();
            clipboard = null;
          }
        });

    table.layout();
    table.pack();

    optWidth(true);

    enableToolbarButtons(nrRows);

    layout();
    pack();
  }

  @Override
  public Point computeSize(int wHint, int hHint, boolean changed) {
    Point size = super.computeSize(wHint, hHint, changed);
    double zoomFactor = PropsUi.getNativeZoomFactor();
    int minHeight = (int) Math.round(HEIGHT_HINT_PX * zoomFactor);
    int maxHeight = (int) Math.round(HEIGHT_HINT_MAX_PX * zoomFactor);

    if (hHint == SWT.DEFAULT) {
      if (size.y < minHeight) {
        size.y = minHeight;
      } else if (size.y > maxHeight) {
        size.y = maxHeight;
      }
    }
    return size;
  }

  private void enableToolbarButtons() {
    enableToolbarButtons(nrNonEmpty());
  }

  private void enableToolbarButtons(int nrRows) {
    // If we don't have a toolbar we don't need to go through all this.
    //
    if (toolbar == null) {
      return;
    }

    boolean linesSelected = table.getSelectionCount() > 0;
    boolean hasRows = nrRows > 0;
    boolean activeCell = activeTableItem != null && activeTableColumn > 0;

    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_CLEAR_ALL, linesSelected && !readonly);

    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_INSERT_ROW_AFTER, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_INSERT_ROW_BEFORE, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_COPY_SELECTED, linesSelected);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_KEEP_SELECTED, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_PASTE_TO_TABLE, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_DELETE_SELECTED, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_CUT_SELECTED, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_MOVE_ROWS_DOWN, linesSelected && !readonly);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_MOVE_ROWS_UP, linesSelected && !readonly);

    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_COPY_TO_ALL_ROWS, activeCell && !readonly);

    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_SELECT_ALL_ROWS, hasRows);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_CLEAR_SELECTION, hasRows);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_FILTERED_SELECTION, hasRows);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_NAVIGATE_TO_COLUMN, columns.length > 0);
    toolbarWidgets.enableToolbarItem(ID_TOOLBAR_TABLE_VIEWS, columns.length > 0);
  }

  private MouseListener createTableMouseListener() {
    return new MouseAdapter() {
      // A single click selects the row in a read-only grid, so double-click is what opens the
      // view-only editor: the one place a long or multi-line value can be read in full and its
      // text selected.
      @Override
      public void mouseDoubleClick(MouseEvent event) {
        if (!readonly
            || event.button != 1
            || activeTableItem == null
            || activeTableItem.isDisposed()
            || activeTableColumn < 1) {
          return;
        }
        // A click beside or below the rows leaves the active cell where it was: only open the cell
        // the click actually landed in.
        if (!activeTableItem.getBounds(activeTableColumn).contains(event.x, event.y)) {
          return;
        }
        // Where the owner picks or opens the double-clicked row, that is all a double-click does.
        if (ownerHandlesRowActivation()) {
          return;
        }
        edit(activeTableRow, activeTableColumn);
      }

      @Override
      public void mouseDown(MouseEvent event) {
        // Commit whatever cell is being edited before the click moves the active cell somewhere
        // else: an editor left open here would be applied to the cell we are about to move to.
        applyAllChanges();

        boolean rightClick = event.button == 3;
        if (event.button == 1 || rightClick) {
          boolean shift = (event.stateMask & SWT.SHIFT) != 0;
          boolean control = (event.stateMask & SWT.MOD1) != 0;
          if (!shift && !control) {
            Rectangle clientArea = table.getClientArea();
            Point pt = new Point(event.x, event.y);
            int index = table.getTopIndex();
            while (index < table.getItemCount()) {
              boolean visible = false;
              final TableItem item = table.getItem(index);
              for (int i = 0; i < table.getColumnCount(); i++) {
                Rectangle rect = item.getBounds(i);
                if (rect.contains(pt)) {
                  activeTableItem = item;
                  activeTableColumn = i;
                  activeTableRow = index;

                  if (!rightClick) {
                    editSelected();
                  }
                  return;
                } else {
                  if (i == table.getColumnCount() - 1
                      && // last column
                      pt.x > rect.x + rect.width
                      && // to the right
                      pt.y >= rect.y
                      && pt.y <= rect.y + rect.height // same
                  // height
                  // as this
                  // visible
                  // item
                  ) {
                    return; // don't do anything when clicking to the right of
                    // the grid.
                  }
                }
                if (!visible && rect.intersects(clientArea)) {
                  visible = true;
                }
              }
              if (!visible) {
                return;
              }
              index++;
            }
            if (rightClick) {
              return;
            }
            // OK, so they clicked in the table and we did not go into the
            // invisible: below the last line!
            // Position on last row, 1st column and add a new line...
            setPosition(table.getItemCount() - 1, 1);
            insertRowAfter();
          }
        }
      }
    };
  }

  private void applyAllChanges() {
    if (activeTableItem != null
        && !activeTableItem.isDisposed()
        && editor != null
        && editor.getEditor() != null
        && !editor.getEditor().isDisposed()
        && activeTableColumn > 0) {
      // Mirror the editors edit() opens: a format column is edited with a combo and a text-button
      // column with a text field, just like the plain combo and text columns, so they have to be
      // committed (and disposed) the same way. Leaving one open makes the next commit read that
      // stale editor and write its text into another cell.
      switch (columns[activeTableColumn - 1].getType()) {
        case ColumnInfo.COLUMN_TYPE_TEXT, ColumnInfo.COLUMN_TYPE_TEXT_BUTTON:
          applyTextChange(activeTableItem, activeTableRow, activeTableColumn);
          break;
        case ColumnInfo.COLUMN_TYPE_CCOMBO, ColumnInfo.COLUMN_TYPE_FORMAT:
          applyComboChange(activeTableItem, activeTableRow, activeTableColumn);
          break;
        default:
          break;
      }
    }
  }

  private Listener createKeyUpListener() {
    return event -> {
      if (table.isDisposed()) {
        return;
      }
      final TableItem row = activeTableItem;
      if (row == null) {
        return;
      }
      final int rowNr = table.indexOf(row);
      final int colNr = activeTableColumn;
      if (isViewOnly(colNr)) {
        // Nothing is typed into a view-only editor, so there is nothing to write back.
        return;
      }
      final String value = getTextWidgetValue(colNr);

      final String[] fBeforeEdit = beforeEdit;
      String[] afterEdit = getItemText(row);
      checkChanged(new String[][] {fBeforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});
      setCellValue(row, colNr, value);
      clearNullColor(row, colNr, value);
    };
  }

  private KeyListener createTableKeyListener() {
    return new KeyAdapter() {
      @Override
      public void keyPressed(KeyEvent e) {
        if (isFindShortcut(e)) {
          e.doit = false;
          findValue();
          return;
        }
        if (activeTableItem == null) {
          return;
        }

        int maxcols = table.getColumnCount();
        int maxrows = table.getItemCount();

        boolean shift = (e.stateMask & SWT.SHIFT) != 0;
        if (!previousShift && shift || selectionStart < 0) {
          // Shift is pressed down: reset start of selection
          // No start of selection known? reset as well.
          selectionStart = activeTableRow;
        }
        previousShift = shift;
        boolean ctrl = ((e.stateMask & SWT.MOD1) != 0);

        // Naming-scheme shortcut on the focused cell (when not already editing).
        if (!readonly) {
          applyNamingShortcutToActiveCell(e);
          if (!e.doit) {
            return;
          }
        }

        // Move rows up or down shortcuts...
        if (!readonly && e.keyCode == SWT.ARROW_DOWN && ctrl) {
          moveRowsDown();
          e.doit = false;
          return;
        }

        if (!readonly && e.keyCode == SWT.ARROW_UP && ctrl) {
          moveRowsUp();
          e.doit = false;
          return;
        }

        // Select extra row down
        if (e.keyCode == SWT.ARROW_DOWN && shift) {
          activeTableRow++;
          if (activeTableRow >= maxrows) {
            activeTableRow = maxrows - 1;
          }

          selectRows(selectionStart, activeTableRow);
          table.showItem(table.getItem(activeTableRow));
          e.doit = false;
          return;
        }

        // Select extra row up
        if (e.keyCode == SWT.ARROW_UP && shift) {
          activeTableRow--;
          if (activeTableRow < 0) {
            activeTableRow = 0;
          }

          selectRows(activeTableRow, selectionStart);

          table.showItem(table.getItem(activeTableRow));
          e.doit = false;
          return;
        }

        // Select all rows until end
        if (e.keyCode == SWT.HOME && shift) {
          activeTableRow = 0;

          // Select all indices from "from_selection" to "row"
          //
          selectRows(selectionStart, activeTableRow);
          table.showItem(activeTableItem);
          e.doit = false;
          return;
        }

        // Select extra row up
        if (e.keyCode == SWT.END && shift) {
          activeTableRow = maxrows;

          selectRows(selectionStart, activeTableRow);
          table.showItem(activeTableItem);
          e.doit = false;
          return;
        }

        // Move cursor: set selection on the row in question.
        if ((e.keyCode == SWT.ARROW_DOWN && !shift)
            || (e.keyCode == SWT.ARROW_UP && !shift)
            || (e.keyCode == SWT.HOME && !shift)
            || (e.keyCode == SWT.END && !shift)) {
          switch (e.keyCode) {
            case SWT.ARROW_DOWN:
              activeTableRow++;
              if (activeTableRow >= maxrows) {
                if (!readonly) {
                  insertRowAfter();
                } else {
                  activeTableRow = maxrows - 1;
                }
              }
              break;
            case SWT.ARROW_UP:
              activeTableRow--;
              if (activeTableRow < 0) {
                activeTableRow = 0;
              }
              break;
            case SWT.HOME:
              activeTableRow = 0;
              break;
            case SWT.END:
              activeTableRow = maxrows - 1;
              break;
            default:
              break;
          }
          setPosition(activeTableRow, activeTableColumn);
          table.deselectAll();
          table.select(activeTableRow);
          fireSelectionChanged();
          table.showItem(table.getItem(activeTableRow));
          e.doit = false;
          return;
        }

        // CTRL-A --> Select All lines
        if (e.keyCode == 'a' && ctrl) {
          e.doit = false;
          selectAll();
          return;
        }

        // ESC --> unselect all
        if (e.keyCode == SWT.ESC) {
          e.doit = false;
          unselectAll();
          selectRows(activeTableRow, activeTableRow);
          setFocus();
          return;
        }

        // CTRL-C --> Copy selected lines to clipboard
        if (e.keyCode == 'c' && ctrl) {
          e.doit = false;
          clipSelected();
          return;
        }

        // CTRL-K --> keep only selected lines
        if (!readonly && e.keyCode == 'k' && ctrl) {
          e.doit = false;
          keepSelected();
          return;
        }

        // CTRL-X --> Cut selected infomation...
        if (!readonly && e.keyCode == 'x' && ctrl) {
          e.doit = false;
          cutSelected();
          return;
        }

        // CTRL-V --> Paste selected infomation...
        if (!readonly && e.keyCode == 'v' && ctrl) {
          e.doit = false;
          pasteSelected();
          return;
        }

        // F3 --> optimal width including headers
        if (e.keyCode == SWT.F3) {
          e.doit = false;
          optWidth(true);
          return;
        }

        // DEL --> delete selected lines
        if (!readonly && e.keyCode == SWT.DEL) {
          e.doit = false;
          delSelected();
          return;
        }

        // F4 --> optimal width excluding headers
        if (e.keyCode == SWT.F4) {
          e.doit = false;
          optWidth(false);
          return;
        }

        if (undoEnabled) {
          // CTRL-Y --> redo action
          if (e.keyCode == 'y' && ctrl) {
            e.doit = false;
            redoAction();
            return;
          }

          // CTRL-Z --> undo action
          if (e.keyCode == 'z' && ctrl) {
            e.doit = false;
            undoAction();
            return;
          }
        }

        // Return: edit the first field in the row.
        if (e.keyCode == SWT.CR || e.keyCode == SWT.ARROW_RIGHT || e.keyCode == SWT.TAB) {
          activeTableColumn = 1;
          edit(activeTableRow, activeTableColumn);
          e.doit = false;
          return;
        }

        if (activeTableColumn > 0) {
          boolean textChar =
              (e.character >= 'a' && e.character <= 'z')
                  || (e.character >= 'A' && e.character <= 'Z')
                  || (e.character >= '0' && e.character <= '9')
                  || (e.character == ' ')
                  || (e.character == '_')
                  || (e.character == ',')
                  || (e.character == '.')
                  || (e.character == '+')
                  || (e.character == '-')
                  || (e.character == '*')
                  || (e.character == '/')
                  || (e.character == ';');

          // character a-z, A-Z, 0-9: start typing...
          if (e.character == SWT.CR || e.keyCode == SWT.F2 || textChar) {
            boolean selectText = true;
            char extraChar = 0;

            if (textChar) {
              extraChar = e.character;
              selectText = false;
            }
            e.doit = false;
            edit(activeTableRow, activeTableColumn, selectText, extraChar);
          }
          if (e.character == SWT.TAB) {
            // TAB
            if (e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) == 0)) {
              activeTableColumn++;
            }
            // Shift Tab
            if (e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) != 0)) {
              activeTableColumn--;
            }
            if (activeTableColumn < 1) { // from SHIFT-TAB
              activeTableColumn = maxcols - 1;
              if (activeTableRow > 0) {
                activeTableRow--;
              }
            }
            if (activeTableColumn >= maxcols) { // from TAB
              activeTableColumn = 1;
              activeTableRow++;
            }
            // Tab beyond last line: add a line to table!
            if (activeTableRow >= maxrows) {
              TableItem item = new TableItem(table, SWT.NONE, activeTableRow);
              item.setText(1, "");
              setRowNums();
            }
            e.doit = false;
            edit(activeTableRow, activeTableColumn);
          }
        }

        setFocus();
        table.setFocus();
      }
    };
  }

  private KeyListener createComboKeyListener() {
    return new KeyAdapter() {
      @Override
      public void keyPressed(KeyEvent e) {
        comboKeyPressed(e);
      }
    };
  }

  private KeyListener createTextKeyListener() {
    return new KeyAdapter() {
      @Override
      public void keyPressed(KeyEvent e) {
        if (isFindShortcut(e)) {
          e.doit = false;
          findValue();
          return;
        }
        boolean right = false;
        boolean left = false;

        // Shift+Enter asks for a line break, which a single-line editor cannot give. Hand the value
        // to the multi-line pop-out instead - the same key that adds a line once you are in there.
        if ((e.keyCode == SWT.CR || e.keyCode == SWT.KEYPAD_CR || e.character == SWT.CR)
            && (e.stateMask & SWT.SHIFT) != 0) {
          e.doit = false;
          expandActiveCell();
          return;
        }

        // "ENTER": close the text editor and copy the data over
        // We edit the data after moving to another cell, only if editNextCell =
        if (e.character == SWT.CR
            || e.keyCode == SWT.ARROW_DOWN
            || e.keyCode == SWT.ARROW_UP
            || e.keyCode == SWT.TAB
            || left
            || right) {
          if (activeTableItem == null) {
            return;
          }

          applyTextChange(activeTableItem, activeTableRow, activeTableColumn);

          int maxCols = table.getColumnCount();
          int maxRows = table.getItemCount();

          boolean editNextCell = false;
          if (e.keyCode == SWT.ARROW_DOWN && activeTableRow < maxRows - 1) {
            activeTableRow++;
            editNextCell = true;
          }
          if (e.keyCode == SWT.ARROW_UP && activeTableRow > 0) {
            activeTableRow--;
            editNextCell = true;
          }
          // TAB
          if ((e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) == 0)) || right) {
            activeTableColumn++;
            editNextCell = true;
          }
          // Shift Tab
          if ((e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) != 0)) || left) {
            activeTableColumn--;
            editNextCell = true;
          }
          if (activeTableColumn < 1) { // from SHIFT-TAB
            activeTableColumn = maxCols - 1;
            if (activeTableRow > 0) {
              activeTableRow--;
            }
          }
          if (activeTableColumn >= maxCols) { // from TAB
            activeTableColumn = 1;
            activeTableRow++;
          }
          // Tab beyond last line: add a line to table!
          if (activeTableRow >= maxRows) {
            TableItem item = new TableItem(table, SWT.NONE, activeTableRow);
            item.setText(1, "");
            setRowNums();
          }

          activeTableItem = table.getItem(activeTableRow); // just to make sure!

          if (editNextCell) {
            edit(activeTableRow, activeTableColumn);
          } else {
            if (e.keyCode == SWT.ARROW_DOWN && activeTableRow == maxRows - 1) {
              insertRowAfter();
            }
          }

        } else if (e.keyCode == SWT.ESC) {
          disposeInlineEditor();
          table.setFocus();
        }
      }
    };
  }

  private ModifyListener createComboModifyListener() {
    return e -> {
      TableItem row = activeTableItem;
      if (row == null) {
        return;
      }
      int colNr = activeTableColumn;
      int rowNr = table.indexOf(row);
      boolean usingComposite = usesCompositeEditor(colNr);
      if (usingComposite) {
        row.setText(colNr, comboVar.getText());
        clearNullColor(row, colNr, comboVar.getText());
      } else {
        row.setText(colNr, combo.getText());
        clearNullColor(row, colNr, combo.getText());
      }

      String[] afterEdit = getItemText(row);
      checkChanged(new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});
    };
  }

  private FocusAdapter createComboFocusListener() {
    return new FocusAdapter() {
      @Override
      public void focusLost(FocusEvent e) {
        TableItem row = activeTableItem;
        if (row == null) {
          return;
        }
        int colNr = activeTableColumn;
        int rowNr = table.indexOf(row);

        if (colNr > 0) {
          try {
            boolean usingComposite = usesCompositeEditor(colNr);
            if (usingComposite) {
              row.setText(colNr, comboVar.getText());
              clearNullColor(row, colNr, comboVar.getText());
            } else {
              row.setText(colNr, combo.getText());
              clearNullColor(row, colNr, combo.getText());
            }
          } catch (Exception exc) {
            // Eat widget disposed error
          }

          String[] afterEdit = getItemText(row);
          if (afterEdit != null) {
            checkChanged(
                new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});
          }
        }
        tableViewModifyListener.cellFocusLost(rowNr);
      }
    };
  }

  protected FocusListener createTextFocusListener() {
    return new FocusAdapter() {
      @Override
      public void focusLost(FocusEvent e) {
        if (isWrongLostFocusEvent()) {
          return;
        }

        final Display d = Display.getCurrent();

        if (table.isDisposed()) {
          return;
        }
        final TableItem row = activeTableItem;
        if (row == null) {
          return;
        }
        final int colNr = activeTableColumn;
        final int rowNr = table.indexOf(row);
        final Control ftext = text;
        final Composite fholder = inlineEditorHolder;

        // The editor on a read-only cell is a viewer: it just goes away, it never writes back.
        if (isViewOnly(colNr)) {
          disposeInlineEditor(ftext, fholder);
          return;
        }

        final String[] fBeforeEdit = beforeEdit;

        // Save the position of the caret for the focus-dropping popup-dialogs
        // The content is then in contentDestination
        textWidgetCaretPosition = getTextWidgetCaretPosition(colNr);

        final String value = getTextWidgetValue(colNr);

        final Runnable worker =
            () -> {
              try {
                if (row.isDisposed()) {
                  return;
                }
                row.setText(colNr, value);
                // Same commit as the setText above: Windows has already entered this handler
                // before OK reads the row, so the null color has to go here.
                clearNullColor(row, colNr, value);
                disposeInlineEditor(ftext, fholder);

                String[] afterEdit = getItemText(row);
                checkChanged(
                    new String[][] {fBeforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});
              } catch (Exception ignored) {
                // widget is disposed, ignore
              }
            };

        // force the immediate update. On Windows this runs to completion before the OK button's
        // selection event, which is what reads the cell back.
        if (!row.isDisposed()) {
          row.setText(colNr, value);
          clearNullColor(row, colNr, value);
        }

        if (columns[colNr - 1].getType() == ColumnInfo.COLUMN_TYPE_TEXT_BUTTON) {
          Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
          Runnable r = () -> d.asyncExec(worker);
          Thread t = new Thread(r);
          t.start();
        } else {
          worker.run();
        }
        tableViewModifyListener.cellFocusLost(rowNr);
      }

      /**
       * This is a workaround for an SWT bug. Calling a context menu should be ignored in SWT
       * org.eclipse.swt.widgets.Control#gtk_event_after
       *
       * @return true if it is wrong event
       */
      private boolean isWrongLostFocusEvent() {
        Control controlGotFocus = Display.getCurrent().getCursorControl();
        return Const.isLinux() && (controlGotFocus == null || text.equals(controlGotFocus));
      }
    };
  }

  private void addRightClickMenu(boolean undoEnabled) {
    Menu mRow = new Menu(table);

    if (!removeToolItems.contains(ID_TOOLBAR_INSERT_ROW_BEFORE)) {
      MenuItem miInsertRowBefore = new MenuItem(mRow, SWT.NONE);
      miInsertRowBefore.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.InsertBeforeRow")));
      miInsertRowBefore.setImage(GuiResource.getInstance().getImageAddAbove());
      miInsertRowBefore.addListener(SWT.Selection, e -> insertRowBefore());
      miInsertRowBefore.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_INSERT_ROW_AFTER)) {
      MenuItem miInsertRowAfter = new MenuItem(mRow, SWT.NONE);
      miInsertRowAfter.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.InsertAfterRow")));
      miInsertRowAfter.setImage(GuiResource.getInstance().getImageAddBelow());
      miInsertRowAfter.addListener(SWT.Selection, e -> insertRowAfter());
      new MenuItem(mRow, SWT.SEPARATOR);
      miInsertRowAfter.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_MOVE_ROWS_UP)) {
      MenuItem miMoveRowUp = new MenuItem(mRow, SWT.NONE);
      miMoveRowUp.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.MoveUp")));
      miMoveRowUp.setImage(GuiResource.getInstance().getImageUp());
      miMoveRowUp.addListener(SWT.Selection, e -> moveRowsUp());
      miMoveRowUp.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_MOVE_ROWS_DOWN)) {
      MenuItem miMoveRowDown = new MenuItem(mRow, SWT.NONE);
      miMoveRowDown.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.MoveDown")));
      miMoveRowDown.setImage(GuiResource.getInstance().getImageDown());
      miMoveRowDown.addListener(SWT.Selection, e -> moveRowsDown());
      miMoveRowDown.setEnabled(!readonly);
    }

    MenuItem miCol1 = new MenuItem(mRow, SWT.NONE);
    miCol1.setText(
        OsHelper.customizeMenuitemText(
            BaseMessages.getString(PKG, "TableView.menu.OptimalSizeWithHeader")));
    miCol1.addListener(SWT.Selection, e -> optWidth(true));

    MenuItem miCol2 = new MenuItem(mRow, SWT.NONE);
    miCol2.setText(
        OsHelper.customizeMenuitemText(
            BaseMessages.getString(PKG, "TableView.menu.OptimalSizeWithoutHeader")));
    miCol2.addListener(SWT.Selection, e -> optWidth(false));
    new MenuItem(mRow, SWT.SEPARATOR);

    if (!removeToolItems.contains(ID_TOOLBAR_CLEAR_ALL)) {
      MenuItem miClear = new MenuItem(mRow, SWT.NONE);
      miClear.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.ClearAll")));
      miClear.setImage(GuiResource.getInstance().getImageClear());
      miClear.addListener(SWT.Selection, e -> clearAll());
      new MenuItem(mRow, SWT.SEPARATOR);
      miClear.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_SELECT_ALL_ROWS)) {
      MenuItem miSelectAll = new MenuItem(mRow, SWT.NONE);
      miSelectAll.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.SelectAll")));
      miSelectAll.setImage(GuiResource.getInstance().getImageSelectAll());
      miSelectAll.addListener(SWT.Selection, e -> selectAll());
    }

    if (!removeToolItems.contains(ID_TOOLBAR_CLEAR_SELECTION)) {
      MenuItem miUnselectAll = new MenuItem(mRow, SWT.NONE);
      miUnselectAll.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.ClearSelection")));
      miUnselectAll.setImage(GuiResource.getInstance().getImageUnselectAll());
      miUnselectAll.addListener(SWT.Selection, e -> unselectAll());
    }

    if (!removeToolItems.contains(ID_TOOLBAR_FILTERED_SELECTION)) {
      MenuItem miFilter = new MenuItem(mRow, SWT.NONE);
      miFilter.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.FilteredSelection")));
      miFilter.addListener(SWT.Selection, e -> setFilter());
    }

    if (!removeToolItems.contains(ID_TOOLBAR_NAVIGATE_TO_COLUMN)) {
      MenuItem miFindValue = new MenuItem(mRow, SWT.NONE);
      miFindValue.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.FindValue")));
      miFindValue.addListener(SWT.Selection, e -> findValue());

      MenuItem miFindColumn = new MenuItem(mRow, SWT.NONE);
      miFindColumn.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.NavigateToColumn")));
      miFindColumn.addListener(SWT.Selection, e -> navigateToColumn());
    }

    if (!removeToolItems.contains(ID_TOOLBAR_TABLE_VIEWS)) {
      MenuItem miTableViews = new MenuItem(mRow, SWT.NONE);
      miTableViews.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.TableViews")));
      miTableViews.setImage(GuiResource.getInstance().getImageView());
      miTableViews.addListener(SWT.Selection, e -> editTableViews());
      new MenuItem(mRow, SWT.SEPARATOR);
    } else if (!removeToolItems.contains(ID_TOOLBAR_NAVIGATE_TO_COLUMN)) {
      new MenuItem(mRow, SWT.SEPARATOR);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_COPY_SELECTED)) {
      MenuItem miCopy = new MenuItem(mRow, SWT.NONE);
      miCopy.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.CopyToClipboard")));
      miCopy.setImage(GuiResource.getInstance().getImageCopy());
      miCopy.addListener(SWT.Selection, e -> clipSelected());

      MenuItem miCopyCell = new MenuItem(mRow, SWT.NONE);
      miCopyCell.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.CopyCellValue")));
      miCopyCell.setImage(GuiResource.getInstance().getImageCopy());
      miCopyCell.addListener(SWT.Selection, e -> clipCell());
      mRow.addListener(
          SWT.Show,
          e -> miCopyCell.setEnabled(hasActiveValueCell() && isContextMenuOnActiveCell()));
    }

    if (!removeToolItems.contains(ID_TOOLBAR_PASTE_TO_TABLE)) {
      MenuItem miPaste = new MenuItem(mRow, SWT.NONE);
      miPaste.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.PasteFromClipboard")));
      miPaste.setImage(GuiResource.getInstance().getImagePaste());
      miPaste.addListener(SWT.Selection, e -> pasteSelected());
      miPaste.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_CUT_SELECTED)) {
      MenuItem miCut = new MenuItem(mRow, SWT.NONE);
      miCut.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.CutSelected")));
      miCut.setImage(GuiResource.getInstance().getImageCut());
      miCut.addListener(SWT.Selection, e -> cutSelected());
      miCut.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_DELETE_SELECTED)) {
      MenuItem miDelete = new MenuItem(mRow, SWT.NONE);
      miDelete.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.DeleteSelected")));
      miDelete.setImage(GuiResource.getInstance().getImageDelete());
      miDelete.addListener(SWT.Selection, e -> delSelected());
      miDelete.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_KEEP_SELECTED)) {
      MenuItem miKeep = new MenuItem(mRow, SWT.NONE);
      miKeep.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.KeepSelected")));
      miKeep.addListener(SWT.Selection, e -> keepSelected());
      new MenuItem(mRow, SWT.SEPARATOR);
      miKeep.setEnabled(!readonly);
    }

    if (!removeToolItems.contains(ID_TOOLBAR_COPY_TO_ALL_ROWS)) {
      MenuItem miCopyToAll = new MenuItem(mRow, SWT.NONE);
      miCopyToAll.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.CopyFieldToAllRows")));
      miCopyToAll.addListener(SWT.Selection, e -> copyToAll());
      miCopyToAll.setEnabled(!readonly);
    }

    if (undoEnabled) {
      new MenuItem(mRow, SWT.SEPARATOR);
      miEditUndo = new MenuItem(mRow, SWT.NONE);
      miEditUndo.setImage(GuiResource.getInstance().getImageUndo());
      miEditUndo.addListener(SWT.Selection, e -> undoAction());
      miEditRedo = new MenuItem(mRow, SWT.NONE);
      miEditRedo.setImage(GuiResource.getInstance().getImageRedo());
      miEditRedo.addListener(SWT.Selection, e -> redoAction());
      setUndoMenu();
    }

    table.setMenu(mRow);
    addHeaderContextMenu(mRow);
  }

  protected void addToolbar() {
    // Create an empty place to make it easier for plugins to use the toolbar widgets.
    //
    toolbarWidgets = new GuiToolbarWidgets();
    toolbarWidgets.registerGuiPluginObject(this);

    if (toolbarEnabled && props.isShowTableViewToolbar()) {
      IToolbarContainer toolBarContainer =
          ToolbarFacade.createToolbarContainer(this, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
      toolbar = toolBarContainer.getControl();
      FormData fdToolBar = new FormData();
      fdToolBar.left = new FormAttachment(0, 0);
      fdToolBar.top = new FormAttachment(0, 0);
      fdToolBar.right = new FormAttachment(100, 0);
      toolbar.setLayoutData(fdToolBar);
      PropsUi.setLook(toolbar, Props.WIDGET_STYLE_TOOLBAR);

      toolbarWidgets.createToolbarWidgets(toolBarContainer, ID_TOOLBAR, removeToolItems);
      toolbar.pack();
    }
  }

  private void comboKeyPressed(KeyEvent e) {
    if (isFindShortcut(e)) {
      e.doit = false;
      findValue();
      return;
    }

    // "ENTER": close the text editor and copy the data over
    //
    if (e.keyCode == SWT.CR || e.keyCode == SWT.TAB) {
      if (activeTableItem == null) {
        return;
      }

      applyComboChange(activeTableItem, activeTableRow, activeTableColumn);

      String[] afterEdit = getItemText(activeTableItem);
      checkChanged(
          new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {activeTableRow});

      int maxCols = table.getColumnCount();
      int maxRows = table.getItemCount();

      boolean sel = false;
      // TAB
      if ((e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) == 0))) {
        activeTableColumn++;
        sel = true;
      }
      // Shift Tab
      if ((e.keyCode == SWT.TAB && ((e.stateMask & SWT.SHIFT) != 0))) {
        activeTableColumn--;
        sel = true;
      }

      if (activeTableColumn < 1) { // from SHIFT-TAB
        activeTableColumn = maxCols - 1;
        if (activeTableRow > 0) {
          activeTableRow--;
        }
      }
      if (activeTableColumn >= maxCols) { // from TAB
        activeTableColumn = 1;
        activeTableRow++;
      }
      // Tab beyond last line: add a line to table!
      if (activeTableRow >= maxRows) {
        TableItem item = new TableItem(table, SWT.NONE, activeTableRow);
        item.setText(1, "");
        setRowNums();
      }
      if (sel) {
        edit(activeTableRow, activeTableColumn);
      }
      table.setFocus();
    }

    if (e.keyCode == SWT.ESC) {
      if (activeTableItem != null) {
        activeTableItem.setText(activeTableColumn, beforeEdit[activeTableColumn - 1]);
      }
      ColumnInfo columnInfo = columns[activeTableColumn - 1];
      if (usesCompositeEditor(columnInfo)) {
        comboVar.setVisible(false);
      } else {
        combo.setVisible(false);
      }
      table.setFocus();
      e.doit = false;
    }
  }

  @SuppressWarnings("java:S2445") // the control its disposers lock on
  private void safelyDisposeControl(Control control) {
    if (control == null) {
      return;
    }
    synchronized (control) {
      if (control.isDisposed()) {
        return;
      }
      control.dispose();
    }
  }

  protected String getTextWidgetValue(int colNr) {
    if (usesCompositeEditor(colNr)) {
      return ((TextVar) text).getText();
    } else {
      return ((Text) text).getText();
    }
  }

  protected int getTextWidgetCaretPosition(int colNr) {
    if (colNr >= 0) {
      if (usesCompositeEditor(colNr)) {
        return ((TextVar) text).getTextWidget().getCaretPosition();
      } else {
        return ((Text) text).getCaretPosition();
      }
    } else {
      return -1;
    }
  }

  /**
   * True when the column is edited with TextVar/ComboVar: variables, naming schemes, or both.
   *
   * @param colNr TableItem column index (1 = first ColumnInfo)
   * @return true if the inline editor is a composite widget
   */
  private boolean usesCompositeEditor(int colNr) {
    if (colNr < 1 || colNr - 1 >= columns.length) {
      return false;
    }
    return usesCompositeEditor(columns[colNr - 1]);
  }

  private boolean usesCompositeEditor(ColumnInfo columnInfo) {
    return columnInfo != null
        && (columnInfo.isUsingVariables()
            || StringUtils.isNotEmpty(columnInfo.getNamingSchemeType()));
  }

  private void applyNamingShortcutToActiveCell(KeyEvent e) {
    if (activeTableItem == null
        || activeTableItem.isDisposed()
        || activeTableColumn < 1
        || activeTableColumn - 1 >= columns.length) {
      return;
    }
    ColumnInfo col = columns[activeTableColumn - 1];
    if (StringUtils.isEmpty(col.getNamingSchemeType())) {
      return;
    }
    final TableItem item = activeTableItem;
    final int colNr = activeTableColumn;
    final int rowNr = table.indexOf(item);
    if (rowNr < 0) {
      return;
    }
    TextWidgetShortcutContext ctx =
        TextWidgetShortcutContext.builder()
            .control(table)
            .variables(variables)
            .getText(() -> item.isDisposed() ? "" : item.getText(colNr))
            .setText(
                value -> {
                  if (!item.isDisposed() && !value.equals(item.getText(colNr))) {
                    applyColumnValues(colNr, new int[] {rowNr}, new String[] {value});
                  }
                })
            .namingSchemeType(col.getNamingSchemeType())
            .variablesEnabled(col.isUsingVariables())
            .build();
    TextWidgetShortcutKeyAdapter.dispatch(e, ctx);
  }

  public void sortTable(int colNr) {
    if (!sortable) {
      return;
    }

    if (sortField == colNr) {
      sortingDescending = (!sortingDescending);
    } else {
      sortField = colNr;
      sortingDescending = false;
      optWidth(true);
    }

    sortTable(sortField, sortingDescending);
  }

  public void setSelection(int[] selectedItems) {
    table.select(selectedItems);
  }

  public void sortTable(int sortField, boolean sortingDescending) {
    boolean shouldRefresh = false;
    if (this.sortFieldLast == -1 && this.sortingDescendingLast == null) {
      // first time through, so update
      shouldRefresh = true;
      this.sortFieldLast = this.sortField;
      this.sortingDescendingLast = this.sortingDescending;

      this.sortField = sortField;
      this.sortingDescending = sortingDescending;
    }

    if (sortFieldLast != this.sortField) {
      this.sortFieldLast = this.sortField;
      this.sortField = sortField;
      shouldRefresh = true;
    }

    if (sortingDescendingLast != this.sortingDescending) {
      this.sortingDescendingLast = this.sortingDescending;
      this.sortingDescending = sortingDescending;
      shouldRefresh = true;
    }

    // A filter keeps rows out of the table. Sort the whole set, then put the filter back, so Show
    // all columns returns every row in this sort order.
    if (!shouldRefresh && table.getItemCount() == lastRowCount && columnViewFilters.isEmpty()) {
      return;
    }

    List<TableViewColumnFilter> filtersToReapply = beginFilterMutation();
    try {
      removeEmptyRows();

      sortTableItems(sortField, sortingDescending);
    } finally {
      endFilterMutation(filtersToReapply);
    }
  }

  /** Rebuild the table items in sort order. The column-view filter is not applied here. */
  private void sortTableItems(int sortField, boolean sortingDescending) {
    try {
      // First, get all info and put it in a Vector of Rows...
      TableItem[] items = table.getItems();

      // First create the row metadata for the grid
      //
      final IRowMeta rowMeta = getSortRowMeta(sortField, sortingDescending);
      final IRowMeta conversionRowMeta = rowMeta.clone();
      final IRowMeta sourceRowMeta = buildTableSourceRowMeta(rowMeta, conversionRowMeta);
      List<Object[]> v = getTableItemsAsRows(items, sourceRowMeta);

      // Keep TableItem#getData() across the rebuild so callers that tag their rows can still map a
      // visual row back to their own data after the user sorts a column.
      final Object[] preservedData = new Object[items.length];
      final String[][][] preservedCellValues = new String[items.length][][];
      for (int i = 0; i < items.length; i++) {
        preservedData[i] = items[i].getData();
        // A sort rebuilds every item from its text, so the values kept aside by setCellValue have
        // to travel with the row or the grid would be left holding only the shortened text.
        preservedCellValues[i] = (String[][]) items[i].getData(CELL_VALUES_KEY);
      }

      final int[] sortIndex = {sortField + 2};

      // Sort indices so each row stays paired with its preserved widget data.
      Integer[] order = new Integer[v.size()];
      for (int i = 0; i < order.length; i++) {
        order[i] = i;
      }
      Arrays.sort(
          order,
          (i1, i2) -> {
            try {
              return conversionRowMeta.compare(v.get(i1), v.get(i2), sortIndex);
            } catch (HopValueException e) {
              throw new HopRuntimeException("Error comparing rows", e);
            }
          });

      // Clear the table
      table.removeAll();

      // Refill the table
      for (int origIdx : order) {
        Object[] r = v.get(origIdx);
        TableItem item = new TableItem(table, SWT.NONE);

        String colorName = (String) r[0];
        Long colorValue = (Long) r[1];
        if (colorValue != null) {
          // Get it from the map
          //
          Color bg = usedColors.get(colorName);
          if (bg != null) {
            item.setBackground(bg);
          }
        }

        for (int j = 2; j < r.length; j++) {
          String string = conversionRowMeta.getString(r, j);
          if (showingBlueNullValues && string == null) {
            string = "<null>";
            item.setForeground(j - 2, nullTextColor);
          } else {
            Color textColor = GuiResource.getInstance().getColorBlack();
            item.setForeground(j - 2, textColor);
          }
          if (string != null) {
            item.setText(j - 2, string);
          }
        }

        if (preservedData[origIdx] != null) {
          item.setData(preservedData[origIdx]);
        }
        if (preservedCellValues[origIdx] != null) {
          item.setData(CELL_VALUES_KEY, preservedCellValues[origIdx]);
        }
      }
      table.setSortColumn(table.getColumn(this.sortField));
      table.setSortDirection(sortingDescending ? SWT.DOWN : SWT.UP);

      lastRowCount = table.getItemCount();
    } catch (Exception e) {
      new ErrorDialog(
          this.getShell(),
          BaseMessages.getString(PKG, "TableView.ErrorDialog.title"),
          BaseMessages.getString(PKG, "TableView.ErrorDialog.description"),
          e);
    }
  }

  public List<Object[]> getTableItemsAsRows(TableItem[] items, IRowMeta sourceRowMeta)
      throws HopValueException {
    List<Object[]> v = new ArrayList<>();

    // Now populate a list of data rows...
    //
    for (TableItem item : items) {
      Object[] r = new Object[table.getColumnCount() + 2];

      // First values are the color name + value!
      Color bg = item.getBackground();
      if (!bg.equals(defaultBackgroundColor)) {
        String colorName = "bg " + bg.toString();
        r[0] = colorName;
        r[1] = (long) ((bg.getRed() << 16) + (bg.getGreen() << 8) + (bg.getBlue()));
        // Save it in the used colors map!
        usedColors.put(colorName, bg);
      }

      for (int j = 0; j < table.getColumnCount(); j++) {
        String data = item.getText(j);
        if (NullPlaceholder.isPlaceholder(
            data, GuiResource.getInstance().getColorBlue().equals(item.getForeground(j)))) {
          data = null;
        }
        IValueMeta sourceValueMeta = sourceRowMeta.getValueMeta(j + 2);
        try {
          r[j + 2] = sourceValueMeta.convertDataUsingConversionMetaData(data);
        } catch (Exception e) {
          if (isShowingConversionErrorsInline()) {
            r[j + 2] = Const.getStackTracker(e);
          } else {
            throw e;
          }
        }
      }
      v.add(r);
    }
    return v;
  }

  public static @NonNull IRowMeta buildTableSourceRowMeta(
      IRowMeta rowMeta, IRowMeta conversionRowMeta) throws HopValueException {
    final IRowMeta sourceRowMeta = ValueMetaFactory.createParseRowMeta(rowMeta);

    // Set it all to string...
    // Also set the storage value metadata: this will allow us to convert back
    // and forth without a problem.
    //
    for (int i = 0; i < sourceRowMeta.size(); i++) {
      IValueMeta sourceValueMeta = sourceRowMeta.getValueMeta(i);
      sourceValueMeta.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);

      IValueMeta conversionMetaData = conversionRowMeta.getValueMeta(i);
      conversionMetaData.setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);

      // Meaning: this string comes from an Integer/Number/Date/etc.
      //
      sourceRowMeta.getValueMeta(i).setConversionMetadata(conversionMetaData);
    }
    return sourceRowMeta;
  }

  public @NonNull IRowMeta getSortRowMeta(int sortField, boolean sortingDescending) {
    final IRowMeta rowMeta = new RowMeta();

    // First values are the color name + value!
    rowMeta.addValueMeta(new ValueMetaString("colorname"));
    rowMeta.addValueMeta(new ValueMetaInteger("color"));
    for (int j = 0; j < table.getColumnCount(); j++) {
      ColumnInfo colInfo;
      if (j > 0) {
        colInfo = columns[j - 1];
      } else {
        colInfo = numberColumn;
      }

      IValueMeta valueMeta = colInfo.getValueMeta();
      if (j == sortField) {
        valueMeta.setSortedDescending(sortingDescending);
      }

      rowMeta.addValueMeta(valueMeta);
    }
    return rowMeta;
  }

  private void selectRows(int from, int to) {
    table.deselectAll();
    if (from == to) {
      table.select(from);
    } else {
      if (from > to) {
        table.select(to, from);
      } else {
        table.select(from, to);
      }
    }
    fireSelectionChanged();
  }

  /**
   * Run {@code listener} whenever the selected rows may have changed: a click, but also Ctrl-A,
   * ESC, the arrow keys, Select all, Clear selection and the selection filter. Those select rows
   * with {@code table.select()}, which sends no {@link SWT#Selection}, so a listener on the table
   * misses them. For owners that enable their own buttons from the selection.
   */
  public void addSelectionChangedListener(Runnable listener) {
    selectionChangedListeners.add(listener);
  }

  private void fireSelectionChanged() {
    for (Runnable listener : List.copyOf(selectionChangedListeners)) {
      listener.run();
    }
  }

  /**
   * Tear down the inline editor. Text cells wrap their editor in a holder composite so it can carry
   * the "expand to multi-line editor" icon; disposing the editor alone would leave that wrapper
   * hanging over the cell, so always route removal through here.
   */
  private void disposeInlineEditor() {
    disposeInlineEditor(text, inlineEditorHolder);
  }

  /**
   * True when the editor on the given (1-based) table column is only a viewer: the whole grid is
   * read-only, or that column is.
   */
  private boolean isViewOnly(int colNr) {
    return readonly
        || (colNr > 0
            && colNr - 1 < columns.length
            && columns[colNr - 1] != null
            && columns[colNr - 1].isReadOnly());
  }

  /**
   * True when the grid's owner already acts on a double-clicked row, to pick or open it.
   *
   * <p>{@code table.addSelectionListener(...)} and {@code table.addMouseListener(...)} also listen
   * for {@link SWT#DefaultSelection} and {@link SWT#MouseDoubleClick}. An owner that only reacts to
   * a selection or a mouse-down should use {@code table.addListener(SWT.Selection, ...)}, or a
   * double-click in its read-only grid no longer opens the cell.
   */
  private boolean ownerHandlesRowActivation() {
    // Our own mouse listener is one of the double-click listeners, so look for another.
    return table.isListening(SWT.DefaultSelection)
        || table.getListeners(SWT.MouseDoubleClick).length > 1;
  }

  /** Variant for call sites that captured the editor and its holder before going asynchronous. */
  @SuppressWarnings("javabugs:S2259") // the holder is created before it is deferred for disposal
  private void disposeInlineEditor(Control editorControl, Composite holder) {
    if (editorControl != null && !editorControl.isDisposed()) {
      editorControl.dispose();
    }
    if (holder == null) {
      return;
    }
    if (inlineEditorHolder == holder) {
      inlineEditorHolder = null;
    }
    // The holder outlives the editor by one event-loop turn on purpose. Clicking the expand icon
    // blurs the editor, and in Hop Web the resulting focus-lost is processed BEFORE the icon's own
    // mouse-down: disposing the holder right here would take the icon down with it and RWT then
    // drops the pending click, so the pop-out never opens. Deferring lets the click be delivered
    // first. The holder is empty by then and goes away inside the same request / UI turn.
    if (!holder.isDisposed()) {
      holder.getDisplay().asyncExec(() -> disposeHolder(holder));
    }
  }

  private static void disposeHolder(Composite holder) {
    if (!holder.isDisposed()) {
      holder.dispose();
    }
  }

  private void applyTextChange(TableItem row, int rowNr, int colNr) {
    if (text == null || text.isDisposed()) {
      return;
    }
    // The editor on a read-only cell is a viewer: take it down again without touching the value.
    if (isViewOnly(colNr)) {
      disposeInlineEditor();
      table.setFocus();
      return;
    }
    String textData = getTextWidgetValue(colNr);

    setCellValue(row, colNr, textData);
    clearNullColor(row, colNr, textData);
    disposeInlineEditor();
    table.setFocus();

    tableViewModifyListener.cellFocusLost(rowNr);

    String[] afterEdit = getItemText(row);
    checkChanged(new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});

    selectionStart = -1;

    fireContentChangedListener(rowNr, colNr, textData);
  }

  /**
   * Inform the content listener that content changed.
   *
   * @param rowNr RowNr that has changed
   * @param colNr ColNr that has changed
   * @param textData the new content of the cell
   */
  private void fireContentChangedListener(int rowNr, int colNr, String textData) {

    if (lsContent != null) {
      Event event = new Event();
      event.data = textData;
      event.widget = table;
      event.x = rowNr;
      event.y = colNr;

      lsContent.modifyText(new ModifyEvent(event));
    }
  }

  private void applyComboChange(TableItem row, int rowNr, int colNr) {
    String textData;
    boolean usingVariables = usesCompositeEditor(colNr);
    if (usingVariables) {
      if (comboVar == null) {
        return;
      }
      textData = comboVar.getText();
    } else {
      if (combo == null) {
        return;
      }
      textData = combo.getText();
    }
    row.setText(colNr, textData);
    clearNullColor(row, colNr, textData);
    if (usingVariables) {
      safelyDisposeControl(comboVar);
    } else {
      safelyDisposeControl(combo);
    }

    String[] afterEdit = getItemText(row);
    checkChanged(new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});

    selectionStart = -1;

    fireContentChangedListener(rowNr, colNr, textData);
  }

  public void addModifyListener(ModifyListener ls) {
    lsMod = ls;
  }

  public void setColumnInfo(int idx, ColumnInfo col) {
    columns[idx] = col;
  }

  public void setColumnText(int idx, String text) {
    TableColumn col = table.getColumn(idx);
    col.setText(text);
  }

  public void setColumnToolTip(int idx, String text) {
    columns[idx].setToolTip(text);
  }

  private void editSelected() {
    if (activeTableItem == null) {
      return;
    }

    if (activeTableColumn > 0 && !readonly) {
      edit(activeTableRow, activeTableColumn);
      return;
    }

    // A click in a read-only grid, or on the row number, selects the row. Table.select() sends no
    // SWT.Selection and the native click usually sends none either once the row is selected, so
    // refresh the toolbar here, as edit(), selectAll() and unselectAll() do.
    selectRows(activeTableRow, activeTableRow);
    enableToolbarButtons();
  }

  /**
   * Open the multi-line editor on the cell currently being edited, carrying over whatever stands in
   * the inline editor. On a read-only column it opens as a value viewer. Silently does nothing for
   * cells that have no pop-out (combo, button, password or disabled), so it is safe to wire to a
   * key stroke that is not cell-aware.
   */
  private void expandActiveCell() {
    if (!table.isEnabled() || !isEnabled() || columns.length == 0) {
      return;
    }
    if (activeTableItem == null || activeTableItem.isDisposed()) {
      return;
    }
    int rowNr = activeTableRow;
    int colNr = activeTableColumn;
    if (colNr < 1 || colNr - 1 >= columns.length || rowNr < 0 || rowNr >= table.getItemCount()) {
      return;
    }
    ColumnInfo colinfo = columns[colNr - 1];
    if (colinfo == null
        || (colinfo.getType() != ColumnInfo.COLUMN_TYPE_TEXT
            && colinfo.getType() != ColumnInfo.COLUMN_TYPE_TEXT_BUTTON)
        || colinfo.isPasswordField()) {
      return;
    }
    if (colinfo.getDisabledListener() != null
        && colinfo.getDisabledListener().isFieldDisabled(rowNr)) {
      return;
    }
    editMultiline(activeTableItem, rowNr, colNr, colinfo);
  }

  /**
   * Opens a lightweight, non-modal multi-line editor anchored to the cell (the same floating-shell
   * idea as the Ctrl+Space variable helper). Handy for long values, SQL, JSON and multi-line
   * content. Reached from the expand icon on the inline editor or with Shift+Enter, and opened
   * automatically for values that already contain line breaks.
   */
  private void editMultiline(TableItem row, int rowNr, int colNr, ColumnInfo colinfo) {
    // A pop-out is already open — don't stack a second one.
    if (multilineShell != null && !multilineShell.isDisposed()) {
      multilineShell.setFocus();
      return;
    }
    // On a read-only column or grid the pop-out is a value viewer: same box, but it can't be typed
    // in and it never writes back to the cell.
    final boolean viewOnly = isViewOnly(colNr);
    // If an inline editor is already open on this cell, carry over its current (possibly edited)
    // text; otherwise start from the stored cell value. Read it before disposing the inline editor.
    String seed;
    if (text != null && !text.isDisposed()) {
      seed = getTextWidgetValue(colNr);
      disposeInlineEditor();
    } else {
      seed = getCellValue(row, colNr);
    }

    setPosition(rowNr, colNr);
    table.setSelection(new TableItem[] {row});

    if (!viewOnly) {
      beforeEdit = getItemText(row);
      // An edit is already in progress when the carried-over text differs from the stored value.
      fieldChanged = !seed.equals(getCellValue(row, colNr));
    }

    Rectangle cellBounds = row.getBounds(colNr);
    Point location = table.toDisplay(cellBounds.x, cellBounds.y);

    // Resizable (but title-less) floating shell so the user can drag its edges to make a long value
    // bigger, matching the read-only value viewer. SWT.RESIZE on its own is only title-less on
    // macOS: it is part of SWT.SHELL_TRIM, so GTK leaves the window decorated and the window
    // manager puts a full title bar with minimize and maximize on a pop-out that has no use for
    // either. Adding SWT.ON_TOP makes a child shell a GTK popup window, which SWT undecorates,
    // and keeps the drag-to-resize border by way of SWT's own custom resize.
    final Shell popup = new Shell(getShell(), SWT.ON_TOP | SWT.RESIZE);
    multilineShell = popup;
    popup.addListener(
        SWT.Dispose,
        e -> {
          if (multilineShell == popup) {
            multilineShell = null;
          }
        });
    popup.setLayout(new FillLayout());

    final Text multi =
        new Text(
            popup,
            SWT.MULTI
                | SWT.WRAP
                | SWT.V_SCROLL
                | SWT.BORDER
                | (viewOnly ? SWT.READ_ONLY : SWT.NONE));
    PropsUi.setLook(multi);
    // Enter closing the editor is surprising in a multi-line box, so spell the keys out.
    multi.setToolTipText(
        BaseMessages.getString(
            PKG,
            viewOnly
                ? "TableView.tooltip.MultilineViewerKeys"
                : "TableView.tooltip.MultilineEditorKeys"));
    // Seed with the platform delimiter so line breaks render (Windows needs \r\n).
    multi.setText(toPlatformLineBreaks(seed));

    // Track changes for undo + modified notifications, exactly like the inline editors do.
    if (!viewOnly) {
      multi.addModifyListener(lsUndo);
      if (lsMod != null) {
        multi.addModifyListener(lsMod);
      }
      if (colinfo.isUsingVariables()) {
        multi.addKeyListener(new ControlSpaceKeyAdapter(variables, multi));
      }
    }
    if (StringUtils.isNotEmpty(colinfo.getNamingSchemeType())) {
      multi.addKeyListener(
          new TextWidgetShortcutKeyAdapter(
              () ->
                  TextWidgetShortcutContext.builder()
                      .control(multi)
                      .variables(variables)
                      .getText(multi::getText)
                      .setText(multi::setText)
                      .namingSchemeType(colinfo.getNamingSchemeType())
                      .variablesEnabled(colinfo.isUsingVariables())
                      .build()));
    }

    popup.setSize(Math.max(cellBounds.width, 400), 200);
    popup.setLocation(location.x, location.y);

    final boolean[] closed = {false};
    Runnable commit =
        () -> {
          if (closed[0] || multi.isDisposed() || row.isDisposed()) {
            return;
          }
          closed[0] = true;
          // Store platform-independent \n line breaks (matches how XML round-trips the value).
          String newValue = toUnixLineBreaks(multi.getText());
          popup.dispose();
          if (!table.isDisposed()) {
            table.setFocus();
          }
          if (viewOnly) {
            // A value viewer only closes: nothing to store, nothing changed.
            return;
          }
          if (!newValue.equals(getCellValue(row, colNr))) {
            setCellValue(row, colNr, newValue);
          }
          clearNullColor(row, colNr, newValue);
          String[] afterEdit = getItemText(row);
          checkChanged(new String[][] {beforeEdit}, new String[][] {afterEdit}, new int[] {rowNr});
          fireContentChangedListener(rowNr, colNr, newValue);
        };
    Runnable cancel =
        () -> {
          if (closed[0]) {
            return;
          }
          closed[0] = true;
          fieldChanged = false;
          popup.dispose();
          if (!table.isDisposed()) {
            table.setFocus();
          }
        };

    // Enter commits and closes; only Shift+Enter inserts a line break. Escape cancels. (Clicking
    // away commits too — armed below via shell deactivation rather than a text focus-out, so
    // grabbing a resize edge doesn't commit-and-close.)
    multi.addListener(
        SWT.KeyDown,
        e -> {
          if (e.keyCode == SWT.ESC) {
            cancel.run();
          } else if (e.keyCode == SWT.CR || e.keyCode == SWT.KEYPAD_CR) {
            if ((e.stateMask & SWT.SHIFT) != 0) {
              return; // let the Text insert the line break
            }
            // Swallow the key so the newline is not typed into the value we are about to store.
            e.doit = false;
            commit.run();
          }
        });

    popup.open();
    // Grab focus after the double-click settles so a trailing focus event can't self-close it. Only
    // once focus is settled inside the box do we arm click-away commit, so an early stray event or
    // a
    // resize-edge grab (which keeps the shell active) doesn't commit-and-close it.
    getDisplay()
        .asyncExec(
            () -> {
              if (multi.isDisposed()) {
                return;
              }
              multi.setFocus();
              multi.setSelection(multi.getText().length());
              popup.addListener(SWT.Deactivate, e -> commit.run());
            });
  }

  /**
   * Shorten long / multi-line text cells for display in this grid: the cell is drawn cut to {@link
   * PropsUi#getMaxPreviewCellLength()} characters and on a single line, while the stored value —
   * what is copied, exported and saved — stays complete.
   *
   * <p>Off by default. Switch it on for grids that show data rather than configuration (the row
   * preview, the data grids), where values are long, numerous, or multi-line and drawing them in
   * full costs real time.
   */
  public void setShortenDisplayedValues(boolean shortenDisplayedValues) {
    this.shortenDisplayedValues = shortenDisplayedValues;
    if (shortenDisplayedValues) {
      addWebNewlineHint();
    }
    if (table != null && !table.isDisposed()) {
      table.redraw();
    }
  }

  public boolean isShortenDisplayedValues() {
    return shortenDisplayedValues;
  }

  /**
   * Hop Web: RWT can't render line breaks in a table cell and can't owner-draw over it (both of
   * which we use on the desktop). Add a footnote pointing users to the editor for the full value.
   */
  private void addWebNewlineHint() {
    if (webNewlineHint != null || !EnvironmentUtils.getInstance().isWeb()) {
      return;
    }
    webNewlineHint = new Label(this, SWT.LEFT);
    PropsUi.setLook(webNewlineHint);
    webNewlineHint.setText(BaseMessages.getString(PKG, "TableView.WebNewlineHint.Label"));
    FormData fdHint = new FormData();
    fdHint.left = new FormAttachment(0, 0);
    fdHint.right = new FormAttachment(100, 0);
    fdHint.bottom = new FormAttachment(100, 0);
    webNewlineHint.setLayoutData(fdHint);
    // The table now stops just above the footnote.
    fdTable.bottom = new FormAttachment(webNewlineHint, -PropsUi.getMargin());
    layout(true, true);
  }

  /**
   * Format a cell value for display in a grid: keep it single-line and short so the native table
   * stays fast. Honors the Look &amp; Feel settings {@link PropsUi#getMaxPreviewCellLength()} and
   * {@link PropsUi#isShowPreviewLineBreaksAsSymbols()}. Returns null for a null value.
   */
  public static String formatCellValueForDisplay(String value) {
    if (value == null) {
      return null;
    }
    PropsUi props = PropsUi.getInstance();
    int maxLength = props.getMaxPreviewCellLength();
    boolean lineBreaksAsSymbols = props.isShowPreviewLineBreaksAsSymbols();

    String display = value;
    boolean truncated = false;

    // Cap the length first so we never scan a huge value further than needed.
    if (maxLength > 0 && display.length() > maxLength) {
      display = display.substring(0, maxLength);
      truncated = true;
    }
    // Unless line breaks are shown as symbols, cut at the first break to stay on one line.
    if (!lineBreaksAsSymbols) {
      int breakIndex = indexOfLineBreak(display);
      if (breakIndex >= 0) {
        display = display.substring(0, breakIndex);
        truncated = true;
      }
    }
    if (truncated) {
      display = display + " …";
    }
    // Render remaining line breaks / tabs as single-line symbols when the option is enabled.
    if (lineBreaksAsSymbols
        && (display.indexOf('\n') >= 0
            || display.indexOf('\r') >= 0
            || display.indexOf('\t') >= 0)) {
      display =
          display
              .replace("\r\n", " ↵ ")
              .replace("\n", " ↵ ")
              .replace("\r", " ↵ ")
              .replace("\t", " → ");
    }
    return display;
  }

  /** Index of the first line-break character (CR or LF), or -1 if there is none. */
  private static int indexOfLineBreak(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (c == '\n' || c == '\r') {
        return i;
      }
    }
    return -1;
  }

  /** Normalize any line breaks to a single '\n' — platform-independent, and how XML round-trips. */
  private static String toUnixLineBreaks(String s) {
    return s == null ? null : s.replace("\r\n", "\n").replace('\r', '\n');
  }

  /**
   * Convert line breaks to the platform delimiter so a multi-line {@link Text} actually renders
   * them. On Windows a multi-line Text needs "\r\n"; a lone "\n" shows as a control-char box.
   */
  private static String toPlatformLineBreaks(String s) {
    if (s == null) {
      return null;
    }
    String unix = toUnixLineBreaks(s);
    return "\n".equals(Text.DELIMITER) ? unix : unix.replace("\n", Text.DELIMITER);
  }

  /**
   * Fill a data-grid cell: the untruncated value is kept on the item and the cell itself only gets
   * the shortened, single-line text.
   *
   * <p>Native tables take their geometry from the text a cell holds, and not every platform stops
   * at the first line: GTK measures every row from its cell renderers, so a stored line break makes
   * the whole row grow to as many lines as the value has (macOS keeps a uniform row height, which
   * is why this stays invisible there). Drawing the value shortened is therefore not enough — the
   * text we do not want drawn must not be in the cell to begin with.
   *
   * <p>Use it for the grids that show data rather than configuration. Everything in this widget
   * that needs the real value reads it with {@link #getCellValue(TableItem, int)}; a grid that
   * hands its rows out to a caller has to do the same.
   */
  public void setCellValue(TableItem item, int colNr, String value) {
    if (!shortenDisplayedValues) {
      item.setText(colNr, value);
      clearNullColor(item, colNr, value);
      return;
    }
    String[][] cells = (String[][]) item.getData(CELL_VALUES_KEY);
    if (cells == null) {
      int columnCount = table.getColumnCount();
      cells = new String[][] {new String[columnCount], new String[columnCount]};
      item.setData(CELL_VALUES_KEY, cells);
    }
    String display = formatCellValueForDisplay(value);
    display = display == null ? "" : display;
    if (colNr < cells[FULL].length) {
      cells[FULL][colNr] = value;
      cells[DISPLAYED][colNr] = display;
    }
    item.setText(colNr, display);
    clearNullColor(item, colNr, value);
  }

  /**
   * The complete value of a cell: the one kept aside by {@link #setCellValue(TableItem, int,
   * String)}, or the cell text itself for the grids that hold their values in full.
   *
   * <p>The value is only used while the cell still shows the text it was derived from. Anything
   * that writes the cell some other way therefore takes over cleanly: the worst a write path that
   * does not know about this can cause is a value drawn in full again, never a stale one saved.
   */
  public static String getCellValue(TableItem item, int colNr) {
    String[][] cells = (String[][]) item.getData(CELL_VALUES_KEY);
    if (cells != null
        && colNr < cells[FULL].length
        && cells[FULL][colNr] != null
        && cells[DISPLAYED][colNr].equals(item.getText(colNr))) {
      return cells[FULL][colNr];
    }
    return item.getText(colNr);
  }

  /**
   * The shortened display string for a text cell whose stored value is longer / multi-line, or null
   * when the cell should be drawn natively (nothing to shorten, or the cell already holds the
   * shortened text because the grid stores its values with {@link #setCellValue(TableItem, int,
   * String)}).
   */
  private String customCellText(TableItem item, int columnIndex) {
    if (!shortenDisplayedValues
        || item == null
        || columnIndex < 1
        || columnIndex - 1 >= columns.length) {
      return null;
    }
    ColumnInfo colinfo = columns[columnIndex - 1];
    if (colinfo == null
        || (colinfo.getType() != ColumnInfo.COLUMN_TYPE_TEXT
            && colinfo.getType() != ColumnInfo.COLUMN_TYPE_TEXT_BUTTON)) {
      return null;
    }
    String display = formatCellValueForDisplay(getCellValue(item, columnIndex));
    return display != null && !display.equals(item.getText(columnIndex)) ? display : null;
  }

  private void eraseCell(Event event) {
    // Suppress native text drawing for cells we redraw ourselves; keep background & selection.
    if (customCellText((TableItem) event.item, event.index) != null) {
      event.detail &= ~SWT.FOREGROUND;
    }
  }

  private void paintCell(Event event) {
    String display = customCellText((TableItem) event.item, event.index);
    if (display == null) {
      return;
    }
    TableItem item = (TableItem) event.item;
    Color foreground;
    if ((event.detail & SWT.SELECTED) != 0) {
      foreground = getDisplay().getSystemColor(SWT.COLOR_LIST_SELECTION_TEXT);
    } else {
      foreground = item.getForeground(event.index);
    }
    event.gc.setForeground(foreground);
    Point size = event.gc.textExtent(display);
    int yOffset = Math.max(0, (event.height - size.y) / 2);
    event.gc.drawText(display, event.x + 2, event.y + yOffset, SWT.DRAW_TRANSPARENT);
  }

  private void checkChanged(String[][] before, String[][] after, int[] index) {
    // Did we change anything: if so, add undo information
    if (fieldChanged) {
      ChangeAction ta = new ChangeAction();
      ta.setChanged(before, after, index);
      addUndo(ta);
    }
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_INSERT_ROW_BEFORE,
      image = "ui/images/add-item-above.svg",
      toolTip = "i18n::TableView.ToolBarWidget.InsertRowBefore.ToolTip")
  public void insertRowBefore() {
    if (readonly) {
      return;
    }

    TableItem row = activeTableItem;
    if (row == null) {
      return;
    }
    int rowNr = table.indexOf(row);
    applyAllChanges();
    insertRow(rowNr);
  }

  private void setModified() {
    if (lsMod != null) {
      Event e = new Event();
      e.widget = this;
      lsMod.modifyText(new ModifyEvent(e));
    }
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_INSERT_ROW_AFTER,
      image = "ui/images/add-item-below.svg",
      toolTip = "i18n::TableView.ToolBarWidget.InsertRowAfter.ToolTip")
  public void insertRowAfter() {
    if (readonly) {
      return;
    }

    TableItem tableItem = activeTableItem;
    if (tableItem == null) {
      return;
    }
    int rowNr = table.indexOf(tableItem);
    applyAllChanges();
    insertRow(rowNr + 1);
  }

  private void insertRow(int rowNr) {
    int index = rowNr;
    List<TableViewColumnFilter> filters = null;
    if (hasHiddenRows()) {
      index = fullIndexOfVisible(rowNr);
      filters = beginFilterMutation();
    }
    try {
      TableItem tableItem = new TableItem(table, SWT.NONE, index);
      tableItem.setText(1, "");

      // Add undo information
      ChangeAction ta = new ChangeAction();
      String[] str = getItemText(tableItem);
      ta.setNew(new String[][] {str}, new int[] {index});
      addUndo(ta);

      setRowNums();
    } finally {
      endFilterMutation(filters);
    }

    edit(rowNr, 1);
    tableViewModifyListener.insertRow(rowNr);
    setModified();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_CLEAR_ALL,
      image = "ui/images/clear.svg",
      toolTip = "i18n::TableView.ToolBarWidget.ClearAllRows.ToolTip",
      separator = true)
  public void clearAllRows() {
    clearAll(true);
  }

  public void clearAll() {
    clearAll(false);
  }

  public void clearAll(boolean ask) {
    int id = SWT.YES;
    if (ask) {
      MessageBox mb = new MessageBox(composite.getShell(), SWT.YES | SWT.NO | SWT.ICON_QUESTION);
      mb.setMessage(BaseMessages.getString(PKG, "TableView.MessageBox.ClearTable.message"));
      mb.setText(BaseMessages.getString(PKG, "TableView.MessageBox.ClearTable.title"));
      id = mb.open();
    }

    if (id == SWT.YES) {
      // The table content is replaced wholesale: forget the filtered-out rows instead of
      // bringing them back as ghosts with Show all columns.
      clearColumnViewFilters();
      table.removeAll();
      new TableItem(table, SWT.NONE);
      // Only start editing when the user cleared an already-visible grid. Programmatic refill
      // before a dialog is opened (run options Parameters/Variables) must not grab focus.
      Shell parentShell = composite.getShell();
      if (!readonly
          && parentShell != null
          && !parentShell.isDisposed()
          && parentShell.isVisible()) {
        composite
            .getDisplay()
            .asyncExec(
                () -> {
                  if (!table.isDisposed() && table.getItemCount() > 0) {
                    edit(0, 1);
                  }
                });
      }
      this.setModified(); // timh
    }
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_MOVE_ROWS_UP,
      image = "ui/images/up.svg",
      toolTip = "i18n::TableView.ToolBarWidget.MoveRowsUp.ToolTip",
      separator = true)
  public void moveRowsUp() {
    moveRows(-1);
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_MOVE_ROWS_DOWN,
      image = "ui/images/down.svg",
      toolTip = "i18n::TableView.ToolBarWidget.MoveRowsDown.ToolTip")
  public void moveRowsDown() {
    moveRows(1);
  }

  private void moveRows(int offset) {
    if ((offset != 1) && (offset != -1)) {
      return;
    }

    int[] selectionIndicies = table.getSelectionIndices();
    int selectedIndex = table.getSelectionIndex();

    // selectionIndicies is not guaranteed to be in any order so must sort
    // before using
    Arrays.sort(selectionIndicies);

    if (offset == 1) {
      if (selectionIndicies[selectionIndicies.length - 1] >= table.getItemCount() - 1) {
        // If the last row in the table is selected then don't move any rows
        // down
        return;
      }
      selectionIndicies = moveRowsDown(selectionIndicies);
    } else {
      if (selectionIndicies[0] == 0) {
        // If the first row in the table is selected then don't move any rows up
        return;
      }
      selectionIndicies = moveRowsUp(selectionIndicies);
    }

    // Check if there is an active control (active textbox/combobox/...) and dispose it when
    // deleting a row
    Control activeControl = getActiveTableItem().getDisplay().getFocusControl();
    // Check if the table is the parent
    if (activeControl != null && activeControl.getParent().equals(table)) {
      activeControl.dispose();
    }

    activeTableRow = selectedIndex + offset;
    table.setSelection(activeTableRow);
    table.setSelection(selectionIndicies);
    activeTableItem = table.getItem(activeTableRow);
    setModified();
  }

  private int[] moveRowsDown(int[] selectionIndicies) {
    // Move the selected rows down starting with the lowest row
    for (int i = selectionIndicies.length - 1; i >= 0; i--) {
      int row = selectionIndicies[i];
      int newRow = row + 1;
      moveRow(row, newRow);
      ChangeAction ta = new ChangeAction();
      ta.setItemMove(new int[] {row}, new int[] {newRow});
      addUndo(ta);
      selectionIndicies[i] = newRow;
    }
    return selectionIndicies;
  }

  private int[] moveRowsUp(int[] selectionIndicies) {
    // Move the selected rows up starting with the highest row
    for (int i = 0; i < selectionIndicies.length; i++) {
      int row = selectionIndicies[i];
      int newRow = row - 1;
      moveRow(row, newRow);
      ChangeAction ta = new ChangeAction();
      ta.setItemMove(new int[] {row}, new int[] {newRow});
      addUndo(ta);
      selectionIndicies[i] = newRow;
    }
    return selectionIndicies;
  }

  private void moveRow(int from, int to) {
    TableItem rowfrom = table.getItem(from);
    TableItem rowto = table.getItem(to);

    // Grab the strings on that line...
    String[] strfrom = getItemText(rowfrom);
    String[] strto = getItemText(rowto);
    if (strfrom == null || strto == null) {
      // One of the rows is already disposed, nothing to move
      return;
    }

    // Copy the content
    for (int i = 0; i < strfrom.length; i++) {
      rowfrom.setText(i + 1, strto[i]);
      rowto.setText(i + 1, strfrom[i]);
    }
    tableViewModifyListener.moveRow(from, to);

    setModified();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_COPY_TO_ALL_ROWS,
      image = "ui/images/duplicate.svg",
      toolTip = "i18n::TableView.ToolBarWidget.CopyToAllRows.ToolTip")
  public void copyToAll() {
    TableItem row = activeTableItem;
    if (row == null || row.isDisposed()) {
      return;
    }
    int colNr = activeTableColumn;

    if (colNr == 0) {
      return;
    }

    String str = row.getText(colNr);

    // Get undo information: all columns
    int size = table.getItemCount();

    String[][] before = new String[size][];
    String[][] after = new String[size][];
    int[] index = new int[size];

    for (int i = 0; i < table.getItemCount(); i++) {
      TableItem item = table.getItem(i);

      index[i] = i;
      before[i] = getItemText(item);

      item.setText(colNr, str);
      clearNullColor(item, colNr, str);

      after[i] = getItemText(item);
    }

    // Add the undo information!
    ChangeAction ta = new ChangeAction();
    ta.setChanged(before, after, index);
    addUndo(ta);

    setModified();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_SELECT_ALL_ROWS,
      image = "ui/images/select-all.svg",
      toolTip = "i18n::TableView.ToolBarWidget.SelectAll.ToolTip",
      separator = true)
  public void selectAll() {
    table.selectAll();
    enableToolbarButtons();
    fireSelectionChanged();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_CLEAR_SELECTION,
      image = "ui/images/unselect-all.svg",
      toolTip = "i18n::TableView.ToolBarWidget.ClearSelection.ToolTip")
  public void unselectAll() {
    table.deselectAll();
    enableToolbarButtons();
    fireSelectionChanged();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_COPY_SELECTED,
      image = "ui/images/copy.svg",
      toolTip = "i18n::TableView.ToolBarWidget.CopySelected.ToolTip",
      separator = true)
  public void clipSelected() {
    if (clipboard != null) {
      clipboard.dispose();
      clipboard = null;
    }
    applyAllChanges();

    clipboard = new Clipboard(getDisplay());
    TextTransfer tran = TextTransfer.getInstance();

    String clip = getSelectedText();

    if (clip == null) {
      return;
    }

    clipboard.setContents(new String[] {clip}, new Transfer[] {tran});
  }

  public void clipCell() {
    String value = getActiveCellValueToCopy();
    if (value != null) {
      GuiResource.getInstance().toClipboard(value);
    }
  }

  /**
   * The stored value of the active cell as Copy cell value puts it on the clipboard: the full value
   * rather than the shortened display text, and nothing for a NULL. Null when no value cell is
   * active.
   */
  String getActiveCellValueToCopy() {
    if (!hasActiveValueCell()) {
      return null;
    }
    String value = getCellValue(activeTableItem, activeTableColumn);
    return isNullPlaceholder(activeTableItem, activeTableColumn, value) ? "" : value;
  }

  /** A value cell (not the row number) is active. */
  private boolean hasActiveValueCell() {
    return activeTableItem != null
        && !activeTableItem.isDisposed()
        && activeTableColumn > 0
        && activeTableColumn < table.getColumnCount();
  }

  /**
   * The row context menu was opened from the keyboard, or with the mouse on the active cell. A
   * right-click beside or below the rows, or a shift/ctrl right-click on another cell, leaves the
   * active cell where it was, so the menu has no cell to act on.
   */
  private boolean isContextMenuOnActiveCell() {
    return contextMenuPoint == null
        || activeTableItem.getBounds(activeTableColumn).contains(contextMenuPoint);
  }

  /** The cell shows the blue {@code <null>} placeholder a grid draws for a NULL value. */
  private boolean isNullPlaceholder(TableItem item, int colNr, String value) {
    return NullPlaceholder.isPlaceholder(value, nullTextColor.equals(item.getForeground(colNr)));
  }

  /**
   * Drop the blue null color when a commit wrote something other than the placeholder.
   *
   * <p>On Windows, clicking OK delivers focus-lost before the button selection, and that handler
   * writes the text with {@link TableItem#setText(int, String)} rather than {@link #setCellValue}.
   * The color has to change in the same commit or OK still reads the cell as null.
   */
  private void clearNullColor(TableItem item, int colNr, String value) {
    if (item == null || item.isDisposed() || !NullPlaceholder.clearNullColor(value)) {
      return;
    }
    item.setForeground(colNr, GuiResource.getInstance().getColorBlack());
  }

  private String getSelectedText() {
    StringBuilder selection = new StringBuilder();

    for (int c = 1; c < table.getColumnCount(); c++) {
      TableColumn tc = table.getColumn(c);
      if (c > 1) {
        selection.append(CLIPBOARD_DELIMITER);
      }
      selection.append(tc.getText());
    }
    selection.append(Const.CR);

    TableItem[] items = table.getSelection();
    if (items.length == 0) {
      return null;
    }

    // Table.getSelection() of RWT are ordered reversely.
    //
    if (EnvironmentUtils.getInstance().isWeb()) {
      ArrayUtils.reverse(items);
    }

    for (TableItem ti : items) {
      for (int c = 1; c < table.getColumnCount(); c++) {
        if (c > 1) {
          selection.append(CLIPBOARD_DELIMITER);
        }
        String value = getCellValue(ti, c);
        if (StringUtils.isNotEmpty(value) && !isNullPlaceholder(ti, c, value)) {
          selection.append(value);
        }
      }
      selection.append(Const.CR);
    }
    return selection.toString();
  }

  /*
   * Example: ----------------------------------------------------------------- Field in stream;Dimension field
   * TIME;TIME DATA_TYPE;DATA_TYPE MAP_TYPE;MAP_TYPE RESOLUTION;RESOLUTION START_TIME;START_TIME
   * -----------------------------------------------------------------
   *
   * !! Paste at the end of the table! --> Create new table item for every line
   */

  private int getCurrentRownr() {
    if (table.getItemCount() <= 1) {
      return 0;
    }

    TableItem row = activeTableItem;
    if (row == null) {
      return 0;
    }
    int rowNr = table.indexOf(row);

    if (rowNr < 0) {
      rowNr = 0;
    }

    return rowNr;
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_PASTE_TO_TABLE,
      image = "ui/images/paste.svg",
      toolTip = "i18n::TableView.ToolBarWidget.PasteSelected.ToolTip")
  public void pasteSelected() {
    int rowNr = getCurrentRownr();

    if (clipboard != null) {
      clipboard.dispose();
      clipboard = null;
    }

    clipboard = new Clipboard(getDisplay());
    TextTransfer tran = TextTransfer.getInstance();

    String text = (String) clipboard.getContents(tran);

    if (text != null) {
      String[] lines = text.split(Const.CR);
      String[][] grid = null;
      int[] idx = null;
      if (lines.length > 1) {
        // ALlocate complete paste grid!
        grid = new String[lines.length - 1][];
        idx = new int[lines.length - 1];
        for (int i = 1; i < lines.length; i++) {
          grid[i - 1] = lines[i].split("\t");
          idx[i - 1] = rowNr + i - 1;
        }
      }

      // Paste into the unfiltered table, then put the filter back. Otherwise a row inserted
      // between two visible rows lands in the wrong place once the hidden rows return.
      List<TableViewColumnFilter> filters = null;
      if (idx != null && hasHiddenRows()) {
        for (int i = 0; i < idx.length; i++) {
          idx[i] = fullIndexOfVisible(idx[i]);
        }
        filters = beginFilterMutation();
      }
      try {
        if (idx != null) {
          for (int i = 0; i < idx.length; i++) {
            addItem(idx[i], grid[i]);
            if (filters != null) {
              for (int j = i + 1; j < idx.length; j++) {
                if (idx[j] >= idx[i]) {
                  idx[j]++;
                }
              }
            }
          }

          ChangeAction ta = new ChangeAction();
          ta.setNew(grid, idx);
          addUndo(ta);
        }
        if (filters == null
            && rowNr == 0
            && table.getItemCount() > rowNr + 1
            && isEmpty(rowNr, -1)) {
          // Empty row at rowNr?
          // Remove it!
          table.remove(rowNr);
        }
        setRowNums();
        unEdit();

        setModified();
      } finally {
        endFilterMutation(filters);
      }
    }
  }

  private void addItem(int pos, String[] str) {
    TableItem item = new TableItem(table, SWT.NONE, pos);
    for (int i = 0; i < str.length; i++) {
      item.setText(i + 1, str[i]);
    }
    setModified();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_CUT_SELECTED,
      image = "ui/images/cut.svg",
      toolTip = "i18n::TableView.ToolBarWidget.CutSelected.ToolTip")
  public void cutSelected() {
    clipSelected(); // copy selected lines to clipboard
    delSelected();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_DELETE_SELECTED,
      image = "ui/images/delete.svg",
      toolTip = "i18n::TableView.ToolBarWidget.DeleteSelected.ToolTip")
  public void delSelected() {
    if (nrNonEmpty() == 0) {
      return;
    }

    // Which items do we delete?
    int[] items = table.getSelectionIndices();
    table.setSelection(items);

    // Close any active editors before deleting rows
    // This prevents the editor value from being saved to the wrong row
    closeActiveEditors();

    if (items.length == 0) {
      return;
    }

    // Save undo information
    String[][] before = new String[items.length][];
    for (int i = 0; i < items.length; i++) {
      TableItem ti = table.getItem(items[i]);
      before[i] = getItemText(ti);
    }

    ChangeAction ta = new ChangeAction();
    ta.setDelete(before, items);
    addUndo(ta);

    TableItem row = activeTableItem;
    if (row == null) {
      return;
    }
    int rowbefore = table.indexOf(row);

    // Delete selected items.
    table.remove(items);

    if (table.getItemCount() == 0) {
      TableItem item = new TableItem(table, SWT.NONE);
      // Save undo infomation!
      String[] stritem = getItemText(item);
      ta = new ChangeAction();
      ta.setNew(new String[][] {stritem}, new int[] {0});
      addUndo(ta);
    }

    // If the last row is gone, put the selection back on last-1!
    if (rowbefore >= table.getItemCount()) {
      rowbefore = table.getItemCount() - 1;
    }

    // After the delete, we put the cursor on the same row as before (if we can)
    if (rowbefore < table.getItemCount() && table.getItemCount() > 0) {
      setPosition(rowbefore, 1);
      table.setSelection(rowbefore);
      activeTableRow = rowbefore;
    }
    tableViewModifyListener.delete(items);
    setRowNums();

    setModified();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_KEEP_SELECTED,
      image = "ui/images/minimize-panel.svg",
      toolTip = "i18n::TableView.ToolBarWidget.KeepSelected.ToolTip")
  public void keepSelected() {
    // Which items are selected?
    int[] selectionIndices = table.getSelectionIndices();

    int size = table.getItemCount();

    // Which items do we delete?
    int[] itemsToDelete = new int[size - selectionIndices.length];

    if (itemsToDelete.length == 0) {
      return; // nothing is selected: keep everything, do nothing.
    }

    // Set the item-indices to delete...
    int nr = 0;
    for (int i = 0; i < table.getItemCount(); i++) {
      boolean selected = false;
      for (int j = 0; j < selectionIndices.length && !selected; j++) {
        if (selectionIndices[j] == i) {
          selected = true;
        }
      }
      if (!selected) {
        itemsToDelete[nr] = i;
        nr++;
      }
    }

    // Save undo information
    String[][] before = new String[itemsToDelete.length][];
    for (int i = 0; i < itemsToDelete.length; i++) {
      TableItem ti = table.getItem(itemsToDelete[i]);
      before[i] = getItemText(ti);
    }

    ChangeAction ta = new ChangeAction();
    ta.setDelete(before, itemsToDelete);
    addUndo(ta);

    // Close any active editors before deleting rows
    // This prevents the editor value from being saved to the wrong row
    closeActiveEditors();

    // Delete non-selected items.
    table.remove(itemsToDelete);

    if (table.getItemCount() == 0) {
      TableItem item = new TableItem(table, SWT.NONE);
      // Save undo information!
      String[] strItem = getItemText(item);
      ta = new ChangeAction();
      ta.setNew(new String[][] {strItem}, new int[] {0});
      addUndo(ta);
    }

    setRowNums();

    // We only keep the selected items.
    // This means we're always positioned at the very top of the table.
    // We also know that we have at least one item. Otherwise, we wouldn't have ended up here.
    //
    activeTableItem = table.getItem(0);
    activeTableRow = 0;

    setModified();
  }

  private void setPosition(int rowNr, int colNr) {
    activeTableColumn = colNr;
    activeTableRow = rowNr;
    if (rowNr >= 0) {
      activeTableItem = table.getItem(rowNr);
    }
  }

  public void edit(int rowNr, int colNr) {
    // Don't create editors if the table is disabled
    if (!table.isEnabled() || !this.isEnabled()) {
      return;
    }
    setPosition(rowNr, colNr);
    edit(rowNr, colNr, true, (char) 0);
  }

  private void edit(int rowNr, int colNr, boolean selectText, char extra) {
    // Don't create editors if the table is disabled
    if (!table.isEnabled() || !this.isEnabled()) {
      return;
    }

    selectionStart = -1;

    TableItem row = table.getItem(rowNr);

    Control oldEditor = editor.getEditor();
    if (oldEditor != null && !oldEditor.isDisposed()) {
      try {
        oldEditor.dispose();
      } catch (SWTException swte) {
        // Eat "Widget Is Disposed Exception" : did you ever!!!
      }
    }

    activeTableItem = table.getItem(activeTableRow); // just to make sure, clean
    // up afterwards.
    table.showItem(row);
    table.setSelection(new TableItem[] {row});

    if (columns.length == 0) {
      return;
    }

    switch (columns[colNr - 1].getType()) {
      case ColumnInfo.COLUMN_TYPE_TEXT:
        isTextButton = false;
        editText(row, rowNr, colNr, selectText, extra, columns[colNr - 1]);
        break;
      case ColumnInfo.COLUMN_TYPE_CCOMBO, ColumnInfo.COLUMN_TYPE_FORMAT:
        editCombo(row, rowNr, colNr);
        break;
      case ColumnInfo.COLUMN_TYPE_BUTTON:
        editButton(row, rowNr, colNr);
        break;
      case ColumnInfo.COLUMN_TYPE_TEXT_BUTTON:
        if (columns[colNr - 1].shouldRenderTextVarButton()) {
          isTextButton = true;
        } else {
          isTextButton = false;
        }
        editText(row, rowNr, colNr, selectText, extra, columns[colNr - 1]);
        break;
      default:
        break;
    }
    enableToolbarButtons();
  }

  private String[] getItemText(TableItem row) {
    if (row.isDisposed()) {
      return null;
    }

    String[] retval = new String[table.getColumnCount() - 1];
    for (int i = 0; i < retval.length; i++) {
      retval[i] = getCellValue(row, i + 1);
    }

    return retval;
  }

  private void editText(
      TableItem row,
      final int rowNr,
      final int colNr,
      boolean selectText,
      char extra,
      ColumnInfo columnInfo) {
    beforeEdit = getItemText(row);
    fieldChanged = false;

    ColumnInfo colinfo = columns[colNr - 1];

    // A read-only cell can't be edited, but its value still has to be readable and selectable: it
    // is drawn shortened and single-lined, so without an editor there is no way to see the rest of
    // it. Give it the same inline editor (and expand icon), only view-only. A read-only column that
    // hands its click to a selection adapter keeps doing nothing, as before. A read-only grid makes
    // every one of its cells read-only, and there the adapter (a picker or editor that writes the
    // cell) is skipped for the viewer, so a long formula or expression can still be read.
    final boolean viewOnly = isViewOnly(colNr);
    if (colinfo.isReadOnly() && colinfo.getSelectionAdapter() != null) {
      return;
    }

    if (colinfo.getDisabledListener() != null) {
      boolean disabled = colinfo.getDisabledListener().isFieldDisabled(rowNr);
      if (disabled) {
        return;
      }
    }

    if (text != null && !text.isDisposed()) {
      disposeInlineEditor();
    }

    if (!viewOnly && colinfo.getSelectionAdapter() != null) {
      Event e = new Event();
      e.widget = this;
      e.x = colNr;
      e.y = rowNr;
      columns[colNr - 1].getSelectionAdapter().widgetSelected(new SelectionEvent(e));
      return;
    }

    // A single-line editor can't represent a multi-line value (control-char boxes on Windows), so
    // edit values that contain a line break in the multi-line pop-out editor instead.
    // Do not enable the multi-line editor for columns of type ColumnInfo.COLUMN_TYPE_TEXT_BUTTON
    // (Issue #8861)
    if ((colinfo.getType() == ColumnInfo.COLUMN_TYPE_TEXT)
        && indexOfLineBreak(getCellValue(row, colNr)) >= 0) {
      editMultiline(row, rowNr, colNr, colinfo);
      return;
    }

    String content = getCellValue(row, colNr) + (!viewOnly && extra != 0 ? "" + extra : "");
    String tooltip = columns[colNr - 1].getToolTip();

    final boolean useVariables = !viewOnly && columns[colNr - 1].isUsingVariables();
    final boolean useCompositeEditor = !viewOnly && usesCompositeEditor(columns[colNr - 1]);
    final boolean passwordField = columns[colNr - 1].isPasswordField();

    final ModifyListener modifyListener =
        me -> setColumnWidthBasedOnTextField(colNr, useCompositeEditor);

    // Text cells get an "expand" icon on the right edge of the inline editor which opens the
    // multi-line pop-out. Holding both needs a wrapper composite around the editor, so only create
    // one where the pop-out actually applies. Passwords never expand.
    final boolean expandable =
        !passwordField
            && (colinfo.getType() == ColumnInfo.COLUMN_TYPE_TEXT
                || colinfo.getType() == ColumnInfo.COLUMN_TYPE_TEXT_BUTTON);
    final Composite editorParent;
    if (expandable) {
      inlineEditorHolder = new Composite(table, SWT.NONE);
      PropsUi.setLook(inlineEditorHolder);
      FormLayout holderLayout = new FormLayout();
      holderLayout.marginWidth = 0;
      holderLayout.marginHeight = 0;
      inlineEditorHolder.setLayout(holderLayout);
      editorParent = inlineEditorHolder;
    } else {
      inlineEditorHolder = null;
      editorParent = table;
    }

    if (useCompositeEditor) {
      IGetCaretPosition getCaretPositionInterface =
          () -> ((TextVar) text).getTextWidget().getCaretPosition();

      // The text widget will be disposed when we get here
      // So we need to write to the table row
      //
      IInsertText insertTextInterface =
          (string, position) -> {
            StringBuilder buffer = new StringBuilder(table.getItem(rowNr).getText(colNr));
            buffer.insert(position, string);
            TableItem edited = table.getItem(rowNr);
            edited.setText(colNr, buffer.toString());
            clearNullColor(edited, colNr, buffer.toString());
            int newPosition = position + string.length();
            edit(rowNr, colNr);
            ((TextVar) text).setSelection(newPosition);
            if (!EnvironmentUtils.getInstance().isWeb()) {
              ((TextVar) text).showSelection();
            }
            setColumnWidthBasedOnTextField(colNr, useVariables);
          };

      final TextVar textWidget;
      if (passwordField) {
        textWidget =
            new PasswordTextVar(
                variables, editorParent, SWT.NONE, getCaretPositionInterface, insertTextInterface);
      } else if (isTextButton) {
        textWidget =
            new TextVarButton(
                variables,
                editorParent,
                SWT.NONE,
                getCaretPositionInterface,
                insertTextInterface,
                columnInfo.getTextVarButtonSelectionListener());
      } else {
        textWidget =
            new TextVar(
                variables, editorParent, SWT.NONE, getCaretPositionInterface, insertTextInterface);
      }

      text = textWidget;
      textWidget.setVariablesEnabled(useVariables);
      if (StringUtils.isNotEmpty(columns[colNr - 1].getNamingSchemeType()) && !passwordField) {
        textWidget.enableNamingSchemes(columns[colNr - 1].getNamingSchemeType());
      }
      textWidget.setText(content);
      if (lsMod != null) {
        textWidget.addModifyListener(lsMod);
      }
      textWidget.addModifyListener(lsUndo);
      textWidget.setSelection(content.length());
      textWidget.addKeyListener(lsKeyText);
      // Make the column larger so we can still see the string we're entering...
      textWidget.addModifyListener(modifyListener);
      if (selectText) {
        textWidget.selectAll();
      }
      textWidget.setToolTipText(Objects.requireNonNullElse(tooltip, ""));
      textWidget.addTraverseListener(lsTraverse);
      textWidget.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});
      textWidget.addFocusListener(lsFocusText);
      if (OsHelper.isMac()) {
        textWidget.addListener(SWT.KeyUp, lsKeyUp);
      }
    } else {
      // A view-only password stays masked: it is opened to be looked at, not to be revealed.
      int style = SWT.NONE;
      if (viewOnly) {
        style = SWT.READ_ONLY | (passwordField ? SWT.PASSWORD : SWT.NONE);
      }
      Text textWidget = new Text(editorParent, style);
      text = textWidget;
      textWidget.setText(content);
      // A view-only editor never changes anything, so it takes no modify/undo listeners.
      if (!viewOnly) {
        if (lsMod != null) {
          textWidget.addModifyListener(lsMod);
        }
        textWidget.addModifyListener(lsUndo);
        // Make the column larger so we can still see the string we're entering...
        textWidget.addModifyListener(modifyListener);
      }
      textWidget.setSelection(content.length());
      if (viewOnly) {
        forwardRowActivation(textWidget);
      }
      textWidget.addKeyListener(lsKeyText);
      if (selectText) {
        textWidget.selectAll();
      }
      textWidget.setToolTipText(Objects.requireNonNullElse(tooltip, ""));
      textWidget.addTraverseListener(lsTraverse);
      textWidget.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});
      textWidget.addFocusListener(lsFocusText);
      if (OsHelper.isMac()) {
        textWidget.addListener(SWT.KeyUp, lsKeyUp);
      }
    }
    PropsUi.setLook(text);

    Control editorControl = text;
    if (expandable) {
      editorControl = inlineEditorHolder;
      addExpandIcon(inlineEditorHolder, row, rowNr, colNr, colinfo);
    }

    int width = tableColumn[colNr].getWidth();
    int height = 30;

    editor.horizontalAlignment = SWT.LEFT;
    editor.grabHorizontal = true;

    // Open the text editor in the correct column of the selected row.
    editor.setEditor(editorControl, row, colNr);

    text.setFocus();
    editorControl.setSize(width, height);
    editor.layout();
  }

  /**
   * A view-only editor covers the cell, so the table itself never sees the second click of a
   * double-click, nor the Enter key, that would otherwise fire {@link SWT#DefaultSelection} and
   * activate the row. Pass those on, so dialogs that pick a row that way (e.g. SelectRowDialog)
   * keep working on a read-only grid. Deferred, because the editor's own handling of the key takes
   * it down first.
   */
  private void forwardRowActivation(Text textWidget) {
    Listener activateRow =
        e ->
            getDisplay()
                .asyncExec(
                    () -> {
                      if (!table.isDisposed()) {
                        table.notifyListeners(SWT.DefaultSelection, new Event());
                      }
                    });
    textWidget.addListener(SWT.MouseDoubleClick, activateRow);
    textWidget.addListener(
        SWT.KeyDown,
        e -> {
          if (e.keyCode == SWT.CR || e.keyCode == SWT.KEYPAD_CR) {
            activateRow.handleEvent(e);
          }
        });
  }

  /**
   * Put a small "expand" icon on the right edge of the inline editor which opens the value in the
   * floating multi-line editor. It is a {@link Label} rather than a {@link Button} on purpose: a
   * label does not take focus, so clicking it does not fire the editor's focus-lost handler (which
   * would commit and dispose the editor before the click was ever handled).
   */
  private void addExpandIcon(
      Composite holder, TableItem row, int rowNr, int colNr, ColumnInfo colinfo) {
    Label expandLabel = new Label(holder, SWT.NONE);
    PropsUi.setLook(expandLabel);
    expandLabel.setImage(GuiResource.getInstance().getImageMaximizePanel());
    expandLabel.setToolTipText(
        BaseMessages.getString(
            PKG,
            isViewOnly(colNr) ? "TableView.tooltip.ViewValue" : "TableView.tooltip.ExpandValue"));

    // The holder sits on top of the table cell, so without a background of its own the cell's own
    // text shows through around the icon. Take the editor's background so the two read as one field
    // in both the light and the dark theme.
    Color editorBackground =
        (text instanceof TextVar textVar)
            ? textVar.getTextWidget().getBackground()
            : text.getBackground();
    holder.setBackground(editorBackground);
    expandLabel.setBackground(editorBackground);

    FormData fdExpand = new FormData();
    fdExpand.top = new FormAttachment(0, 0);
    fdExpand.right = new FormAttachment(100, -2);
    fdExpand.bottom = new FormAttachment(100, 0);
    expandLabel.setLayoutData(fdExpand);

    FormData fdText = new FormData();
    fdText.left = new FormAttachment(0, 0);
    fdText.top = new FormAttachment(0, 0);
    fdText.right = new FormAttachment(expandLabel, -2);
    fdText.bottom = new FormAttachment(100, 0);
    text.setLayoutData(fdText);

    // Deferred so this handler finishes before the inline editor it belongs to is disposed.
    expandLabel.addListener(
        SWT.MouseDown,
        e ->
            getDisplay()
                .asyncExec(
                    () -> {
                      if (!isDisposed()) {
                        editMultiline(row, rowNr, colNr, colinfo);
                      }
                    }));
  }

  private void setColumnWidthBasedOnTextField(final int colNr, final boolean useVariables) {
    if (!columns[colNr - 1].isAutoResize()) {
      return;
    }
    String str = getTextWidgetValue(colNr);

    int strmax = TextSizeUtilFacade.textExtent(str).x + 20;
    int colmax = tableColumn[colNr].getWidth();
    if (strmax > colmax) {
      if (!EnvironmentUtils.getInstance().isWeb() && (Const.isOSX() || Const.isLinux())) {
        strmax *= 1.4;
      }
      tableColumn[colNr].setWidth(strmax + 30);

      // On linux, this causes the text to select everything...
      // This is because the focus is lost and re-gained. Nothing we can do
      // about it now.

      if (useVariables) {
        TextVar widget = (TextVar) text;
        int idx = widget.getTextWidget().getCaretPosition();
        widget.selectAll();
        widget.showSelection();
        widget.setSelection(0);
        widget.showSelection();
        widget.setSelection(idx);
      } else {
        Text widget = (Text) text;
        int idx = widget.getCaretPosition();
        widget.selectAll();
        if (!EnvironmentUtils.getInstance().isWeb()) {
          widget.showSelection();
        }
        widget.setSelection(0);
        if (!EnvironmentUtils.getInstance().isWeb()) {
          widget.showSelection();
        }
        widget.setSelection(idx);
      }
    }
  }

  private String[] getComboValues(TableItem row, ColumnInfo colinfo) {
    if (colinfo.getType() == ColumnInfo.COLUMN_TYPE_FORMAT) {
      int type = ValueMetaFactory.getIdForValueMeta(row.getText(colinfo.getFieldTypeColumn()));
      return switch (type) {
        case IValueMeta.TYPE_DATE, IValueMeta.TYPE_TIMESTAMP -> Const.getDateFormats();
        case IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_BIGNUMBER, IValueMeta.TYPE_NUMBER ->
            Const.getNumberFormats();
        case IValueMeta.TYPE_STRING -> Const.getConversionFormats();
        case IValueMeta.TYPE_BOOLEAN -> Const.getBooleanFormats();
        default -> new String[0];
      };
    }
    return colinfo.getComboValues();
  }

  private void editCombo(TableItem item, int rowNr, int colNr) {
    beforeEdit = getItemText(item);
    fieldChanged = false;
    ColumnInfo columnInfo = columns[colNr - 1];

    // A read-only combo column still lets the user pick another value, so a read-only grid gets no
    // combo at all. Its values are short and already shown in full.
    if (readonly) {
      return;
    }

    if (columnInfo.isReadOnly() && columnInfo.getSelectionAdapter() != null) {
      return;
    }

    if (columnInfo.getDisabledListener() != null) {
      boolean disabled = columnInfo.getDisabledListener().isFieldDisabled(rowNr);
      if (disabled) {
        return;
      }
    }

    String[] opt = getComboValues(item, columnInfo);
    if (columnInfo.getComboValuesSelectionListener() != null) {
      opt = columnInfo.getComboValuesSelectionListener().getComboValues(item, rowNr, colNr);
    }

    final boolean useVariables = columnInfo.isUsingVariables();
    final boolean useCompositeEditor = usesCompositeEditor(columnInfo);
    if (useCompositeEditor) {
      IGetCaretPosition getCaretPositionInterface = () -> 0;

      // Widget will be disposed when we get here
      // So we need to write to the table row
      //
      IInsertText insertTextInterface =
          (string, position) -> {
            StringBuilder buffer = new StringBuilder(table.getItem(rowNr).getText(colNr));
            buffer.insert(position, string);
            TableItem edited = table.getItem(rowNr);
            edited.setText(colNr, buffer.toString());
            clearNullColor(edited, colNr, buffer.toString());
            edit(rowNr, colNr);
            setModified();
          };

      safelyDisposeControl(comboVar);

      int comboStyle = SWT.SINGLE | SWT.LEFT;
      if (columnInfo.isReadOnly()) {
        comboStyle |= SWT.READ_ONLY;
      }
      comboVar =
          new ComboVar(
              variables, table, comboStyle, getCaretPositionInterface, insertTextInterface);
      if (lsFocusInTabItem != null) {
        comboVar.getCComboWidget().addListener(SWT.FocusIn, lsFocusInTabItem);
      } else {
        comboVar.setItems(opt);
      }
      PropsUi.setLook(comboVar);
      comboVar.addTraverseListener(lsTraverse);
      comboVar.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});
      comboVar.addModifyListener(lsModCombo);
      comboVar.addFocusListener(lsFocusCombo);
      comboVar.setVariablesEnabled(useVariables);
      if (StringUtils.isNotEmpty(columnInfo.getNamingSchemeType())) {
        comboVar.enableNamingSchemes(columnInfo.getNamingSchemeType());
      }
      comboVar.setText(item.getText(colNr));
      comboVar.getCComboWidget().setVisibleItemCount(Math.min(opt.length, 15));

      if (lsMod != null) {
        comboVar.addModifyListener(lsMod);
      }
      comboVar.addModifyListener(lsUndo);
      comboVar.setToolTipText(columnInfo.getToolTip() == null ? "" : columnInfo.getToolTip());
      comboVar.setVisible(true);
      comboVar.addKeyListener(lsKeyCombo);

      // Set the bottom so the combovar fits inside the table cell
      ((FormData) comboVar.getCComboWidget().getLayoutData()).bottom = new FormAttachment(100, 0);

      editor.horizontalAlignment = SWT.LEFT;
      editor.layout();

      // Open the text editor in the correct column of the selected row.
      editor.setEditor(comboVar, item, colNr);
      comboVar.setFocus();
      comboVar.layout();
    } else {
      safelyDisposeControl(combo);
      String cellValue = item.getText(colNr);
      combo = new Combo(table, columnInfo.isReadOnly() ? SWT.READ_ONLY : SWT.NONE);
      PropsUi.setLook(combo);
      combo.addTraverseListener(lsTraverse);
      combo.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});
      combo.addModifyListener(lsModCombo);
      combo.addFocusListener(lsFocusCombo);

      combo.setItems(opt);
      // Limit the amount of visible items to 15.
      // This forces a better drop-down experience with a scrollbar on larger lists
      //
      combo.setVisibleItemCount(Math.min(opt.length, 15));
      combo.setText(cellValue);
      if (lsMod != null) {
        combo.addModifyListener(lsMod);
      }
      combo.addModifyListener(lsUndo);
      combo.setToolTipText(columnInfo.getToolTip() == null ? "" : columnInfo.getToolTip());
      combo.setVisible(true);
      combo.addKeyListener(lsKeyCombo);
      if (columnInfo.getSelectionAdapter() != null) {
        combo.addSelectionListener(columns[colNr - 1].getSelectionAdapter());
      }
      editor.horizontalAlignment = SWT.LEFT;
      editor.layout();

      // Open the text editor in the correct column of the selected row.
      editor.setEditor(combo, item, colNr);
      combo.setFocus();
      combo.layout();
    }
  }

  private void editButton(TableItem row, int rowNr, int colNr) {
    beforeEdit = getItemText(row);
    fieldChanged = false;

    ColumnInfo columnInfo = columns[colNr - 1];

    if (readonly || columnInfo.isReadOnly()) {
      return;
    }

    if (columnInfo.getDisabledListener() != null) {
      boolean disabled = columnInfo.getDisabledListener().isFieldDisabled(rowNr);
      if (disabled) {
        return;
      }
    }

    button = new Button(table, SWT.PUSH);
    PropsUi.setLook(button);
    String buttonText = columns[colNr - 1].getButtonText();
    if (buttonText != null) {
      button.setText(buttonText);
    }
    button.setImage(GuiResource.getInstance().getImage("ui/images/edit.svg"));

    SelectionListener selAdpt = columnInfo.getSelectionAdapter();
    if (selAdpt != null) {
      button.addSelectionListener(selAdpt);
    }

    buttonRowNr = rowNr;
    buttonColNr = colNr;

    buttonContent = row.getText(colNr);

    String tooltip = columns[colNr - 1].getToolTip();
    button.setToolTipText(Objects.requireNonNullElse(tooltip, ""));
    button.addTraverseListener(lsTraverse); // hop to next field
    button.setData(CANCEL_KEYS, new String[] {"TAB", CONST_SHIFT_TAB});
    button.addTraverseListener(arg0 -> closeActiveButton());

    editor.horizontalAlignment = SWT.LEFT;
    editor.verticalAlignment = SWT.TOP;
    editor.grabHorizontal = false;
    editor.grabVertical = false;

    Point size = button.computeSize(SWT.DEFAULT, SWT.DEFAULT);
    editor.minimumWidth = size.x;
    editor.minimumHeight = size.y - 2;

    editor.layout();

    // Open the text editor in the correct column of the selected row.
    editor.setEditor(button);

    button.setFocus();
  }

  public void setRowNums() {
    for (int i = 0; i < table.getItemCount(); i++) {
      TableItem item = table.getItem(i);
      if (item != null) {
        String num = "" + (i + 1);
        if (!item.getText(0).equals(num)) {
          item.setText(0, num);
        }
      }
    }
  }

  public void optWidth(boolean header) {
    optWidth(header, 0);
  }

  public void optWidth(boolean header, int nrLines) {
    optWidth(header, nrLines, false);
  }

  /**
   * Size columns to their content.
   *
   * @param header include header text in the packed size
   * @param nrLines max rows to measure, or {@code <= 0} for all rows
   * @param growOnly when true, never shrink a column and never touch columns with an explicit
   *     {@link ColumnInfo} width (user-sized). Used by live grids that refresh often.
   */
  public void optWidth(boolean header, int nrLines, boolean growOnly) {
    if (table == null || table.isDisposed()) {
      return;
    }

    int extraForMargin;
    if (Const.isWindows()) {
      extraForMargin = (int) (PropsUi.getNativeZoomFactor() * 8);
    } else {
      extraForMargin = (int) (PropsUi.getNativeZoomFactor() * 5);
    }
    extraForMargin += EXTRA_COLUMN_WIDTH_MARGIN;

    boolean widthChanged = false;
    table.setRedraw(false);
    try {
      for (int c = 0; c < table.getColumnCount(); c++) {
        TableColumn tc = table.getColumn(c);
        if (c > 0 && hiddenDataColumns.contains(c - 1)) {
          if (tc.getWidth() != 0) {
            tc.setWidth(0);
            rememberAppliedColumnWidth(c, 0);
            widthChanged = true;
          }
          continue;
        }
        int max = 0;
        if (header) {
          max = TextSizeUtilFacade.textExtent(tc.getText()).x + extraForMargin;
          if (tc.getImage() != null) {
            max += tc.getImage().getBounds().width;
          }

          // Check if the column has a sorted mark set. In that case, we need the
          // header to be a bit wider...
          //
          if (c == sortField && sortable) {
            max += ConstUi.SMALL_ICON_SIZE + extraForMargin;
          }
        }
        Set<String> columnStrings = new HashSet<>();

        boolean haveToGetTexts = false;
        if (c > 0) {
          final ColumnInfo column = columns[c - 1];
          if (column != null) {
            switch (column.getType()) {
              case ColumnInfo.COLUMN_TYPE_TEXT_BUTTON, ColumnInfo.COLUMN_TYPE_TEXT:
                haveToGetTexts = true;
                break;
              case ColumnInfo.COLUMN_TYPE_CCOMBO, ColumnInfo.COLUMN_TYPE_FORMAT:
                haveToGetTexts = true;
                if (column.getComboValues() != null) {
                  for (String comboValue : columns[c - 1].getComboValues()) {
                    columnStrings.add(comboValue);
                  }
                }
                break;
              case ColumnInfo.COLUMN_TYPE_BUTTON:
                columnStrings.add(column.getButtonText());
                break;
              default:
                break;
            }
          }
        } else {
          haveToGetTexts = true;
        }

        if (haveToGetTexts) {
          for (int r = 0; r < table.getItemCount() && (r < nrLines || nrLines <= 0); r++) {
            TableItem ti = table.getItem(r);
            if (ti != null) {
              // Size on what is actually drawn: a long or multi-line value is shown shortened, so
              // measuring the full value would stretch the column for text nobody sees.
              String display = customCellText(ti, c);
              columnStrings.add(display != null ? display : ti.getText(c));
            }
          }
        }

        for (String str : columnStrings) {
          int len = TextSizeUtilFacade.textExtent(str == null ? "" : str).x;
          if (len > max) {
            max = len;
          }
        }

        try {
          max += extraForMargin;
          if (c > 0) {
            max += extraForMargin; // margins on both sides of the column
          }
          if (Const.isWindows() || Const.isLinux()) {
            max += extraForMargin;
          }

          int desiredWidth = preferredColumnWidth(c);
          int target;
          if (c == 0) {
            // Line-number column: always pack unless the caller marked a preferred width.
            target = desiredWidth > 0 ? desiredWidth : max;
          } else if (desiredWidth > 0) {
            target = desiredWidth;
          } else {
            target = max;
          }

          if (growOnly) {
            if (desiredWidth > 0) {
              continue;
            }
            int baseline = Math.max(tc.getWidth(), lastAppliedColumnWidth(c));
            if (max <= baseline) {
              continue;
            }
            target = max;
          }

          if (tc.getWidth() != target) {
            tc.setWidth(target);
            rememberAppliedColumnWidth(c, target);
            widthChanged = true;
          } else {
            rememberAppliedColumnWidth(c, target);
          }
        } catch (Exception e) {
          // Ignore errors
          LogChannel.UI.logError("error in TableView", e);
        }
      }
    } finally {
      if (!table.isDisposed()) {
        table.setRedraw(true);
      }
    }
    if (widthChanged && table.isListening(SWT.Resize)) {
      Event resizeEvent = new Event();
      resizeEvent.widget = table;
      resizeEvent.type = SWT.Resize;
      resizeEvent.display = getDisplay();
      resizeEvent.setBounds(table.getBounds());
      table.notifyListeners(SWT.Resize, resizeEvent);
    }
    unEdit();
  }

  /**
   * Records a preferred width for a table column ({@code 0} is the "#" index column). Later {@link
   * #optWidth} calls honor this instead of packing, and grow-only mode will not change it.
   *
   * @param tableColumnIndex native table column index
   * @param width pixel width
   */
  public void setPreferredColumnWidth(int tableColumnIndex, int width) {
    if (tableColumnIndex == 0) {
      if (numberColumn != null) {
        numberColumn.setWidth(width);
      }
      return;
    }
    int dataIndex = tableColumnIndex - 1;
    if (dataIndex >= 0 && dataIndex < columns.length) {
      columns[dataIndex].setWidth(width);
    }
  }

  private int preferredColumnWidth(int tableColumnIndex) {
    if (tableColumnIndex == 0) {
      return numberColumn != null ? numberColumn.getWidth() : -1;
    }
    int dataIndex = tableColumnIndex - 1;
    if (dataIndex >= 0 && dataIndex < columns.length && columns[dataIndex] != null) {
      return columns[dataIndex].getWidth();
    }
    return -1;
  }

  private int lastAppliedColumnWidth(int tableColumnIndex) {
    if (lastOptWidthApplied == null || tableColumnIndex >= lastOptWidthApplied.length) {
      return -1;
    }
    return lastOptWidthApplied[tableColumnIndex];
  }

  private void rememberAppliedColumnWidth(int tableColumnIndex, int width) {
    int count = table.getColumnCount();
    if (lastOptWidthApplied == null || lastOptWidthApplied.length != count) {
      int[] next = new int[count];
      Arrays.fill(next, -1);
      if (lastOptWidthApplied != null) {
        System.arraycopy(
            lastOptWidthApplied, 0, next, 0, Math.min(lastOptWidthApplied.length, count));
      }
      lastOptWidthApplied = next;
    }
    if (tableColumnIndex >= 0 && tableColumnIndex < lastOptWidthApplied.length) {
      lastOptWidthApplied[tableColumnIndex] = width;
    }
  }

  public void optimizeTableView() {
    removeEmptyRows();
    setRowNums();
    optWidth(true);
  }

  /*
   * Remove empty rows in the table...
   */
  public void removeEmptyRows() {
    removeEmptyRows(-1);
  }

  private boolean isEmpty(int rowNr, int colNr) {
    boolean empty = false;
    TableItem item = table.getItem(rowNr);
    if (item != null) {
      if (colNr >= 0) {
        String str = item.getText(colNr);
        if (Utils.isEmpty(str)) {
          empty = true;
        }
      } else {
        empty = true;
        for (int j = 1; j < table.getColumnCount(); j++) {
          String str = item.getText(j);
          if (!Utils.isEmpty(str)) {
            empty = false;
          }
        }
      }
    }
    return empty;
  }

  public void removeEmptyRows(int column) {
    // Remove "empty" table items, where item.getText(1) is empty, length==0.
    // Put filtered rows back first so an empty row that was hidden is removed too, and the indexes
    // in this loop are positions in the complete table.
    List<TableViewColumnFilter> filters = beginFilterMutation();
    try {
      for (int i = table.getItemCount() - 1; i >= 0; i--) {
        if (isEmpty(i, column)) {
          table.remove(i);
        }
      }
      if (table.getItemCount() == 0) { // At least one empty row!

        new TableItem(table, SWT.NONE);
      }
    } finally {
      endFilterMutation(filters);
    }
  }

  @Getter private List<Integer> nonEmptyIndexes;

  /**
   * Count non-empty rows in the table... IMPORTANT: always call this method before calling
   * getNonEmpty(int selnr): for performance reasons we cache the row indexes.
   *
   * @return the number of rows/table-items that are not empty
   */
  public int nrNonEmpty() {
    nonEmptyIndexes = new ArrayList<>();

    // Count only non-empty rows
    for (int i = 0; i < table.getItemCount(); i++) {
      if (!isEmpty(i, -1)) {
        nonEmptyIndexes.add(i);
      }
    }

    return nonEmptyIndexes.size();
  }

  /**
   * Return the row/table-item on the specified index. IMPORTANT: the indexes of the non-empty rows
   * are populated with a call to nrNonEmpty(). Make sure to call that first.
   *
   * @param index the index of the non-empty row/table-item
   * @return the requested non-empty row/table-item
   */
  public TableItem getNonEmpty(int index) {
    int nonEmptyIndex = nonEmptyIndexes.get(index);
    return table.getItem(nonEmptyIndex);
  }

  /**
   * Give back a list with all the non-empty rows in the table...
   *
   * @return the rows/table-items that are not empty
   */
  public List<TableItem> getNonEmptyItems() {
    List<TableItem> list = new ArrayList<>();

    // Count only non-empty rows
    for (int i = 0; i < table.getItemCount(); i++) {
      if (!isEmpty(i, -1)) {
        list.add(table.getItem(i));
      }
    }

    return list;
  }

  public int indexOfString(String str, int column) {
    int nrNonEmptyFields = nrNonEmpty();
    for (int i = 0; i < nrNonEmptyFields; i++) {
      String cmp = getNonEmpty(i).getText(column);
      if (str.equalsIgnoreCase(cmp)) {
        return i;
      }
    }
    return -1;
  }

  @Override
  public ScrollBar getHorizontalBar() {
    return table.getHorizontalBar();
  }

  @Override
  public ScrollBar getVerticalBar() {
    return table.getVerticalBar();
  }

  private void addUndo(ChangeAction ta) {
    while (undo.size() > undoPosition + 1 && !undo.isEmpty()) {
      int last = undo.size() - 1;
      undo.remove(last);
    }

    undo.add(ta);
    undoPosition++;

    while (undo.size() > props.getMaxUndo()) {
      undo.remove(0);
      undoPosition--;
    }

    setUndoMenu();
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_UNDO,
      image = "ui/images/undo.svg",
      toolTip = "i18n::TableView.ToolBarWidget.UndoAction.ToolTip",
      separator = true)
  public void undoAction() {
    ChangeAction ta = previousUndo();
    if (ta == null) {
      return;
    }

    // Get the current cursor position
    int rowNr = getCurrentRownr();

    setUndoMenu(); // something changed: change the menu
    switch (ta.getType()) {
      //
      // NEW
      //

      // We created a table item: undo this...
      case NewTableRow:
        int[] idx = ta.getCurrentIndex();
        table.remove(idx);
        for (int j : idx) {
          if (j < rowNr) {
            rowNr--; // shift with the rest.
          }
        }
        // See if the table is empty, if so : undo again!!
        if (table.getItemCount() == 0) {
          undoAction();
        }
        setRowNums();
        break;

      //
      // DELETE
      //

      // un-Delete the rows at correct location: re-insert
      case DeleteTableRow:
        idx = ta.getCurrentIndex();
        String[][] str = (String[][]) ta.getCurrent();
        for (int i = 0; i < idx.length; i++) {
          addItem(idx[i], str[i]);

          if (idx[i] <= rowNr) {
            rowNr++;
          }
        }
        setRowNums();
        break;

      //
      // CHANGE
      //

      // Change the item back to the original row-value.
      case ChangeTableRow:
        idx = ta.getCurrentIndex();
        String[][] prev = (String[][]) ta.getPrevious();
        for (int x = 0; x < idx.length; x++) {
          TableItem item = table.getItem(idx[x]);
          for (int i = 0; i < prev[x].length; i++) {
            item.setText(i + 1, prev[x][i]);
          }
        }
        break;

      //
      // POSITION
      //
      // The position of a row has changed...
      case PositionTableRow:
        int[] curr = ta.getCurrentIndex();
        int[] prevIdx = ta.getPreviousIndex();
        for (int i = 0; i < curr.length; i++) {
          moveRow(prevIdx[i], curr[i]);
        }
        setRowNums();
        break;
      default:
        break;
    }

    if (rowNr >= table.getItemCount()) {
      rowNr = table.getItemCount() - 1;
    }
    if (rowNr < 0) {
      rowNr = 0;
    }

    selectRows(rowNr, rowNr);
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_REDO,
      image = "ui/images/redo.svg",
      toolTip = "i18n::TableView.ToolBarWidget.RedoAction.ToolTip")
  public void redoAction() {
    ChangeAction ta = nextUndo();
    if (ta == null) {
      return;
    }

    // Get the current cursor position
    int rowNr = getCurrentRownr();

    setUndoMenu(); // something changed: change the menu
    switch (ta.getType()) {
      //
      // NEW
      //
      case NewTableRow:
        int[] idx = ta.getCurrentIndex();
        String[][] str = (String[][]) ta.getCurrent();
        for (int i = 0; i < idx.length; i++) {
          addItem(idx[i], str[i]);
          if (idx[i] <= rowNr) {
            rowNr++; // Shift cursor position with the new items...
          }
        }
        setRowNums();
        break;

      //
      // DELETE
      //
      case DeleteTableRow:
        idx = ta.getCurrentIndex();
        table.remove(idx);
        for (int j : idx) {
          if (j < rowNr) {
            rowNr--; // shift with the rest.
          }
        }
        // See if the table is empty, if so : undo again!!
        if (table.getItemCount() == 0) {
          undoAction();
        }
        setRowNums();
        break;

      //
      // CHANGE
      //

      case ChangeTableRow:
        idx = ta.getCurrentIndex();
        String[][] curr = (String[][]) ta.getCurrent();
        for (int x = 0; x < idx.length; x++) {
          TableItem item = table.getItem(idx[x]);
          for (int i = 0; i < curr[x].length; i++) {
            item.setText(i + 1, curr[x][i]);
          }
        }
        break;

      //
      // CHANGE POSITION
      //
      case PositionTableRow:
        int[] currIdx = ta.getCurrentIndex();
        int[] prev = ta.getPreviousIndex();
        for (int i = 0; i < currIdx.length; i++) {
          moveRow(currIdx[i], prev[i]);
        }
        setRowNums();
        break;

      default:
        break;
    }

    if (rowNr >= table.getItemCount()) {
      rowNr = table.getItemCount() - 1;
    }
    if (rowNr < 0) {
      rowNr = 0;
    }

    selectRows(rowNr, rowNr);
  }

  private void setUndoMenu() {
    if (!undoEnabled) {
      return;
    }

    ChangeAction prev = viewPreviousUndo();
    ChangeAction next = viewNextUndo();

    if (miEditUndo.isDisposed() || miEditRedo.isDisposed()) {
      return;
    }

    if (prev != null) {
      miEditUndo.setEnabled(true);
      miEditUndo.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.Undo", prev.toString())));

    } else {
      miEditUndo.setEnabled(false);
      miEditUndo.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.UndoNotAvailable")));
    }

    if (next != null) {
      miEditRedo.setEnabled(true);
      miEditRedo.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.Redo", next.toString())));
    } else {
      miEditRedo.setEnabled(false);
      miEditRedo.setText(
          OsHelper.customizeMenuitemText(
              BaseMessages.getString(PKG, "TableView.menu.RedoNotAvailable")));
    }

    if (props.isShowTableViewToolbar()) {
      toolbarWidgets.enableToolbarItem(ID_TOOLBAR_UNDO, prev != null);
      toolbarWidgets.enableToolbarItem(ID_TOOLBAR_REDO, next != null);
    }
  }

  // get previous undo, change position
  private ChangeAction previousUndo() {
    if (undo.isEmpty() || undoPosition < 0) {
      return null; // No undo left!
    }

    ChangeAction retval = undo.get(undoPosition);

    undoPosition--;

    return retval;
  }

  // View previous undo, don't change position
  private ChangeAction viewPreviousUndo() {
    if (undo.isEmpty() || undoPosition < 0) {
      return null; // No undo left!
    }

    return undo.get(undoPosition);
  }

  private ChangeAction nextUndo() {
    int size = undo.size();
    if (size == 0 || undoPosition >= size - 1) {
      return null; // no redo left...
    }

    undoPosition++;

    return undo.get(undoPosition);
  }

  private ChangeAction viewNextUndo() {
    int size = undo.size();
    if (size == 0 || undoPosition >= size - 1) {
      return null; // no redo left...
    }

    return undo.get(undoPosition + 1);
  }

  public void clearUndo() {
    undo = new ArrayList<>();
    undoPosition = -1;
  }

  private Point getButtonPosition() {
    return new Point(buttonColNr, buttonRowNr);
  }

  public String getButtonString() {
    return buttonContent;
  }

  public void setButtonString(String str) {
    Point p = getButtonPosition();
    TableItem item = table.getItem(p.y);
    item.setText(p.x, str);
  }

  public void closeActiveButton() {
    if (button != null && !button.isDisposed()) {
      button.dispose();
    }
  }

  public void unEdit() {
    if (text != null && !text.isDisposed()) {
      disposeInlineEditor();
      text = null;
    }
    if (comboVar != null && !comboVar.isDisposed()) {
      comboVar.dispose();
      comboVar = null;
    }
    if (combo != null && !combo.isDisposed()) {
      combo.dispose();
      combo = null;
    }
  }

  /**
   * Closes and cleans up any active editors in the table. This method should be called when you
   * need to ensure that no editors are active, such as when disabling the table, deleting rows, or
   * performing other operations that require a clean state.
   *
   * <p>This method:
   *
   * <ul>
   *   <li>Triggers focus lost handlers to save any pending edits
   *   <li>Safely disposes all active editor controls (text, combo, comboVar, button)
   *   <li>Cleans up the TableEditor's active control
   * </ul>
   */
  public void closeActiveEditors() {
    // Check if there is an active text editor and save its value
    if (text != null && !text.isDisposed() && lsFocusText != null) {
      lsFocusText.focusLost(null);
      // Text focus lost handler disposes the control itself
    }

    // Check if there is an active combo editor and save its value
    if (combo != null && !combo.isDisposed() && lsFocusCombo != null) {
      lsFocusCombo.focusLost(null);
      // Combo focus lost handler doesn't dispose, so we need to do it
      safelyDisposeControl(combo);
      combo = null;
    }

    // Check if there is an active comboVar editor and save its value
    if (comboVar != null && !comboVar.isDisposed() && lsFocusCombo != null) {
      lsFocusCombo.focusLost(null);
      // ComboVar focus lost handler doesn't dispose, so we need to do it
      safelyDisposeControl(comboVar);
      comboVar = null;
    }

    // Close any active button
    if (button != null && !button.isDisposed()) {
      button.dispose();
      button = null;
    }

    // Clean up the table editor's active control
    if (editor != null) {
      Control oldEditor = editor.getEditor();
      if (oldEditor != null && !oldEditor.isDisposed()) {
        try {
          oldEditor.dispose();
        } catch (SWTException swte) {
          // Eat "Widget Is Disposed Exception"
        }
      }
    }
  }

  // Filtering...

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_FILTERED_SELECTION,
      image = "ui/images/filter.svg",
      toolTip = "i18n::TableView.ToolBarWidget.SetFilter.ToolTip")
  public void setFilter() {
    if (condition == null) {
      condition = new Condition();
    }
    IRowMeta f = getRowWithoutValues();
    EnterConditionDialog ecd =
        new EnterConditionDialog(composite.getShell(), SWT.NONE, f, condition);
    Condition cond = ecd.open();
    if (cond != null) {
      ArrayList<Integer> tokeep = new ArrayList<>();

      // Apply the condition to the TableView...
      int nr = table.getItemCount();
      for (int i = nr - 1; i >= 0; i--) {
        RowMetaAndData r = getRow(i);
        boolean keep = cond.evaluate(r.getRowMeta(), r.getData());
        if (keep) {
          tokeep.add(i);
        }
      }

      int[] sels = new int[tokeep.size()];
      for (int i = 0; i < sels.length; i++) {
        sels[i] = tokeep.get(i);
      }

      table.setSelection(sels);
      fireSelectionChanged();
    }
  }

  /** Popup under the search toolbar button: find a value, or jump to a column. */
  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_NAVIGATE_TO_COLUMN,
      image = "ui/images/search.svg",
      toolTip = "i18n::TableView.ToolBarWidget.Find.ToolTip")
  public void showFindMenu() {
    if (columns.length == 0 || isDisposed() || findRemoved()) {
      return;
    }
    Menu menu = new Menu(getShell(), SWT.POP_UP);
    MenuItem findValueItem = new MenuItem(menu, SWT.NONE);
    findValueItem.setText(
        OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.FindValue")));
    findValueItem.addListener(SWT.Selection, e -> findValue());

    MenuItem findColumnItem = new MenuItem(menu, SWT.NONE);
    findColumnItem.setText(
        OsHelper.customizeMenuitemText(
            BaseMessages.getString(PKG, "TableView.menu.NavigateToColumn")));
    findColumnItem.addListener(SWT.Selection, e -> navigateToColumn());

    menu.addListener(
        SWT.Hide,
        e ->
            menu.getDisplay()
                .asyncExec(
                    () -> {
                      if (!menu.isDisposed()) {
                        menu.dispose();
                      }
                    }));
    menu.setLocation(getDisplay().getCursorLocation());
    menu.setVisible(true);
  }

  private boolean isFindShortcut(KeyEvent e) {
    return e.keyCode == 'f' && (e.stateMask & SWT.MOD1) != 0;
  }

  private boolean findRemoved() {
    return removeToolItems != null && removeToolItems.contains(ID_TOOLBAR_NAVIGATE_TO_COLUMN);
  }

  /** Open the find-value dialog. Ctrl/Cmd-F and the toolbar menu both land here. */
  public void findValue() {
    if (columns.length == 0 || isDisposed() || findRemoved()) {
      return;
    }
    new TableViewFindDialog(getShell(), this).open();
  }

  /**
   * Open a searchable column picker and scroll the table horizontally so the chosen column is
   * visible. Useful for wide tables (preview grids, field mapping dialogs, etc.).
   */
  public void navigateToColumn() {
    if (columns.length == 0) {
      return;
    }

    String[] columnNames = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      columnNames[i] = Const.NVL(columns[i].getName(), "");
    }

    EnterSelectionDialog dialog =
        new EnterSelectionDialog(
            getShell(),
            columnNames,
            BaseMessages.getString(PKG, "TableView.NavigateToColumn.Title"),
            BaseMessages.getString(PKG, "TableView.NavigateToColumn.Message"));
    String selection = dialog.open();
    if (selection == null) {
      return;
    }

    int index = dialog.getSelectionNr();
    if (index < 0 || index >= columns.length) {
      return;
    }

    // tableColumn[0] is the row-number (#) column; data columns start at index 1.
    if (hiddenDataColumns.contains(index)) {
      showDataColumn(index);
    }
    TableColumn tableCol = tableColumn[index + 1];
    if (tableCol != null && !tableCol.isDisposed()) {
      table.showColumn(tableCol);
      activeTableColumn = index + 1;
    }
  }

  /**
   * Full cell text, visual column order, and the active cell. Commits an open editor first so a
   * value still being typed is part of the scan.
   */
  public TableViewFind.Grid captureFindGrid() {
    if (table == null || table.isDisposed() || columns == null) {
      return null;
    }
    applyAllChanges();
    if (table.isDisposed()) {
      return null;
    }
    int cols = columns.length;
    int rowCount = table.getItemCount();
    String[][] values = new String[rowCount][cols];
    for (int row = 0; row < rowCount; row++) {
      TableItem item = table.getItem(row);
      for (int column = 0; column < cols; column++) {
        String value = getCellValue(item, column + 1);
        values[row][column] = value == null ? "" : value;
      }
    }
    String[] names = new String[cols];
    for (int column = 0; column < cols; column++) {
      names[column] = Const.NVL(columns[column].getName(), "");
    }
    int activeRow = 0;
    if (activeTableRow >= 0 && activeTableRow < rowCount) {
      activeRow = activeTableRow;
    }
    int activeDataColumn = -1;
    if (activeTableColumn >= 1 && activeTableColumn <= cols) {
      activeDataColumn = activeTableColumn - 1;
    }
    return new TableViewFind.Grid(
        values, visualDataColumnIndexes(), names, activeRow, activeDataColumn);
  }

  /**
   * Show {@code row} and {@code dataColumn}. An editable text cell is opened with its text
   * selected. A read-only table or column is only scrolled into view. A column click handler and a
   * value that contains a line break are not opened either: both go through {@link #edit(int,
   * int)}, which would pop a dialog or the multi-line editor on top of Find.
   */
  public void revealFoundCell(int row, int dataColumn) {
    if (table == null || table.isDisposed() || columns == null) {
      return;
    }
    if (row < 0 || row >= table.getItemCount() || dataColumn < 0 || dataColumn >= columns.length) {
      return;
    }
    if (hiddenDataColumns.contains(dataColumn)) {
      showDataColumn(dataColumn);
    }
    int tableColumnIndex = dataColumn + 1;
    if (tableColumn != null && tableColumnIndex < tableColumn.length) {
      TableColumn tableCol = tableColumn[tableColumnIndex];
      if (tableCol != null && !tableCol.isDisposed()) {
        table.showColumn(tableCol);
      }
    }
    TableItem item = table.getItem(row);
    table.showItem(item);
    table.setSelection(row);
    fireSelectionChanged();
    setPosition(row, tableColumnIndex);
    // setPosition already recorded the cell. edit() is a click: it fires a selection adapter and
    // opens the multi-line pop-out, so those cells are only shown.
    ColumnInfo colinfo = columns[dataColumn];
    if (colinfo != null
        && !readonly
        && !colinfo.isReadOnly()
        && colinfo.getSelectionAdapter() == null
        && indexOfLineBreak(Const.NVL(getCellValue(item, tableColumnIndex), "")) < 0) {
      edit(row, tableColumnIndex);
    }
  }

  private int[] visualDataColumnIndexes() {
    int[] order = getColumnOrderSafe();
    int[] data = new int[columns.length];
    int count = 0;
    for (int tableIndex : order) {
      if (tableIndex >= 1 && tableIndex <= columns.length) {
        data[count++] = tableIndex - 1;
      }
    }
    if (count == data.length) {
      return data;
    }
    return Arrays.copyOf(data, count);
  }

  @GuiToolbarElement(
      root = ID_TOOLBAR,
      id = ID_TOOLBAR_TABLE_VIEWS,
      image = "ui/images/view.svg",
      toolTip = "i18n::TableView.ToolBarWidget.TableViews.ToolTip")
  public void editTableViews() {
    if (columns.length == 0) {
      return;
    }
    new TableViewColumnViewDialog(getShell(), this).open();
  }

  /**
   * Hide and reorder data columns so that only {@code columnNames} stay visible, in that order.
   * Matching is by column name. Cell data is left in place. Any row filters of a previously applied
   * view are removed first.
   *
   * @return {@code true} if at least one column matched
   */
  public boolean applyColumnView(List<String> columnNames) {
    return applyColumnView(columnNames, null);
  }

  /**
   * Hide and reorder data columns so that only {@code columnNames} stay visible, in that order, and
   * hide every row that does not pass all {@code filters}. Matching is by column name, rows are
   * matched on their full cell values. Rows taken out of the table are kept aside and come back
   * with {@link #resetColumnView()} or when another view without filters is applied.
   *
   * @param columnNames the columns to show, in display order
   * @param filters the filters to apply, or null or empty for no row filtering
   * @return {@code true} if at least one column matched
   */
  public boolean applyColumnView(List<String> columnNames, List<TableViewColumnFilter> filters) {
    if (table == null || table.isDisposed() || columns.length == 0) {
      return false;
    }
    // Resolve first. A view that matches no column must leave the current filter and layout alone.
    String[] available = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      available[i] = Const.NVL(columns[i].getName(), "");
    }
    List<Integer> visible = TableViewColumnViews.resolveColumnIndices(available, columnNames);
    if (visible.isEmpty()) {
      return false;
    }

    restoreFilteredRows();
    columnViewFilters = new ArrayList<>();
    updateFilterIndications();
    ensureRememberedWidths();
    hiddenDataColumns.clear();
    Set<Integer> visibleSet = new HashSet<>(visible);
    for (int i = 0; i < columns.length; i++) {
      if (!visibleSet.contains(i)) {
        hiddenDataColumns.add(i);
      }
    }
    applyHiddenAndOrder(visible);

    if (filtersSupported && filters != null && !filters.isEmpty()) {
      applyRowFilters(filters);
    }
    return true;
  }

  /** Restore every data column to its original order and remembered width, and show all rows. */
  public void resetColumnView() {
    if (table == null || table.isDisposed()) {
      return;
    }
    restoreFilteredRows();
    columnViewFilters = new ArrayList<>();
    hiddenDataColumns.clear();
    for (int i = 1; i < tableColumn.length; i++) {
      TableColumn tc = tableColumn[i];
      if (tc == null || tc.isDisposed()) {
        continue;
      }
      tc.setResizable(true);
      int restore = rememberedWidths != null ? rememberedWidths[i] : 0;
      if (restore > 0) {
        tc.setWidth(restore);
      } else if (tc.getWidth() <= 0) {
        tc.pack();
      }
    }
    setColumnOrderSafe(naturalColumnOrder());
    updateFilterIndications();
  }

  /** The filters of the column view that is applied right now; empty when none are active. */
  public List<TableViewColumnFilter> getAppliedColumnFilters() {
    return new ArrayList<>(columnViewFilters);
  }

  /**
   * The number of rows that would stay visible with these filters. Rows the current filter has
   * taken out of the table are included, so the count stays right after a filter is already
   * applied.
   *
   * @param filters the filters to count against, null or empty counts every row
   * @return the number of matching rows
   */
  public int getMatchingRowCount(List<TableViewColumnFilter> filters) {
    if (table == null || table.isDisposed()) {
      return 0;
    }
    if (filters == null || filters.isEmpty()) {
      return getUnfilteredRowCount();
    }
    String[] names = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      names[i] = Const.NVL(columns[i].getName(), "");
    }
    int count = 0;
    for (TableItem item : table.getItems()) {
      if (TableViewColumnViews.matchesFilters(filters, names, getRowFilterValues(item))) {
        count++;
      }
    }
    if (hiddenRows != null) {
      for (HiddenRow row : hiddenRows) {
        if (TableViewColumnViews.matchesFilters(filters, names, getHiddenRowFilterValues(row))) {
          count++;
        }
      }
    }
    return count;
  }

  /** Visible rows plus the rows the current filter has taken out. */
  public int getUnfilteredRowCount() {
    if (table == null || table.isDisposed()) {
      return 0;
    }
    return table.getItemCount() + (hiddenRows == null ? 0 : hiddenRows.size());
  }

  /**
   * The unique values of one data column, sorted the way that column's data type sorts: numbers
   * numerically, dates by their conversion mask, booleans by truth, text as text. Empty and null
   * cells come back as {@link TableViewColumnViews#NULL_VALUE_LABEL}, which sorts first.
   *
   * <p>Rows hidden by the column-view filter that is applied right now are included. The list is
   * the original distinct values, including after a filter is removed in the dialog and before
   * Apply puts those rows back on screen.
   *
   * @param dataIndex the index of the data column
   * @return the unique values, sorted
   */
  public List<String> getUniqueColumnValues(int dataIndex) {
    List<String> values = new ArrayList<>();
    if (table == null || table.isDisposed() || dataIndex < 0 || dataIndex >= columns.length) {
      return values;
    }
    Set<String> unique = new LinkedHashSet<>();
    for (TableItem item : table.getItems()) {
      unique.add(getFilterValue(item, dataIndex));
    }
    if (hiddenRows != null) {
      for (HiddenRow row : hiddenRows) {
        unique.add(getHiddenFilterValue(row, dataIndex));
      }
    }
    values.addAll(unique);
    values.sort(TableViewColumnViews.valueComparator(columns[dataIndex].getValueMeta()));
    return values;
  }

  private void applyRowFilters(List<TableViewColumnFilter> filters) {
    String[] names = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      names[i] = Const.NVL(columns[i].getName(), "");
    }
    List<TableViewColumnFilter> effective = new ArrayList<>();
    for (TableViewColumnFilter filter : filters) {
      if (filter == null
          || StringUtils.isEmpty(filter.getColumnName())
          || filter.getValues() == null
          || filter.getValues().isEmpty()
          || !columnExists(filter.getColumnName(), names)) {
        continue;
      }
      effective.add(filter);
    }
    columnViewFilters = new ArrayList<>(effective);
    updateFilterIndications();
    if (effective.isEmpty()) {
      return;
    }

    closeActiveEditors();
    List<HiddenRow> hidden = new ArrayList<>();
    // These removes are the filter itself. They must not be treated as the user deleting a row.
    filterMutationBatch = true;
    try {
      for (int i = table.getItemCount() - 1; i >= 0; i--) {
        TableItem item = table.getItem(i);
        if (!TableViewColumnViews.matchesFilters(effective, names, getRowFilterValues(item))) {
          hidden.add(captureRow(i, item));
          table.remove(i);
        }
      }
    } finally {
      filterMutationBatch = false;
    }
    if (hidden.isEmpty()) {
      return;
    }
    Collections.reverse(hidden);
    hiddenRows = hidden;
    // The row indices in the undo history no longer point at the same rows.
    clearUndo();
    if (table.getItemCount() > 0) {
      table.setSelection(0);
      activeTableItem = table.getItem(0);
    } else {
      activeTableItem = null;
    }
    activeTableRow = 0;
  }

  /** Put the rows taken out by the filters back where they came from. */
  private void restoreFilteredRows() {
    if (hiddenRows == null) {
      return;
    }
    List<HiddenRow> hidden = hiddenRows;
    hiddenRows = null;
    if (hidden.isEmpty()) {
      return;
    }
    closeActiveEditors();
    // Ascending insert at the original index: at that moment the table holds exactly the rows that
    // originally sat above it - the survivors plus the hidden rows already put back.
    filterMutationBatch = true;
    try {
      for (HiddenRow row : hidden) {
        insertHiddenRow(row, row.index);
      }
    } finally {
      filterMutationBatch = false;
    }
    // The row indices in the undo history no longer point at the same rows.
    clearUndo();
    if (table.getItemCount() > 0) {
      table.setSelection(0);
      activeTableItem = table.getItem(0);
    } else {
      activeTableItem = null;
    }
    activeTableRow = 0;
  }

  private void insertHiddenRow(HiddenRow row, int position) {
    TableItem item =
        position >= 0 && position <= table.getItemCount()
            ? new TableItem(table, SWT.NONE, position)
            : new TableItem(table, SWT.NONE);
    if (row.rowNumber != null) {
      item.setText(0, row.rowNumber);
    }
    for (int i = 0; i < row.displayed.length; i++) {
      if (row.displayed[i] != null) {
        item.setText(i + 1, row.displayed[i]);
      }
    }
    if (row.cellValues != null) {
      item.setData(CELL_VALUES_KEY, row.cellValues);
    }
    if (row.data != null) {
      item.setData(row.data);
    }
    if (row.background != null && !row.background.equals(defaultBackgroundColor)) {
      item.setBackground(row.background);
    }
    for (int i = 0; i < row.blueForeground.length; i++) {
      if (row.blueForeground[i]) {
        item.setForeground(i + 1, nullTextColor);
      }
    }
  }

  private HiddenRow captureRow(int index, TableItem item) {
    String[] displayed = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      displayed[i] = item.getText(i + 1);
    }
    boolean[] blue = new boolean[columns.length];
    Color blueColor = GuiResource.getInstance().getColorBlue();
    for (int i = 0; i < columns.length; i++) {
      blue[i] = blueColor.equals(item.getForeground(i + 1));
    }
    return new HiddenRow(
        index,
        item.getText(0),
        displayed,
        (String[][]) item.getData(CELL_VALUES_KEY),
        item.getData(),
        item.getBackground(),
        blue);
  }

  /**
   * The value of a cell the way the filters see it: null, empty and blue (null-indicating) cells
   * all come back as {@link TableViewColumnViews#NULL_VALUE_LABEL}, everything else as the full
   * cell value.
   */
  private String getFilterValue(TableItem item, int dataColumn) {
    if (item == null || item.isDisposed()) {
      return TableViewColumnViews.NULL_VALUE_LABEL;
    }
    String value = getCellValue(item, dataColumn + 1);
    if (value == null || value.isEmpty()) {
      return TableViewColumnViews.NULL_VALUE_LABEL;
    }
    if (isNullPlaceholder(item, dataColumn + 1, value)) {
      return TableViewColumnViews.NULL_VALUE_LABEL;
    }
    return value;
  }

  /** The same reading as {@link #getFilterValue(TableItem, int)} for a row kept aside. */
  private String getHiddenFilterValue(HiddenRow row, int dataColumn) {
    String displayed =
        row.displayed != null && dataColumn < row.displayed.length
            ? row.displayed[dataColumn]
            : null;
    boolean nullColor =
        row.blueForeground != null
            && dataColumn < row.blueForeground.length
            && row.blueForeground[dataColumn];
    // Blue alone is not null: a value typed over <null> used to keep the color.
    if (NullPlaceholder.isPlaceholder(displayed, nullColor)) {
      return TableViewColumnViews.NULL_VALUE_LABEL;
    }
    String value = displayed;
    int colNr = dataColumn + 1;
    if (row.cellValues != null
        && row.cellValues.length > DISPLAYED
        && colNr < row.cellValues[FULL].length
        && row.cellValues[FULL][colNr] != null
        && row.cellValues[DISPLAYED][colNr] != null
        && row.cellValues[DISPLAYED][colNr].equals(displayed)) {
      value = row.cellValues[FULL][colNr];
    }
    if (value == null || value.isEmpty()) {
      return TableViewColumnViews.NULL_VALUE_LABEL;
    }
    return value;
  }

  private String[] getRowFilterValues(TableItem item) {
    String[] values = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      values[i] = getFilterValue(item, i);
    }
    return values;
  }

  /** True when the column name exists, matched the same way the row values are matched. */
  private static boolean columnExists(String columnName, String[] names) {
    for (String name : names) {
      if (columnName.equals(name)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Show a filter icon on the header of every filtered column and put the header image and tooltip
   * of the columns without a filter back.
   */
  private void updateFilterIndications() {
    if (table == null || table.isDisposed()) {
      return;
    }
    Set<Integer> filtered = new HashSet<>();
    for (TableViewColumnFilter filter : columnViewFilters) {
      if (filter == null || StringUtils.isEmpty(filter.getColumnName())) {
        continue;
      }
      for (int i = 0; i < columns.length; i++) {
        if (filter.getColumnName().equals(Const.NVL(columns[i].getName(), ""))) {
          filtered.add(i);
        }
      }
    }
    Image filterImage =
        filtered.isEmpty() ? null : GuiResource.getInstance().getImage("ui/images/filter.svg");
    for (int i = 0; i < columns.length; i++) {
      TableColumn tc = tableColumn[i + 1];
      if (tc == null || tc.isDisposed()) {
        continue;
      }
      if (filtered.contains(i)) {
        tc.setImage(filterImage);
        List<String> values = new ArrayList<>();
        for (TableViewColumnFilter filter : columnViewFilters) {
          if (filter != null
              && filter.getColumnName().equals(Const.NVL(columns[i].getName(), ""))) {
            values.addAll(filter.getValues());
          }
        }
        tc.setToolTipText(
            BaseMessages.getString(PKG, "TableView.Filter.Tooltip", String.join(",", values)));
      } else {
        tc.setImage(columns[i].getImage());
        tc.setToolTipText(columns[i].getToolTip());
      }
    }
  }

  /**
   * Forget the active row filters without putting the hidden rows back: for when the table content
   * is replaced wholesale and the kept-aside rows would only come back as ghosts.
   */
  private void clearColumnViewFilters() {
    hiddenRows = null;
    columnViewFilters = new ArrayList<>();
    updateFilterIndications();
  }

  private boolean hasHiddenRows() {
    return hiddenRows != null && !hiddenRows.isEmpty();
  }

  /**
   * Where visible row {@code visibleIndex} sits once the filtered-out rows are back. {@code
   * visibleIndex == item count} is the position after the last row.
   */
  private int fullIndexOfVisible(int visibleIndex) {
    if (!hasHiddenRows() || visibleIndex < 0) {
      return Math.max(visibleIndex, 0);
    }
    int visibleSeen = 0;
    int hiddenPtr = 0;
    int full = 0;
    int limit = table.getItemCount() + hiddenRows.size();
    while (full <= limit) {
      boolean hiddenSlot = hiddenPtr < hiddenRows.size() && hiddenRows.get(hiddenPtr).index == full;
      if (hiddenSlot) {
        hiddenPtr++;
      } else if (visibleSeen == visibleIndex) {
        return full;
      } else {
        visibleSeen++;
      }
      full++;
    }
    return limit;
  }

  /**
   * Put the filtered-out rows back and remember the filter so {@link #endFilterMutation} can apply
   * it again. Returns null when no filter is active or a mutation is already in progress: the
   * caller then edits the table as it stands.
   */
  private List<TableViewColumnFilter> beginFilterMutation() {
    if (filterMutationBatch || columnViewFilters.isEmpty()) {
      return null;
    }
    List<TableViewColumnFilter> filters = new ArrayList<>(columnViewFilters);
    restoreFilteredRows();
    columnViewFilters = new ArrayList<>();
    updateFilterIndications();
    filterMutationBatch = true;
    return filters;
  }

  /** Apply {@code filters} again. A null list means this caller does not own the mutation. */
  private void endFilterMutation(List<TableViewColumnFilter> filters) {
    if (filters == null) {
      return;
    }
    filterMutationBatch = false;
    if (!filters.isEmpty()) {
      applyRowFilters(filters);
    }
  }

  private String[] getHiddenRowFilterValues(HiddenRow row) {
    String[] values = new String[columns.length];
    for (int i = 0; i < columns.length; i++) {
      values[i] = getHiddenFilterValue(row, i);
    }
    return values;
  }

  /**
   * Visible data-column names in current visual order (the # column is omitted). Hidden columns
   * (width 0) are skipped.
   */
  public List<String> getVisibleColumnNamesInOrder() {
    List<String> names = new ArrayList<>();
    if (table == null || table.isDisposed()) {
      return names;
    }
    for (int tableIdx : getColumnOrderSafe()) {
      if (tableIdx <= 0 || tableIdx > columns.length) {
        continue;
      }
      int dataIdx = tableIdx - 1;
      if (hiddenDataColumns.contains(dataIdx)) {
        continue;
      }
      TableColumn tc = tableColumn[tableIdx];
      if (tc == null || tc.isDisposed() || tc.getWidth() <= 0) {
        continue;
      }
      names.add(Const.NVL(columns[dataIdx].getName(), ""));
    }
    return names;
  }

  public void hideDataColumn(int dataIndex) {
    if (dataIndex < 0 || dataIndex >= columns.length) {
      return;
    }
    if (table == null || table.isDisposed()) {
      return;
    }
    ensureRememberedWidths();
    rememberWidth(dataIndex + 1);
    hiddenDataColumns.add(dataIndex);
    TableColumn tc = tableColumn[dataIndex + 1];
    if (tc != null && !tc.isDisposed()) {
      tc.setWidth(0);
      tc.setResizable(false);
    }
  }

  private void showDataColumn(int dataIndex) {
    if (dataIndex < 0 || dataIndex >= columns.length) {
      return;
    }
    hiddenDataColumns.remove(dataIndex);
    TableColumn tc = tableColumn[dataIndex + 1];
    if (tc == null || tc.isDisposed()) {
      return;
    }
    tc.setResizable(true);
    int restore = rememberedWidths != null ? rememberedWidths[dataIndex + 1] : 0;
    if (restore > 0) {
      tc.setWidth(restore);
    } else if (tc.getWidth() <= 0) {
      tc.pack();
    }
  }

  private void applyHiddenAndOrder(List<Integer> visibleDataIndices) {
    for (int i = 0; i < columns.length; i++) {
      TableColumn tc = tableColumn[i + 1];
      if (tc == null || tc.isDisposed()) {
        continue;
      }
      if (hiddenDataColumns.contains(i)) {
        rememberWidth(i + 1);
        tc.setWidth(0);
        tc.setResizable(false);
      } else {
        tc.setResizable(true);
        if (tc.getWidth() <= 0) {
          int restore = rememberedWidths != null ? rememberedWidths[i + 1] : 0;
          tc.setWidth(restore > 0 ? restore : 50);
        }
      }
    }

    int[] order = new int[tableColumn.length];
    int pos = 0;
    order[pos++] = 0;
    for (int dataIdx : visibleDataIndices) {
      order[pos++] = dataIdx + 1;
    }
    for (int i = 0; i < columns.length; i++) {
      if (hiddenDataColumns.contains(i)) {
        order[pos++] = i + 1;
      }
    }
    setColumnOrderSafe(order);
  }

  private void ensureRememberedWidths() {
    if (rememberedWidths != null && rememberedWidths.length == tableColumn.length) {
      return;
    }
    rememberedWidths = new int[tableColumn.length];
    for (int i = 0; i < tableColumn.length; i++) {
      if (tableColumn[i] != null && !tableColumn[i].isDisposed()) {
        rememberedWidths[i] = tableColumn[i].getWidth();
      }
    }
  }

  private void rememberWidth(int tableColIndex) {
    ensureRememberedWidths();
    TableColumn tc = tableColumn[tableColIndex];
    if (tc == null || tc.isDisposed()) {
      return;
    }
    int width = tc.getWidth();
    if (width > 0) {
      rememberedWidths[tableColIndex] = width;
    }
  }

  private int[] naturalColumnOrder() {
    int[] order = new int[tableColumn.length];
    for (int i = 0; i < order.length; i++) {
      order[i] = i;
    }
    return order;
  }

  private int[] getColumnOrderSafe() {
    try {
      int[] order = table.getColumnOrder();
      if (order != null && order.length == tableColumn.length) {
        return order;
      }
    } catch (Exception e) {
      // RAP / some SWT ports do not implement column order
    }
    return naturalColumnOrder();
  }

  private void setColumnOrderSafe(int[] order) {
    try {
      table.setColumnOrder(order);
    } catch (Exception e) {
      // RAP / some SWT ports do not implement column order
    }
  }

  /**
   * Ask which values of this column to show. The list is the unique values, sorted the way the
   * column's data type sorts. More than {@link #FILTER_VALUE_LIST_WARN_LIMIT} values need a
   * confirmation first.
   *
   * @param parent the shell that owns the dialogs
   * @param dataIndex the data column, not counting the row-number column
   * @param currentValues the values already selected for this column, shown pre-selected
   * @return the chosen values, an empty list when the filter should be dropped, or null when the
   *     user cancelled or the column has no values
   */
  public List<String> promptColumnFilterValues(
      Shell parent, int dataIndex, List<String> currentValues) {
    if (parent == null || parent.isDisposed() || dataIndex < 0 || dataIndex >= columns.length) {
      return null;
    }
    String columnName = Const.NVL(columns[dataIndex].getName(), "");
    List<String> values = getUniqueColumnValues(dataIndex);
    if (values.isEmpty()) {
      MessageBox box = new MessageBox(parent, SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "TableView.Filter.Values.Title"));
      box.setMessage(BaseMessages.getString(PKG, "TableView.Filter.NoValues.Message", columnName));
      box.open();
      return null;
    }
    if (values.size() > FILTER_VALUE_LIST_WARN_LIMIT) {
      MessageBox box = new MessageBox(parent, SWT.YES | SWT.NO | SWT.ICON_WARNING);
      box.setText(BaseMessages.getString(PKG, "TableView.Filter.ManyValues.Title"));
      box.setMessage(
          BaseMessages.getString(
              PKG,
              "TableView.Filter.ManyValues.Message",
              columnName,
              Integer.toString(values.size())));
      if ((box.open() & SWT.YES) == 0) {
        return null;
      }
    }

    int[] preselect = new int[currentValues == null ? 0 : currentValues.size()];
    int count = 0;
    if (currentValues != null) {
      for (String value : currentValues) {
        int index = values.indexOf(value);
        if (index >= 0) {
          preselect[count++] = index;
        }
      }
    }
    preselect = Arrays.copyOf(preselect, count);

    EnterSelectionDialog dialog =
        new EnterSelectionDialog(
            parent,
            values.toArray(new String[0]),
            BaseMessages.getString(PKG, "TableView.Filter.Values.Title"),
            BaseMessages.getString(PKG, "TableView.Filter.Values.Message", columnName));
    dialog.setMulti(true);
    dialog.setSelectedNrs(preselect);
    dialog.open();

    // getSelectionIndeces() is null only when the dialog was cancelled. OK without a selection
    // leaves an empty array, which drops the filter on this column.
    int[] selected = dialog.getSelectionIndeces();
    if (selected == null) {
      return null;
    }
    List<String> selectedValues = new ArrayList<>();
    for (int index : selected) {
      if (index >= 0 && index < values.size()) {
        selectedValues.add(values.get(index));
      }
    }
    return selectedValues;
  }

  private void addFilterForColumn(int dataIndex) {
    if (!filtersSupported || dataIndex < 0 || dataIndex >= columns.length) {
      return;
    }
    String columnName = Const.NVL(columns[dataIndex].getName(), "");
    List<String> selected =
        promptColumnFilterValues(getShell(), dataIndex, filterValues(columnName));
    if (selected == null) {
      return;
    }
    replaceColumnFilter(dataIndex, selected);
  }

  private void removeFilterForColumn(int dataIndex) {
    if (!columnHasFilter(dataIndex)) {
      return;
    }
    replaceColumnFilter(dataIndex, List.of());
  }

  /**
   * Replace the applied filter of one column and keep the columns that are visible now. An empty
   * value list drops the filter. Filters on other columns stay.
   *
   * @param dataIndex the data column, not counting the row-number column
   * @param values the values to keep, or an empty list to drop the filter
   */
  void replaceColumnFilter(int dataIndex, List<String> values) {
    if (!filtersSupported || dataIndex < 0 || dataIndex >= columns.length) {
      return;
    }
    String columnName = Const.NVL(columns[dataIndex].getName(), "");
    List<TableViewColumnFilter> filters = getAppliedColumnFilters();
    filters.removeIf(filter -> filter != null && columnName.equals(filter.getColumnName()));
    if (values != null && !values.isEmpty()) {
      filters.add(new TableViewColumnFilter(columnName, values));
    }
    applyFiltersKeepingColumns(filters);
  }

  private void applyFiltersKeepingColumns(List<TableViewColumnFilter> filters) {
    List<String> visible = getVisibleColumnNamesInOrder();
    if (visible.isEmpty()) {
      visible = new ArrayList<>();
      for (ColumnInfo column : columns) {
        visible.add(Const.NVL(column.getName(), ""));
      }
    }
    applyColumnView(visible, filters);
  }

  private boolean columnHasFilter(int dataIndex) {
    if (dataIndex < 0 || dataIndex >= columns.length) {
      return false;
    }
    String columnName = Const.NVL(columns[dataIndex].getName(), "");
    for (TableViewColumnFilter filter : columnViewFilters) {
      if (filter != null && columnName.equals(filter.getColumnName())) {
        return true;
      }
    }
    return false;
  }

  private List<String> filterValues(String columnName) {
    for (TableViewColumnFilter filter : columnViewFilters) {
      if (filter != null
          && columnName.equals(filter.getColumnName())
          && filter.getValues() != null) {
        return filter.getValues();
      }
    }
    return List.of();
  }

  private void addHeaderContextMenu(Menu rowMenu) {
    headerContextMenu = new Menu(table);

    MenuItem miHide = new MenuItem(headerContextMenu, SWT.NONE);
    miHide.setText(
        OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.HideColumn")));
    miHide.addListener(
        SWT.Selection,
        e -> {
          if (headerDataColumn[0] >= 0) {
            hideDataColumn(headerDataColumn[0]);
          }
        });

    MenuItem miShowAll = new MenuItem(headerContextMenu, SWT.NONE);
    miShowAll.setText(
        OsHelper.customizeMenuitemText(
            BaseMessages.getString(PKG, "TableView.menu.ShowAllColumns")));
    miShowAll.addListener(SWT.Selection, e -> resetColumnView());

    if (filtersSupported) {
      addFilterHeaderMenuItems();
    }

    if (!removeToolItems.contains(ID_TOOLBAR_TABLE_VIEWS)) {
      new MenuItem(headerContextMenu, SWT.SEPARATOR);
      MenuItem miTableViews = new MenuItem(headerContextMenu, SWT.NONE);
      miTableViews.setText(
          OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.TableViews")));
      miTableViews.setImage(GuiResource.getInstance().getImageView());
      miTableViews.addListener(SWT.Selection, e -> editTableViews());
    }

    table.addListener(
        SWT.MenuDetect,
        event -> {
          Point pt = table.toControl(event.x, event.y);
          // Measure from the client area: GTK puts the header above y 0 (its client area starts
          // at minus the header height), the other platforms below it. A menu opened from the
          // keyboard is always the row menu.
          Rectangle clientArea = table.getClientArea();
          boolean onHeader =
              event.detail != SWT.MENU_KEYBOARD
                  && pt.y >= clientArea.y
                  && pt.y < clientArea.y + table.getHeaderHeight();
          if (onHeader) {
            headerDataColumn[0] = findDataColumnAtX(pt.x);
            miHide.setEnabled(headerDataColumn[0] >= 0);
            if (miHeaderAddFilter != null && !miHeaderAddFilter.isDisposed()) {
              miHeaderAddFilter.setEnabled(headerDataColumn[0] >= 0);
              miHeaderRemoveFilter.setEnabled(columnHasFilter(headerDataColumn[0]));
            }
            table.setMenu(headerContextMenu);
          } else {
            contextMenuPoint = event.detail == SWT.MENU_KEYBOARD ? null : pt;
            table.setMenu(rowMenu);
          }
        });
  }

  /**
   * @param filtersSupported true to offer row filters on this grid
   */
  public void setFiltersSupported(boolean filtersSupported) {
    this.filtersSupported = filtersSupported;
    if (filtersSupported) {
      addFilterHeaderMenuItems();
      return;
    }
    if (miHeaderAddFilter != null && !miHeaderAddFilter.isDisposed()) {
      miHeaderAddFilter.dispose();
      miHeaderRemoveFilter.dispose();
    }
    miHeaderAddFilter = null;
    miHeaderRemoveFilter = null;
  }

  /** Add the filter entries once, in front of the Table views separator when that entry exists. */
  private void addFilterHeaderMenuItems() {
    if (headerContextMenu == null
        || headerContextMenu.isDisposed()
        || (miHeaderAddFilter != null && !miHeaderAddFilter.isDisposed())) {
      return;
    }
    int index = headerContextMenu.getItemCount();
    MenuItem[] items = headerContextMenu.getItems();
    for (int i = 0; i < items.length; i++) {
      if ((items[i].getStyle() & SWT.SEPARATOR) != 0) {
        index = i;
        break;
      }
    }
    miHeaderAddFilter = new MenuItem(headerContextMenu, SWT.NONE, index);
    miHeaderAddFilter.setText(
        OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.AddFilter")));
    miHeaderAddFilter.setImage(GuiResource.getInstance().getImage("ui/images/filter.svg"));
    miHeaderAddFilter.addListener(
        SWT.Selection,
        e -> {
          if (headerDataColumn[0] >= 0) {
            addFilterForColumn(headerDataColumn[0]);
          }
        });

    miHeaderRemoveFilter = new MenuItem(headerContextMenu, SWT.NONE, index + 1);
    miHeaderRemoveFilter.setText(
        OsHelper.customizeMenuitemText(BaseMessages.getString(PKG, "TableView.menu.RemoveFilter")));
    miHeaderRemoveFilter.addListener(
        SWT.Selection,
        e -> {
          if (headerDataColumn[0] >= 0) {
            removeFilterForColumn(headerDataColumn[0]);
          }
        });
  }

  /**
   * Data column under a header click, or -1 for the row-number column or a miss.
   *
   * <p>{@code x} is in {@link org.eclipse.swt.widgets.Control#toControl(int, int)} space. {@link
   * TableItem#getBounds(int)} is in that same space. On GTK both are bin-window coordinates, so a
   * horizontal scroll leaves the bounds where they are and moves the client-area origin instead. On
   * Cocoa both are {@code NSTableView} document coordinates. Subtracting {@link
   * ScrollBar#getSelection()} from those edges shifts the hit a second time on GTK and Cocoa. On
   * Windows the click is relative to the visible area, and the scrollbar position is device pixels
   * while the click and the cell bounds are in points.
   */
  private int findDataColumnAtX(int x) {
    if (table.getItemCount() > 0) {
      int fromBounds = findDataColumnFromItemBounds(x);
      if (fromBounds != Integer.MIN_VALUE) {
        return fromBounds;
      }
    }
    return findDataColumnAtXFromWidths(x);
  }

  /**
   * @return the data column, -1 when the click is not on a data column, or {@link
   *     Integer#MIN_VALUE} when no row has been measured yet
   */
  private int findDataColumnFromItemBounds(int x) {
    TableItem item = table.getItem(0);
    int[] order = getColumnOrderSafe();
    int[] columnIndexes = new int[order.length];
    int[] lefts = new int[order.length];
    int[] rights = new int[order.length];
    int count = 0;
    for (int tableIdx : order) {
      if (tableIdx < 0 || tableIdx >= table.getColumnCount()) {
        continue;
      }
      Rectangle bounds = item.getBounds(tableIdx);
      if (bounds == null) {
        continue;
      }
      columnIndexes[count] = tableIdx;
      lefts[count] = bounds.x;
      rights[count] = bounds.x + bounds.width;
      count++;
    }
    if (!hasPaintedColumn(lefts, rights, count)) {
      return Integer.MIN_VALUE;
    }
    return hitTestDataColumn(
        Arrays.copyOf(columnIndexes, count),
        Arrays.copyOf(lefts, count),
        Arrays.copyOf(rights, count),
        x);
  }

  /**
   * Width walk used only before a row has been measured. GTK and Cocoa already report the click in
   * content coordinates. Windows and Hop Web report it relative to the visible area ({@code
   * getClientArea().x == 0}), so the horizontal scroll is added there.
   */
  private int findDataColumnAtXFromWidths(int x) {
    int columnCount = table.getColumnCount();
    int[] widths = new int[columnCount];
    int contentWidth = 0;
    for (int i = 0; i < columnCount; i++) {
      TableColumn column = table.getColumn(i);
      int width = column == null || column.isDisposed() ? 0 : Math.max(column.getWidth(), 0);
      widths[i] = width;
      contentWidth += width;
    }
    int scroll = emptyGridScrollOffset(contentWidth);
    return hitTestDataColumnFromWidths(getColumnOrderSafe(), widths, x, scroll);
  }

  /** Points to add when the empty grid's click is relative to the visible area. */
  private int emptyGridScrollOffset(int contentWidth) {
    Rectangle client = table.getClientArea();
    int clientX = client == null ? 0 : client.x;
    ScrollBar bar = table.getHorizontalBar();
    if (bar == null || bar.isDisposed()) {
      return emptyGridScrollOffset(clientX, 0, 0, contentWidth);
    }
    return emptyGridScrollOffset(clientX, bar.getSelection(), bar.getMaximum(), contentWidth);
  }

  private static boolean hasPaintedColumn(int[] lefts, int[] rights, int count) {
    for (int i = 0; i < count; i++) {
      if (rights[i] > lefts[i]) {
        return true;
      }
    }
    return false;
  }

  /**
   * Column under {@code x}. {@code columnIndexes}, {@code lefts} and {@code rights} are parallel
   * and already in visual order, the order {@link #getColumnOrderSafe()} returns, along which the
   * edges increase. A column whose right edge is not past its left edge is hidden (width 0) and is
   * skipped. The hit region of a painted column runs up to the next painted column's left edge, so
   * the gap between them still counts. Index 0 is the row-number column and resolves to -1, as does
   * a click that misses every column.
   *
   * @param columnIndexes table column indexes in visual order
   * @param lefts left edges in that same order
   * @param rights right edges in that same order
   * @param x click position in the same coordinate space as the edges
   * @return the data column (table index minus one), or -1
   */
  static int hitTestDataColumn(int[] columnIndexes, int[] lefts, int[] rights, int x) {
    int previous = -1;
    for (int i = 0; i < columnIndexes.length; i++) {
      if (rights[i] <= lefts[i]) {
        continue;
      }
      if (previous >= 0 && x >= lefts[previous] && x < lefts[i]) {
        return dataColumnAt(columnIndexes[previous]);
      }
      previous = i;
    }
    if (previous >= 0 && x >= lefts[previous] && x < rights[previous]) {
      return dataColumnAt(columnIndexes[previous]);
    }
    return -1;
  }

  /**
   * Width walk for an empty grid. Columns are laid out from the content origin in {@code
   * columnOrder}, skipping width 0, and {@code scrollOffset} is added to {@code x} when the click
   * is relative to the visible area.
   *
   * @param columnOrder visual column order
   * @param widths width of each table column, indexed by creation order
   * @param x click position
   * @param scrollOffset points to add to {@code x}; 0 when the click is already in content
   *     coordinates
   * @return the data column, or -1
   */
  static int hitTestDataColumnFromWidths(int[] columnOrder, int[] widths, int x, int scrollOffset) {
    int[] columnIndexes = new int[columnOrder.length];
    int[] lefts = new int[columnOrder.length];
    int[] rights = new int[columnOrder.length];
    int position = 0;
    int count = 0;
    for (int tableIdx : columnOrder) {
      if (tableIdx < 0 || tableIdx >= widths.length) {
        continue;
      }
      int width = Math.max(widths[tableIdx], 0);
      columnIndexes[count] = tableIdx;
      lefts[count] = position;
      rights[count] = position + width;
      position += width;
      count++;
    }
    if (count == 0) {
      return -1;
    }
    return hitTestDataColumn(
        Arrays.copyOf(columnIndexes, count),
        Arrays.copyOf(lefts, count),
        Arrays.copyOf(rights, count),
        x + scrollOffset);
  }

  /**
   * Points to add to a click that is relative to the visible area, so it lines up with column
   * widths measured from the content origin.
   *
   * <p>GTK and Cocoa keep the click in content coordinates once the client-area origin has moved,
   * so the offset is zero whenever {@code clientAreaX} is not 0. Windows leaves the client area at
   * x 0 and reports the scrollbar in device pixels, converted with {@code selection * contentWidth
   * / maximum}. A maximum of 0 is not that device-pixel range: Hop Web (RAP) leaves the maximum at
   * 0 and stores the scroll in the selection, already in the same pixels as the column widths, so
   * the selection itself is the offset and the division is skipped.
   *
   * @param clientAreaX {@code Table.getClientArea().x}
   * @param selection horizontal {@link ScrollBar#getSelection()}
   * @param maximum horizontal {@link ScrollBar#getMaximum()}
   * @param contentWidth sum of the column widths, in points
   * @return the scroll in points, or 0 when it must not be applied
   */
  static int emptyGridScrollOffset(int clientAreaX, int selection, int maximum, int contentWidth) {
    if (clientAreaX != 0 || selection <= 0 || contentWidth <= 0) {
      return 0;
    }
    if (maximum <= 0) {
      return selection;
    }
    long offset = (long) selection * contentWidth / maximum;
    return offset > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) offset;
  }

  private static int dataColumnAt(int tableIndex) {
    return tableIndex == 0 ? -1 : tableIndex - 1;
  }

  public IRowMeta getRowWithoutValues() {
    IRowMeta f = new RowMeta();
    f.addValueMeta(new ValueMetaInteger("#"));
    for (ColumnInfo column : columns) {
      f.addValueMeta(new ValueMetaString(column.getName()));
    }
    return f;
  }

  public RowMetaAndData getRow(int nr) {
    TableItem ti = table.getItem(nr);
    IRowMeta rowMeta = getRowWithoutValues();
    Object[] rowData = new Object[rowMeta.size()];

    rowData[0] = (long) nr;
    for (int i = 1; i < rowMeta.size(); i++) {
      rowData[i] = ti.getText(i);
    }

    return new RowMetaAndData(rowMeta, rowData);
  }

  public int[] getSelectionIndices() {
    return table.getSelectionIndices();
  }

  public int getSelectionIndex() {
    return table.getSelectionIndex();
  }

  public void remove(int index) {
    table.remove(index);
    if (table.getItemCount() == 0) {
      new TableItem(table, SWT.NONE);
    }
  }

  public void remove(int[] index) {
    table.remove(index);
    if (table.getItemCount() == 0) {
      new TableItem(table, SWT.NONE);
    }
  }

  public String getItem(int rowNr, int colNr) {
    TableItem item = table.getItem(rowNr);
    if (item != null) {
      return item.getText(colNr);
    } else {
      return null;
    }
  }

  public TableItem add(String... string) {
    TableItem item = new TableItem(table, SWT.NONE);
    for (int i = 0; i < string.length && i + 1 < table.getColumnCount(); i++) {
      if (string[i] != null) {
        item.setText(i + 1, string[i]);
      }
    }
    return item;
  }

  public String[] getItem(int rowNr) {
    TableItem item = table.getItem(rowNr);
    if (item != null) {
      return getItemText(item);
    } else {
      return null;
    }
  }

  /**
   * Get all the strings from a certain column as an array
   *
   * @param colNr The column to return
   * @return the column values as a string array.
   */
  public String[] getItems(int colNr) {
    String[] retval = new String[table.getItemCount()];
    for (int i = 0; i < retval.length; i++) {
      TableItem item = table.getItem(i);
      retval[i] = getCellValue(item, colNr + 1);
    }
    return retval;
  }

  public void removeAll() {
    table.removeAll();
    if (table.getItemCount() == 0) {
      new TableItem(table, SWT.NONE);
    }
  }

  public int getItemCount() {
    return table.getItemCount();
  }

  public void setText(String text, int colNr, int rowNr) {
    TableItem item = table.getItem(rowNr);
    item.setText(colNr, text);
    clearNullColor(item, colNr, text);
  }

  /**
   * Replace cell values in one column for the given rows and record a single undo step.
   *
   * <p>{@code colNr} is the {@link TableItem} column index (1 = first {@link ColumnInfo}; 0 is the
   * leading row-number column).
   *
   * @param colNr table item column index
   * @param rowIndices absolute row indices into {@link #table}
   * @param newValues new cell values, same length as {@code rowIndices}
   */
  public void applyColumnValues(int colNr, int[] rowIndices, String[] newValues) {
    if (readonly || rowIndices == null || newValues == null || rowIndices.length == 0) {
      return;
    }
    if (rowIndices.length != newValues.length) {
      throw new IllegalArgumentException(
          "rowIndices and newValues must have the same length ("
              + rowIndices.length
              + " vs "
              + newValues.length
              + ")");
    }
    if (colNr < 1 || colNr >= table.getColumnCount()) {
      return;
    }

    applyAllChanges();

    int size = rowIndices.length;
    String[][] before = new String[size][];
    String[][] after = new String[size][];
    int[] index = new int[size];

    for (int i = 0; i < size; i++) {
      int rowNr = rowIndices[i];
      if (rowNr < 0 || rowNr >= table.getItemCount()) {
        continue;
      }
      TableItem item = table.getItem(rowNr);
      index[i] = rowNr;
      before[i] = getItemText(item);
      item.setText(colNr, Const.NVL(newValues[i], ""));
      clearNullColor(item, colNr, newValues[i]);
      after[i] = getItemText(item);
    }

    if (undoEnabled) {
      ChangeAction ta = new ChangeAction();
      ta.setChanged(before, after, index);
      addUndo(ta);
    }
    setModified();
  }

  /**
   * @param sortable the sortable to set
   */
  public void setSortable(boolean sortable) {
    this.sortable = sortable;

    if (!sortable) {
      table.setSortColumn(null);
    } else {
      table.setSortColumn(table.getColumn(sortField));
    }
  }

  public void setFocusOnFirstEditableField() {
    // Look for the first field that can be edited...
    int rowNr = 0;

    boolean gotOne = false;
    for (int colNr = 0; colNr < columns.length && !gotOne; colNr++) {
      if (!columns[colNr].isReadOnly()) {
        // edit this one...
        gotOne = true;
        activeTableItem = table.getItem(rowNr);
        activeTableColumn = colNr + 1;
        edit(rowNr, colNr + 1);
      }
    }
  }

  @Override
  public void dispose() {
    safelyDisposeControl(text);
    safelyDisposeControl(comboVar);
    safelyDisposeControl(combo);
    super.dispose();
  }

  public interface ITableViewModifyListener {
    void moveRow(int position1, int position2);

    void insertRow(int rowIndex);

    void cellFocusLost(int rowIndex);

    void delete(int[] items);
  }

  @Setter @Getter
  private ITableViewModifyListener tableViewModifyListener =
      new ITableViewModifyListener() {
        @Override
        public void moveRow(int position1, int position2) {
          // Disable listener
        }

        @Override
        public void insertRow(int rowIndex) {
          // Disable listener
        }

        @Override
        public void cellFocusLost(int rowIndex) {
          // Disable listener
        }

        @Override
        public void delete(int[] items) {
          // Disable listener
        }
      };

  public void applyOSXChanges() {
    if (text != null && !text.isDisposed() && lsFocusText != null) {
      lsFocusText.focusLost(null);
    }
  }

  /**
   * @return the lsContent
   */
  public ModifyListener getContentListener() {
    return lsContent;
  }

  /**
   * @param lsContent the lsContent to set
   */
  public void setContentListener(ModifyListener lsContent) {
    this.lsContent = lsContent;
  }

  /**
   * Returns copy of columns array in order to prevent unintented modifications.
   *
   * @return columns array
   */
  public ColumnInfo[] getColumns() {
    return Arrays.copyOf(columns, columns.length);
  }

  public boolean hasIndexColumn() {
    return this.addIndexColumn;
  }
}
