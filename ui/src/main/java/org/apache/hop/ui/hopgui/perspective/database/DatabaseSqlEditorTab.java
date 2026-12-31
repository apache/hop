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

package org.apache.hop.ui.hopgui.perspective.database;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.io.IOUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.ExecutedStatement;
import org.apache.hop.core.database.SqlQueryClassifier;
import org.apache.hop.core.database.SqlScriptStatement;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElementFilter;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.FormDataBuilder;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.widget.editor.IContentEditorWidget;
import org.apache.hop.ui.hopgui.ContentEditorFacade;
import org.apache.hop.ui.hopgui.context.IGuiContextHandler;
import org.apache.hop.ui.hopgui.file.IHopFileType;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.shared.FileChangeGuard;
import org.apache.hop.ui.hopgui.perspective.database.config.DatabasePerspectiveConfig;
import org.apache.hop.ui.hopgui.perspective.database.config.DatabasePerspectiveConfigSingleton;
import org.apache.hop.ui.hopgui.shared.SashFormMemory;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.graphics.Font;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Listener;

/** One SQL editor tab: editor, Run, hideable results sash. */
@GuiPlugin
public class DatabaseSqlEditorTab implements IHopFileTypeHandler {

  public static final Class<?> PKG = DatabasePerspective.class;

  public static final String TOOLBAR_ITEM_RUN = "ContentEditor-Toolbar-05000-run";
  public static final String TOOLBAR_ITEM_RUN_ALL = "ContentEditor-Toolbar-05010-run-all";

  static final String DATA_SQL_TAB = DatabaseSqlEditorTab.class.getName();

  public static final int DEFAULT_ROW_LIMIT = DatabasePerspectiveConfig.DEFAULT_QUERY_ROW_LIMIT;

  private static final DatabaseSqlFileType FILE_TYPE = new DatabaseSqlFileType();

  private final IDatabaseWorkbenchHost host;
  private final DatabaseWorkbench workbench;
  @Getter @Setter private DatabaseMeta databaseMeta;
  @Getter private final Composite control;
  @Getter private CTabItem tabItem;

  private final IContentEditorWidget editor;
  private final SashForm sash;
  private final DatabaseResultsPanel resultsPanel;

  private String filename;
  private String name;
  private boolean changed;

  private final FileChangeGuard fileGuard = new FileChangeGuard();

  /**
   * Editor text last considered clean (loaded, saved, or restored). Modify events that do not
   * change this value are ignored so session restore and {@code setTextSuppressModify} cannot mark
   * the tab dirty.
   */
  private String cleanText = "";

  /** True while Ctrl/Cmd+Enter is being handled so Traverse and KeyDown cannot both run SQL. */
  private boolean executeShortcutArmed;

  public DatabaseSqlEditorTab(
      Composite parent,
      IDatabaseWorkbenchHost host,
      DatabaseWorkbench workbench,
      DatabaseMeta databaseMeta) {
    this.host = host;
    this.workbench = workbench;
    this.databaseMeta = Objects.requireNonNull(databaseMeta, "databaseMeta");
    this.name = untitledName();

    control = new Composite(parent, SWT.NONE);
    control.setLayout(new FormLayout());
    PropsUi.setLook(control);

    sash = new SashForm(control, SWT.VERTICAL);
    sash.setLayoutData(new FormDataBuilder().fullSize().result());

    Composite editorArea = new Composite(sash, SWT.NONE);
    editorArea.setLayout(new FormLayout());
    PropsUi.setLook(editorArea);

    editor = ContentEditorFacade.createContentEditor(editorArea, "sql");
    editor.addModifyListener(e -> onEditorModified());
    editor.getControl().setData(DATA_SQL_TAB, this);
    editor
        .getControl()
        .setData(IContentEditorWidget.DATA_EXECUTE_ACTION, (Runnable) this::executeSql);
    control.setData(DATA_SQL_TAB, this);
    control.setData(IContentEditorWidget.DATA_EXECUTE_ACTION, (Runnable) this::executeSql);
    installExecuteShortcut();

    resultsPanel = new DatabaseResultsPanel(sash, host.getVariables(), this::hideResults);
    sash.setWeights(70, 30);
    SashFormMemory.persist(sash, "database-sql-editor-sash", 70, 30);
    hideResults();
  }

  public void setTabItem(CTabItem tabItem) {
    this.tabItem = tabItem;
    refreshTabPresentation();
  }

  public void setInitialText(String sql) {
    editor.setTextSuppressModify(Const.NVL(sql, ""));
    markClean();
  }

  /**
   * Caret offset on the last line of generated SQL. Trailing line breaks are skipped so the caret
   * sits on the last statement, not on a blank line under it.
   */
  static int generatedSqlCaretOffset(String sql) {
    String text = Const.NVL(sql, "");
    int end = text.length();
    while (end > 0) {
      char c = text.charAt(end - 1);
      if (c != '\n' && c != '\r') {
        break;
      }
      end--;
    }
    return end;
  }

  /**
   * Focus the editor and put the caret on the last line. Generated SQL must not leave the caret in
   * the tree filter, which is the first text control in the workbench.
   */
  public void focusEndOfScript() {
    if (editor == null || editor.isDisposed()) {
      return;
    }
    editor.setCaretPosition(generatedSqlCaretOffset(editor.getText()));
    editor.setFocus();
  }

  public String getSqlText() {
    return editor.getText();
  }

  private String untitledName() {
    return BaseMessages.getString(
        PKG, "DatabasePerspective.SqlTab.Untitled", Const.NVL(databaseMeta.getName(), ""));
  }

  @GuiToolbarElement(
      root = IContentEditorWidget.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_RUN,
      toolTip = "i18n::DatabasePerspective.SqlTab.Run.Tooltip",
      image = "ui/images/run.svg",
      separator = true)
  public static void runFromEditor(IContentEditorWidget editor) {
    DatabaseSqlEditorTab tab = fromEditor(editor);
    if (tab != null) {
      tab.executeSql();
    }
  }

  @GuiToolbarElement(
      root = IContentEditorWidget.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_RUN_ALL,
      toolTip = "i18n::DatabasePerspective.SqlTab.RunAll.Tooltip",
      image = "ui/images/run-all.svg")
  public static void runAllFromEditor(IContentEditorWidget editor) {
    DatabaseSqlEditorTab tab = fromEditor(editor);
    if (tab != null) {
      tab.executeAllSql();
    }
  }

  @GuiToolbarElementFilter(parentId = IContentEditorWidget.GUI_PLUGIN_TOOLBAR_PARENT_ID)
  public static boolean showRunOnDatabaseSqlEditor(String itemId, Object guiPluginInstance) {
    if (!TOOLBAR_ITEM_RUN.equals(itemId) && !TOOLBAR_ITEM_RUN_ALL.equals(itemId)) {
      return true;
    }
    if (!(guiPluginInstance instanceof IContentEditorWidget editor)) {
      return false;
    }
    return fromEditor(editor) != null || isInDatabaseWorkbench(editor);
  }

  /**
   * Listen for Ctrl+Enter / Cmd+Enter ({@link #executeSql()}) and Ctrl+Shift+Enter /
   * Cmd+Shift+Enter ({@link #executeAllSql()}) on the editor widget tree.
   *
   * <p>SWT does not bubble keys, so the listener has to sit on the focused control (desktop {@code
   * StyledText}, RAP fallback {@code Text}), not on this tab composite. On GTK, {@code StyledText}
   * marks Ctrl+Return as {@link SWT#TRAVERSE_RETURN} with {@code doit=true}; {@code
   * Control.translateTraversal} then consumes the key as the shell default button and never sends
   * {@link SWT#KeyDown}. Cancelling that traverse is what lets the shortcut fire.
   *
   * <p>Hop Web's Monaco editor does not go through SWT keys; it notifies {@code executeRequested}
   * which looks up {@link IContentEditorWidget#DATA_EXECUTE_ACTION}.
   */
  private void installExecuteShortcut() {
    Listener listener = this::handleExecuteShortcut;
    Deque<Control> stack = new ArrayDeque<>();
    stack.push(editor.getControl());
    while (!stack.isEmpty()) {
      Control current = stack.pop();
      if (current.isDisposed()) {
        continue;
      }
      current.addListener(SWT.Traverse, listener);
      current.addListener(SWT.KeyDown, listener);
      current.addListener(SWT.Verify, listener);
      if (current instanceof Composite composite) {
        for (Control child : composite.getChildren()) {
          stack.push(child);
        }
      }
    }

    // Display filters run before StyledText.handleKeyDown, so we can mark the newline to eat
    // before it is inserted. Widget KeyDown listeners are too late.
    Display display = control.getDisplay();
    Listener eatFilter =
        event -> {
          if (!(event.widget instanceof Control focused) || !isInThisEditor(focused)) {
            return;
          }
          if (IContentEditorWidget.isExecuteKey(event.stateMask, event.keyCode, event.character)) {
            armEatExecuteNewline();
          }
        };
    display.addFilter(SWT.KeyDown, eatFilter);
    control.addDisposeListener(
        e -> {
          if (!display.isDisposed()) {
            display.removeFilter(SWT.KeyDown, eatFilter);
          }
        });
  }

  /**
   * SWT listener for Ctrl/Cmd+Enter. Called from {@link SWT#Traverse} (GTK), {@link SWT#KeyDown}
   * (Windows/macOS, and GTK after traverse is cancelled), and {@link SWT#Verify} (reject the
   * newline StyledText always inserts for Return).
   */
  private void handleExecuteShortcut(Event event) {
    if (event.type == SWT.Verify) {
      if (IContentEditorWidget.isLineDelimiterText(event.text)
          && (executeShortcutArmed
              || IContentEditorWidget.eatExecuteNewlineArmed(editor.getControl()))) {
        event.doit = false;
      }
      return;
    }
    boolean runAll =
        event.type == SWT.Traverse
            ? IContentEditorWidget.isExecuteAllTraverse(event.detail, event.stateMask)
            : IContentEditorWidget.isExecuteAllKey(event.stateMask, event.keyCode, event.character);
    boolean runCurrent =
        !runAll
            && (event.type == SWT.Traverse
                ? IContentEditorWidget.isExecuteTraverse(event.detail, event.stateMask)
                : IContentEditorWidget.isExecuteKey(
                    event.stateMask, event.keyCode, event.character));
    if (!runAll && !runCurrent) {
      return;
    }
    event.doit = false;
    if (event.type == SWT.Traverse) {
      event.detail = SWT.TRAVERSE_NONE;
    }
    armEatExecuteNewline();
    if (executeShortcutArmed) {
      return;
    }
    executeShortcutArmed = true;
    try {
      if (runAll) {
        executeAllSql();
      } else {
        executeSql();
      }
    } finally {
      Display display = host.getDisplay();
      if (display != null && !display.isDisposed()) {
        display.asyncExec(this::disarmExecuteShortcut);
      } else {
        disarmExecuteShortcut();
      }
    }
  }

  private void armEatExecuteNewline() {
    Control editorControl = editor.getControl();
    if (editorControl != null && !editorControl.isDisposed()) {
      editorControl.setData(IContentEditorWidget.DATA_EAT_EXECUTE_NEWLINE, Boolean.TRUE);
    }
  }

  private void disarmExecuteShortcut() {
    executeShortcutArmed = false;
    Control editorControl = editor.getControl();
    if (editorControl != null && !editorControl.isDisposed()) {
      editorControl.setData(IContentEditorWidget.DATA_EAT_EXECUTE_NEWLINE, null);
    }
  }

  private boolean isInThisEditor(Control focused) {
    Control editorControl = editor.getControl();
    Control current = focused;
    while (current != null && !current.isDisposed()) {
      if (current == editorControl || current == control) {
        return true;
      }
      current = current.getParent();
    }
    return false;
  }

  public static DatabaseSqlEditorTab fromEditor(IContentEditorWidget editor) {
    if (editor == null || editor.isDisposed()) {
      return null;
    }
    Control current = editor.getControl();
    while (current != null && !current.isDisposed()) {
      Object data = current.getData(DATA_SQL_TAB);
      if (data instanceof DatabaseSqlEditorTab tab) {
        return tab;
      }
      current = current.getParent();
    }
    return null;
  }

  private static boolean isInDatabaseWorkbench(IContentEditorWidget editor) {
    Control current = editor.getControl();
    while (current != null && !current.isDisposed()) {
      if (current instanceof DatabaseWorkbench) {
        return true;
      }
      current = current.getParent();
    }
    return false;
  }

  public void executeSql() {
    String text = editor.getText();
    String selection = editor.getSelectionText();
    int caret = editor.getCaretPosition();
    SqlExecuteRange.Range range = SqlExecuteRange.rangeToExecute(text, selection, caret);
    boolean wholeRange = selection != null && !selection.isBlank();
    executeScript(range, wholeRange ? SqlExecuteRange.ALL_STATEMENTS : caret);
  }

  /** Run every statement in the editor, ignoring caret and selection. */
  public void executeAllSql() {
    String text = editor.getText();
    executeScript(
        new SqlExecuteRange.Range(Const.NVL(text, ""), 0, text == null ? 0 : text.length()),
        SqlExecuteRange.ALL_STATEMENTS);
  }

  private void executeScript(SqlExecuteRange.Range range, int caretInEditor) {
    if (range == null || range.isBlank()) {
      return;
    }
    DatabaseMeta freshMeta = workbench.reloadConnectionMeta(databaseMeta.getName());
    if (freshMeta == null) {
      new ErrorDialog(
          host.getShell(),
          BaseMessages.getString(PKG, "DatabasePerspective.Error.Title"),
          BaseMessages.getString(
              PKG, "DatabasePerspective.Error.ConnectionNotFound", databaseMeta.getName()),
          new HopException(
              BaseMessages.getString(
                  PKG, "DatabasePerspective.Error.ConnectionNotFound", databaseMeta.getName())));
      return;
    }
    this.databaseMeta = freshMeta;
    workbench.ensureConnectedForExecute(databaseMeta, () -> runSqlStatements(range, caretInEditor));
  }

  private void runSqlStatements(SqlExecuteRange.Range range, int caretInEditor) {
    List<SqlScriptStatement> parsed =
        databaseMeta.getIDatabase().getSqlScriptStatements(range.script() + Const.CR);
    List<SqlScriptStatement> statements =
        SqlExecuteRange.statementsToExecute(range, parsed, caretInEditor);
    if (statements.isEmpty()) {
      return;
    }
    highlightExecutedSql(range, statements);

    String description =
        BaseMessages.getString(
            PKG, "DatabasePerspective.Operation.ExecuteSql", databaseMeta.getName());
    workbench.runOperation(
        description,
        databaseMeta.getName(),
        operation -> {
          int timeout = queryTimeoutSeconds();
          int rowLimit = queryRowLimit();
          StringBuilder messages = new StringBuilder();
          List<DatabaseResultsPanel.QueryResult> queryResults = new ArrayList<>();
          try (Database db =
              new Database(host.getLoggingObject(), host.getVariables(), databaseMeta)) {
            operation.attachDatabase(db);
            if (timeout > 0) {
              db.setStatementQueryTimeoutSeconds(timeout);
            }
            db.setQueryLimit(rowLimit);
            db.connect();
            int nr = 0;
            // One row more than the limit tells a result that fills the limit exactly apart from
            // one that was cut off.
            int readLimit = rowLimit > 0 && rowLimit < Integer.MAX_VALUE ? rowLimit + 1 : rowLimit;
            boolean stopped = false;
            for (SqlScriptStatement sql : statements) {
              if (operation.isCancelled()) {
                messages
                    .append(BaseMessages.getString(PKG, "DatabasePerspective.SqlTab.Cancelled"))
                    .append(Const.CR);
                stopped = true;
                break;
              }
              nr++;
              if (sql.isQuery()) {
                List<Object[]> rows = db.getRows(sql.getStatement(), readLimit);
                if (rows == null) {
                  rows = List.of();
                }
                IRowMeta rowMeta = db.getReturnRowMeta();
                addQueryResult(nr, rowMeta, rows, rowLimit, queryResults, messages);
              } else {
                // Not every statement that returns rows starts with SELECT: PRAGMA, CALL,
                // INSERT ... RETURNING, ... Show what comes back instead of discarding it.
                ExecutedStatement executed = db.executeStatement(sql.getStatement(), readLimit);
                if (executed.hasRows()) {
                  addQueryResult(
                      nr, executed.rowMeta(), executed.rows(), rowLimit, queryResults, messages);
                } else {
                  messages
                      .append(executedMessage(sql.getStatement(), executed.updateCount()))
                      .append(Const.CR);
                }
              }
            }
            if (!stopped) {
              // A driver that cannot interrupt a statement runs it to the end and commits it.
              operation.markRanToEnd();
            }
          } catch (Exception e) {
            // A bad statement is a result, not a GUI failure. Rethrowing it makes runOperation log
            // the stack, and on Hop Web that takes the session down (issue #9136).
            if (!messages.isEmpty() && messages.charAt(messages.length() - 1) != '\n') {
              messages.append(Const.CR);
            }
            String failure = sqlFailureText(e);
            messages
                .append(BaseMessages.getString(PKG, "DatabasePerspective.SqlTab.Failed"))
                .append(": ")
                .append(Const.NVL(e.getMessage(), failure));
            operation.fail(failure);
            LogChannel.UI.logError(description + ": " + failure);
          } finally {
            String messageText = messages.toString();
            host.asyncExec(
                () -> {
                  if (control.isDisposed() || resultsPanel.isDisposed() || sash.isDisposed()) {
                    return;
                  }
                  resultsPanel.show(queryResults, messageText);
                  showResults();
                });
          }
        });
  }

  private void highlightExecutedSql(
      SqlExecuteRange.Range range, List<SqlScriptStatement> statements) {
    if (!DatabasePerspectiveConfigSingleton.getConfig().isSelectExecutedSql()) {
      return;
    }
    int[] offsets = SqlExecuteRange.editorOffsets(range, statements);
    if (offsets == null || editor.isDisposed()) {
      return;
    }
    editor.setSelection(offsets[0], offsets[1]);
  }

  static int queryRowLimit() {
    return DatabasePerspectiveConfigSingleton.getConfig().resolvedQueryRowLimit();
  }

  /**
   * One line for the operations status and the log. The results panel keeps {@code
   * Throwable#getMessage()}, which includes the SQL. The root cause is the database text ({@code
   * ERROR: relation "..." does not exist}); the first line of that is enough outside the panel.
   */
  static String sqlFailureText(Throwable error) {
    if (error == null) {
      return "";
    }
    Throwable root = error;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    String message = root.getMessage();
    if (Utils.isEmpty(message)) {
      message = error.getMessage();
    }
    if (Utils.isEmpty(message)) {
      return root.toString();
    }
    int newline = message.indexOf('\n');
    if (newline >= 0) {
      message = message.substring(0, newline);
    }
    int cr = message.indexOf('\r');
    if (cr >= 0) {
      message = message.substring(0, cr);
    }
    return message.trim();
  }

  /**
   * Display shutdown and a closed editor both surface as one of these. They are not defects to log
   * again while the session is already going away.
   */
  static boolean isShutdownRace(Throwable error) {
    Throwable current = error;
    while (current != null) {
      String message = current.getMessage();
      if (message != null
          && (message.contains("Widget is disposed")
              || message.contains("Already disposed")
              || message.contains("Device is disposed"))) {
        return true;
      }
      if (current.getCause() == current) {
        break;
      }
      current = current.getCause();
    }
    return false;
  }

  static void addQueryResult(
      int statementNr,
      IRowMeta rowMeta,
      List<Object[]> rows,
      int rowLimit,
      List<DatabaseResultsPanel.QueryResult> queryResults,
      StringBuilder messages) {
    boolean capped = rowLimit > 0 && rows.size() > rowLimit;
    List<Object[]> shown = capped ? rows.subList(0, rowLimit) : rows;
    queryResults.add(new DatabaseResultsPanel.QueryResult(statementNr, rowMeta, shown));
    messages
        .append(queryResultMessage(statementNr, shown.size(), rowLimit, capped))
        .append(Const.CR);
  }

  /**
   * @param statement the statement as written
   * @param updateCount the JDBC update count, negative when there is none
   * @return {@code OK: <statement>}, with the number of rows affected for DML. The count of other
   *     statements is not shown: some drivers repeat the count of the previous statement.
   */
  static String executedMessage(String statement, int updateCount) {
    String text = statement.trim();
    if (updateCount >= 0 && SqlQueryClassifier.isRowChange(statement)) {
      return BaseMessages.getString(
          PKG, "DatabasePerspective.SqlTab.ExecutedRows", text, Integer.toString(updateCount));
    }
    return BaseMessages.getString(PKG, "DatabasePerspective.SqlTab.Executed", text);
  }

  /**
   * @param statementNr the number of the statement in the script
   * @param rowCount the number of rows shown
   * @param rowLimit the perspective's row limit
   * @param capped {@code true} when the result had more rows than the limit
   */
  static String queryResultMessage(int statementNr, int rowCount, int rowLimit, boolean capped) {
    if (capped) {
      return BaseMessages.getString(
          PKG,
          "DatabasePerspective.SqlTab.QueryRowsLimited",
          Integer.toString(statementNr),
          Integer.toString(rowCount),
          Integer.toString(rowLimit));
    }
    return BaseMessages.getString(
        PKG,
        "DatabasePerspective.SqlTab.QueryRows",
        Integer.toString(statementNr),
        Integer.toString(rowCount));
  }

  private int queryTimeoutSeconds() {
    IVariables variables = host.getVariables();
    String raw =
        variables.getVariable(
            Const.HOP_QUERY_PREVIEW_TIMEOUT,
            EnvUtil.getSystemProperty(Const.HOP_QUERY_PREVIEW_TIMEOUT, "0"));
    return Math.max(0, Const.toInt(variables.resolve(raw), 0));
  }

  private void showResults() {
    sash.setMaximizedControl(null);
    SashFormMemory.restore(sash, "database-sql-editor-sash", 70, 30);
  }

  private void hideResults() {
    sash.setMaximizedControl(sash.getChildren()[0]);
  }

  private void refreshTabPresentation() {
    if (tabItem == null || tabItem.isDisposed()) {
      return;
    }
    GuiResource resources = GuiResource.getInstance();
    if (resources.isDisposed()) {
      return;
    }
    tabItem.setText(Const.NVL(getName(), ""));
    Image image = resources.getImageFile();
    if (image != null && !image.isDisposed()) {
      tabItem.setImage(image);
    }
    Font font = tabItem.getParent() == null ? null : tabItem.getParent().getFont();
    if (changed) {
      Font bold = resources.getFontBold();
      if (bold != null && !bold.isDisposed()) {
        font = bold;
      }
    }
    if (font != null && !font.isDisposed()) {
      tabItem.setFont(font);
    }
  }

  public void setChanged() {
    if (!changed) {
      changed = true;
      refreshTabPresentation();
    }
  }

  public void clearChanged() {
    if (changed) {
      changed = false;
      refreshTabPresentation();
    }
  }

  /**
   * Treat the current editor buffer as the saved/restored baseline so later close does not ask to
   * save unless the user edits it.
   */
  public void markClean() {
    if (editor != null && !editor.isDisposed()) {
      cleanText = Const.NVL(editor.getText(), "");
    }
    clearChanged();
  }

  void onEditorModified() {
    if (workbench.restoringSqlTabs) {
      return;
    }
    if (!isModifiedFromClean(editor.getText(), cleanText)) {
      return;
    }
    setChanged();
    host.updateGui(this);
    workbench.schedulePersistSqlTabs();
  }

  static boolean isModifiedFromClean(String editorText, String baseline) {
    return !Objects.equals(Const.NVL(editorText, ""), Const.NVL(baseline, ""));
  }

  @Override
  public Object getSubject() {
    return this;
  }

  @Override
  public String getName() {
    if (!Utils.isEmpty(filename)) {
      try {
        return HopVfs.getFileObject(filename, getVariables()).getName().getBaseName();
      } catch (Exception e) {
        return name;
      }
    }
    return name;
  }

  @Override
  public void setName(String name) {
    this.name = name;
    refreshTabPresentation();
  }

  @Override
  public IHopFileType getFileType() {
    return FILE_TYPE;
  }

  @Override
  public String getFilename() {
    return filename;
  }

  @Override
  public void setFilename(String filename) {
    this.filename = filename;
    refreshTabPresentation();
  }

  @Override
  public void save() throws HopException {
    if (Utils.isEmpty(filename)) {
      throw new HopException("No filename set");
    }
    if (!fileGuard.confirmSave(host.getShell(), filename, getVariables())) {
      return;
    }
    try {
      try (OutputStream outputStream = HopVfs.getOutputStream(filename, false, getVariables())) {
        outputStream.write(editor.getText().getBytes(StandardCharsets.UTF_8));
        outputStream.flush();
      }
      fileGuard.remember(filename, getVariables());
      markClean();
      host.updateGui(this);
      workbench.refreshTab(this);
      workbench.schedulePersistSqlTabs();
    } catch (Exception e) {
      throw new HopException("Unable to save file '" + filename + "'", e);
    }
  }

  @Override
  public void saveAs(String newFilename) throws HopException {
    try {
      if (!newFilename.toLowerCase().endsWith(FILE_TYPE.getDefaultFileExtension())) {
        newFilename = newFilename + FILE_TYPE.getDefaultFileExtension();
      }
      FileObject fileObject = HopVfs.getFileObject(newFilename, getVariables());
      if (!HopVfs.startsWithScheme(newFilename, getVariables()) && !newFilename.contains("://")) {
        newFilename = HopVfs.normalize(newFilename);
        fileObject = HopVfs.getFileObject(newFilename, getVariables());
      } else {
        newFilename = fileObject.getName().getURI();
      }
      if (fileObject.exists()) {
        MessageBox box = new MessageBox(host.getShell(), SWT.YES | SWT.NO | SWT.ICON_QUESTION);
        box.setText(BaseMessages.getString(PKG, "DatabasePerspective.Save.Overwrite.Title"));
        box.setMessage(
            BaseMessages.getString(PKG, "DatabasePerspective.Save.Overwrite.Message", newFilename));
        if ((box.open() & SWT.YES) == 0) {
          return;
        }
      }
      setFilename(newFilename);
      // Replacing what is in that file is what was asked for
      fileGuard.remember(newFilename, getVariables());
      save();
      host.getHopGui().fileRefreshDelegate.register(newFilename, this);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Error validating file existence for '" + newFilename + "'", e);
    }
  }

  public void loadFromVfs() throws HopException {
    if (Utils.isEmpty(filename)) {
      return;
    }
    try {
      FileObject file = HopVfs.getFileObject(filename, getVariables());
      if (!file.exists()) {
        throw new HopException("File '" + filename + "' doesn't exist");
      }
      try (InputStream inputStream = HopVfs.getInputStream(file)) {
        String contents = IOUtils.toString(inputStream, StandardCharsets.UTF_8);
        editor.setTextSuppressModify(Const.NVL(contents, ""));
      }
      fileGuard.remember(filename, getVariables());
      markClean();
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("I/O exception while reading '" + filename + "'", e);
    }
  }

  public void applyBuffer(String text, boolean markDirty) {
    fileGuard.remember(filename, getVariables());
    editor.setTextSuppressModify(Const.NVL(text, ""));
    cleanText = Const.NVL(editor.getText(), "");
    if (markDirty) {
      setChanged();
    } else {
      clearChanged();
    }
  }

  /** Tells whether something else changed the file of this tab since it was read or written. */
  FileChangeGuard getFileGuard() {
    return fileGuard;
  }

  @Override
  public void reload() {
    if (Utils.isEmpty(filename) || changed) {
      return;
    }
    try {
      loadFromVfs();
      host.updateGui(this);
    } catch (Exception e) {
      LogChannel.UI.logError("Unable to reload SQL file '" + filename + "'", e);
    }
  }

  @Override
  public void start() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void stop() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void pause() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void resume() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void preview() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void debug() {
    // A SQL editor tab has nothing to run
  }

  @Override
  public void redraw() {
    // The SQL editor repaints itself
  }

  @Override
  public void updateGui() {
    host.getDisplay().asyncExec(() -> host.updateGui(this));
  }

  @Override
  public void selectAll() {
    editor.selectAll();
  }

  @Override
  public void unselectAll() {
    editor.unselectAll();
  }

  @Override
  public void copySelectedToClipboard() {
    editor.copy();
  }

  @Override
  public void cutSelectedToClipboard() {
    editor.cut();
  }

  @Override
  public void deleteSelected() {
    // The SQL text widget handles Delete itself
  }

  @Override
  public void pasteFromClipboard() {
    editor.paste();
  }

  @Override
  public boolean isCloseable() {
    try {
      if (!changed) {
        return true;
      }
      MessageBox messageDialog =
          new MessageBox(host.getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO | SWT.CANCEL);
      messageDialog.setText(BaseMessages.getString(PKG, "DatabasePerspective.Save.Ask.Title"));
      messageDialog.setMessage(
          BaseMessages.getString(PKG, "DatabasePerspective.Save.Ask.Message", getName()));
      int answer = messageDialog.open();
      if ((answer & SWT.YES) != 0) {
        if (Utils.isEmpty(filename)) {
          String newFilename =
              BaseDialog.presentFileDialog(
                  true,
                  host.getShell(),
                  FILE_TYPE.getFilterExtensions(),
                  FILE_TYPE.getFilterNames(),
                  true);
          if (newFilename == null) {
            return false;
          }
          saveAs(getVariables().resolve(newFilename));
          return !changed;
        }
        save();
        return !changed;
      }
      return (answer & SWT.NO) != 0;
    } catch (Exception e) {
      new ErrorDialog(
          host.getShell(),
          BaseMessages.getString(PKG, "DatabasePerspective.Error.Title"),
          BaseMessages.getString(PKG, "DatabasePerspective.Save.Error.Message", getName()),
          e);
      return false;
    }
  }

  @Override
  public void close() {
    workbench.remove(this);
  }

  public boolean requestClose() {
    return workbench.remove(this);
  }

  @Override
  public boolean hasChanged() {
    return changed;
  }

  @Override
  public void undo() {
    editor.undo();
  }

  @Override
  public void redo() {
    editor.redo();
  }

  @Override
  public Map<String, Object> getStateProperties() {
    return new HashMap<>();
  }

  @Override
  public void applyStateProperties(Map<String, Object> stateProperties) {
    // A SQL editor tab keeps no state properties
  }

  @Override
  public List<IGuiContextHandler> getContextHandlers() {
    return List.of();
  }

  @Override
  public IVariables getVariables() {
    return host.getVariables();
  }

  public boolean isSameFile(String otherFilename) {
    return !Utils.isEmpty(filename) && Objects.equals(filename, otherFilename);
  }
}
