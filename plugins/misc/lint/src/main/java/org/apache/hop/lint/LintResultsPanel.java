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
package org.apache.hop.lint;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Props;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.events.SelectionAdapter;
import org.eclipse.swt.events.SelectionEvent;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeColumn;
import org.eclipse.swt.widgets.TreeItem;

/** Panel displaying lint results in the Hop GUI */
@GuiPlugin(description = "Lint results window")
public class LintResultsPanel extends Composite implements LintResultsManager.LintResultsListener {

  private static final Class<?> PKG = LintResultsPanel.class; // for i18n purposes

  private static final ILogChannel log = LogChannel.GENERAL;

  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID = "LintResultsPanel-Toolbar";
  public static final String TOOLBAR_ITEM_COPY_TEXT = "LintResultsPanel-Toolbar-10000-CopyText";
  public static final String TOOLBAR_ITEM_COPY_JSON = "LintResultsPanel-Toolbar-10010-CopyJson";

  /** How long the status line says the findings were copied before it shows the totals again. */
  private static final int COPIED_MESSAGE_MILLIS = 3000;

  /** Puts the totals back on the status line after a copy, until it has run. */
  private Runnable restoreStatus;

  private final LintResultsManager resultsManager;

  /**
   * Kept from the start: results arrive on lint threads, and asking a panel that has just been
   * disposed for its display throws.
   */
  private final Display display;

  @Getter(AccessLevel.PACKAGE)
  private GuiToolbarWidgets toolBarWidgets;

  @Getter(AccessLevel.PACKAGE)
  private Label statusLabel;

  private Tree resultsTree;
  private LintResultGrouping.SortKey sortKey = LintResultGrouping.SortKey.FILE;
  private boolean sortAscending = true;
  private Text detailsText;

  /** The totals the status line shows, put back after it briefly said the findings were copied. */
  private String statusText = "";

  private String fileFilter;
  private String folderFilter;

  public LintResultsPanel(Composite parent, int style) {
    super(parent, style);
    this.display = parent.getDisplay();

    this.resultsManager = LintResultsManager.getInstance();
    this.resultsManager.addListener(this);
    // A dispose listener, not an override of dispose(): closing the window disposes the panel
    // without calling its dispose().
    addDisposeListener(e -> resultsManager.removeListener(this));

    createContents();
    refreshResults();
  }

  public void setFileFilter(String filePath) {
    this.fileFilter = filePath != null ? LintPathUtils.normalizePath(filePath) : null;
    this.folderFilter = null;
    refreshResults();
    updateShellTitle();
  }

  /**
   * Show the findings for everything under a folder.
   *
   * <p>Distinct from the file filter, which looks a single file up by path: a folder matches every
   * result beneath it, which is what a "lint this folder" run wants to show.
   *
   * @param folderPath the folder that was linted
   */
  public void setFolderFilter(String folderPath) {
    this.folderFilter = folderPath != null ? LintPathUtils.normalizePath(folderPath) : null;
    this.fileFilter = null;
    refreshResults();
    updateShellTitle();
  }

  private void updateShellTitle() {
    Shell shell = getShell();
    if (shell == null || shell.isDisposed()) {
      return;
    }
    if (folderFilter != null) {
      shell.setText(
          BaseMessages.getString(
              PKG, "LintResultsPanel.Shell.TitleForFolder", new File(folderFilter).getName()));
      return;
    }
    if (fileFilter != null) {
      shell.setText(
          BaseMessages.getString(
              PKG,
              "LintResultsPanel.Title.ForFile",
              LintEditorGraphHelper.displayName(fileFilter)));
    } else {
      shell.setText(BaseMessages.getString(PKG, "LintResultsPanel.Title"));
    }
  }

  private void createContents() {
    setLayout(new GridLayout(1, false));

    // Toolbar: copy the findings shown, to paste them elsewhere (an issue, an AI assistant).
    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(this, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    Control toolbar = toolBarContainer.getControl();
    toolbar.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false));
    PropsUi.setLook(toolbar, Props.WIDGET_STYLE_TOOLBAR);
    toolBarWidgets = new GuiToolbarWidgets();
    toolBarWidgets.registerGuiPluginObject(this);
    toolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_TOOLBAR_PARENT_ID);
    toolbar.pack();

    // Status bar
    statusLabel = new Label(this, SWT.NONE);
    statusLabel.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false));
    setStatus(BaseMessages.getString(PKG, "LintResultsPanel.Status.NoResults"));

    // Splitter for results tree and details
    SashForm sashForm = new SashForm(this, SWT.VERTICAL);
    sashForm.setLayoutData(new GridData(SWT.FILL, SWT.FILL, true, true));

    // Results tree
    resultsTree = new Tree(sashForm, SWT.BORDER | SWT.FULL_SELECTION);
    resultsTree.setHeaderVisible(true);
    resultsTree.setLinesVisible(true);

    // Tree columns
    TreeColumn severityColumn = new TreeColumn(resultsTree, SWT.LEFT);
    severityColumn.setText(BaseMessages.getString(PKG, "LintResultsPanel.Column.Severity"));
    // The widest text in the column, WARNING or the header, plus room for the expand arrow, the
    // indent of the child rows and the cell margins.
    GC gc = new GC(resultsTree);
    try {
      int textWidth =
          Math.max(
              gc.textExtent(LintSeverity.Level.WARNING.getCode()).x,
              gc.textExtent(severityColumn.getText()).x);
      severityColumn.setWidth(textWidth + 40);
    } finally {
      gc.dispose();
    }

    TreeColumn ruleColumn = new TreeColumn(resultsTree, SWT.LEFT);
    ruleColumn.setText(BaseMessages.getString(PKG, "LintResultsPanel.Column.Rule"));
    ruleColumn.setWidth(100);

    TreeColumn messageColumn = new TreeColumn(resultsTree, SWT.LEFT);
    messageColumn.setText(BaseMessages.getString(PKG, "LintResultsPanel.Column.Message"));
    messageColumn.setWidth(400);

    TreeColumn fileColumn = new TreeColumn(resultsTree, SWT.LEFT);
    fileColumn.setText(BaseMessages.getString(PKG, "LintResultsPanel.Column.File"));
    fileColumn.setWidth(200);

    ruleColumn.addListener(SWT.Selection, e -> sortOn(ruleColumn, LintResultGrouping.SortKey.RULE));
    messageColumn.addListener(
        SWT.Selection, e -> sortOn(messageColumn, LintResultGrouping.SortKey.MESSAGE));
    fileColumn.addListener(SWT.Selection, e -> sortOn(fileColumn, LintResultGrouping.SortKey.FILE));
    resultsTree.setSortColumn(fileColumn);
    resultsTree.setSortDirection(SWT.UP);

    // Details panel
    Group detailsGroup = new Group(sashForm, SWT.NONE);
    detailsGroup.setText(BaseMessages.getString(PKG, "LintResultsPanel.Group.Details"));
    detailsGroup.setLayout(new FillLayout());

    detailsText = new Text(detailsGroup, SWT.MULTI | SWT.BORDER | SWT.V_SCROLL | SWT.WRAP);
    detailsText.setEditable(false);
    detailsText.setText(BaseMessages.getString(PKG, "LintResultsPanel.Details.SelectResult"));

    // Set sash weights (70% tree, 30% details)
    sashForm.setWeights(new int[] {70, 30});

    // Add selection listener
    resultsTree.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            showSelectedDetails();
          }
        });

    // Double-click to navigate to file
    resultsTree.addListener(
        SWT.MouseDoubleClick,
        event -> {
          TreeItem[] selection = resultsTree.getSelection();
          if (selection.length > 0) {
            navigateToFile(selection[0]);
          }
        });
  }

  private void refreshResults() {
    if (isDisposed() || display.isDisposed()) {
      return;
    }
    // The panel's own display, not Display.getDefault(): results arrive on lint threads, and in
    // Hop Web a thread that was started without a session has no default display to find.
    display.asyncExec(
        () -> {
          if (isDisposed()) {
            return;
          }

          resultsTree.removeAll();

          List<LintResult> displayedResults = getDisplayedResults();

          if (displayedResults.isEmpty()) {
            if (fileFilter != null) {
              setStatus(
                  "No lint issues for "
                      + LintEditorGraphHelper.displayName(fileFilter)
                      + ". Run lint on this file or check Tools → Lint → Show Lint Results.");
            } else {
              setStatus(BaseMessages.getString(PKG, "LintResultsPanel.Status.NoResults"));
            }
            detailsText.setText(BaseMessages.getString(PKG, "LintResultsPanel.Details.NoResults"));
            return;
          }

          int errorCount = 0;
          int warningCount = 0;
          for (LintResult result : displayedResults) {
            if ("ERROR".equalsIgnoreCase(result.getSeverity())) {
              errorCount++;
            } else if ("WARNING".equalsIgnoreCase(result.getSeverity())) {
              warningCount++;
            }
          }

          String scope =
              fileFilter != null ? " for " + LintEditorGraphHelper.displayName(fileFilter) : "";
          setStatus(
              String.format(
                  "Found %d issues%s (%d errors, %d warnings)",
                  displayedResults.size(), scope, errorCount, warningCount));

          Map<String, List<LintResult>> resultsBySeverity = groupBySeverity(displayedResults);
          List<String> severities = new java.util.ArrayList<>(resultsBySeverity.keySet());
          severities.sort(LintResultGrouping.severityOrder());
          for (String severity : severities) {
            addSeverityGroup(severity, resultsBySeverity.get(severity));
          }
        });
  }

  private void addSeverityGroup(String severity, List<LintResult> results) {
    String label =
        switch (severity) {
          case "ERROR" -> "Errors";
          case "WARNING" -> "Warnings";
          default -> severity;
        };
    TreeItem group = new TreeItem(resultsTree, SWT.NONE);
    group.setText(new String[] {severity, "", label + " (" + results.size() + ")", ""});

    List<LintResult> sorted = new java.util.ArrayList<>(results);
    sorted.sort(LintResultGrouping.order(sortKey, sortAscending));
    for (LintResult result : sorted) {
      TreeItem item = new TreeItem(group, SWT.NONE);
      item.setText(
          new String[] {
            result.getSeverity(),
            result.getRuleId(),
            result.getMessage(),
            LintEditorGraphHelper.displayName(result.getFileName())
          });
      item.setData(result);
    }
    group.setExpanded(true);
  }

  /**
   * Sort on a column, or turn the order round when it is already the one sorted on. The severity
   * groups keep their order: errors first.
   */
  private void sortOn(TreeColumn column, LintResultGrouping.SortKey key) {
    sortAscending = key != sortKey || !sortAscending;
    sortKey = key;
    resultsTree.setSortColumn(column);
    resultsTree.setSortDirection(sortAscending ? SWT.UP : SWT.DOWN);
    refreshResults();
  }

  private List<LintResult> getDisplayedResults() {
    if (fileFilter != null) {
      return resultsManager.getResultsForFile(fileFilter);
    }
    if (folderFilter != null) {
      String prefix = folderFilter.endsWith("/") ? folderFilter : folderFilter + "/";
      return resultsManager.getAllResults().stream()
          .filter(
              result -> {
                String file = LintPathUtils.normalizePath(result.getFileName());
                return file != null && file.startsWith(prefix);
              })
          .toList();
    }
    return resultsManager.getAllResults();
  }

  private static Map<String, List<LintResult>> groupBySeverity(List<LintResult> results) {
    Map<String, List<LintResult>> grouped = new java.util.LinkedHashMap<>();
    for (LintResult result : results) {
      grouped.computeIfAbsent(result.getSeverity(), key -> new java.util.ArrayList<>()).add(result);
    }
    return grouped;
  }

  private void showSelectedDetails() {
    TreeItem[] selection = resultsTree.getSelection();
    if (selection.length == 0) {
      detailsText.setText(BaseMessages.getString(PKG, "LintResultsPanel.Details.SelectResult"));
      return;
    }

    TreeItem item = selection[0];
    Object data = item.getData();

    if (data instanceof LintResult) {
      LintResult result = (LintResult) data;
      StringBuilder details = new StringBuilder();

      details.append("Rule ID: ").append(result.getRuleId()).append("\n");
      details.append("Rule Name: ").append(result.getRuleName()).append("\n");
      details.append("Severity: ").append(result.getSeverity()).append("\n");
      details.append("File: ").append(result.getFileName()).append("\n");
      if (result.getSource() != null && result.getSource().hasName()) {
        details
            .append("Source: ")
            .append(result.getSource().getKind())
            .append(" ")
            .append(result.getSource().getName())
            .append("\n");
      }
      details.append("Origin: ").append(result.getOrigin()).append("\n\n");
      details.append("Message:\n").append(result.getMessage());

      detailsText.setText(details.toString());
    } else {
      detailsText.setText(BaseMessages.getString(PKG, "LintResultsPanel.Details.GroupSelected"));
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_COPY_TEXT,
      toolTip = "i18n::LintResultsPanel.Toolbar.CopyText.Tooltip",
      image = "ui/images/copy.svg")
  public void copyAsText() {
    copyReport(LintReportFormat.TEXT);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_COPY_JSON,
      toolTip = "i18n::LintResultsPanel.Toolbar.CopyJson.Tooltip",
      image = "images/json.svg")
  public void copyAsJson() {
    copyReport(LintReportFormat.JSON);
  }

  /** Put the findings the panel shows on the clipboard, in the format {@code hop lint} writes. */
  private void copyReport(LintReportFormat format) {
    List<LintResult> results = getDisplayedResults();
    String report;
    try {
      report = buildReport(results, format, sortKey, sortAscending, projectHome());
    } catch (JsonProcessingException e) {
      log.logError("Unable to write the lint results as " + format.getId(), e);
      showForAWhile(BaseMessages.getString(PKG, "LintResultsPanel.Status.CopyFailed"));
      return;
    }
    GuiResource.getInstance().toClipboard(report);

    showForAWhile(
        BaseMessages.getString(
            PKG, "LintResultsPanel.Status.Copied", String.valueOf(results.size())));
  }

  /**
   * Show a message on the status line, then the totals again. A new message replaces the one shown
   * and gets its own time: the timer of a copy made just before would otherwise put the totals back
   * over it.
   *
   * <p>In Hop Web the timer runs on the server; the session's server push, started when Hop Web
   * opens, takes the restored totals to the browser.
   */
  private void showForAWhile(String message) {
    if (restoreStatus != null) {
      display.timerExec(-1, restoreStatus);
    }
    statusLabel.setText(message);
    restoreStatus =
        () -> {
          restoreStatus = null;
          if (!statusLabel.isDisposed()) {
            statusLabel.setText(statusText);
          }
        };
    display.timerExec(COPIED_MESSAGE_MILLIS, restoreStatus);
  }

  /**
   * The report of the given findings, as {@code hop lint} writes it, in the order the panel lists
   * them.
   *
   * @param projectHome the folder JSON file paths are made relative to, or null to keep them as
   *     they are
   */
  static String buildReport(
      List<LintResult> results,
      LintReportFormat format,
      LintResultGrouping.SortKey sortKey,
      boolean ascending,
      Path projectHome)
      throws JsonProcessingException {
    List<LintResult> sorted = new ArrayList<>(results);
    sorted.sort(LintResultGrouping.order(sortKey, ascending));
    return LintReportWriter.render(format, sorted, null, projectHome);
  }

  /** The home folder of the project in use: an AI assistant reads paths against the repository. */
  private static Path projectHome() {
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui == null || hopGui.getVariables() == null) {
      return null;
    }
    String home = hopGui.getVariables().getVariable("PROJECT_HOME");
    if (StringUtils.isBlank(home)) {
      return null;
    }
    // PROJECT_HOME can be a file: URI, as file names opened through the VFS file dialog are.
    Path path = LintPathUtils.toLocalPath(home);
    try {
      return path == null ? null : path.toAbsolutePath().normalize();
    } catch (Exception e) {
      return null;
    }
  }

  private void setStatus(String text) {
    statusText = text;
    statusLabel.setText(text);
  }

  private void navigateToFile(TreeItem item) {
    Object data = item.getData();
    if (data instanceof LintResult) {
      LintNavigationHelper.navigateTo((LintResult) data);
    }
  }

  @Override
  public void onResultsUpdated() {
    refreshResults();
  }
}
