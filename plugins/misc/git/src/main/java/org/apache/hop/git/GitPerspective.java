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

package org.apache.hop.git;

import java.lang.reflect.Field;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Timer;
import java.util.TimerTask;
import java.util.TreeSet;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.git.config.GitConfigSingleton;
import org.apache.hop.git.info.DiffStyledTextComp;
import org.apache.hop.git.model.UIFile;
import org.apache.hop.git.model.UIGit;
import org.apache.hop.git.model.VCS;
import org.apache.hop.git.util.FileTypeUtils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.FormDataBuilder;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.bus.HopGuiEvents;
import org.apache.hop.ui.core.dialog.EnterStringDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiMenuWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.core.widget.TreeMemory;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiKeyHandler;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.context.IGuiContextHandler;
import org.apache.hop.ui.hopgui.perspective.HopPerspectivePlugin;
import org.apache.hop.ui.hopgui.perspective.IHopPerspective;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.hopgui.shared.SashFormMemory;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.eclipse.jgit.api.CherryPickResult;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.ListBranchCommand;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.ResetCommand;
import org.eclipse.jgit.api.RevertCommand;
import org.eclipse.jgit.diff.DiffEntry;
import org.eclipse.jgit.diff.RenameDetector;
import org.eclipse.jgit.errors.MissingObjectException;
import org.eclipse.jgit.lib.AnyObjectId;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.merge.MergeStrategy;
import org.eclipse.jgit.merge.ResolveMerger;
import org.eclipse.jgit.revplot.PlotCommit;
import org.eclipse.jgit.revplot.PlotWalk;
import org.eclipse.jgit.revwalk.RevCommit;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.treewalk.EmptyTreeIterator;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.treewalk.filter.TreeFilter;
import org.eclipse.swt.SWT;
import org.eclipse.swt.SWTException;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.custom.TreeEditor;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Table;
import org.eclipse.swt.widgets.TableColumn;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swt.widgets.ToolItem;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;

@HopPerspectivePlugin(
    id = "311-GitPerspective",
    name = "i18n::GitPerspective.Name",
    description = "i18n::GitPerspective.Description",
    image = "git-perspective.svg",
    documentationUrl = "/hop-gui/perspective-git.html")
@GuiPlugin(name = "i18n::GitPerspective.Name", description = "i18n::GitPerspective.Description")
public class GitPerspective implements IHopPerspective {
  public static final Class<?> PKG = GitPerspective.class; // i18n
  private static final String CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER =
      "GitGuiPlugin.Dialog.PushError.Header";
  private static final String CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE =
      "GitGuiPlugin.Dialog.PushError.Message";
  private static final String CONST_GIT_GUI_PLUGIN_DIALOG_REVERT_COMMIT_HEADER =
      "GitGuiPlugin.Dialog.RevertCommit.Header";
  private static final String CONST_GIT_GUI_PLUGIN_DIALOG_CHERRY_PICK_COMMIT_HEADER =
      "GitGuiPlugin.Dialog.CherryPickCommit.Header";

  private static final String GIT_PERSPECTIVE_REF_TREE = "Git ref tree";

  // Fetch automatically every 20 minutes
  private static final long FETCH_AUTOMATIC_INTERVAL_MS = 20L * 60L * 1000L;

  public static final String GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID =
      "GitPerspective-RefContextMenu";
  public static final String REF_CONTEXT_MENU_CHECKOUT =
      "GitPerspective-RefContextMenu-100000-Checkout";
  public static final String REF_CONTEXT_MENU_CREATE_BRANCH =
      "GitPerspective-RefContextMenu-100100-CreateBranch";
  public static final String REF_CONTEXT_MENU_MERGE_BRANCH =
      "GitPerspective-RefContextMenu-100200-Merge";
  public static final String REF_CONTEXT_MENU_FETCH = "GitPerspective-RefContextMenu-100300-Fetch";
  public static final String REF_CONTEXT_MENU_PULL = "GitPerspective-RefContextMenu-100310-Pull";
  public static final String REF_CONTEXT_MENU_PUSH = "GitPerspective-RefContextMenu-100330-Push";
  public static final String REF_CONTEXT_MENU_RENAME =
      "GitPerspective-RefContextMenu-100500-Rename";
  public static final String REF_CONTEXT_MENU_DELETE =
      "GitPerspective-RefContextMenu-100600-Deelete";

  /** The menu of the Remote node of the references tree. */
  public static final String GUI_PLUGIN_REMOTE_CONTEXT_MENU_PARENT_ID =
      "GitPerspective-RemoteContextMenu";

  public static final String REMOTE_CONTEXT_MENU_EDIT =
      "GitPerspective-RemoteContextMenu-10000-Edit";

  /** Data of the Remote node of the references tree, to recognize it. */
  private static final String REMOTE_TREE_NODE = "GitPerspective-RemoteTreeNode";

  public static final String GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID =
      "GitPerspective-HistoryContextMenu";
  public static final String HISTORY_CONTEXT_MENU_CREATE_BRANCH =
      "GitPerspective-HistoryContextMenu-10000-CreateBranch";
  public static final String HISTORY_CONTEXT_MENU_CREATE_TAG =
      "GitPerspective-HistoryContextMenu-10100-CreateTag";
  public static final String HISTORY_CONTEXT_MENU_CHECKOUT_REVISION =
      "GitPerspective-HistoryContextMenu-10300-CheckoutRevsion";
  public static final String HISTORY_CONTEXT_MENU_COPY_REVISION =
      "GitPerspective-HistoryContextMenu-10300-CopyRevision";
  public static final String HISTORY_CONTEXT_MENU_RESET =
      "GitPerspective-HistoryContextMenu-10400-Reset";
  public static final String HISTORY_CONTEXT_MENU_REVERT_COMMIT =
      "GitPerspective-HistoryContextMenu-10500-Revert";
  public static final String HISTORY_CONTEXT_MENU_CHERRY_PICK =
      "GitPerspective-HistoryContextMenu-10600-CherryPick";

  public static final String GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID =
      "GitPerspective-FileContextMenu";
  public static final String FILE_CONTEXT_MENU_SHOW_TEXT_DIFF =
      "GitPerspective-FileContextMenu-10000-ShowTextDiff";
  public static final String FILE_CONTEXT_MENU_SHOW_GRAPH_DIFF =
      "GitPerspective-FileContextMenu-10010-ShowGraphDiff";
  public static final String FILE_CONTEXT_MENU_COPY_PATH =
      "GitPerspective-FileContextMenu-10100-CopyPath";
  public static final String FILE_CONTEXT_MENU_REVERT =
      "GitPerspective-FileContextMenu-10200-Revert";
  public static final String FILE_CONTEXT_MENU_CHERRY_PICK =
      "GitPerspective-FileContextMenu-10300-CherryPick";

  public static final String GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID = "GitPerspective-HistoryToolbar";
  public static final String TOOLBAR_ITEM_REFRESH = "GitPerspective-HistoryToolbar-10000-Refresh";
  public static final String TOOLBAR_ITEM_CREATE_BRANCH =
      "GitPerspective-HistoryToolbar-20100-CreateBranch";
  public static final String TOOLBAR_ITEM_CREATE_TAG =
      "GitPerspective-HistoryToolbar-20200-CreateTag";
  public static final String TOOLBAR_ITEM_COMMIT_CHERRY_PICK =
      "GitPerspective-HistoryToolbar-30000-CherryPick";

  public static final String TOOLBAR_ITEM_FETCH = "GitPerspective-HistoryToolbar-30000-Fetch";
  public static final String TOOLBAR_ITEM_PULL = "GitPerspective-HistoryToolbar-30100-Pull";
  public static final String TOOLBAR_ITEM_PUSH = "GitPerspective-HistoryToolbar-30200-Push";

  public static final String TOOLBAR_ITEM_SHOW_HIDDEN =
      "GitPerspective-HistoryToolbar-40000-ShowHidenAll";

  public static final String GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID = "GitPerspective-FileToolbar";
  public static final String TOOLBAR_ITEM_FILE_REVERT = "GitPerspective-FileToolbar-10200-Revert";
  public static final String TOOLBAR_ITEM_FILE_SHOW_TEXT_DIFF =
      "GitPerspective-FileToolbar-10000-ShowTextDiff";
  public static final String TOOLBAR_ITEM_FILE_SHOW_GRAPH_DIFF =
      "GitPerspective-FileToolbar-10010-ShowGraphDiff";
  public static final String TOOLBAR_ITEM_FILE_CHERRY_PICK =
      "GitPerspective-FileToolbar-10300-CherryPick";

  public static final String OPTION_SHOW_ALL_REF = "Git.ShowAllRef";

  private static GitPerspective testFallback;

  private HopGui hopGui;
  private SashForm wSashForm;

  private Control wRefToolBar;
  private Control wFileToolBar;
  private Control wHistoryToolBar;

  private Tree wRefTree;
  private TreeEditor wRefTreeEditor;
  private Tree wFileTree;
  private Table wHistoryTable;

  private Control wDiff; // Can be Text (web) or DiffStyledTextComp (desktop)
  private Control wDiffStyled; // Declared as Control (not DiffStyledTextComp) so works in hop web
  private Text wSearchText;

  /** Debounced search action so we don't reload the history on every keystroke. */
  private final Runnable searchRunnable = this::search;

  private Text wDiffText;
  // private GuiToolbarWidgets refToolBarWidgets;
  private GuiToolbarWidgets fileToolBarWidgets;
  private GuiToolbarWidgets historyToolBarWidgets;
  private GuiMenuWidgets fileMenuWidgets;
  private GuiMenuWidgets refMenuWidgets;
  private GuiMenuWidgets remoteMenuWidgets;
  private Menu remoteMenu;
  private GuiMenuWidgets historyMenuWidgets;

  /** {@code RWT.CUSTOM_ITEM_HEIGHT}; RWT is not on the desktop classpath. */
  private static final String RWT_CUSTOM_ITEM_HEIGHT = "org.eclipse.rap.rwt.customItemHeight";

  private SwtCommitRenderer plotRenderer;

  /**
   * Hop Web: RAP tables send no {@code SWT.PaintItem}, so each row gets its graph as an SVG image.
   */
  private SvgCommitRenderer svgRenderer;

  /** Hop Web: the graph images of the rows on screen, disposed when the history is rebuilt. */
  private final List<Image> historyImages = new ArrayList<>();

  /** Hop Web: the row height every graph image is drawn for. */
  private int historyRowHeight;

  private boolean enableAntialias = true;
  private boolean showAllRef = true;
  private Timer fetchAutomaticTimer;

  /** The uncommitted changes in the repository, counted on refresh and not on every search. */
  private int uncommittedChanges;

  public GitPerspective() {
    if (HopGui.peekInstance() == null) {
      testFallback = this;
    }
  }

  public static GitPerspective getInstance() {
    try {
      if (HopGui.peekInstance() != null) {
        return HopGui.findSessionPerspective(GitPerspective.class);
      }
    } catch (Throwable e) {
      // No HopGui in headless unit tests
    }
    return testFallback;
  }

  /**
   * Whether this perspective has been attached to a {@link HopGui} instance and its controls have
   * been created and are still live.
   */
  public boolean isInitialized() {
    return hopGui != null && wSashForm != null && !wSashForm.isDisposed();
  }

  @Override
  public String getId() {
    return "GitPerspective";
  }

  @GuiKeyboardShortcut(control = true, shift = true, key = 'g', global = true)
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'g', global = true)
  @Override
  public void activate() {
    if (!isInitialized()) {
      // The perspective is switched off in disabledGuiElements.xml: it was never initialized, so
      // there is nothing to switch to. The git toolbar and menu items that lead here live on the
      // explorer perspective and are still there.
      //
      return;
    }
    hopGui.setActivePerspective(this);
  }

  /**
   * Enable or disable a context menu item. Every menu item can be switched off with an exclusion
   * for its id in disabledGuiElements.xml, in which case it was never created and there is nothing
   * here to enable.
   */
  private static void setMenuItemEnabled(GuiMenuWidgets menuWidgets, String id, boolean enabled) {
    MenuItem menuItem = menuWidgets.findMenuItem(id);
    if (menuItem != null) {
      menuItem.setEnabled(enabled);
    }
  }

  @Override
  public void perspectiveActivated() {
    if (!isInitialized()) {
      return;
    }
    // TODO: avoid refresh when perspective is activated, detect change in the file explorer model
    refresh();

    if (wSearchText != null && !wSearchText.isDisposed()) {
      wSearchText.setFocus();
    }
  }

  @Override
  public boolean isActive() {
    return isInitialized() && hopGui.isActivePerspective(this);
  }

  @Override
  public void initialize(HopGui hopGui, Composite parent) {
    this.hopGui = hopGui;

    wSashForm = new SashForm(parent, SWT.HORIZONTAL);
    wSashForm.setLayoutData(FormDataBuilder.builder().fullSize().result());

    createRefTree(wSashForm);

    SashForm wSashFormCommit = new SashForm(wSashForm, SWT.HORIZONTAL);
    createHistoryTable(wSashFormCommit);

    SashForm wSashFormViewer = new SashForm(wSashFormCommit, SWT.VERTICAL);
    createFileTree(wSashFormViewer);
    createDiffView(wSashFormViewer);

    SashFormMemory.persist(wSashForm, "git-perspective-tree-width");
    SashFormMemory.persist(wSashFormCommit, "git-perspective-commit-split", 70, 30);
    SashFormMemory.persist(wSashFormViewer, "git-perspective-viewer-split", 30, 70);

    // Restore options
    restorePerspectiveSettings();

    // Automatically fetch from remote
    startFetchAutomaticTimer();

    // Add key listeners
    HopGuiKeyHandler.getInstance().addParentObjectToHandle(this);
    wSashForm.addListener(
        SWT.Dispose,
        e -> {
          stopFetchAutomaticTimer();
          HopGuiKeyHandler.getInstance().removeParentObjectToHandle(this);
        });

    hopGui
        .getEventsHandler()
        .addEventListener(
            getClass().getName() + "ProjectActivated",
            e -> {
              if (hopGui != null && !hopGui.getDisplay().isDisposed()) {
                hopGui.getDisplay().asyncExec(this::clearSearchFilters);
              }
            },
            HopGuiEvents.ProjectActivated.name());
  }

  @Override
  public void clearSearchFilters() {
    if (wSearchText != null && !wSearchText.isDisposed()) {
      wSearchText.setText("");
    }
  }

  protected void createRefTree(Composite parent) {
    // Create composite
    Composite composite = new Composite(parent, SWT.NONE);
    FormLayout layout = new FormLayout();
    layout.marginWidth = 0;
    layout.marginHeight = 0;
    composite.setLayout(layout);
    PropsUi.setLook(composite);

    // Create search/filter text box
    wSearchText = new Text(composite, SWT.SEARCH | SWT.ICON_CANCEL | SWT.ICON_SEARCH);
    wSearchText.setMessage(BaseMessages.getString(PKG, "GitPerspective.Search.Placeholder"));
    wSearchText.setToolTipText(BaseMessages.getString(PKG, "GitPerspective.Search.Tooltip"));
    FormData searchFormData = new FormData();
    searchFormData.left = new FormAttachment(0, 0);
    searchFormData.top = new FormAttachment(0, 0);
    searchFormData.right = new FormAttachment(100, 0);
    wSearchText.setLayoutData(searchFormData);
    wSearchText.addListener(SWT.Modify, event -> scheduleSearch());
    PropsUi.setLook(wSearchText);

    // Create a composite with toolbar and tree for the border
    // Composite composite = new Composite(treeComposite, SWT.BORDER);
    // composite.setLayout(new FormLayout());
    // composite.setLayoutData(FormDataBuilder.builder().top(wSearchText,
    // PropsUi.getMargin()).bottom().fullWidth().result());
    // PropsUi.setLook(composite);

    // Create toolbar
    //
    // IToolbarContainer toolBarContainer =
    // ToolbarFacade.createToolbarContainer(composite, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    //
    // refToolBarWidgets = new GuiToolbarWidgets();
    // refToolBarWidgets.registerGuiPluginObject(this);
    // refToolBarWidgets.createToolbarWidgets(toolBarContainer,
    // GUI_PLUGIN_REF_TOOLBAR_PARENT_ID);
    //
    // wRefToolBar = toolBarContainer.getControl();
    // wRefToolBar.setLayoutData(FormDataBuilder.builder().fullWidth().top().result());
    // wRefToolBar.pack();
    // PropsUi.setLook(wRefToolBar, Props.WIDGET_STYLE_TOOLBAR);

    wRefTree = new Tree(composite, SWT.BORDER | SWT.V_SCROLL | SWT.H_SCROLL);
    wRefTree.setHeaderVisible(false);
    wRefTree.setLayoutData(
        FormDataBuilder.builder()
            .fullWidth()
            .top(wSearchText, PropsUi.getMargin())
            .bottom()
            .result());
    wRefTree.addListener(SWT.DefaultSelection, this::selectRef);
    PropsUi.setLook(wRefTree);

    // Create context menu
    Menu menu = new Menu(wRefTree);
    refMenuWidgets = new GuiMenuWidgets();
    refMenuWidgets.registerGuiPluginObject(this);
    refMenuWidgets.createMenuWidgets(GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID, getShell(), menu);
    wRefTree.setMenu(menu);

    // The Remote node has a menu of its own, to add or edit the remote
    remoteMenu = new Menu(wRefTree);
    remoteMenuWidgets = new GuiMenuWidgets();
    remoteMenuWidgets.registerGuiPluginObject(this);
    remoteMenuWidgets.createMenuWidgets(
        GUI_PLUGIN_REMOTE_CONTEXT_MENU_PARENT_ID, getShell(), remoteMenu);

    wRefTree.addListener(
        SWT.MenuDetect,
        event -> {
          if (isRemoteNodeSelected()) {
            event.doit = false;
            showRemoteMenu(event.x, event.y);
            return;
          }
          Ref ref = getSelectedReference();
          if (ref == null) {
            event.doit = false;
            return;
          }

          String currentBranch = GitGuiPlugin.getInstance().getGit().getBranch();
          String branch = Repository.shortenRefName(ref.getName());
          boolean isCurrentBranch = branch.equals(currentBranch);
          boolean isHeads = ref.getName().startsWith(Constants.R_HEADS);
          boolean isRemotes = ref.getName().startsWith(Constants.R_REMOTES);
          boolean isTags = ref.getName().startsWith(Constants.R_TAGS);

          // The default branch of the remote is off limits, renaming or deleting it breaks the
          // repository for everyone. The remote is the one enforcing this, we only keep the
          // obvious mistake out of reach.
          //
          boolean isProtectedRemote =
              isRemotes && GitGuiPlugin.getInstance().getGit().isRemoteHead(ref.getName());

          setMenuItemEnabled(refMenuWidgets, REF_CONTEXT_MENU_CHECKOUT, !isCurrentBranch);
          setMenuItemEnabled(refMenuWidgets, REF_CONTEXT_MENU_PUSH, isHeads || isTags);
          setMenuItemEnabled(refMenuWidgets, REF_CONTEXT_MENU_PULL, isHeads);
          setMenuItemEnabled(
              refMenuWidgets,
              REF_CONTEXT_MENU_RENAME,
              isHeads || (isRemotes && !isProtectedRemote));
          setMenuItemEnabled(
              refMenuWidgets,
              REF_CONTEXT_MENU_DELETE,
              !isCurrentBranch && (isHeads || isTags || (isRemotes && !isProtectedRemote)));

          MenuItem menuItem = refMenuWidgets.findMenuItem(REF_CONTEXT_MENU_CREATE_BRANCH);
          if (menuItem != null) {
            menuItem.setEnabled(isHeads || isRemotes || isTags);
            menuItem.setText(
                BaseMessages.getString(PKG, "GitPerspective.Menu.CreateBranchFrom.Text", branch));
          }

          menuItem = refMenuWidgets.findMenuItem(REF_CONTEXT_MENU_MERGE_BRANCH);
          if (menuItem != null) {
            menuItem.setEnabled(!isCurrentBranch);
            menuItem.setText(
                BaseMessages.getString(
                    PKG, "GitPerspective.Menu.MergeInto.Text", branch, currentBranch));
          }
        });

    // Create Tree editor for rename
    wRefTreeEditor = new TreeEditor(wRefTree);
    wRefTreeEditor.horizontalAlignment = SWT.LEFT;
    wRefTreeEditor.grabHorizontal = true;

    // Remember tree node expanded/collapsed
    TreeMemory.addTreeListener(wRefTree, GIT_PERSPECTIVE_REF_TREE);
  }

  protected void createFileTree(Composite parent) {
    Composite composite = new Composite(parent, SWT.BORDER);
    composite.setLayout(new FormLayout());
    composite.setLayoutData(FormDataBuilder.builder().fullSize().result());
    PropsUi.setLook(composite);

    // Create toolbar
    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(composite, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);

    fileToolBarWidgets = new GuiToolbarWidgets();
    fileToolBarWidgets.registerGuiPluginObject(this);
    fileToolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID);

    wFileToolBar = toolBarContainer.getControl();
    wFileToolBar.setLayoutData(FormDataBuilder.builder().fullWidth().top().result());
    wFileToolBar.pack();
    PropsUi.setLook(wFileToolBar, Props.WIDGET_STYLE_TOOLBAR);

    wFileTree = new Tree(composite, SWT.V_SCROLL | SWT.H_SCROLL);
    wFileTree.setHeaderVisible(false);
    wFileTree.setLayoutData(
        FormDataBuilder.builder().fullWidth().top(wFileToolBar).bottom().result());
    wFileTree.addListener(SWT.Selection, this::selectFile);

    // Create context menu
    Menu menu = new Menu(wFileTree);
    fileMenuWidgets = new GuiMenuWidgets();
    fileMenuWidgets.registerGuiPluginObject(this);
    fileMenuWidgets.createMenuWidgets(GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID, getShell(), menu);
    wFileTree.setMenu(menu);
    wFileTree.addListener(SWT.MouseDoubleClick, event -> showTextDiff());
    wFileTree.addListener(
        SWT.MenuDetect,
        event -> {
          RevCommit commit = getSelectedCommit();
          String path = getSelectedFile();
          if (commit != null && path != null) {
            setMenuItemEnabled(fileMenuWidgets, FILE_CONTEXT_MENU_SHOW_TEXT_DIFF, true);
            setMenuItemEnabled(
                fileMenuWidgets,
                FILE_CONTEXT_MENU_SHOW_GRAPH_DIFF,
                FileTypeUtils.isHopFileType(path));
            // Reverting a file puts back the version of the commit's parent, which a root commit
            // does not have and a merge commit has more than one of
            setMenuItemEnabled(
                fileMenuWidgets, FILE_CONTEXT_MENU_REVERT, commit.getParentCount() == 1);
            setMenuItemEnabled(fileMenuWidgets, FILE_CONTEXT_MENU_CHERRY_PICK, true);
          } else {
            event.doit = false;
          }
        });

    PropsUi.setLook(wFileTree);
  }

  protected void selectRef(Event event) {
    TreeItem item = (TreeItem) event.item;
    if (item != null) {
      if (item.getData() instanceof Ref ref) {
        refreshHistory(ref.getName());
      } else {
        item.setExpanded(!item.getExpanded());
      }
    }
  }

  protected void selectCommit(Event event) {
    refreshFiles();
    updateGui();
  }

  protected void selectFile(Event event) {
    refreshFileDiff();
    updateGui();
  }

  protected void refreshFiles() {
    if (!isInitialized() || wFileTree == null || wFileTree.isDisposed()) {
      return;
    }
    try {
      setDiffText("");
      wFileTree.setRedraw(false);
      wFileTree.removeAll();

      RevCommit commit = getSelectedCommit();
      UIGit uiGit = GitGuiPlugin.getInstance().getGit();
      if (commit != null && uiGit != null && uiGit.getGit() != null) {
        Git git = uiGit.getGit();
        try (TreeWalk treeWalk = new TreeWalk(git.getRepository())) {
          if (commit.getParentCount() > 0) {
            treeWalk.addTree(commit.getParent(0).getTree());
          } else {
            treeWalk.addTree(new EmptyTreeIterator());
          }
          treeWalk.addTree(commit.getTree());
          treeWalk.setRecursive(true);
          treeWalk.setFilter(TreeFilter.ANY_DIFF);

          RenameDetector renameDetector = new RenameDetector(git.getRepository());
          renameDetector.addAll(DiffEntry.scan(treeWalk));

          List<DiffEntry> entries = renameDetector.compute();

          for (DiffEntry entry : entries) {
            String fileName = entry.getNewPath();
            if (entry.getChangeType() == DiffEntry.ChangeType.DELETE) {
              fileName = entry.getOldPath();
            }

            UIFile file = new UIFile(fileName, entry.getChangeType(), true);

            TreeItem item = new TreeItem(wFileTree, SWT.NONE);
            item.setText(fileName);
            item.setImage(FileTypeUtils.getImage(fileName));
            item.setData(file);
            item.setForeground(
                switch (entry.getChangeType()) {
                  case ADD, COPY, RENAME -> GitResource.getInstance().getStagedAddColor();
                  case MODIFY -> GitResource.getInstance().getStagedModifyColor();
                  case DELETE -> GitResource.getInstance().getIgnoredColor();
                });
          }
        }
      }

      if (!wFileTree.isDisposed()) {
        wFileTree.setRedraw(true);
      }

      refreshFileDiff();
    } catch (Exception e) {
      LogChannel.UI.logError("Error refresh commit file changes", e);
    }
  }

  protected void refreshFileDiff() {
    RevCommit commit = getSelectedCommit();
    String fileName = getSelectedFile();
    boolean visualDiffEnabled = false;

    if (commit != null && fileName != null) {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        String commitId = commit.name();
        String parentCommitId = git.getParentCommitId(commitId);
        String diff = git.diff(parentCommitId, commitId, fileName);

        setDiffText(diff);

        // Enable visual diff button?
        visualDiffEnabled = FileTypeUtils.isHopFileType(fileName);
      }
    }

    if (fileToolBarWidgets != null) {
      fileToolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_FILE_SHOW_TEXT_DIFF, visualDiffEnabled);
    }
  }

  private boolean isRemoteNodeSelected() {
    if (wRefTree == null || wRefTree.isDisposed() || wRefTree.getSelectionCount() != 1) {
      return false;
    }
    return REMOTE_TREE_NODE.equals(wRefTree.getSelection()[0].getData());
  }

  /**
   * Shows the menu of the Remote node: add the remote when there is none yet, edit it otherwise.
   */
  private void showRemoteMenu(int x, int y) {
    UIGit uiGit = GitGuiPlugin.getInstance().getGit();
    if (uiGit == null || remoteMenu == null || remoteMenu.isDisposed()) {
      return;
    }
    MenuItem menuItem = remoteMenuWidgets.findMenuItem(REMOTE_CONTEXT_MENU_EDIT);
    if (menuItem != null) {
      menuItem.setText(
          BaseMessages.getString(
              PKG,
              uiGit.hasRemote()
                  ? "GitPerspective.Menu.EditRemote.Text"
                  : "GitPerspective.Menu.AddRemote.Text"));
    }
    remoteMenu.setLocation(x, y);
    remoteMenu.setVisible(true);
  }

  /** Add the remote of the repository when it has none yet, or edit it. */
  @GuiMenuElement(
      root = GUI_PLUGIN_REMOTE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REMOTE_CONTEXT_MENU_PARENT_ID,
      id = REMOTE_CONTEXT_MENU_EDIT,
      label = "i18n::GitPerspective.Menu.EditRemote.Text",
      image = "ui/images/edit.svg")
  public void editRemote() {
    if (!isInitialized()) {
      return;
    }
    UIGit uiGit = GitGuiPlugin.getInstance().getGit();
    if (uiGit == null) {
      return;
    }
    boolean hasRemote = uiGit.hasRemote();
    RemoteDialog dialog =
        new RemoteDialog(
            getShell(),
            hopGui.getVariables(),
            hopGui.getMetadataProvider(),
            hasRemote ? uiGit.getRemote() : null,
            hasRemote ? uiGit.getRemoteGitConnection() : null);
    if (!dialog.open()) {
      return;
    }
    try {
      uiGit.setRemoteUrl(dialog.getUrl());
      uiGit.setRemoteGitConnection(dialog.getGitConnection());
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.Remote.Error.Header"),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.Remote.Error.Save"),
          e);
    }
    refresh(false);
  }

  public Ref getSelectedReference() {
    if (wRefTree == null || wRefTree.isDisposed() || wRefTree.getSelectionCount() < 1) {
      return null;
    }
    TreeItem item = wRefTree.getSelection()[0];
    if (item == null) {
      return null;
    }

    return item.getData() instanceof Ref ref ? ref : null;
  }

  public RevCommit getSelectedCommit() {
    if (wHistoryTable == null
        || wHistoryTable.isDisposed()
        || wHistoryTable.getSelectionCount() < 1) {
      return null;
    }

    TableItem item = wHistoryTable.getSelection()[0];
    if (item == null) {
      return null;
    }

    return item.getData() instanceof RevCommit commit ? commit : null;
  }

  public String getSelectedFile() {
    if (wFileTree == null || wFileTree.isDisposed() || wFileTree.getSelectionCount() < 1) {
      return null;
    }

    TreeItem item = wFileTree.getSelection()[0];
    if (item == null) {
      return null;
    }

    return item.getText();
  }

  /**
   * Determines whether a given commit is part of the current branch.
   *
   * @param commit The commit to verify against the current branch.
   * @return {@code true} if the specified commit is in the current branch, {@code false} otherwise.
   */
  public boolean isCommitInCurrentBranch(RevCommit commit) {
    if (commit == null) {
      return false;
    }
    try {
      UIGit uiGit = GitGuiPlugin.getInstance().getGit();
      if (uiGit == null) {
        return false;
      }
      return isCommitInCurrentBranch(uiGit.getGit().getRepository(), commit.getId());
    } catch (MissingObjectException e) {
      // Commit not in the local object store: expected (e.g. after a fetch/refresh), so log at
      // debug level and report it's not in the branch.
      LogChannel.UI.logDebug(
          "Commit "
              + commit.getId().getName()
              + " is not present in the local object store while checking the current branch: "
              + e.getMessage());
      return false;
    } catch (Exception e) {
      LogChannel.UI.logError("Error checking if commit is in current branch", e);
      return false;
    }
  }

  /**
   * Whether {@code commitId} is reachable from HEAD in {@code repository}.
   *
   * <p>Returns {@code false} when the id is missing from this object database (for example a stale
   * history selection left over from another project after a repository switch). Does not require
   * SWT or HopGui.
   *
   * @param repository repository to check against (may be {@code null})
   * @param commitId commit object id (may be {@code null})
   * @return {@code true} if the commit is merged into HEAD
   * @throws Exception if a non-missing-object git error occurs while walking history
   */
  static boolean isCommitInCurrentBranch(Repository repository, AnyObjectId commitId)
      throws Exception {
    if (repository == null || commitId == null) {
      return false;
    }
    // Stale selection from a previous project/repo must not be treated as a hard error
    if (!repository.getObjectDatabase().has(commitId)) {
      return false;
    }
    try (RevWalk walk = new RevWalk(repository)) {
      ObjectId headId = repository.resolve(Constants.HEAD);
      if (headId == null) {
        return false;
      }
      RevCommit headCommit = walk.parseCommit(headId);
      RevCommit commitToCheck = walk.parseCommit(commitId);
      return walk.isMergedInto(commitToCheck, headCommit);
    }
  }

  void startFetchAutomaticTimer() {
    if (!GitConfigSingleton.getConfig().isFetchAutomatic()) {
      stopFetchAutomaticTimer();
      return;
    }

    if (fetchAutomaticTimer != null) {
      return;
    }

    fetchAutomaticTimer = new Timer("Git fetch timer", true);
    fetchAutomaticTimer.schedule(
        new TimerTask() {
          @Override
          public void run() {
            fetchAutomatic();
          }
        },
        FETCH_AUTOMATIC_INTERVAL_MS,
        FETCH_AUTOMATIC_INTERVAL_MS);
  }

  void stopFetchAutomaticTimer() {
    if (fetchAutomaticTimer != null) {
      fetchAutomaticTimer.cancel();
      fetchAutomaticTimer = null;
    }
  }

  private void fetchAutomatic() {
    if (!GitConfigSingleton.getConfig().isFetchAutomatic()) {
      stopFetchAutomaticTimer();
      return;
    }

    try {
      UIGit uiGit = GitGuiPlugin.getInstance().getGit();
      if (uiGit == null) {
        return;
      }

      // Runs on the timer thread: never open a credentials dialog from here
      uiGit.fetch(false);

      if (hopGui != null && !hopGui.getDisplay().isDisposed()) {
        hopGui.getDisplay().asyncExec(() -> refresh(false));
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error during automatic git fetch", e);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_COPY_REVISION,
      separator = true,
      label = "i18n::GitPerspective.Menu.CopyRevisionId.Text",
      image = "ui/images/copy.svg")
  public void copyRevisionId() {
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      // Copies the revision ID of the currently selected commit to the clipboard.
      GuiResource.getInstance().toClipboard(commit.getId().name());
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      id = FILE_CONTEXT_MENU_COPY_PATH,
      separator = true,
      label = "i18n::GitPerspective.Menu.CopyPath.Text",
      image = "ui/images/copy.svg")
  public void copyPath() {
    String path = this.getSelectedFile();
    if (path != null) {
      // Copies the path of the currently selected file in the commit to the clipboard.
      GuiResource.getInstance().toClipboard(path);
    }
  }

  /** Reset the current branch to the commit */
  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_RESET,
      separator = true,
      label = "i18n::GitPerspective.Menu.ResetToCommit.Text",
      image = "git-reset.svg")
  public void resetToCommit() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      ResetTypeDialog dialog = new ResetTypeDialog(getShell());
      ResetCommand.ResetType resetType = dialog.open(commit);

      if (resetType != null) {
        UIGit git = GitGuiPlugin.getInstance().getGit();
        if (git != null) {
          git.reset(commit.getId().name(), resetType);
          refresh(true);
        }
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_REVERT_COMMIT,
      label = "i18n::GitPerspective.Menu.RevertCommit.Text",
      image = "git-restore.svg")
  public void revertCommit() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      UIGit uigit = GitGuiPlugin.getInstance().getGit();
      if (uigit == null) {
        return;
      }

      // Check if the git repository is clean
      if (!uigit.isClean()) {
        MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.YES | SWT.NO);
        dialog.setText(
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_REVERT_COMMIT_HEADER));
        dialog.setMessage(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.RevertCommitRepositoryIsNotClean.Message"));
        dialog.open();
        return;
      }

      // Ask for confirmation before revert commit
      MessageBox dialog = new MessageBox(getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
      dialog.setText(BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_REVERT_COMMIT_HEADER));
      dialog.setMessage(
          BaseMessages.getString(
              PKG,
              "GitGuiPlugin.Dialog.RevertCommitConfirmation.Message",
              commit.getShortMessage()));
      if (dialog.open() != SWT.YES) {
        return;
      }

      try {
        Git git = uigit.getGit();
        if (git != null) {
          // A revert which did not go through does not throw: it returns no commit, and the
          // command holds the reason. Without a message the history just refreshed, and the
          // repository was left in the middle of a revert with nothing on screen to say so.
          //
          RevertCommand revert = git.revert().include(commit);
          RevCommit revertCommit = revert.call();

          String problem = null;
          if (revertCommit == null) {
            List<String> unmergedPaths = revert.getUnmergedPaths();
            MergeResult failingResult = revert.getFailingResult();
            if (unmergedPaths != null && !unmergedPaths.isEmpty()) {
              problem =
                  BaseMessages.getString(
                      PKG,
                      "GitGuiPlugin.Dialog.RevertCommitConflicts.Message",
                      commit.getShortMessage(),
                      String.join("\n", new TreeSet<>(unmergedPaths)));
            } else {
              Map<String, ResolveMerger.MergeFailureReason> failingPaths =
                  failingResult == null ? null : failingResult.getFailingPaths();
              problem =
                  BaseMessages.getString(
                      PKG,
                      "GitGuiPlugin.Dialog.RevertCommitFailed.Message",
                      commit.getShortMessage(),
                      failingPaths == null
                          ? ""
                          : String.join("\n", new TreeSet<>(failingPaths.keySet())));
            }
          }

          refresh(true);

          if (problem != null) {
            MessageBox problemDialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.OK);
            problemDialog.setText(
                BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_REVERT_COMMIT_HEADER));
            problemDialog.setMessage(problem);
            problemDialog.open();
          }
        }
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_REVERT_COMMIT_HEADER),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertCommitError.Message"),
            e);
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      id = FILE_CONTEXT_MENU_REVERT,
      separator = true,
      label = "i18n::GitPerspective.Menu.RevertFile.Text",
      image = "git-restore.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FILE_REVERT,
      separator = true,
      toolTip = "i18n::GitPerspective.Toolbar.RevertFile.Tooltip",
      image = "git-restore.svg")
  public void revertFile() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    String path = getSelectedFile();

    if (path == null || commit == null || commit.getParentCount() != 1) {
      return;
    }

    UIGit git = GitGuiPlugin.getInstance().getGit();
    if (git == null) {
      return;
    }
    if (showFileChangesWarning(git, path)) {
      return;
    }
    String commitId = commit.getId().name();

    // Undo what the commit did to the file: put back the version of its parent
    //
    String parentCommitId = git.getParentCommitId(commitId);
    if (parentCommitId == null) {
      return;
    }

    if (!confirmFileAction(
        "GitPerspective.Dialog.RevertFile.Header",
        "GitPerspective.Dialog.RevertFileConfirmation.Message",
        path,
        git.getShortenedName(commitId))) {
      return;
    }

    try {
      git.restorePathFromCommit(path, parentCommitId);

      commitFileAction(
          git,
          path,
          BaseMessages.getString(
              PKG,
              "GitPerspective.RevertFile.CommitMessage",
              path,
              git.getShortenedName(commitId)));

      refresh(true);
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.RevertFile.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertFileError.Message"),
          e);
    }
  }

  /** Show a precondition warning before a file action can overwrite local changes. */
  private boolean showFileChangesWarning(UIGit git, String path) {
    try {
      if (!git.hasLocalChanges(path)) {
        return false;
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.FileChangesCheckError.Header"),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.FileChangesCheckError.Message", path),
          e);
      return true;
    }

    MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.OK);
    dialog.setText(BaseMessages.getString(PKG, "GitPerspective.Dialog.FileChangesWarning.Header"));
    dialog.setMessage(
        BaseMessages.getString(PKG, "GitPerspective.Dialog.FileChangesWarning.Message", path));
    dialog.open();
    return true;
  }

  /** Ask before a file action rewrites a file and commits it. */
  private boolean confirmFileAction(String headerKey, String messageKey, String path, String name) {
    MessageBox dialog = new MessageBox(getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
    dialog.setText(BaseMessages.getString(PKG, headerKey));
    dialog.setMessage(BaseMessages.getString(PKG, messageKey, path, name));
    return dialog.open() == SWT.YES;
  }

  /**
   * Commit a single file, and say so when the file already held the content it was going to be
   * given: git has nothing to commit then.
   */
  private void commitFileAction(UIGit git, String path, String message) throws HopException {
    if (!git.commitPath(path, git.getAuthorName(VCS.WORKINGTREE), message)) {
      GitGuiPlugin.getInstance()
          .showStatusInfo(
              BaseMessages.getString(PKG, "GitPerspective.Dialog.FileUnchanged.Message", path));
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_CHERRY_PICK,
      label = "i18n::GitPerspective.Menu.CherryPickCommit.Text",
      image = "cherry-pick.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_COMMIT_CHERRY_PICK,
      toolTip = "i18n::GitPerspective.Toolbar.CherryPickCommit.Tooltip",
      image = "cherry-pick.svg")
  public void cherryPickCommit() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      UIGit uigit = GitGuiPlugin.getInstance().getGit();
      if (uigit == null) {
        return;
      }

      // Check if the git repository is clean
      if (!uigit.isClean()) {
        MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.YES | SWT.NO);
        dialog.setText(
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_CHERRY_PICK_COMMIT_HEADER));
        dialog.setMessage(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.CherryPickCommitRepositoryIsNotClean.Message"));
        dialog.open();
        return;
      }

      try {
        Git git = uigit.getGit();
        if (git != null) {
          CherryPickResult result = git.cherryPick().include(commit).setNoCommit(false).call();

          // A cherry-pick which did not go through does not throw: it reports why in its status.
          // Without a message the history just refreshed, and the repository was left in the
          // middle of a cherry-pick with nothing on screen to say so.
          //
          String problem = null;
          if (result.getStatus() == CherryPickResult.CherryPickStatus.CONFLICTING) {
            // The failing paths are only filled in for a failed cherry-pick. The files in conflict
            // are in the index.
            problem =
                BaseMessages.getString(
                    PKG,
                    "GitGuiPlugin.Dialog.CherryPickCommitConflicts.Message",
                    commit.getShortMessage(),
                    String.join("\n", new TreeSet<>(git.status().call().getConflicting())));
          } else if (result.getStatus() == CherryPickResult.CherryPickStatus.FAILED) {
            Map<String, ResolveMerger.MergeFailureReason> failingPaths = result.getFailingPaths();
            problem =
                BaseMessages.getString(
                    PKG,
                    "GitGuiPlugin.Dialog.CherryPickCommitFailed.Message",
                    commit.getShortMessage(),
                    failingPaths == null
                        ? ""
                        : String.join("\n", new TreeSet<>(failingPaths.keySet())));
          }

          refresh(true);

          if (problem != null) {
            MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.OK);
            dialog.setText(
                BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_CHERRY_PICK_COMMIT_HEADER));
            dialog.setMessage(problem);
            dialog.open();
          }
        }
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_CHERRY_PICK_COMMIT_HEADER),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CherryPickCommitError.Message"),
            e);
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      id = FILE_CONTEXT_MENU_CHERRY_PICK,
      label = "i18n::GitPerspective.Menu.CherryPickFile.Text",
      image = "cherry-pick.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FILE_CHERRY_PICK,
      toolTip = "i18n::GitPerspective.Toolbar.CherryPickFile.Tooltip",
      image = "cherry-pick.svg")
  public void cherryPickFile() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    String path = getSelectedFile();

    if (commit == null || path == null) {
      return;
    }

    UIGit git = GitGuiPlugin.getInstance().getGit();
    if (git == null) {
      return;
    }
    if (showFileChangesWarning(git, path)) {
      return;
    }
    String commitId = commit.getId().name();

    if (!confirmFileAction(
        "GitPerspective.Dialog.CherryPickFile.Header",
        "GitPerspective.Dialog.CherryPickFileConfirmation.Message",
        path,
        git.getShortenedName(commitId))) {
      return;
    }

    try {
      // Take the file the way the commit left it
      //
      git.restorePathFromCommit(path, commitId);

      commitFileAction(
          git,
          path,
          BaseMessages.getString(
              PKG,
              "GitPerspective.CherryPickFile.CommitMessage",
              path,
              git.getShortenedName(commitId)));

      refresh(true);
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitPerspective.Dialog.CherryPickFile.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CherryPickCommitError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_CHECKOUT,
      label = "i18n::GitPerspective.Menu.Checkout.Text",
      image = "ui/images/check.svg")
  public void checkoutReference() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = getSelectedReference();
    if (ref != null) {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        git.checkout(ref.getName());
        refresh(true);
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_CHECKOUT_REVISION,
      separator = true,
      label = "i18n::GitPerspective.Menu.CheckoutRevision.Text",
      image = "ui/images/check.svg")
  public void checkoutCommit() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        git.checkout(commit.getName());
        refresh(true);
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_CREATE_TAG,
      label = "i18n::GitPerspective.Menu.CreateTag.Text",
      image = "tag-add.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CREATE_TAG,
      toolTip = "i18n::GitPerspective.History.Toolbar.CreateTag.Tooltip",
      image = "tag-add.svg")
  public void addTag() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      EnterStringDialog dialog =
          new EnterStringDialog(
              getShell(),
              "",
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Tag.CreateTag.Header"),
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Tag.CreateTag.Message"));

      String name = dialog.open();
      if (name != null) {
        UIGit git = GitGuiPlugin.getInstance().getGit();
        if (git != null && git.createTag(name, commit.getId().name())) {
          refresh(false);
        }
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID,
      id = HISTORY_CONTEXT_MENU_CREATE_BRANCH,
      label = "i18n::GitPerspective.Menu.CreateBranch.Text",
      image = "branch-add.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CREATE_BRANCH,
      separator = true,
      toolTip = "i18n::GitPerspective.History.Toolbar.CreateBranch.Tooltip",
      image = "branch-add.svg")
  public void addBranchFromCommit() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    if (commit != null) {
      EnterStringDialog dialog =
          new EnterStringDialog(
              getShell(),
              "",
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Header"),
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Message"));

      String name = dialog.open();
      if (name != null) {
        UIGit git = GitGuiPlugin.getInstance().getGit();
        if (git != null && git.createBranch(name, commit.getId().name())) {
          // Refresh the explorer file, refs and commit history
          refresh(true);
        }
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_CREATE_BRANCH,
      separator = true,
      label = "i18n::GitPerspective.Menu.CreateBranchFrom.Text",
      image = "branch-add.svg")
  public void addBranchFromRef() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = getSelectedReference();
    if (ref != null) {
      EnterStringDialog dialog =
          new EnterStringDialog(
              getShell(),
              "",
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Header"),
              BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Message"));

      String name = dialog.open();
      if (name != null) {
        UIGit git = GitGuiPlugin.getInstance().getGit();
        if (git != null && git.createBranch(name, ref.getName())) {
          // Refresh the explorer file, refs and commit history
          refresh(true);
        }
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_MERGE_BRANCH,
      label = "i18n::GitPerspective.Menu.MergeInto.Text",
      image = "git-merge.svg")
  public void mergeBranch() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = getSelectedReference();
    if (ref != null) {
      try {
        UIGit git = GitGuiPlugin.getInstance().getGit();
        if (git != null) {
          String name = git.getShortenedName(ref.getName());
          git.mergeBranch(name, MergeStrategy.RECURSIVE);

          // Refresh the explorer file, refs and commit history
          refresh(true);
        }
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.MergeError.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.MergeError.Message"),
            e);
      }
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_FETCH,
      separator = true,
      label = "i18n::GitPerspective.Menu.Fetch.Text",
      image = "fetch.svg")
  @GuiToolbarElement(
      root = GitPerspective.GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = GitPerspective.TOOLBAR_ITEM_FETCH,
      separator = true,
      toolTip = "i18n::GitPerspective.History.Toolbar.Fetch.Tooltip",
      image = "fetch.svg")
  public void fetch() {
    if (!isInitialized()) {
      return;
    }
    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        git.fetch();

        // Refresh refs and commit history
        refresh(false);
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FetchError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FetchError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_PULL,
      label = "i18n::GitPerspective.Menu.Pull.Text",
      image = "pull.svg")
  @GuiToolbarElement(
      root = GitPerspective.GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = GitPerspective.TOOLBAR_ITEM_PULL,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Pull.Tooltip",
      image = "pull.svg")
  @GuiKeyboardShortcut(control = true, key = 'T')
  @GuiOsxKeyboardShortcut(control = true, key = 'T')
  public void pull() {
    if (!isInitialized()) {
      return;
    }
    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        boolean merged = git.pull();

        // Refresh the explorer file, refs and commit history
        refresh(true);

        if (merged) {
          GitGuiPlugin.getInstance()
              .showStatusMessage(
                  BaseMessages.getString(PKG, "GitGuiPlugin.Status.Pulled", git.getBranch()));
        }
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullError.Message"),
          e);
    }
  }

  @GuiToolbarElement(
      root = GitPerspective.GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = GitPerspective.TOOLBAR_ITEM_PUSH,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Push.Tooltip",
      image = "push.svg")
  public void push() {
    if (!isInitialized()) {
      return;
    }
    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        git.push();

        // Refresh refs and commit history
        refresh(false);
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER),
          BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE),
          e);
    }
  }

  /** Push the selected branch or tag in the references tree. */
  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_PUSH,
      label = "i18n::GitPerspective.Menu.Push.Text",
      image = "push.svg")
  public void pushReference() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = getSelectedReference();
    if (ref == null) {
      return;
    }
    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git != null) {
        String type = ref.getName().startsWith(Constants.R_TAGS) ? VCS.TYPE_TAG : VCS.TYPE_BRANCH;
        git.push(type, git.getShortenedName(ref.getName()));

        // Refresh refs and commit history
        refresh(false);
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER),
          BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE),
          e);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_RENAME,
      separator = true,
      label = "i18n::GitPerspective.Menu.Rename.Text",
      image = "ui/images/rename.svg")
  @GuiKeyboardShortcut(key = SWT.F2)
  @GuiOsxKeyboardShortcut(key = SWT.F2)
  public void renameReference() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = this.getSelectedReference();
    if (ref != null && wRefTree.getSelectionCount() > 0) {
      boolean isRemote = ref.getName().startsWith(Constants.R_REMOTES);
      if (!isRemote && !ref.getName().startsWith(Constants.R_HEADS)) {
        // Only branches can be renamed
        return;
      }
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git == null) {
        return;
      }
      if (isRemote && git.isRemoteHead(ref.getName())) {
        return;
      }

      String oldName = git.getShortenedName(ref.getName());
      TreeItem selectedItem = wRefTree.getSelection()[0];

      // The control that will be the editor must be a child of the Tree
      Text text = new Text(wRefTree, SWT.BORDER);
      text.setText(oldName);
      text.addListener(SWT.FocusOut, event -> text.dispose());
      text.addListener(
          SWT.KeyUp,
          event -> {
            switch (event.keyCode) {
              case SWT.CR, SWT.KEYPAD_CR:
                String newName = text.getText().trim();
                if (!Utils.isEmpty(newName) && !newName.equals(oldName)) {
                  if (isRemote) {
                    renameRemoteBranch(ref, oldName, newName);
                  } else if (git.renameBranch(oldName, newName)) {

                    // If we rename the active branch
                    if (newName.equals(git.getBranch())) {
                      GitGuiPlugin.getInstance().setBranchLabel(newName);
                    }

                    // Refresh refs and commit history
                    refresh(false);
                  }
                }
                text.dispose();

                break;
              case SWT.ESC:
                text.dispose();
                break;
              default:
                break;
            }
          });
      text.selectAll();
      text.setFocus();
      PropsUi.setLook(text);
      wRefTreeEditor.setEditor(text, selectedItem);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_REF_CONTEXT_MENU_PARENT_ID,
      id = REF_CONTEXT_MENU_DELETE,
      label = "i18n::GitPerspective.Menu.Delete.Text",
      image = "ui/images/delete.svg")
  @GuiKeyboardShortcut(key = SWT.DEL)
  @GuiOsxKeyboardShortcut(key = SWT.DEL)
  public void deleteReference() {
    if (!isInitialized()) {
      return;
    }
    Ref ref = this.getSelectedReference();
    if (ref != null) {
      if (ref.getName().startsWith(Constants.R_HEADS)) {
        deleteBranch(ref);
      } else if (ref.getName().startsWith(Constants.R_REMOTES)) {
        deleteRemoteBranch(ref);
      } else if (ref.getName().startsWith(Constants.R_TAGS)) {
        deleteTag(ref);
      }
    }
  }

  protected void deleteBranch(Ref ref) {
    if (ref != null) {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git == null) {
        return;
      }
      String name = git.getShortenedName(ref.getName());
      if (GitBranchActions.deleteLocalBranch(getShell(), git, name)) {
        // Refresh refs and commit history
        refresh(false);
      }
    }
  }

  /**
   * Delete a branch on the remote. The branch is gone for everyone once this is pushed, so ask
   * first and name the remote in the question.
   */
  protected void deleteRemoteBranch(Ref ref) {
    if (ref == null) {
      return;
    }
    UIGit git = GitGuiPlugin.getInstance().getGit();
    if (git == null) {
      return;
    }
    String name = git.getShortenedName(ref.getName());

    // The default branch of the remote is protected against an accidental delete
    if (git.isRemoteHead(ref.getName())) {
      return;
    }

    MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.YES | SWT.NO);
    dialog.setText(
        BaseMessages.getString(
            PKG, "GitGuiPlugin.Dialog.Branch.DeleteRemoteBranchConfirmation.Header"));
    dialog.setMessage(
        BaseMessages.getString(
            PKG,
            "GitGuiPlugin.Dialog.Branch.DeleteRemoteBranchConfirmation.Message",
            getBranchOnRemote(name),
            getRemoteName(name)));

    if (dialog.open() == SWT.YES) {
      try {
        git.deleteRemoteBranch(ref.getName());
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE),
            e);
      }

      // Refresh refs and commit history
      refresh(false);
    }
  }

  /**
   * Rename a branch on the remote. Git can't rename over the wire: the branch is pushed under its
   * new name and the old one is deleted, so ask before doing it.
   *
   * @param ref the remote tracking ref of the branch
   * @param oldName the current name including the remote, e.g. origin/feature
   * @param newName the new name as typed by the user, with or without the remote prefix
   */
  private void renameRemoteBranch(Ref ref, String oldName, String newName) {
    UIGit git = GitGuiPlugin.getInstance().getGit();
    if (git == null) {
      return;
    }

    // The tree shows remote branches with their remote in front of them. Accept a new name with
    // or without it, the branch is renamed on the same remote either way.
    //
    String remote = getRemoteName(oldName);
    String newBranchName = newName.startsWith(remote + "/") ? getBranchOnRemote(newName) : newName;

    if (Utils.isEmpty(newBranchName)
        || !Repository.isValidRefName(Constants.R_HEADS + newBranchName)) {
      MessageBox box = new MessageBox(getShell(), SWT.ICON_ERROR | SWT.OK);
      box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.InvalidName.Header"));
      box.setMessage(
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.InvalidName.Message", newName));
      box.open();
      return;
    }

    MessageBox dialog = new MessageBox(getShell(), SWT.ICON_WARNING | SWT.YES | SWT.NO);
    dialog.setText(
        BaseMessages.getString(
            PKG, "GitGuiPlugin.Dialog.Branch.RenameRemoteBranchConfirmation.Header"));
    dialog.setMessage(
        BaseMessages.getString(
            PKG,
            "GitGuiPlugin.Dialog.Branch.RenameRemoteBranchConfirmation.Message",
            getBranchOnRemote(oldName),
            newBranchName,
            remote));

    if (dialog.open() == SWT.YES) {
      try {
        git.renameRemoteBranch(ref.getName(), newBranchName);
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE),
            e);
      }

      // Refresh refs and commit history
      refresh(false);
    }
  }

  /** The remote in a shortened remote branch name: origin/feature/hop gives origin. */
  private static String getRemoteName(String shortenedName) {
    int slashIndex = shortenedName.indexOf('/');
    return slashIndex < 0 ? shortenedName : shortenedName.substring(0, slashIndex);
  }

  /** The branch name in a shortened remote branch name: origin/feature/hop gives feature/hop. */
  private static String getBranchOnRemote(String shortenedName) {
    int slashIndex = shortenedName.indexOf('/');
    return slashIndex < 0 ? shortenedName : shortenedName.substring(slashIndex + 1);
  }

  protected void deleteTag(Ref ref) {
    if (ref != null) {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git == null) {
        return;
      }
      String name = git.getShortenedName(ref.getName());

      MessageBox dialog = new MessageBox(getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
      dialog.setText(
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Tag.DeleteTagConfirmation.Header"));
      dialog.setMessage(
          BaseMessages.getString(
              PKG, "GitGuiPlugin.Dialog.Tag.DeleteTagConfirmation.Message", name));

      if (dialog.open() == SWT.YES) {
        if (git.deleteTag(name) && git.hasRemote()) {
          deleteRemoteTag(git, name);
        }

        // Refresh refs and commit history
        refresh(false);
      }
    }
  }

  /** Ask to delete the tag on the remote as well, deleting it locally only leaves it there. */
  private void deleteRemoteTag(UIGit git, String name) {
    MessageBox dialog = new MessageBox(getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
    dialog.setText(
        BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Tag.DeleteRemoteTagConfirmation.Header"));
    dialog.setMessage(
        BaseMessages.getString(
            PKG, "GitGuiPlugin.Dialog.Tag.DeleteRemoteTagConfirmation.Message", name));

    if (dialog.open() == SWT.YES) {
      try {
        git.deleteRemoteTag(name);
      } catch (Exception e) {
        new ErrorDialog(
            getShell(),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_HEADER),
            BaseMessages.getString(PKG, CONST_GIT_GUI_PLUGIN_DIALOG_PUSH_ERROR_MESSAGE),
            e);
      }
    }
  }

  /**
   * Sets the diff text in the appropriate widget (colored styled text for desktop, plain text for
   * web).
   */
  private void setDiffText(String text) {
    if (text == null) {
      text = "";
    }
    if (wDiffStyled != null) {
      // Desktop: Use colored diff.
      ((DiffStyledTextComp) wDiffStyled).setDiffText(text);
    } else if (wDiffText != null) {
      // Web: Use plain text
      wDiffText.setText(text);
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_SHOW_HIDDEN,
      separator = true,
      toolTip = "i18n::GitPerspective.Toolbar.ShowHiddenAllRef.Tooltip",
      image = "ui/images/hide.svg")
  public void showAllRef() {
    if (!isInitialized()) {
      return;
    }
    showAllRef = !showAllRef;

    // Update toolbar item icon
    if (this.historyToolBarWidgets != null) {
      ToolItem toolItem = this.historyToolBarWidgets.findToolItem(TOOLBAR_ITEM_SHOW_HIDDEN);
      if (toolItem != null && !toolItem.isDisposed()) {
        if (showAllRef) {
          toolItem.setImage(GuiResource.getInstance().getImageShow());
        } else {
          toolItem.setImage(GuiResource.getInstance().getImageHide());
        }
      }
    }

    // Save options
    storePerspectiveSettings();

    refresh();
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      id = FILE_CONTEXT_MENU_SHOW_TEXT_DIFF,
      label = "i18n::GitPerspective.Menu.ShowTextDiff.Text",
      image = "diff-text.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FILE_SHOW_TEXT_DIFF,
      toolTip = "i18n::GitPerspective.Toolbar.ShowTextDiff.Tooltip",
      image = "diff-text.svg")
  @GuiKeyboardShortcut(control = true, key = 'D')
  @GuiOsxKeyboardShortcut(control = true, key = 'D')
  public void showTextDiff() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    String fileName = getSelectedFile();

    if (fileName == null || commit == null) {
      return;
    }

    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git == null) {
        return;
      }
      String commitIdNew = commit.getId().name();
      String commitIdOld = git.getParentCommitId(commitIdNew);

      if (commitIdOld == null) {
        return; // No parent to compare to
      }
      if (commitIdNew.equals(commitIdOld)) {
        return; // No changes expected
      }

      GitGuiPlugin.getInstance().showTextFileDiff(fileName, commitIdNew, commitIdOld);
    } catch (Exception e) {
      new ErrorDialog(getShell(), "Error", "Error while doing text diff on file : " + fileName, e);
    }
  }

  @GuiMenuElement(
      root = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_FILE_CONTEXT_MENU_PARENT_ID,
      id = FILE_CONTEXT_MENU_SHOW_GRAPH_DIFF,
      label = "i18n::GitPerspective.Menu.ShowGraphDiff.Text",
      image = "diff-graph.svg")
  @GuiToolbarElement(
      root = GUI_PLUGIN_FILE_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FILE_SHOW_GRAPH_DIFF,
      toolTip = "i18n::GitPerspective.Toolbar.ShowGraphDiff.Tooltip",
      image = "diff-graph.svg")
  @GuiKeyboardShortcut(control = true, shift = true, key = 'D')
  @GuiOsxKeyboardShortcut(control = true, shift = true, key = 'D')
  public void showGraphDiff() {
    if (!isInitialized()) {
      return;
    }
    RevCommit commit = getSelectedCommit();
    String fileName = getSelectedFile();

    if (fileName == null || commit == null) {
      return;
    }

    try {
      UIGit git = GitGuiPlugin.getInstance().getGit();
      if (git == null) {
        return;
      }
      String commitIdNew = commit.getId().name();
      String commitIdOld = git.getParentCommitId(commitIdNew);

      if (commitIdOld == null) {
        return; // No parent to compare to
      }
      if (commitIdNew.equals(commitIdOld)) {
        return; // No changes expected
      }

      ExplorerPerspective perspective = HopGui.getExplorerPerspective();
      if (perspective != null
          && perspective.getPipelineFileType() != null
          && perspective.getPipelineFileType().isHandledBy(fileName, false)) {
        // A pipeline
        GitGuiPlugin.getInstance().showPipelineFileDiff(fileName, commitIdNew, commitIdOld);
      } else if (perspective != null
          && perspective.getWorkflowFileType() != null
          && perspective.getWorkflowFileType().isHandledBy(fileName, false)) {
        // A workflow
        GitGuiPlugin.getInstance().showWorkflowFileDiff(fileName, commitIdNew, commitIdOld);
      }

    } catch (Exception e) {
      new ErrorDialog(
          getShell(), "Error", "Error while doing visual diff on file : " + fileName, e);
    }
  }

  private void storePerspectiveSettings() {
    try {
      HopConfig.setGuiProperty(OPTION_SHOW_ALL_REF, showAllRef ? "Y" : "N");
      HopConfig.getInstance().saveToFile();
    } catch (HopException e) {
      // Ignore, already logged by saveToFile function
    }
  }

  private void restorePerspectiveSettings() {
    showAllRef = Const.toBoolean(HopConfig.getGuiProperty(OPTION_SHOW_ALL_REF));

    // Update toolbar item icon
    ToolItem toolItem = this.historyToolBarWidgets.findToolItem(TOOLBAR_ITEM_SHOW_HIDDEN);
    if (toolItem != null) {
      if (showAllRef) {
        toolItem.setImage(GuiResource.getInstance().getImageShow());
      } else {
        toolItem.setImage(GuiResource.getInstance().getImageHide());
      }
    }
  }

  public void updateGui() {
    if (!isInitialized()) {
      return;
    }
    if (wHistoryTable.getDisplay() != org.eclipse.swt.widgets.Display.getCurrent()) {
      wHistoryTable.getDisplay().asyncExec(this::updateGui);
      return;
    }
    UIGit git = GitGuiPlugin.getInstance().getGit();

    boolean isGitEnabled = git != null;
    boolean isCommitSelected = false;
    boolean isCommitInCurrentBranch = false;
    boolean hasSingleParent = false;

    if (isGitEnabled) {
      RevCommit commit = getSelectedCommit();
      if (commit != null) {
        isCommitSelected = true;
        isCommitInCurrentBranch = isCommitInCurrentBranch(commit);
        hasSingleParent = commit.getParentCount() == 1;
      }
    }

    if (wRefTree != null && !wRefTree.isDisposed()) {
      wRefTree.setEnabled(isGitEnabled);
    }
    if (wHistoryToolBar != null && !wHistoryToolBar.isDisposed()) {
      wHistoryToolBar.setEnabled(isGitEnabled);
    }
    if (wHistoryTable != null && !wHistoryTable.isDisposed()) {
      wHistoryTable.setEnabled(isGitEnabled);
    }
    if (wFileToolBar != null && !wFileToolBar.isDisposed()) {
      wFileToolBar.setEnabled(isGitEnabled);
    }
    if (wFileTree != null && !wFileTree.isDisposed()) {
      wFileTree.setEnabled(isGitEnabled);
    }

    if (historyToolBarWidgets != null) {
      historyToolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_CREATE_BRANCH, isCommitSelected);
      historyToolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_CREATE_TAG, isCommitSelected);
      historyToolBarWidgets.enableToolbarItem(
          TOOLBAR_ITEM_COMMIT_CHERRY_PICK, isCommitSelected && !isCommitInCurrentBranch);
    }

    String selectFile = getSelectedFile();
    boolean isFileSelected = selectFile != null;
    if (fileToolBarWidgets != null) {
      fileToolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_FILE_SHOW_TEXT_DIFF, isFileSelected);
      fileToolBarWidgets.enableToolbarItem(
          TOOLBAR_ITEM_FILE_SHOW_GRAPH_DIFF, FileTypeUtils.isHopFileType(selectFile));
      // Reverting a file puts back the version of the commit's parent, which a root commit does not
      // have and a merge commit has more than one of
      fileToolBarWidgets.enableToolbarItem(
          TOOLBAR_ITEM_FILE_REVERT, isFileSelected && hasSingleParent);
      fileToolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_FILE_CHERRY_PICK, isFileSelected);
    }
  }

  protected void createHistoryTable(Composite parent) {

    Composite composite = new Composite(parent, SWT.BORDER);
    composite.setLayout(new FormLayout());
    composite.setLayoutData(FormDataBuilder.builder().fullSize().result());
    PropsUi.setLook(composite);

    // Create toolbar
    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(composite, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);

    historyToolBarWidgets = new GuiToolbarWidgets();
    historyToolBarWidgets.registerGuiPluginObject(this);
    historyToolBarWidgets.createToolbarWidgets(
        toolBarContainer, GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID);

    wHistoryToolBar = toolBarContainer.getControl();
    wHistoryToolBar.setLayoutData(FormDataBuilder.builder().fullWidth().top().result());
    wHistoryToolBar.pack();
    PropsUi.setLook(wHistoryToolBar, Props.WIDGET_STYLE_TOOLBAR);

    wHistoryTable = new Table(composite, SWT.FULL_SELECTION);
    wHistoryTable.setHeaderVisible(true);
    wHistoryTable.setLinesVisible(false);
    wHistoryTable.setLayoutData(
        FormDataBuilder.builder().fullWidth().top(wHistoryToolBar).bottom().result());
    PropsUi.setLook(wHistoryTable);

    TableColumn graphColumn = new TableColumn(wHistoryTable, SWT.NONE);
    graphColumn.setText(BaseMessages.getString(PKG, "GitPerspective.History.ColumnGraph.Label"));
    graphColumn.setResizable(true);
    graphColumn.setWidth(300);
    TableColumn messageColumn = new TableColumn(wHistoryTable, SWT.NONE);
    messageColumn.setText(
        BaseMessages.getString(PKG, "GitPerspective.History.ColumnMessage.Label"));
    messageColumn.setWidth(800);
    TableColumn userColumn = new TableColumn(wHistoryTable, SWT.NONE);
    userColumn.setText(BaseMessages.getString(PKG, "GitPerspective.History.ColumnAuthor.Label"));
    userColumn.setWidth(200);
    TableColumn dateColumn = new TableColumn(wHistoryTable, SWT.NONE);
    dateColumn.setText(BaseMessages.getString(PKG, "GitPerspective.History.ColumnDate.Label"));
    dateColumn.setWidth(180);
    TableColumn commitColumn = new TableColumn(wHistoryTable, SWT.NONE);
    commitColumn.setText(BaseMessages.getString(PKG, "GitPerspective.History.ColumnCommit.Label"));
    commitColumn.setWidth(120);

    plotRenderer = new SwtCommitRenderer();
    if (EnvironmentUtils.getInstance().isWeb()) {
      GC measureGc = new GC(wHistoryTable);
      svgRenderer =
          new SvgCommitRenderer(measureGc, wHistoryTable.getFont(), wHistoryTable.getBackground());
      wHistoryTable.addListener(
          SWT.Dispose,
          event -> {
            disposeHistoryImages();
            measureGc.dispose();
          });
    }

    wHistoryTable.addListener(SWT.Selection, this::selectCommit);

    // Create context menu
    Menu menu = new Menu(wHistoryTable);
    historyMenuWidgets = new GuiMenuWidgets();
    historyMenuWidgets.registerGuiPluginObject(this);
    historyMenuWidgets.createMenuWidgets(
        GUI_PLUGIN_HISTORY_CONTEXT_MENU_PARENT_ID, getShell(), menu);
    wHistoryTable.setMenu(menu);
    wHistoryTable.addListener(
        SWT.MenuDetect,
        event -> {
          RevCommit commit = getSelectedCommit();
          if (commit != null) {

            boolean isCommitInCurrentBranch = isCommitInCurrentBranch(commit);

            setMenuItemEnabled(
                historyMenuWidgets, HISTORY_CONTEXT_MENU_RESET, isCommitInCurrentBranch);

            // Revert commit with multiple parents isn't allowed
            setMenuItemEnabled(
                historyMenuWidgets,
                HISTORY_CONTEXT_MENU_REVERT_COMMIT,
                isCommitInCurrentBranch && commit.getParentCount() == 1);

            setMenuItemEnabled(
                historyMenuWidgets, HISTORY_CONTEXT_MENU_CHERRY_PICK, !isCommitInCurrentBranch);

          } else {
            event.doit = false;
          }
        });

    wHistoryTable.addListener(
        SWT.PaintItem,
        event -> {
          if (event.index > 0) return;

          // Enable antialiasing early
          if (enableAntialias) {
            try {
              event.gc.setAntialias(SWT.ON);
            } catch (SWTException e) {
              this.enableAntialias = false;
            }
          }

          plotRenderer.setCurrentBranch(GitGuiPlugin.getInstance().getGit().getBranch());
          Object data = event.item.getData();
          if (data == null) {
            plotRenderer.paintWorkingDirectory(event);
          } else {
            PlotCommit<SwtCommitList.Lane> commit = (PlotCommit<SwtCommitList.Lane>) data;
            plotRenderer.paintCommit(event, commit);
          }
        });
  }

  /** Filter the history on the search text once typing pauses. */
  private void scheduleSearch() {
    if (wSearchText == null || wSearchText.isDisposed()) {
      return;
    }
    Display display = wSearchText.getDisplay();
    display.timerExec(-1, searchRunnable);
    display.timerExec(ConstUi.FILTER_DEBOUNCE_MS, searchRunnable);
  }

  private void search() {
    if (wSearchText == null || wSearchText.isDisposed()) {
      return;
    }

    String search = wSearchText.getText().trim();
    if (plotRenderer != null) {
      plotRenderer.setFiltered(!Utils.isEmpty(search));
    }
    if (svgRenderer != null) {
      svgRenderer.setFiltered(!Utils.isEmpty(search));
    }

    if (GitGuiPlugin.getInstance().getGit() == null) {
      return;
    }

    refreshHistory();
  }

  protected void createDiffView(Composite parent) {
    if (EnvironmentUtils.getInstance().isWeb()) {
      // Hop Web: Use plain Text widget
      wDiffText = new Text(parent, SWT.MULTI | SWT.BORDER | SWT.H_SCROLL | SWT.V_SCROLL);
      wDiffText.setEditable(false);
      PropsUi.setLook(wDiffText);

      wDiff = wDiffText;
    } else {
      // Desktop: Use DiffStyledTextComp for colored diff
      wDiffStyled =
          new DiffStyledTextComp(
              hopGui.getVariables(), parent, SWT.MULTI | SWT.BORDER | SWT.H_SCROLL | SWT.V_SCROLL);
      // styleType STYLE_TYPE_DIFF is set by DiffStyledTextComp constructor
      PropsUi.setLook(wDiffStyled, Props.WIDGET_STYLE_FIXED);

      wDiff = wDiffStyled;
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_HISTORY_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_REFRESH,
      toolTip = "i18n::GitPerspective.Toolbar.Refresh.Tooltip",
      image = "ui/images/refresh.svg")
  @GuiKeyboardShortcut(key = SWT.F5)
  @GuiOsxKeyboardShortcut(key = SWT.F5)
  public void refresh() {
    refresh(false);
  }

  /**
   * Refreshes the Git perspective and optionally refreshing others perspectives.
   *
   * @param refreshAll A boolean flag indicating whether the file explorer and metadata perspective
   *     should be refreshed.
   */
  public void refresh(boolean refreshAll) {
    if (!isInitialized()) {
      return;
    }
    if (wHistoryTable.getDisplay() != org.eclipse.swt.widgets.Display.getCurrent()) {
      wHistoryTable.getDisplay().asyncExec(() -> refresh(refreshAll));
      return;
    }
    try {
      UIGit uiGit = GitGuiPlugin.getInstance().getGit();

      // Drop UI state bound to the previous repository before reading selection / rebuilding.
      // Otherwise updateGui() would parse stale RevCommit ids against the newly opened repo
      // (MissingObjectException after project switch). See issue #7520.
      clearGitUiState();

      if (uiGit == null) {
        updateGui();
        return;
      }

      // Refresh the file explorer perspective (file tree, change colors...)
      // Refresh the metadata perspective (if file metadata provider)
      if (refreshAll) {
        ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
        if (explorerPerspective != null) {
          explorerPerspective.refresh();
        }
        MetadataPerspective metadataPerspective = MetadataPerspective.getInstance();
        if (metadataPerspective != null) {
          metadataPerspective.refresh();
        }
      }

      uncommittedChanges = GitGuiPlugin.getInstance().getRepositoryChangedFiles().size();
      refreshRef(uiGit.getGit());
      refreshHistory(Constants.HEAD);
      updateGui();
    } catch (Exception e) {
      LogChannel.UI.logError("Error refresh git history", e);
    }
  }

  private void setGraphImage(TableItem item, Image image) {
    if (image != null) {
      historyImages.add(image);
      item.setImage(0, image);
    }
  }

  private void disposeHistoryImages() {
    for (Image image : historyImages) {
      if (!image.isDisposed()) {
        image.dispose();
      }
    }
    historyImages.clear();
  }

  /**
   * Clears ref/history/file widgets and the diff view. Must run before rebuilding after a
   * repository switch so no RevCommit/Ref from the previous repo remains selected.
   */
  protected void clearGitUiState() {
    if (wRefTree != null && !wRefTree.isDisposed()) {
      wRefTree.removeAll();
    }
    if (wHistoryTable != null && !wHistoryTable.isDisposed()) {
      wHistoryTable.removeAll();
    }
    disposeHistoryImages();
    if (wFileTree != null && !wFileTree.isDisposed()) {
      wFileTree.removeAll();
    }
    setDiffText(null);
  }

  protected void refreshRef(Git git) {
    if (!isInitialized() || wRefTree == null || wRefTree.isDisposed() || git == null) {
      return;
    }
    try {
      wRefTree.setRedraw(false);
      wRefTree.removeAll();

      UIGit uiGit = GitGuiPlugin.getInstance().getGit();
      String currentBranch = uiGit != null ? uiGit.getBranch() : null;

      // Local branches
      TreeItem localItem = new TreeItem(wRefTree, SWT.NONE);
      localItem.setText(BaseMessages.getString(PKG, "GitPerspective.Ref.Local.Label"));
      localItem.setImage(GitResource.getInstance().getLocalImage());
      for (Ref ref : git.branchList().call()) {
        if (ref.isSymbolic()) continue;
        String name = Repository.shortenRefName(ref.getName());
        TreeItem item = new TreeItem(localItem, SWT.NONE);
        item.setText(name);
        item.setImage(GitResource.getInstance().getBranchImage());
        item.setData(ref);

        if (name.equals(currentBranch)) {
          item.setImage(GuiResource.getInstance().getImageCheck());
          item.setFont(GuiResource.getInstance().getFontBold());
        }
      }

      // Remote branches
      TreeItem remoteItem = new TreeItem(wRefTree, SWT.NONE);
      remoteItem.setText(BaseMessages.getString(PKG, "GitPerspective.Ref.Remote.Label"));
      remoteItem.setImage(GitResource.getInstance().getRemoteImage());
      remoteItem.setData(REMOTE_TREE_NODE);
      for (Ref ref : git.branchList().setListMode(ListBranchCommand.ListMode.REMOTE).call()) {
        if (ref.isSymbolic()) continue;
        TreeItem item = new TreeItem(remoteItem, SWT.NONE);
        item.setText(Repository.shortenRefName(ref.getName()));
        item.setImage(GitResource.getInstance().getBranchImage());
        item.setData(ref);
      }

      // Tags
      TreeItem tagsItem = new TreeItem(wRefTree, SWT.NONE);
      tagsItem.setText(BaseMessages.getString(PKG, "GitPerspective.Ref.Tags.Label"));
      tagsItem.setImage(GitResource.getInstance().getTagImage());
      for (Ref ref : git.tagList().call()) {
        TreeItem item = new TreeItem(tagsItem, SWT.NONE);
        item.setText(Repository.shortenRefName(ref.getName()));
        item.setImage(GitResource.getInstance().getTagImage());
        item.setData(ref);
      }

      TreeMemory.setExpandedFromMemory(wRefTree, GIT_PERSPECTIVE_REF_TREE);

      if (!wRefTree.isDisposed()) {
        wRefTree.setRedraw(true);
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error refresh git commit history", e);
    }
  }

  public static class VirtualPlotCommit extends PlotCommit<SwtCommitList.Lane> {
    private static final PersonIdent AUTHOR = new PersonIdent("Index", "staged@changes");

    public VirtualPlotCommit(AnyObjectId id, RevCommit headCommit) {
      super(id);

      this.parents = new RevCommit[1];
      this.parents[0] = headCommit;

      if (headCommit != null) {
        this.parents = new RevCommit[1];
        this.parents[0] = headCommit;
        // this.lane = headCommit.lane;

        try {
          Field field = PlotCommit.class.getDeclaredField("lane");
          field.setAccessible(true);
          field.set(this, new SwtCommitList.Lane(GuiResource.getInstance().getColorGray()));

        } catch (Exception e) {
          // Ignore
        }
      }
    }
  }

  /** Refresh git commit history */
  protected void refreshHistory() {
    refreshHistory(null);
  }

  protected void refreshHistory(String startRef) {
    if (!isInitialized()) {
      return;
    }
    UIGit uiGit = GitGuiPlugin.getInstance().getGit();
    if (uiGit == null) {
      return;
    }
    Git git = uiGit.getGit();
    if (git == null) {
      return;
    }

    DateTimeFormatter formatter =
        DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm").withZone(ZoneId.systemDefault());

    try {
      Repository repository = git.getRepository();
      try (PlotWalk walk = new PlotWalk(repository)) {

        ObjectId startCommitId = null;
        if (!Utils.isEmpty(startRef)) {
          startCommitId = repository.resolve(startRef);
        }

        List<RevCommit> marks = new ArrayList<>();

        // Always show HEAD
        ObjectId headId = repository.resolve(Constants.HEAD);
        if (headId != null) {
          marks.add(walk.parseCommit(headId));
        }

        // Show add all branches and tags
        if (showAllRef) {
          for (Ref ref : git.branchList().call()) {
            RevCommit commit = walk.parseCommit(ref.getObjectId());
            if (!marks.contains(commit)) {
              marks.add(commit);
            }
          }
        } else if (startCommitId != null) {
          marks.add(walk.parseCommit(startCommitId));
        }

        if (!marks.isEmpty()) {
          walk.markStart(marks);
        }

        SwtCommitList plotList = new SwtCommitList();
        plotList.source(walk);
        plotList.fillTo(Integer.MAX_VALUE);

        if (wHistoryTable != null && !wHistoryTable.isDisposed()) {
          wHistoryTable.setRedraw(false);
          wHistoryTable.removeAll();
          disposeHistoryImages();
          int graphWidth = wHistoryTable.getColumn(0).getWidth();
          if (svgRenderer != null) {
            svgRenderer.setCurrentBranch(uiGit.getBranch());
            // Every graph image is exactly one row high, so the lanes join up from row to row:
            // RAP would otherwise add the cell padding to the image height and leave gaps. With
            // the table empty, the natural height is the font's, measured now and not on creation
            // when RAP only has an estimate.
            wHistoryTable.setData(RWT_CUSTOM_ITEM_HEIGHT, null);
            historyRowHeight = wHistoryTable.getItemHeight();
            wHistoryTable.setData(RWT_CUSTOM_ITEM_HEIGHT, historyRowHeight);
          }

          // Check if there are changes in the working directory
          if (uncommittedChanges > 0) {
            TableItem item = new TableItem(wHistoryTable, SWT.NONE);
            item.setText(
                1,
                BaseMessages.getString(
                    PKG, "GitPerspective.History.UncommittedChanges.Label", uncommittedChanges));
            item.setForeground(GuiResource.getInstance().getColorGray());
            if (svgRenderer != null) {
              setGraphImage(
                  item, svgRenderer.createWorkingDirectoryImage(graphWidth, historyRowHeight));
            }
          }

          String search =
              (wSearchText != null && !wSearchText.isDisposed())
                  ? wSearchText.getText().toLowerCase().trim()
                  : "";

          TableItem selectedItem = null;
          for (PlotCommit<SwtCommitList.Lane> commit : plotList) {
            String message = commit.getShortMessage();
            String author = commit.getAuthorIdent().getName();
            String id = commit.getId().abbreviate(Constants.OBJECT_ID_ABBREV_STRING_LENGTH).name();

            // Apply filter if the search text is not empty
            if (!search.isEmpty()
                && !message.toLowerCase().contains(search)
                && !author.toLowerCase().contains(search)
                && !id.toLowerCase().contains(search)) {
              continue;
            }

            TableItem item = new TableItem(wHistoryTable, SWT.NONE);
            item.setText(1, message);
            item.setText(2, author);
            item.setText(
                3,
                formatter
                    .withZone(commit.getCommitterIdent().getZoneId())
                    .format(commit.getCommitterIdent().getWhenAsInstant()));
            item.setText(4, id);
            item.setData(commit);
            if (svgRenderer != null) {
              setGraphImage(
                  item, svgRenderer.createCommitImage(commit, graphWidth, historyRowHeight));
            }

            if (startCommitId != null && commit.getId().equals(startCommitId)) {
              selectedItem = item;
            }
          }

          if (selectedItem != null) {
            wHistoryTable.setSelection(selectedItem);
          }

          wHistoryTable.setRedraw(true);
          wHistoryTable.redraw();
        }

        refreshFiles();
      }
    } catch (Exception e) {
      LogChannel.UI.logError("Error refresh git history", e);
    }
  }

  protected Shell getShell() {
    if (wSashForm != null && !wSashForm.isDisposed()) {
      return wSashForm.getShell();
    }
    if (hopGui != null) {
      return hopGui.getShell();
    }
    HopGui currentHop = HopGui.peekInstance();
    return currentHop != null ? currentHop.getShell() : null;
  }

  @Override
  public Control getControl() {
    return wSashForm;
  }

  @Override
  public List<IGuiContextHandler> getContextHandlers() {
    return List.of();
  }
}
