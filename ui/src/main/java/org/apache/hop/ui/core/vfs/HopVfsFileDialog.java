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

package org.apache.hop.ui.core.vfs;

import java.text.DecimalFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.io.IOCase;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileContent;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.search.SearchMatcher;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.history.AuditList;
import org.apache.hop.history.AuditManager;
import org.apache.hop.history.AuditState;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.EnterStringDialog;
import org.apache.hop.ui.core.dialog.IDirectoryDialog;
import org.apache.hop.ui.core.dialog.IFileDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.HopNamespace;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.core.gui.WindowProperty;
import org.apache.hop.ui.core.widget.FolderTreeIcons;
import org.apache.hop.ui.core.widget.HopTree;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.NamingSchemeWidgetSupport;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.core.widget.TreeUtil;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiKeyHandler;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.file.HopFileTypePluginType;
import org.apache.hop.ui.hopgui.file.HopFileTypeRegistry;
import org.apache.hop.ui.hopgui.file.IHopFileType;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.custom.TreeEditor;
import org.eclipse.swt.dnd.DND;
import org.eclipse.swt.dnd.DragSource;
import org.eclipse.swt.dnd.DragSourceAdapter;
import org.eclipse.swt.dnd.DragSourceEvent;
import org.eclipse.swt.dnd.DropTarget;
import org.eclipse.swt.dnd.DropTargetAdapter;
import org.eclipse.swt.dnd.DropTargetEvent;
import org.eclipse.swt.dnd.TextTransfer;
import org.eclipse.swt.events.MenuAdapter;
import org.eclipse.swt.events.MenuEvent;
import org.eclipse.swt.events.ShellAdapter;
import org.eclipse.swt.events.ShellEvent;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.List;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swt.widgets.ToolItem;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeColumn;
import org.eclipse.swt.widgets.TreeItem;

@GuiPlugin(name = "File Browser", description = "Allows you to browse to local or VFS locations")
public class HopVfsFileDialog implements IFileDialog, IDirectoryDialog {

  private static final Class<?> PKG = HopVfsFileDialog.class;

  public static final String BOOKMARKS_AUDIT_TYPE =
      org.apache.hop.ui.hopgui.vfs.explorer.VfsBookmarks.AUDIT_TYPE;
  public static final String DIALOG_STATE_TYPE = "vfs-dialog-state";
  public static final String DIALOG_STATE_NAME = "vfs-dialog-state";
  public static final String DIALOG_STATE_VALUE_SORT_INDEX = "sortIndex";
  public static final String DIALOG_STATE_VALUE_SORT_ASCENDING = "sortAscending";

  public static final String BOOKMARKS_TOOLBAR_PARENT_ID = "HopVfsFileDialog-BookmarksToolbar";
  private static final String BOOKMARKS_ITEM_ID_BOOKMARKS = "0000-bookmarks";
  private static final String BOOKMARKS_ITEM_ID_BOOKMARK_ADD = "0010-bookmark-add";
  private static final String BOOKMARKS_ITEM_ID_BOOKMARK_GOTO = "0020-bookmark-goto";
  private static final String BOOKMARKS_ITEM_ID_BOOKMARK_REMOVE = "0030-bookmark-remove";

  public static final String NAVIGATE_TOOLBAR_PARENT_ID = "HopVfsFileDialog-NavigateToolbar";
  private static final String NAVIGATE_ITEM_ID_NAVIGATE_HOME = "0000-navigate-home";
  private static final String NAVIGATE_ITEM_ID_NAVIGATE_UP = "0010-navigate-up";
  private static final String NAVIGATE_ITEM_ID_NAVIGATE_PREVIOUS = "0100-navigate-previous";
  private static final String NAVIGATE_ITEM_ID_NAVIGATE_NEXT = "0110-navigate-next";
  private static final String NAVIGATE_ITEM_ID_REFRESH_ALL = "9999-refresh-all";

  public static final String BROWSER_TOOLBAR_PARENT_ID = "HopVfsFileDialog-BrowserToolbar";
  private static final String BROWSER_ITEM_ID_CREATE_FOLDER = "0020-create-folder";
  private static final String BROWSER_ITEM_ID_DRILL_INTO = "0030-drill-into";
  private static final String BROWSER_ITEM_ID_SHOW_HIDDEN = "0200-show-hidden";
  private static final String BROWSER_ITEM_ID_DELETE = "0100-delete";
  private static final String BROWSER_ITEM_ID_RENAME = "0110-rename";
  public static final String CONST_HOP_VFS_FILE_DIALOG_YES_LABEL = "HopVfsFileDialog.Yes.Label";
  public static final String CONST_HOP_VFS_FILE_DIALOG_NO_LABEL = "HopVfsFileDialog.No.Label";

  private Shell parent;

  @Setter @Getter private IVariables variables;

  @Getter private String text;
  private String fileName;
  private String filterPath;

  @Getter private String[] filterExtensions;

  @Getter private String[] filterNames;

  private PropsUi props;

  private List wBookmarks;
  private TextVar wFilename;

  private Text wDetails;
  private Tree wBrowser;
  private TreeEditor wBrowserEditor;

  /** search file/folder */
  private String filterText = "";

  private SearchMatcher filterMatcher = new SearchMatcher("", false, false, true);

  @Setter @Getter private boolean showingHiddenFiles;

  private Shell shell;

  Map<String, FileObject> fileObjectsMap;

  @Setter @Getter private Map<String, String> bookmarks;

  @Setter @Getter private FileObject activeFileObject;

  @Setter @Getter private FileObject activeFolder;

  private Image folderImage;
  private Image fileImage;

  private static HopVfsFileDialog instance;

  private java.util.List<String> navigationHistory;
  private int navigationIndex;

  private GuiToolbarWidgets navigateToolbarWidgets;
  private GuiToolbarWidgets browserToolbarWidgets;
  private GuiToolbarWidgets bookmarksToolbarWidgets;
  private Button wOk;
  private Combo wFilters;

  @Getter private String message;

  @Setter @Getter private boolean browsingDirectories;

  @Setter @Getter private boolean savingFile;
  private boolean folderAndFile;

  /** Set before opening the dialog to let the user select more than one file. */
  private boolean multiSelection;

  /** Full paths of the files that were selected when more than one file was picked. */
  private String[] selectedFilenames;

  @Setter @Getter private String saveFilename;

  private int sortIndex;
  private boolean ascending;

  private String usedNamespace;

  public HopVfsFileDialog() {}

  public HopVfsFileDialog(
      Shell parent,
      IVariables variables,
      FileObject fileObject,
      boolean browsingDirectories,
      boolean savingFile,
      boolean folderAndFile) {
    this.parent = parent;
    this.variables = variables;
    this.browsingDirectories = browsingDirectories;
    this.savingFile = savingFile;
    this.folderAndFile = folderAndFile;

    this.fileName = fileName == null ? null : HopVfs.getFilename(fileObject);

    if (this.variables == null) {
      this.variables = HopGui.getInstance().getVariables();
    }
    props = PropsUi.getInstance();

    if (props.useGlobalFileBookmarks()) {
      usedNamespace = HopGui.DEFAULT_HOP_GUI_NAMESPACE;
    } else {
      usedNamespace = HopNamespace.getNamespace();
    }

    try {
      // Get the bookmarks
      //
      bookmarks = org.apache.hop.ui.hopgui.vfs.explorer.VfsBookmarks.load();

      // Save the previous state of the dialog:
      // - sort column index
      //
      sortIndex = 0;
      ascending = true;

      AuditState auditState =
          AuditManager.retrieveState(
              LogChannel.UI,
              HopGui.DEFAULT_HOP_GUI_NAMESPACE,
              DIALOG_STATE_TYPE,
              DIALOG_STATE_NAME);
      if (auditState != null) {
        Object indexValue = auditState.getStateMap().get(DIALOG_STATE_VALUE_SORT_INDEX);
        Object ascendingValue = auditState.getStateMap().get(DIALOG_STATE_VALUE_SORT_ASCENDING);
        if (indexValue != null && ascendingValue != null) {
          sortIndex = (int) indexValue;
          ascending = (boolean) ascendingValue;
        }
      }
    } catch (Exception e) {
      LogChannel.GENERAL.logError("Error loading bookmarks", e);
      bookmarks = new HashMap<>();
    }

    try {
      AuditList auditList =
          AuditManager.getActive().retrieveList(usedNamespace, BOOKMARKS_AUDIT_TYPE);
      navigationHistory = auditList.getNames();
    } catch (Exception e) {
      LogChannel.GENERAL.logError("Error loading navigation history", e);
      navigationHistory = new ArrayList<>();
    }
    navigationIndex = navigationHistory.size() - 1;

    fileImage = GuiResource.getInstance().getImageFile();
    folderImage = GuiResource.getInstance().getImageFolder();
  }

  @Override
  public String open() {

    shell =
        new Shell(parent, SWT.DIALOG_TRIM | SWT.RESIZE | SWT.MIN | SWT.MAX | SWT.APPLICATION_MODAL);
    PropsUi.setLook(shell);
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    shell.addShellListener(
        new ShellAdapter() {
          @Override
          public void shellClosed(ShellEvent e) {
            cancel();
          }
        });
    instance = this;
    HopGui.getInstance().setOpenVfsFileDialog(this);

    FormLayout formLayout = new FormLayout();
    formLayout.marginWidth = PropsUi.getFormMargin();
    formLayout.marginHeight = PropsUi.getFormMargin();
    shell.setLayout(formLayout);

    if (text != null) {
      shell.setText(text);
    }

    //  At the bottom we have an OK and a Cancel button
    wOk = new Button(shell, SWT.PUSH);
    wOk.setText(
        BaseMessages.getString(PKG, (savingFile) ? "System.Button.Save" : "System.Button.Open"));
    wOk.addListener(SWT.Selection, e -> okButton());

    Button wCancel = new Button(shell, SWT.PUSH);
    wCancel.setText(BaseMessages.getString(PKG, "System.Button.Cancel"));
    wCancel.addListener(SWT.Selection, e -> cancel());

    BaseTransformDialog.positionBottomButtons(
        shell, new Button[] {wOk, wCancel}, PropsUi.getMargin(), null);

    // On top there are the navigation
    Composite navigateComposite = new Composite(shell, SWT.NONE);
    PropsUi.setLook(navigateComposite);
    GridLayout gridLayout = new GridLayout((browsingDirectories) ? 2 : 3, false);
    gridLayout.marginWidth = 0;
    navigateComposite.setLayout(gridLayout);
    PropsUi.setLook(navigateComposite);

    FormData fdNavigationForm = new FormData();
    fdNavigationForm.left = new FormAttachment(0, 0);
    fdNavigationForm.top = new FormAttachment(0, 0);
    fdNavigationForm.right = new FormAttachment(100, 0);
    navigateComposite.setLayoutData(fdNavigationForm);

    // A toolbar above the browser, below the filename
    IToolbarContainer navigateToolBarContainer =
        ToolbarFacade.createToolbarContainer(navigateComposite, SWT.LEFT | SWT.HORIZONTAL);
    Control navigateToolBar = navigateToolBarContainer.getControl();
    navigateToolBar.setLayoutData(new GridData(SWT.LEFT, SWT.FILL, false, true));
    PropsUi.setLook(navigateToolBar, Props.WIDGET_STYLE_TOOLBAR);

    navigateToolbarWidgets = new GuiToolbarWidgets();
    navigateToolbarWidgets.registerGuiPluginObject(this);
    navigateToolbarWidgets.createToolbarWidgets(
        navigateToolBarContainer, NAVIGATE_TOOLBAR_PARENT_ID);
    navigateToolBar.pack();

    wFilename =
        new TextVar(variables, navigateComposite, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .enableNamingSchemes(
                browsingDirectories ? NamingSchemeTypes.FOLDER : NamingSchemeTypes.FILE);
    wFilename.addListener(SWT.DefaultSelection, e -> enteredFilenameOrFolder());
    wFilename.setLayoutData(new GridData(SWT.FILL, SWT.FILL, true, true));
    PropsUi.setLook(wFilename);

    if (!browsingDirectories) {
      wFilters = new Combo(navigateComposite, SWT.SINGLE | SWT.BORDER | SWT.READ_ONLY);
      wFilters.setItems(filterNames);
      wFilters.select(0);
      wFilters.addListener(SWT.Selection, this::fileFilterSelected);
      wFilters.setLayoutData(new GridData(SWT.RIGHT, SWT.FILL, false, false));
      PropsUi.setLook(wFilters);
    }

    // Above this we have a sash form
    SashForm sashForm = new SashForm(shell, SWT.HORIZONTAL);
    FormData fdSashForm = new FormData();
    fdSashForm.left = new FormAttachment(0, 0);
    fdSashForm.top = new FormAttachment(navigateComposite, PropsUi.getMargin());
    fdSashForm.right = new FormAttachment(100, 0);
    fdSashForm.bottom =
        new FormAttachment(wOk, (int) (-PropsUi.getMargin() * props.getZoomFactor()));
    sashForm.setLayoutData(fdSashForm);

    PropsUi.setLook(sashForm);

    // On the left there are the bookmarks
    Composite bookmarksComposite = new Composite(sashForm, SWT.BORDER);
    PropsUi.setLook(bookmarksComposite);
    bookmarksComposite.setLayout(new FormLayout());

    // Above the bookmarks a toolbar with add, delete
    IToolbarContainer bookmarksToolBarContainer =
        ToolbarFacade.createToolbarContainer(
            bookmarksComposite, SWT.WRAP | SWT.SHADOW_IN | SWT.LEFT | SWT.HORIZONTAL);
    Control bookmarksToolBar = bookmarksToolBarContainer.getControl();
    FormData fdBookmarksToolBar = new FormData();
    fdBookmarksToolBar.left = new FormAttachment(0, 0);
    fdBookmarksToolBar.top = new FormAttachment(0, 0);
    fdBookmarksToolBar.right = new FormAttachment(100, 0);
    bookmarksToolBar.setLayoutData(fdBookmarksToolBar);
    PropsUi.setLook(bookmarksToolBar, Props.WIDGET_STYLE_TOOLBAR);

    bookmarksToolbarWidgets = new GuiToolbarWidgets();
    bookmarksToolbarWidgets.registerGuiPluginObject(this);
    bookmarksToolbarWidgets.createToolbarWidgets(
        bookmarksToolBarContainer, BOOKMARKS_TOOLBAR_PARENT_ID);
    bookmarksToolBar.pack();

    // Below that we have a list with all the bookmarks in them
    wBookmarks = new List(bookmarksComposite, SWT.SINGLE | SWT.LEFT | SWT.V_SCROLL | SWT.H_SCROLL);
    PropsUi.setLook(wBookmarks);
    FormData fdBookmarks = new FormData();
    fdBookmarks.left = new FormAttachment(0, 0);
    fdBookmarks.right = new FormAttachment(100, 0);
    fdBookmarks.top = new FormAttachment(0, bookmarksToolBar.getSize().y);
    fdBookmarks.bottom = new FormAttachment(100, 0);
    wBookmarks.setLayoutData(fdBookmarks);
    wBookmarks.addListener(SWT.Selection, e -> refreshStates());
    wBookmarks.addListener(SWT.DefaultSelection, this::bookmarkDefaultSelection);

    // Context menu for bookmarks
    final Menu menu = new Menu(wBookmarks);
    menu.addMenuListener(
        new MenuAdapter() {
          @Override
          public void menuShown(MenuEvent event) {
            MenuItem[] items = menu.getItems();
            for (MenuItem item : items) {
              item.dispose();
            }

            int selected = wBookmarks.getSelectionIndex();

            if (selected < 0 || selected >= wBookmarks.getItemCount()) return;
            MenuItem removeBookmarkMenuItem = new MenuItem(menu, SWT.NONE);
            removeBookmarkMenuItem.setText(
                BaseMessages.getString(PKG, "HopVfsFileDialog.Delete.MenuItem.Label"));
            removeBookmarkMenuItem.addListener(SWT.Selection, e -> removeBookmark());
          }
        });
    wBookmarks.setMenu(menu);

    // Drag and drop to bookmarks
    DropTarget target = new DropTarget(wBookmarks, DND.DROP_MOVE);
    target.setTransfer(TextTransfer.getInstance());
    target.addDropListener(
        new DropTargetAdapter() {
          @Override
          public void dragEnter(DropTargetEvent event) {
            if (event.detail == DND.DROP_DEFAULT) {
              event.detail =
                  (event.operations & DND.DROP_COPY) != 0 ? DND.DROP_COPY : DND.DROP_NONE;
            }

            // Allow dropping text only
            for (int i = 0, n = event.dataTypes.length; i < n; i++) {
              if (TextTransfer.getInstance().isSupportedType(event.dataTypes[i])) {
                event.currentDataType = event.dataTypes[i];
              }
            }
          }

          @Override
          public void dragOver(DropTargetEvent event) {
            event.feedback = DND.FEEDBACK_SELECT | DND.FEEDBACK_SCROLL;
          }

          @Override
          public void drop(DropTargetEvent event) {
            if (TextTransfer.getInstance().isSupportedType(event.currentDataType)) {
              FileObject file = fileObjectsMap.get(event.data);
              if (file != null) {
                String name = file.getName().getBaseName();
                EnterStringDialog dialog =
                    new EnterStringDialog(
                        shell,
                        name,
                        BaseMessages.getString(PKG, "HopVfsFileDialog.BookmarkDialog.Header"),
                        BaseMessages.getString(PKG, "HopVfsFileDialog.BookmarkDialog.Message"));
                name = dialog.open();
                if (name != null) {
                  String path = HopVfs.getFilename(file);
                  bookmarks.put(name, path);
                  saveBookmarks();
                  refreshBookmarks();
                }
              }
              refreshStates();
            }
          }
        });

    // On the right there is a folder and files browser
    Composite browserComposite = new Composite(sashForm, SWT.BORDER);
    PropsUi.setLook(browserComposite);
    browserComposite.setLayout(new FormLayout());

    FormData fdTreeComposite = new FormData();
    fdTreeComposite.left = new FormAttachment(0, 0);
    fdTreeComposite.right = new FormAttachment(100, 0);
    fdTreeComposite.top = new FormAttachment(0, 0);
    fdTreeComposite.bottom = new FormAttachment(100, 0);
    browserComposite.setLayoutData(fdTreeComposite);

    // Toolbar row: action buttons on the left, file search on the right
    Composite browserToolBarRow = new Composite(browserComposite, SWT.NONE);
    PropsUi.setLook(browserToolBarRow);
    FormLayout toolBarRowLayout = new FormLayout();
    toolBarRowLayout.marginWidth = 0;
    toolBarRowLayout.marginHeight = 0;
    browserToolBarRow.setLayout(toolBarRowLayout);

    FormData fdBrowserToolBarRow = new FormData();
    fdBrowserToolBarRow.left = new FormAttachment(0, 0);
    fdBrowserToolBarRow.top = new FormAttachment(0, 0);
    fdBrowserToolBarRow.right = new FormAttachment(100, 0);
    browserToolBarRow.setLayoutData(fdBrowserToolBarRow);

    Text wSearchText = new Text(browserToolBarRow, SWT.SEARCH | SWT.ICON_CANCEL | SWT.ICON_SEARCH);
    wSearchText.setMessage(BaseMessages.getString(PKG, "HopVfsFileDialog.Search.Placeholder"));
    PropsUi.setLook(wSearchText, Props.WIDGET_STYLE_TOOLBAR);
    FormData fdSearchText = new FormData();
    fdSearchText.right = new FormAttachment(100, 0);
    fdSearchText.top = new FormAttachment(0, 0);
    fdSearchText.width = (int) (260 * props.getZoomFactor());
    wSearchText.setLayoutData(fdSearchText);
    wSearchText.addListener(
        SWT.Modify,
        e -> {
          String searchContent = wSearchText.getText();
          filterText = searchContent != null ? searchContent.trim() : "";
          filterMatcher = new SearchMatcher(filterText, false, false, true);
          refreshBrowser();
        });

    IToolbarContainer browserToolBarContainer =
        ToolbarFacade.createToolbarContainer(
            browserToolBarRow, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    Control browserToolBar = browserToolBarContainer.getControl();
    FormData fdBrowserToolBar = new FormData();
    fdBrowserToolBar.left = new FormAttachment(0, 0);
    fdBrowserToolBar.top = new FormAttachment(0, 0);
    fdBrowserToolBar.right = new FormAttachment(wSearchText, -PropsUi.getMargin());
    browserToolBar.setLayoutData(fdBrowserToolBar);
    PropsUi.setLook(browserToolBar, Props.WIDGET_STYLE_TOOLBAR);

    browserToolbarWidgets = new GuiToolbarWidgets();
    browserToolbarWidgets.registerGuiPluginObject(this);
    browserToolbarWidgets.createToolbarWidgets(browserToolBarContainer, BROWSER_TOOLBAR_PARENT_ID);
    browserToolBar.pack();

    SashForm browseSash = new SashForm(browserComposite, SWT.VERTICAL);

    wBrowser =
        new HopTree(
            browseSash, (multiSelection ? SWT.MULTI : SWT.SINGLE) | SWT.H_SCROLL | SWT.V_SCROLL);
    PropsUi.setLook(wBrowser);
    FolderTreeIcons.install(wBrowser);
    wBrowser.setHeaderVisible(true);
    wBrowser.setLinesVisible(false);

    TreeColumn folderColumn = new TreeColumn(wBrowser, SWT.LEFT);
    folderColumn.setText(BaseMessages.getString(PKG, "HopVfsFileDialog.Folder.Name.Label"));
    folderColumn.setWidth((int) (200 * props.getZoomFactor()));
    folderColumn.addListener(SWT.Selection, e -> browserColumnSelected(0));

    TreeColumn modifiedColumn = new TreeColumn(wBrowser, SWT.LEFT);
    modifiedColumn.setText(BaseMessages.getString(PKG, "HopVfsFileDialog.Modified.Date.Label"));
    modifiedColumn.setWidth((int) (150 * props.getZoomFactor()));
    modifiedColumn.addListener(SWT.Selection, e -> browserColumnSelected(1));

    TreeColumn sizeColumn = new TreeColumn(wBrowser, SWT.RIGHT);
    sizeColumn.setText(BaseMessages.getString(PKG, "HopVfsFileDialog.File.Size.Label"));
    sizeColumn.setWidth((int) (100 * props.getZoomFactor()));
    sizeColumn.addListener(SWT.Selection, e -> browserColumnSelected(2));

    wBrowser.addListener(SWT.Selection, this::fileSelected);
    wBrowser.addListener(SWT.DefaultSelection, this::fileDefaultSelected);
    wBrowser.addListener(SWT.Resize, e -> resizeTableColumn());

    // Create the drag source on the tree
    DragSource dragSource = new DragSource(wBrowser, DND.DROP_COPY | DND.DROP_MOVE);
    dragSource.setTransfer(TextTransfer.getInstance());
    dragSource.addDragListener(
        new DragSourceAdapter() {

          @Override
          public void dragStart(DragSourceEvent event) {

            TreeItem[] selection = wBrowser.getSelection();
            if (selection != null && selection.length == 1) {
              event.doit = true;
            } else event.doit = false;
          }

          @Override
          public void dragSetData(DragSourceEvent event) {
            // Set the data to be the first selected item's text
            TreeItem[] selection = wBrowser.getSelection();
            event.data = getTreeItemPath(selection[0]);
          }
        });

    // Create Tree editor for rename
    wBrowserEditor = new TreeEditor(wBrowser);
    wBrowserEditor.horizontalAlignment = SWT.LEFT;
    wBrowserEditor.grabHorizontal = true;

    // Put file details or message/logging label at the bottom...
    wDetails = new Text(browseSash, SWT.MULTI | SWT.H_SCROLL | SWT.V_SCROLL | SWT.READ_ONLY);
    PropsUi.setLook(wDetails);

    FormData fdBrowseSash = new FormData();
    fdBrowseSash.left = new FormAttachment(0, 0);
    fdBrowseSash.right = new FormAttachment(100, 0);
    fdBrowseSash.top = new FormAttachment(browserToolBarRow, 0);
    fdBrowseSash.bottom = new FormAttachment(100, 0);

    browseSash.setLayoutData(fdBrowseSash);
    browseSash.setWeights(90, 10);

    sashForm.setWeights(15, 85);

    getData();

    BaseTransformDialog.setSize(shell);

    // The shell size usually ends up a bit too narrow so let's make it a bit higher
    Point shellSize = shell.getSize();
    if (shellSize.y < shellSize.x / 2) {
      shell.setSize(shellSize.x, shellSize.x / 2);
    }

    // Set the focus on the filename
    //
    wFilename.setFocus();

    // So Delete etc. work and we're tried before the active perspective
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(this, shell);
    HopGui.getInstance().replaceKeyboardShortcutListeners(shell, keyHandler);

    shell.open();

    while (!shell.isDisposed()) {
      if (!shell.getDisplay().readAndDispatch()) {
        shell.getDisplay().sleep();
      }
    }

    if (activeFileObject == null) {
      return null;
    }

    return activeFileObject.toString();
  }

  private void browserColumnSelected(final int index) {
    if (index == sortIndex) {
      ascending = !ascending;
    } else {
      sortIndex = index;
      ascending = true;
    }
    wBrowser.setSortColumn(wBrowser.getColumn(index));
    wBrowser.setSortDirection(ascending ? SWT.DOWN : SWT.UP);

    refreshBrowser();
  }

  private void fileFilterSelected(Event event) {
    refreshBrowser();
  }

  @Override
  public void setMessage(String message) {
    this.message = message;
  }

  //  @GuiToolbarElement(
  //    root = BOOKMARKS_TOOLBAR_PARENT_ID,
  //    id = BOOKMARKS_ITEM_ID_BOOKMARK_GOTO,
  //    toolTip = "Browse to the selected bookmark",
  //    image = "ui/images/arrow-right.svg"
  //  )
  public void browseToSelectedBookmark() {
    String name = getSelectedBookmark();
    if (name == null) {
      return;
    }
    String path = bookmarks.get(name);
    if (path != null) {
      navigateTo(path, true);
    }
  }

  private String getSelectedBookmark() {
    int selectionIndex = wBookmarks.getSelectionIndex();
    if (selectionIndex < 0) {
      return null;
    }
    return wBookmarks.getItems()[selectionIndex];
  }

  /**
   * User double-clicked on a bookmark
   *
   * @param event that triggered the click
   */
  private void bookmarkDefaultSelection(Event event) {
    browseToSelectedBookmark();
  }

  private void okButton() {
    try {
      // When multiple files are selected in the browser they take precedence over the single
      // filename in the text field.
      //
      if (okMultipleSelectedFiles()) {
        return;
      }

      activeFileObject = HopVfs.getFileObject(wFilename.getText(), variables);

      if (!this.browsingDirectories && activeFileObject.isFolder() && !this.folderAndFile) {
        navigateTo(HopVfs.getFilename(activeFileObject), true);
        return;
      }

      // Directory browser: an archive is not a valid folder selection — enter it instead so the
      // user can pick a folder inside (zip:…!/path).
      //
      if (this.browsingDirectories && isDrillableArchive(activeFileObject)) {
        String archiveUri = buildArchiveBrowseUri(activeFileObject);
        if (archiveUri != null) {
          navigateTo(archiveUri, true);
          return;
        }
      }

      ok();
    } catch (Exception e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.ParsingFilename.Error.Message", wFilename.getText()),
          e);
    }
  }

  /**
   * Close the dialog with all the files that are selected in the browser. Folders in the selection
   * are ignored: they are navigation targets, not a choice.
   *
   * @return true if the dialog handled the selection in the browser and is closing
   */
  private boolean okMultipleSelectedFiles() throws FileSystemException {
    if (!multiSelection) {
      return false;
    }
    java.util.List<FileObject> selectedFiles = getSelectedFileObjects();
    if (selectedFiles.size() < 2) {
      return false;
    }

    java.util.List<FileObject> files = new ArrayList<>();
    for (FileObject selectedFile : selectedFiles) {
      if (!selectedFile.isFolder()) {
        files.add(selectedFile);
      }
    }

    if (files.isEmpty()) {
      // Only folders were selected: put the first one in the filename field and let the regular
      // handling navigate into it.
      //
      showFilename(selectedFiles.get(0));
      return false;
    }

    activeFileObject = files.get(0);
    if (files.size() > 1) {
      java.util.List<String> filenames = new ArrayList<>();
      for (FileObject file : files) {
        filenames.add(HopVfs.getFilename(file));
      }
      selectedFilenames = filenames.toArray(new String[0]);
    }
    ok();
    return true;
  }

  private void enteredFilenameOrFolder() {
    // Hitting enter with multiple files selected opens them all.
    //
    try {
      if (okMultipleSelectedFiles()) {
        return;
      }
    } catch (FileSystemException e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.ParsingFilename.Error.Message", wFilename.getText()),
          e);
      return;
    }

    if (StringUtils.isNotEmpty(saveFilename)) {
      try {
        FileObject fullObject = HopVfs.getFileObject(wFilename.getText(), variables);
        if (!fullObject.isFolder()) {
          // We're saving a filename and now if we hit enter we want this to select the file and
          // close the dialog
          //
          activeFileObject = fullObject;
          ok();
          return;
        }
      } catch (Exception e) {
        // Ignore error, just try to refresh and the error will be listed in the message widget
      }
    }
    refreshBrowser();
  }

  private FileObject getSelectedFileObject() {
    TreeItem[] selection = wBrowser.getSelection();
    if (selection == null || selection.length != 1) {
      return null;
    }

    String path = getTreeItemPath(selection[0]);
    return fileObjectsMap.get(path);
  }

  /**
   * All the files and folders selected in the browser. The order in which SWT reports a selection
   * is platform dependent, so we walk the tree to always return them in the order they are listed.
   */
  private java.util.List<FileObject> getSelectedFileObjects() {
    TreeItem[] selection = wBrowser.getSelection();
    if (selection == null || selection.length == 0) {
      return Collections.emptyList();
    }
    Set<TreeItem> selectedItems = new HashSet<>(Arrays.asList(selection));
    java.util.List<FileObject> fileObjects = new ArrayList<>();
    collectSelectedFileObjects(wBrowser.getItems(), selectedItems, fileObjects);
    return fileObjects;
  }

  private void collectSelectedFileObjects(
      TreeItem[] items, Set<TreeItem> selectedItems, java.util.List<FileObject> fileObjects) {
    for (TreeItem item : items) {
      if (selectedItems.contains(item)) {
        FileObject fileObject = fileObjectsMap.get(getTreeItemPath(item));
        if (fileObject != null) {
          fileObjects.add(fileObject);
        }
      }
      collectSelectedFileObjects(item.getItems(), selectedItems, fileObjects);
    }
  }

  /**
   * Something is selected in the browser
   *
   * @param event that was triggered
   */
  private void fileSelected(Event event) {
    java.util.List<FileObject> selectedFiles = getSelectedFileObjects();
    if (selectedFiles.size() > 1) {
      showFilenames(selectedFiles);
    } else if (!selectedFiles.isEmpty()) {
      showFilename(selectedFiles.get(0));
    }
    updateSelection();
  }

  /**
   * Show the names of all selected files, the way a native file dialog does, and report the size of
   * the selection in the details pane.
   */
  private void showFilenames(java.util.List<FileObject> fileObjects) {
    StringBuilder names = new StringBuilder();
    for (FileObject fileObject : fileObjects) {
      if (!names.isEmpty()) {
        names.append(" ");
      }
      names.append("\"").append(fileObject.getName().getBaseName()).append("\"");
    }
    wFilename.setText(names.toString());
    showDetails(
        BaseMessages.getString(
            PKG, "HopVfsFileDialog.FileInfo.SelectedFiles", "" + fileObjects.size()));
  }

  @SuppressWarnings("javabugs:S2259") // only called for a selected file, never null
  private void showFilename(FileObject fileObject) {
    try {
      wFilename.setText(HopVfs.getFilename(fileObject));

      FileContent content = fileObject.getContent();

      String details = "";

      if (fileObject.isFolder()) {
        details +=
            BaseMessages.getString(
                    PKG, "HopVfsFileDialog.FileInfo.Tooltip.Folder", HopVfs.getFilename(fileObject))
                + Const.CR;
      } else {
        details +=
            BaseMessages.getString(
                    PKG,
                    "HopVfsFileDialog.FileInfo.Tooltip.Name",
                    fileObject.getName().getBaseName())
                + "   ";
        details +=
            BaseMessages.getString(
                    PKG,
                    "HopVfsFileDialog.FileInfo.Tooltip.Folder",
                    HopVfs.getFilename(fileObject.getParent()))
                + "   ";
        details +=
            BaseMessages.getString(
                PKG, "HopVfsFileDialog.FileInfo.Tooltip.Size", content.getSize());
        if (content.getSize() >= 1024) {
          details += " (" + getFileSize(fileObject) + ")";
        }
        details += Const.CR;
      }
      details +=
          BaseMessages.getString(
                  PKG, "HopVfsFileDialog.FileInfo.Tooltip.LastModified", getFileDate(fileObject))
              + Const.CR;
      details +=
          BaseMessages.getString(
                  PKG,
                  "HopVfsFileDialog.FileInfo.Tooltip.Readable",
                  (fileObject.isReadable()
                      ? BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_YES_LABEL)
                      : BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_NO_LABEL)))
              + "  ";
      details +=
          BaseMessages.getString(
                  PKG,
                  "HopVfsFileDialog.FileInfo.Tooltip.Writeable",
                  (fileObject.isWriteable()
                      ? BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_YES_LABEL)
                      : BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_NO_LABEL)))
              + "  ";
      details +=
          BaseMessages.getString(
                  PKG,
                  "HopVfsFileDialog.FileInfo.Tooltip.Executable",
                  (fileObject.isExecutable()
                      ? BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_YES_LABEL)
                      : BaseMessages.getString(PKG, CONST_HOP_VFS_FILE_DIALOG_NO_LABEL)))
              + Const.CR;
      if (fileObject.isSymbolicLink()) {
        details +=
            BaseMessages.getString(PKG, "HopVfsFileDialog.FileInfo.Tooltip.Symlink") + Const.CR;
      }
      Map<String, Object> attributes = content.getAttributes();
      if (!Utils.isEmpty(attributes)) {
        details +=
            BaseMessages.getString(PKG, "HopVfsFileDialog.FileInfo.Tooltip.Attributes") + Const.CR;
        for (String key : attributes.keySet()) {
          Object value = attributes.get(key);
          details += "   " + key + " : " + (value == null ? "" : value.toString()) + Const.CR;
        }
      }
      showDetails(details);
    } catch (Exception e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.FilenameInfo.Error.Message", fileObject.toString()),
          e);
    }
  }

  /**
   * Double-clicked on a file or folder
   *
   * @param event that triggered it
   */
  private void fileDefaultSelected(Event event) {
    FileObject fileObject = getSelectedFileObject();
    if (fileObject == null) {
      return;
    }

    try {
      if (fileObject.isFolder()) {
        // Browse into the selected folder...
        //
        navigateTo(HopVfs.getFilename(fileObject), true);
        return;
      }

      // Double-click drills into supported archives (zip/jar/tar/...). To select the archive
      // itself as a file, select it and press OK.
      //
      String archiveUri = buildArchiveBrowseUri(fileObject);
      if (archiveUri != null) {
        navigateTo(archiveUri, true);
        return;
      }

      if (!browsingDirectories) {
        // Take this file as the user choice for this dialog
        //
        navigateTo(HopVfs.getFilename(fileObject), true);
        okButton();
      }
    } catch (Exception e) {
      showError(
          BaseMessages.getString(
              PKG,
              "HopVfsFileDialog.DefaultSelection.Handling.Error.Message",
              fileObject.toString()),
          e);
    }
  }

  private void getData() {

    // Take the first by default: All types
    //
    if (!browsingDirectories) {
      wFilters.select(0);
    }

    refreshBookmarks();

    if (StringUtils.isEmpty(fileName)) {
      if (StringUtils.isEmpty(filterPath)) {
        // Default to the user home directory
        //
        fileName = System.getProperty("user.home");
      } else {
        fileName = filterPath;
      }
    }

    showDetails(message);

    navigateTo(fileName, true);

    // The next statement inverses ascending so we do it again
    ascending = !ascending;
    browserColumnSelected(sortIndex);
  }

  private void showDetails(String details) {
    wDetails.setText(Const.NVL(details, Const.NVL(message, "")));
  }

  private void refreshBookmarks() {
    // Add the bookmarks
    //
    java.util.List<String> bookmarkNames = new ArrayList<>(bookmarks.keySet());
    Collections.sort(bookmarkNames);
    wBookmarks.setItems(bookmarkNames.toArray(new String[0]));
  }

  private void refreshBrowser() {
    String filename = wFilename.getText();
    if (StringUtils.isEmpty(filename)) {
      return;
    }

    // Browse to the selected file location...
    //
    try {
      activeFileObject = HopVfs.getFileObject(filename, variables);
      if (activeFileObject.isFolder()) {
        activeFolder = activeFileObject;
      } else {
        activeFolder = activeFileObject.getParent();
      }
      wBrowser.removeAll();

      fileObjectsMap = new HashMap<>();

      TreeItem parentFolderItem = new TreeItem(wBrowser, SWT.NONE);
      parentFolderItem.setImage(folderImage);
      String itemName = activeFolder.getName().getBaseName();
      if (StringUtils.isEmpty(itemName)) {
        itemName = activeFolder.getName().getURI();
      }
      parentFolderItem.setText(itemName);
      fileObjectsMap.put(getTreeItemPath(parentFolderItem), activeFolder);

      populateFolder(activeFolder, parentFolderItem);

      FolderTreeIcons.setExpanded(parentFolderItem, true);

      updateSelection();
    } catch (Exception e) {
      showError(
          BaseMessages.getString(PKG, "HopVfsFileDialog.Browsing.Error.Message", filename), e);
    }
  }

  private void showError(String string, Throwable e) {
    showDetails(
        string
            + Const.CR
            + Const.getSimpleStackTrace(e)
            + Const.CR
            + Const.CR
            + Const.getClassicStackTrace(e));
  }

  private String getTreeItemPath(TreeItem item) {
    String path = "/" + item.getText();
    TreeItem parentItem = item.getParentItem();
    while (parentItem != null) {
      path = "/" + parentItem.getText() + path;
      parentItem = parentItem.getParentItem();
    }
    String filename = item.getText(0);
    if (StringUtils.isNotEmpty(filename)) {
      path += filename;
    }
    return path;
  }

  /**
   * Child folders are always shown at the top. Files below it sorted alphabetically
   *
   * @param folder the file object used to populate the TreeItem
   * @param folderItem the tree item that needs to be populated
   */
  private void populateFolder(FileObject folder, TreeItem folderItem) throws FileSystemException {

    FileObject[] children = folder.getChildren();
    if (children == null || children.length == 0) {
      return;
    }

    // Comparator must define a total order (TimSort). Never treat unequal FileObjects as equal
    // when metadata fails — that used to return 0 from catch and caused:
    // IllegalArgumentException: Comparison method violates its general contract!
    Arrays.sort(
        children,
        (child1, child2) -> {
          int cmp =
              switch (sortIndex) {
                case 1 -> Long.compare(safeLastModified(child1), safeLastModified(child2));
                case 2 -> Long.compare(safeSize(child1), safeSize(child2));
                default -> compareBaseName(child1, child2);
              };
          if (cmp == 0) {
            cmp = compareBaseName(child1, child2);
          }
          if (cmp == 0) {
            cmp = compareUri(child1, child2);
          }
          // Preserve existing UI: ascending flag is inverted relative to natural order
          return ascending ? -cmp : cmp;
        });

    // First the child folders
    //
    for (FileObject child : children) {
      if (child.isFolder()) {
        String baseFilename = child.getName().getBaseName();
        if (!showingHiddenFiles && baseFilename.startsWith(".")) {
          continue;
        }
        if (shouldFilterOut(baseFilename)) {
          continue;
        }
        TreeItem childFolderItem = new TreeItem(folderItem, SWT.NONE);
        childFolderItem.setImage(folderImage);
        childFolderItem.setText(child.getName().getBaseName());
        fileObjectsMap.put(getTreeItemPath(childFolderItem), child);
      }
    }
    if (browsingDirectories) {
      // Directory mode: still show drillable archives so users can open project homes inside zip
      // (and similar) via VFS without typing URIs by hand.
      //
      for (final FileObject child : children) {
        if (child.isFile() && isDrillableArchive(child)) {
          addBrowserFileItem(folderItem, child);
        }
      }
    } else {
      for (final FileObject child : children) {
        if (child.isFile()) {
          String baseFilename = child.getName().getBaseName();
          if (!showingHiddenFiles && baseFilename.startsWith(".")) {
            continue;
          }
          if (shouldFilterOut(baseFilename)) {
            continue;
          }

          boolean selectFile = false;

          // Check file extension...
          //
          String selectedExtensions = filterExtensions[wFilters.getSelectionIndex()];
          String[] exts = selectedExtensions.split(";");
          for (String ext : exts) {
            if (FilenameUtils.wildcardMatch(baseFilename, ext, IOCase.INSENSITIVE)) {
              selectFile = true;
            }
          }

          // Always offer drillable archives even when the active filter would hide them
          // (e.g. "Pipelines" only), so nested zip/jar browsing stays available.
          //
          if (!selectFile && isDrillableArchive(child)) {
            selectFile = true;
          }

          if (selectFile) {
            addBrowserFileItem(folderItem, child);
          }
        }
      }
    }
  }

  /**
   * Add a file row to the browser tree (name, modified, size, image, selection map).
   *
   * @param folderItem parent tree item for the current folder
   * @param child file to display
   */
  private void addBrowserFileItem(TreeItem folderItem, FileObject child)
      throws FileSystemException {
    String baseFilename = child.getName().getBaseName();
    if (!showingHiddenFiles && baseFilename.startsWith(".")) {
      return;
    }
    if (shouldFilterOut(baseFilename)) {
      return;
    }

    TreeItem childFileItem = new TreeItem(folderItem, SWT.NONE);
    childFileItem.setImage(getFileImage(child));
    childFileItem.setFont(GuiResource.getInstance().getFontBold());
    childFileItem.setText(0, baseFilename);
    childFileItem.setText(1, getFileDate(child));
    childFileItem.setText(2, getFileSize(child));
    fileObjectsMap.put(getTreeItemPath(childFileItem), child);

    if (!child.isReadable()) {
      childFileItem.setForeground(GuiResource.getInstance().getColorGray());
    }

    if (child.equals(activeFileObject)) {
      wBrowser.setSelection(childFileItem);
      wBrowser.showSelection();
    }
  }

  private static boolean isDrillableArchive(FileObject file) throws FileSystemException {
    return file != null && file.isFile() && getArchiveScheme(file.getName().getBaseName()) != null;
  }

  private static int compareBaseName(FileObject child1, FileObject child2) {
    try {
      String name1 = child1.getName().getBaseName();
      String name2 = child2.getName().getBaseName();
      return name1.compareToIgnoreCase(name2);
    } catch (Exception e) {
      return Integer.compare(System.identityHashCode(child1), System.identityHashCode(child2));
    }
  }

  private static int compareUri(FileObject child1, FileObject child2) {
    try {
      return child1.getName().getURI().compareTo(child2.getName().getURI());
    } catch (Exception e) {
      return Integer.compare(System.identityHashCode(child1), System.identityHashCode(child2));
    }
  }

  private static long safeLastModified(FileObject child) {
    try {
      return child.getContent().getLastModifiedTime();
    } catch (Exception e) {
      return Long.MIN_VALUE;
    }
  }

  private static long safeSize(FileObject child) {
    try {
      if (child.isFolder()) {
        return -1L;
      }
      return child.getContent().getSize();
    } catch (Exception e) {
      return Long.MIN_VALUE;
    }
  }

  /** Case-insensitive filename filter for the current folder listing. */
  private boolean shouldFilterOut(String name) {
    return !Utils.isEmpty(filterText) && !filterMatcher.matches(name);
  }

  private Image getFileImage(FileObject file) {
    try {
      IHopFileType fileType =
          HopFileTypeRegistry.getInstance().findHopFileType(file.getName().getBaseName());
      if (fileType != null) {
        IPlugin plugin =
            PluginRegistry.getInstance().getPlugin(HopFileTypePluginType.class, fileType);
        if (plugin != null && plugin.getImageFile() != null) {
          ClassLoader classLoader = PluginRegistry.getInstance().getClassLoader(plugin);
          return GuiResource.getInstance()
              .getImage(
                  plugin.getImageFile(),
                  classLoader,
                  ConstUi.SMALL_ICON_SIZE,
                  ConstUi.SMALL_ICON_SIZE);
        }
      }
    } catch (HopException e) {
      // Ignore
    }

    return fileImage;
  }

  @SuppressWarnings("java:S2184") // a small loop index, cannot overflow
  private String getFileSize(FileObject child) {
    try {
      long size = child.getContent().getSize();
      String[] units = {"", " kB", " MB", " GB", " TB", " PB", " XB", " YB", " ZB"};
      for (int i = 0; i < units.length; i++) {
        double unitSize = Math.pow(1024, i);
        double maxSize = Math.pow(1024, i + 1);
        if (size < maxSize) {
          return new DecimalFormat("0.#").format(size / unitSize) + units[i];
        }
      }
      return Long.toString(size);
    } catch (Exception e) {
      LogChannel.GENERAL.logError("Error getting size of file : " + child.toString(), e);
      return "?";
    }
  }

  private String getFileDate(FileObject child) {
    try {
      long lastModifiedTime = child.getContent().getLastModifiedTime();
      return new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").format(new Date(lastModifiedTime));
    } catch (Exception e) {
      LogChannel.GENERAL.logError(
          "Error getting last modified date of file : " + child.toString(), e);
      return "?";
    }
  }

  private void cancel() {
    activeFileObject = null;
    dispose();
  }

  private void ok() {
    try {
      if (activeFileObject.isFolder()) {
        filterPath = HopVfs.getFilename(activeFileObject);
        fileName = HopVfs.getFilename(activeFileObject);
      } else {
        filterPath = HopVfs.getFilename(activeFileObject.getParent());
        fileName = activeFileObject.getName().getBaseName();
      }
      dispose();
    } catch (FileSystemException e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.FindParentFolder.Error.Message", activeFileObject.toString()),
          e);
    }
  }

  public static HopVfsFileDialog getInstance() {
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null && hopGui.getOpenVfsFileDialog() != null) {
      return hopGui.getOpenVfsFileDialog();
    }
    return instance;
  }

  private void dispose() {
    instance = null;
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null && hopGui.getOpenVfsFileDialog() == this) {
      hopGui.setOpenVfsFileDialog(null);
    }
    try {
      // Save the navigation history
      //
      AuditManager.getActive()
          .storeList(usedNamespace, BOOKMARKS_AUDIT_TYPE, new AuditList(navigationHistory));

      // Save the dialog state:
      // - sort column index
      //
      AuditManager.storeState(
          LogChannel.UI,
          HopGui.DEFAULT_HOP_GUI_NAMESPACE,
          DIALOG_STATE_TYPE,
          DIALOG_STATE_NAME,
          Map.of(
              DIALOG_STATE_VALUE_SORT_INDEX,
              sortIndex,
              DIALOG_STATE_VALUE_SORT_ASCENDING,
              ascending));

    } catch (Exception e) {
      LogChannel.GENERAL.logError("Error storing navigation history", e);
    }
    props.setScreen(new WindowProperty(shell));

    // We no longer need the toolbar or the objects it used to listen to the buttons
    //
    bookmarksToolbarWidgets.dispose();
    browserToolbarWidgets.dispose();

    HopGuiKeyHandler.getInstance().removeParentObjectToHandle(this);
    shell.dispose();
  }

  @GuiToolbarElement(
      root = BOOKMARKS_TOOLBAR_PARENT_ID,
      id = BOOKMARKS_ITEM_ID_BOOKMARK_ADD,
      toolTip = "i18n::HopVfsFileDialog.AddBookmark.Tooltip.Message",
      image = "ui/images/bookmark-add.svg")
  public void addBookmark() {
    FileObject selectedFile = getSelectedFileObject();
    if (selectedFile != null) {
      String name = selectedFile.getName().getBaseName();
      EnterStringDialog dialog =
          new EnterStringDialog(
              shell,
              name,
              BaseMessages.getString(PKG, "HopVfsFileDialog.NameBookmark.Header"),
              BaseMessages.getString(PKG, "HopVfsFileDialog.NameBookmark.Message"));
      name = dialog.open();
      if (name != null) {
        String path = HopVfs.getFilename(selectedFile);
        bookmarks.put(name, path);
        saveBookmarks();
        refreshBookmarks();
      }
    }
    refreshStates();
  }

  @GuiToolbarElement(
      root = BOOKMARKS_TOOLBAR_PARENT_ID,
      id = BOOKMARKS_ITEM_ID_BOOKMARK_REMOVE,
      toolTip = "i18n::HopVfsFileDialog.RemoveBookmark.Tooltip.Message",
      image = "ui/images/delete.svg")
  public void removeBookmark() {
    String name = getSelectedBookmark();
    if (name != null) {
      bookmarks.remove(name);
      saveBookmarks();
      refreshBookmarks();
    }
    refreshStates();
  }

  private void saveBookmarks() {
    try {
      org.apache.hop.ui.hopgui.vfs.explorer.VfsBookmarks.save(bookmarks);
    } catch (Exception e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.Bookmark.Error.Message", activeFileObject.toString()),
          e);
    }
  }

  public void navigateTo(String filename, boolean saveHistory) {
    if (saveHistory) {
      // Add to navigation history
      //
      if (navigationIndex >= 0 && navigationIndex < navigationHistory.size()) {
        // Clear history above the index...
        //
        navigationHistory.subList(navigationIndex, navigationHistory.size());
      }

      filename = variables.resolve(filename);
      navigationHistory.add(filename);
      navigationIndex = navigationHistory.size() - 1;
    }

    if (StringUtils.isEmpty(saveFilename)) {
      wFilename.setText(filename);
    } else {
      try {
        // Save the "saveFilename" entered text by the user?
        //
        String oldFull = wFilename.getText();
        if (StringUtils.isNotEmpty(oldFull)) {
          try {
            FileObject oldFullObject = HopVfs.getFileObject(oldFull, variables);
            if (!oldFullObject.isFolder()) {
              saveFilename = oldFullObject.getName().getBaseName();
            }
          } catch (Exception e) {
            // This wasn't a valid filename, ignore the error to reduce spamming
          }
        } else {
          // First call, set to filter path plus saveFilename
          //
          if (StringUtils.isNotEmpty(filterPath)) {
            wFilename.setText(filterPath + Const.FILE_SEPARATOR + saveFilename);
          }
        }

        if (HopVfs.getFileObject(filename, variables).isFolder()) {
          String fullPath = FilenameUtils.concat(filename, saveFilename);
          wFilename.setText(fullPath);
          // Select the saveFilename part...
          //
          int start = fullPath.lastIndexOf(saveFilename);
          int end = fullPath.lastIndexOf(".");
          wFilename.getTextWidget().setSelection(start, end);
          wFilename.setFocus();
        }
      } catch (Exception e) {
        wFilename.setText(filename);
      }
    }
    refreshBrowser();
    refreshStates();
    resizeTableColumn();
  }

  @GuiToolbarElement(
      root = NAVIGATE_TOOLBAR_PARENT_ID,
      id = NAVIGATE_ITEM_ID_NAVIGATE_HOME,
      toolTip = "i18n::HopVfsFileDialog.NavigateToHome.Tooltip.Message",
      image = "ui/images/home.svg")
  public void navigateHome() {
    navigateTo(System.getProperty("user.home"), true);
  }

  @GuiToolbarElement(
      root = NAVIGATE_TOOLBAR_PARENT_ID,
      id = NAVIGATE_ITEM_ID_REFRESH_ALL,
      toolTip = "i18n::HopVfsFileDialog.Refresh.Tooltip.Message",
      image = "ui/images/refresh.svg")
  public void refreshAll() {
    refreshBookmarks();
    refreshBrowser();
  }

  @GuiToolbarElement(
      root = NAVIGATE_TOOLBAR_PARENT_ID,
      id = NAVIGATE_ITEM_ID_NAVIGATE_UP,
      toolTip = "i18n::HopVfsFileDialog.NavigateToParent.Tooltip.Message",
      image = "ui/images/navigate-up.svg")
  public void navigateUp() {
    try {
      FileObject fileObject = HopVfs.getFileObject(wFilename.getText(), variables);
      if (fileObject.isFile() || !fileObject.exists()) {
        fileObject = fileObject.getParent();
      }
      if (fileObject != null) {
        FileObject navigateUpParent = fileObject.getParent();
        if (navigateUpParent != null) {
          navigateTo(HopVfs.getFilename(navigateUpParent), true);
        }
      }
    } catch (Exception e) {
      showError(
          BaseMessages.getString(
              PKG, "HopVfsFileDialog.NavigateFolderUp.Error.Message", activeFileObject.toString()),
          e);
    }
  }

  @GuiToolbarElement(
      root = BROWSER_TOOLBAR_PARENT_ID,
      id = BROWSER_ITEM_ID_CREATE_FOLDER,
      toolTip = "i18n::HopVfsFileDialog.CreateFolder.Tooltip.Message",
      image = "ui/images/folder-add.svg")
  public void createFolder() {
    String folder = "";
    EnterStringDialog dialog =
        new EnterStringDialog(
            shell,
            folder,
            BaseMessages.getString(PKG, "HopVfsFileDialog.CreateFolder.Header"),
            BaseMessages.getString(PKG, "HopVfsFileDialog.CreateFolder.Message", activeFolder));
    folder = dialog.open();
    if (!Utils.isEmpty(folder)) {
      String newPath = activeFolder.toString();
      if (!newPath.endsWith("/") && !newPath.endsWith("\\")) {
        newPath += "/";
      }
      newPath += folder;
      try {
        FileObject newFolder = HopVfs.getFileObject(newPath, variables);
        newFolder.createFolder();
        refreshBrowser();
      } catch (Exception e) {
        showError(
            BaseMessages.getString(PKG, "HopVfsFileDialog.FolderCreate.Error.Message", newPath), e);
      }
    }
  }

  @GuiToolbarElement(
      root = BROWSER_TOOLBAR_PARENT_ID,
      id = BROWSER_ITEM_ID_DRILL_INTO,
      toolTip = "i18n::HopVfsFileDialog.DrillInto.Tooltip.Message",
      image = "ui/images/zipfile.svg")
  public void drillIntoArchive() {
    FileObject file = getSelectedFileObject();
    if (file == null) {
      return;
    }
    try {
      String archiveUri = buildArchiveBrowseUri(file);
      if (archiveUri == null) {
        return;
      }
      navigateTo(archiveUri, true);
    } catch (Exception e) {
      showError(
          BaseMessages.getString(PKG, "HopVfsFileDialog.DrillInto.Error.Message", file.toString()),
          e);
    }
  }

  /**
   * Map a file name or path to a Commons VFS archive scheme that supports browsing with {@code !/}.
   *
   * @param nameOrPath file name, path, or URI
   * @return scheme such as {@code zip}, {@code jar}, {@code tar}, {@code tgz}, {@code tbz2}, or
   *     {@code null} if the file is not a drillable archive
   */
  public static String getArchiveScheme(String nameOrPath) {
    if (StringUtils.isEmpty(nameOrPath)) {
      return null;
    }
    String base = nameOrPath;
    int bang = base.lastIndexOf('!');
    if (bang >= 0) {
      base = base.substring(bang + 1);
    }
    int slash = Math.max(base.lastIndexOf('/'), base.lastIndexOf('\\'));
    if (slash >= 0) {
      base = base.substring(slash + 1);
    }
    String lower = base.toLowerCase();
    // Compound suffixes before short ones (.tar.gz before .gz)
    if (lower.endsWith(".tar.gz") || lower.endsWith(".tgz")) {
      return "tgz";
    }
    if (lower.endsWith(".tar.bz2") || lower.endsWith(".tbz2")) {
      return "tbz2";
    }
    if (lower.endsWith(".tar")) {
      return "tar";
    }
    if (lower.endsWith(".zip")) {
      return "zip";
    }
    if (lower.endsWith(".jar")
        || lower.endsWith(".war")
        || lower.endsWith(".ear")
        || lower.endsWith(".par")
        || lower.endsWith(".sar")
        || lower.endsWith(".ejb3")) {
      return "jar";
    }
    return null;
  }

  /**
   * Build a VFS URI that opens an archive for browsing ({@code scheme:archFileUri!/}).
   *
   * @param scheme VFS archive scheme (zip, jar, tar, tgz, tbz2)
   * @param archFileUri path or URI of the archive file
   * @return browse URI, or {@code null} if inputs are incomplete
   */
  public static String buildArchiveBrowseUri(String scheme, String archFileUri) {
    if (StringUtils.isEmpty(scheme) || StringUtils.isEmpty(archFileUri)) {
      return null;
    }
    return scheme + ":" + archFileUri + "!/";
  }

  /**
   * Build a VFS URI that opens the given archive for browsing (scheme + archive + {@code !/}).
   *
   * @param file archive file object
   * @return browse URI, or {@code null} if not a supported archive
   */
  public static String buildArchiveBrowseUri(FileObject file) {
    if (file == null) {
      return null;
    }
    String scheme = getArchiveScheme(file.getName().getBaseName());
    if (scheme == null) {
      return null;
    }
    String archFileUri;
    String root = file.getName().getRootURI();
    if (root != null && root.startsWith("file:")) {
      // Local files: match Hop issue style zip:/path/to/archive.zip!/
      archFileUri = HopVfs.getFilename(file);
    } else {
      // Nested / remote: keep full URI (e.g. jar:zip:...!/nested.jar!/)
      archFileUri = file.getName().getURI();
    }
    return buildArchiveBrowseUri(scheme, archFileUri);
  }

  @GuiToolbarElement(
      root = BROWSER_TOOLBAR_PARENT_ID,
      id = BROWSER_ITEM_ID_RENAME,
      toolTip = "i18n::HopVfsFileDialog.RenameFile.Tooltip.Message",
      image = "ui/images/rename.svg")
  // FIXME: Keyboard don't work
  @GuiKeyboardShortcut(key = SWT.F2)
  @GuiOsxKeyboardShortcut(key = SWT.F2)
  public void renameFile() {
    FileObject file = getSelectedFileObject();
    if (file != null) {
      TreeItem item = wBrowser.getSelection()[0];

      // The control that will be the editor must be a child of the Tree
      Text renameText = new Text(wBrowser, SWT.BORDER);
      renameText.setText(file.getName().getBaseName());
      try {
        NamingSchemeWidgetSupport.attachShortcut(
            renameText,
            variables,
            file.isFolder() ? NamingSchemeTypes.FOLDER : NamingSchemeTypes.FILE);
      } catch (Exception ignored) {
        // folder check can fail on some VFS types; shortcut is optional
      }
      renameText.addListener(SWT.FocusOut, event -> renameText.dispose());
      renameText.addListener(
          SWT.KeyUp,
          event -> {
            switch (event.keyCode) {
              case SWT.CR, SWT.KEYPAD_CR:
                // If name changed
                if (!item.getText().equals(renameText.getText())) {
                  try {

                    // If the selected item to rename is folder, set parent for refresh
                    if (file.isFolder()) {
                      wFilename.setText(file.getParent().getName().getURI());
                    }

                    FileObject newFile =
                        HopVfs.getFileObject(
                            HopVfs.getFilename(file.getParent()) + "/" + renameText.getText(),
                            variables);
                    HopVfs.moveFile(file, newFile);
                  } catch (Exception e) {
                    showError(
                        BaseMessages.getString(
                            PKG, "HopVfsFileDialog.RenameFile.Error.Message", file),
                        e);
                  } finally {
                    renameText.dispose();
                    refreshBrowser();
                  }
                }
                break;
              case SWT.ESC:
                renameText.dispose();
                break;
              default:
                break;
            }
          });

      renameText.selectAll();
      renameText.setFocus();
      PropsUi.setLook(renameText);
      wBrowserEditor.setEditor(renameText, item);
    }
  }

  @GuiToolbarElement(
      root = BROWSER_TOOLBAR_PARENT_ID,
      id = BROWSER_ITEM_ID_DELETE,
      toolTip = "i18n::HopVfsFileDialog.DeleteFile.Tooltip.Message",
      image = "ui/images/delete.svg")
  @GuiKeyboardShortcut(key = SWT.DEL)
  @GuiOsxKeyboardShortcut(key = SWT.DEL)
  public void deleteFile() {
    FileObject file = getSelectedFileObject();
    if (file != null) {
      try {
        MessageBox box = new MessageBox(shell, SWT.YES | SWT.NO | SWT.ICON_QUESTION);
        box.setText(BaseMessages.getString(PKG, "HopVfsFileDialog.DeleteFile.Confirmation.Header"));
        box.setMessage(
            BaseMessages.getString(PKG, "HopVfsFileDialog.DeleteFile.Confirmation.Message")
                + Const.CR
                + Const.CR
                + file.getName());
        int answer = box.open();
        if ((answer & SWT.YES) != 0) {

          // If the selected item to delete is folder, set parent for refresh
          if (file.isFolder()) {
            wFilename.setText(file.getParent().getName().getURI());
          }

          boolean deleted = file.delete();
          if (deleted) {
            refreshBrowser();
          }
        }
      } catch (Exception e) {
        showError(
            BaseMessages.getString(
                PKG, "HopVfsFileDialog.DeleteFile.Error.Message", file.toString()),
            e);
      }
    }
  }

  @GuiToolbarElement(
      root = NAVIGATE_TOOLBAR_PARENT_ID,
      id = NAVIGATE_ITEM_ID_NAVIGATE_PREVIOUS,
      toolTip = "i18n::HopVfsFileDialog.NavigateToPrevPath.Tooltip.Message",
      image = "ui/images/navigate-back.svg",
      separator = true)
  public void navigateHistoryPrevious() {
    if (navigationIndex - 1 >= 0) {
      navigationIndex--;
      navigateTo(navigationHistory.get(navigationIndex), false);
    }
  }

  @GuiToolbarElement(
      root = NAVIGATE_TOOLBAR_PARENT_ID,
      id = NAVIGATE_ITEM_ID_NAVIGATE_NEXT,
      toolTip = "i18n::HopVfsFileDialog.NavigateToNextPath.Tooltip.Message",
      image = "ui/images/navigate-forward.svg")
  public void navigateHistoryNext() {
    if (navigationIndex + 1 < navigationHistory.size() - 1) {
      navigationIndex++;
      navigateTo(navigationHistory.get(navigationIndex), false);
    }
  }

  @GuiToolbarElement(
      root = BROWSER_TOOLBAR_PARENT_ID,
      id = BROWSER_ITEM_ID_SHOW_HIDDEN,
      toolTip = "i18n::HopVfsFileDialog.ShowHiddenFiles.Tooltip.Message",
      image = "ui/images/hide.svg",
      separator = true)
  public void showHideHidden() {
    showingHiddenFiles = !showingHiddenFiles;

    ToolItem toolItem = browserToolbarWidgets.findToolItem(BROWSER_ITEM_ID_SHOW_HIDDEN);
    if (toolItem != null) {
      if (showingHiddenFiles) {
        toolItem.setImage(GuiResource.getInstance().getImageShow());
      } else {
        toolItem.setImage(GuiResource.getInstance().getImageHide());
      }
    }

    refreshBrowser();
  }

  private void refreshStates() {
    // Navigation icons...
    //
    navigateToolbarWidgets.enableToolbarItem(
        NAVIGATE_ITEM_ID_NAVIGATE_PREVIOUS, navigationIndex > 0);
    navigateToolbarWidgets.enableToolbarItem(
        NAVIGATE_ITEM_ID_NAVIGATE_NEXT, navigationIndex + 1 < navigationHistory.size());

    // Up...
    //
    boolean canGoUp;
    try {
      FileObject fileObject = HopVfs.getFileObject(wFilename.getText(), variables);
      if (fileObject.isFile()) {
        canGoUp = fileObject.getParent().getParent() != null;
      } else {
        canGoUp = fileObject.getParent() != null;
      }
    } catch (Exception e) {
      canGoUp = false;
    }
    browserToolbarWidgets.enableToolbarItem(NAVIGATE_ITEM_ID_NAVIGATE_UP, canGoUp);

    // Bookmarks...
    //
    boolean bookmarkSelected = getSelectedBookmark() != null;
    bookmarksToolbarWidgets.enableToolbarItem(BOOKMARKS_ITEM_ID_BOOKMARK_GOTO, bookmarkSelected);
    bookmarksToolbarWidgets.enableToolbarItem(BOOKMARKS_ITEM_ID_BOOKMARK_REMOVE, bookmarkSelected);

    wOk.setEnabled(StringUtils.isNotEmpty(wFilename.getText()));
  }

  private void resizeTableColumn() {
    TreeUtil.setOptimalWidthOnColumns(wBrowser);
  }

  /**
   * @param text The text to set
   */
  @Override
  public void setText(String text) {
    this.text = text;
  }

  /**
   * Gets fileName
   *
   * @return value of fileName
   */
  @Override
  public String getFileName() {
    return fileName;
  }

  /**
   * @param fileName The fileName to set
   */
  @Override
  public void setFileName(String fileName) {
    this.fileName = fileName;
  }

  @Override
  public void setMultiSelection(boolean multiSelection) {
    this.multiSelection = multiSelection;
  }

  @Override
  public String[] getFileNames() {
    return selectedFilenames == null ? new String[0] : selectedFilenames.clone();
  }

  /**
   * @param filterExtensions The filterExtensions to set
   */
  @Override
  public void setFilterExtensions(String[] filterExtensions) {
    this.filterExtensions = filterExtensions;
  }

  /**
   * @param filterNames The filterNames to set
   */
  @Override
  public void setFilterNames(String[] filterNames) {
    this.filterNames = filterNames;
  }

  /**
   * Gets filterPath
   *
   * @return value of filterPath
   */
  @Override
  public String getFilterPath() {
    return filterPath;
  }

  /**
   * @param filterPath The filterPath to set
   */
  @Override
  public void setFilterPath(String filterPath) {
    this.filterPath = variables.resolve(filterPath);
  }

  public void updateSelection() {
    FileObject file = getSelectedFileObject();

    boolean isEnabled = false;
    boolean canDrillInto = false;
    if (file != null) {
      try {
        // Protect root can be modified
        if (file.getParent() != null) {
          isEnabled = true;
        }
        canDrillInto = isDrillableArchive(file);
      } catch (FileSystemException e) {
        // Ignore
      }
    }

    browserToolbarWidgets.enableToolbarItem(BROWSER_ITEM_ID_DELETE, isEnabled);
    browserToolbarWidgets.enableToolbarItem(BROWSER_ITEM_ID_RENAME, isEnabled);
    browserToolbarWidgets.enableToolbarItem(BROWSER_ITEM_ID_DRILL_INTO, canDrillInto);
  }
}
