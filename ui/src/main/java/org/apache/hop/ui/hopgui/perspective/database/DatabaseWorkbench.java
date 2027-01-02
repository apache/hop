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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.Getter;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.database.Catalog;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaInformation;
import org.apache.hop.core.database.Schema;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.search.SearchMatcher;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.FormDataBuilder;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.bus.HopGuiEvents;
import org.apache.hop.ui.core.database.DatabaseTreeNode;
import org.apache.hop.ui.core.database.DatabaseTreeUtil;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.MessageDialogWithToggle;
import org.apache.hop.ui.core.gui.GuiMenuWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.FolderTreeIcons;
import org.apache.hop.ui.core.widget.TreeMemory;
import org.apache.hop.ui.hopgui.BackgroundThreadFacade;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.empty.EmptyHopFileTypeHandler;
import org.apache.hop.ui.hopgui.perspective.TabClosable;
import org.apache.hop.ui.hopgui.perspective.TabCloseHandler;
import org.apache.hop.ui.hopgui.perspective.TabItemHandler;
import org.apache.hop.ui.hopgui.perspective.database.config.DatabasePerspectiveConfig;
import org.apache.hop.ui.hopgui.perspective.database.config.DatabasePerspectiveConfigSingleton;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.hopgui.shared.SashFormMemory;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabFolder2Adapter;
import org.eclipse.swt.custom.CTabFolderEvent;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;

/**
 * The database workbench UI (connection tree + editor tabs + operations). A plain Composite so a
 * later host can put it in a perspective, a floating dialog, or a dock tab.
 */
@GuiPlugin
public class DatabaseWorkbench extends Composite implements TabClosable {
  private static final String CONST_DATABASE_PERSPECTIVE_ERROR_TITLE =
      "DatabasePerspective.Error.Title";

  public static final Class<?> PKG = DatabasePerspective.class;

  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID = "DatabaseWorkbench-Toolbar";
  public static final String GUI_PLUGIN_CONTEXT_MENU_PARENT_ID = "DatabaseWorkbench-ContextMenu";

  public static final String TOOLBAR_ITEM_CONNECT = "DatabaseWorkbench-Toolbar-10000-Connect";
  public static final String TOOLBAR_ITEM_DISCONNECT = "DatabaseWorkbench-Toolbar-10010-Disconnect";
  public static final String TOOLBAR_ITEM_REFRESH = "DatabaseWorkbench-Toolbar-10020-Refresh";
  public static final String TOOLBAR_ITEM_EDIT_METADATA =
      "DatabaseWorkbench-Toolbar-10025-EditMetadata";
  public static final String TOOLBAR_ITEM_SQL = "DatabaseWorkbench-Toolbar-10030-SqlEditor";
  public static final String TOOLBAR_ITEM_DDL = "DatabaseWorkbench-Toolbar-10040-GenerateDdl";
  public static final String TOOLBAR_ITEM_PREVIEW = "DatabaseWorkbench-Toolbar-10050-Preview";
  public static final String TOOLBAR_ITEM_SHOW = "DatabaseWorkbench-Toolbar-10060-Show";
  public static final String TOOLBAR_ITEM_FLOAT = "DatabaseWorkbench-Toolbar-20000-Float";
  public static final String TOOLBAR_ITEM_DOCK = "DatabaseWorkbench-Toolbar-20010-Dock";

  public static final String CONTEXT_MENU_CONNECT = "DatabaseWorkbench-ContextMenu-10000-Connect";
  public static final String CONTEXT_MENU_DISCONNECT =
      "DatabaseWorkbench-ContextMenu-10010-Disconnect";
  public static final String CONTEXT_MENU_EDIT_METADATA =
      "DatabaseWorkbench-ContextMenu-10020-EditMetadata";
  public static final String CONTEXT_MENU_SQL = "DatabaseWorkbench-ContextMenu-10030-SqlEditor";
  public static final String CONTEXT_MENU_DDL = "DatabaseWorkbench-ContextMenu-10040-GenerateDdl";
  public static final String CONTEXT_MENU_PREVIEW = "DatabaseWorkbench-ContextMenu-10050-Preview";
  public static final String CONTEXT_MENU_SHOW = "DatabaseWorkbench-ContextMenu-10060-Show";

  /** {@link TreeMemory} key for schema/catalog expand-collapse across filter and refresh. */
  public static final String TREE_MEMORY_KEY = "DatabaseWorkbench-Tree";

  private static final String RIGHT_SASH_KEY = "database-workbench-right-sash";

  private final IDatabaseWorkbenchHost host;
  private final Map<String, DatabaseConnectionState> connections = new LinkedHashMap<>();
  @Getter private final List<TabItemHandler> items = new ArrayList<>();

  private final SashForm horizontalSash;
  private final Composite rightComposite;
  private final SashForm rightSash;
  private final Tree tree;
  private final Text searchText;
  private final GuiToolbarWidgets toolBarWidgets;
  private final GuiMenuWidgets menuWidgets;
  private final CTabFolder tabFolder;
  private final DatabaseOperationsPanel operationsPanel;
  private final DatabaseSqlFileType sqlFileType = new DatabaseSqlFileType();

  private String filterText = "";
  private SearchMatcher filterMatcher = new SearchMatcher("", false, false, false);
  private final Runnable applyFilterRunnable = this::rebuildTree;

  /** True while rebuild applies expand state so SWT Expand/Collapse does not rewrite TreeMemory. */
  private boolean applyingTreeState;

  final Runnable persistSqlTabsRunnable = () -> DatabaseSqlTabMemory.save(this);
  private final String eventListenerId;
  volatile boolean restoringSqlTabs;

  public DatabaseWorkbench(Composite parent, IDatabaseWorkbenchHost host) {
    super(parent, SWT.NONE);
    this.host = host;
    this.eventListenerId = getClass().getName() + "-" + System.identityHashCode(this);

    PropsUi.setLook(this);
    setLayout(new FormLayout());

    horizontalSash = new SashForm(this, SWT.HORIZONTAL);
    horizontalSash.setLayoutData(new FormDataBuilder().fullSize().result());

    Composite treeComposite = new Composite(horizontalSash, SWT.NONE);
    treeComposite.setLayout(new FormLayout());
    PropsUi.setLook(treeComposite);

    searchText = new Text(treeComposite, SWT.SEARCH | SWT.ICON_CANCEL | SWT.ICON_SEARCH);
    searchText.setMessage(BaseMessages.getString(PKG, "DatabasePerspective.Search.Placeholder"));
    searchText.setToolTipText(BaseMessages.getString(PKG, "DatabasePerspective.Search.Tooltip"));
    PropsUi.setLook(searchText);
    searchText.setLayoutData(new FormDataBuilder().top().fullWidth().result());
    searchText.addListener(SWT.Modify, e -> scheduleFilterApply());
    searchText.addListener(
        SWT.DefaultSelection,
        e -> {
          cancelScheduledFilterApply();
          rebuildTree();
        });

    Composite treeBorder = new Composite(treeComposite, SWT.BORDER);
    treeBorder.setLayout(new FormLayout());
    treeBorder.setLayoutData(
        new FormDataBuilder().top(searchText, PropsUi.getMargin()).bottom().fullWidth().result());

    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(treeBorder, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    Control toolBar = toolBarContainer.getControl();
    toolBar.setLayoutData(new FormDataBuilder().top().fullWidth().result());
    PropsUi.setLook(toolBar, Props.WIDGET_STYLE_TOOLBAR);
    toolBarWidgets = new GuiToolbarWidgets();
    toolBarWidgets.registerGuiPluginObject(this);
    toolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_TOOLBAR_PARENT_ID);
    toolBar.pack();

    tree = new Tree(treeBorder, SWT.SINGLE | SWT.H_SCROLL | SWT.V_SCROLL);
    FolderTreeIcons.install(tree);
    PropsUi.setLook(tree);
    tree.setLayoutData(
        new FormDataBuilder().top(toolBar, PropsUi.getMargin()).bottom().fullWidth().result());
    tree.addListener(SWT.Selection, e -> updateToolbar());
    tree.addListener(SWT.DefaultSelection, e -> onTreeDefaultSelection());
    tree.addListener(SWT.Expand, e -> rememberTreeExpand((TreeItem) e.item, true));
    tree.addListener(SWT.Collapse, e -> rememberTreeExpand((TreeItem) e.item, false));

    Menu menu = new Menu(tree);
    menuWidgets = new GuiMenuWidgets();
    menuWidgets.registerGuiPluginObject(this);
    menuWidgets.createMenuWidgets(GUI_PLUGIN_CONTEXT_MENU_PARENT_ID, host.getShell(), menu);
    tree.setMenu(menu);
    tree.addListener(SWT.MenuDetect, e -> updateToolbar());

    rightComposite = new Composite(horizontalSash, SWT.NONE);
    rightComposite.setLayout(new FormLayout());
    PropsUi.setLook(rightComposite);

    rightSash = new SashForm(rightComposite, SWT.VERTICAL);
    tabFolder = new CTabFolder(rightSash, SWT.MULTI | SWT.BORDER);
    PropsUi.setLook(tabFolder, Props.WIDGET_STYLE_TAB);
    tabFolder.addCTabFolder2Listener(
        new CTabFolder2Adapter() {
          @Override
          public void close(CTabFolderEvent event) {
            closeTab(event, (CTabItem) event.item);
          }
        });
    tabFolder.addListener(
        SWT.Selection,
        e -> {
          IHopFileTypeHandler handler = getActiveFileTypeHandler();
          host.updateGui(handler);
          schedulePersistSqlTabs();
        });
    new TabCloseHandler(this, tabFolder);

    operationsPanel = new DatabaseOperationsPanel(rightSash, rightComposite);
    operationsPanel.setExpandedListener(this::layoutOperationsPane);
    rightSash.setWeights(80, 20);
    SashFormMemory.persist(rightSash, RIGHT_SASH_KEY, 80, 20);
    layoutOperationsPane(false);

    horizontalSash.setWeights(22, 78);
    SashFormMemory.persist(horizontalSash, "database-workbench-tree-width", 22, 78);

    if (host.getHopGui() != null && host.getHopGui().getEventsHandler() != null) {
      host.getHopGui()
          .getEventsHandler()
          .addEventListener(
              eventListenerId,
              e -> host.asyncExec(this::reloadConnections),
              HopGuiEvents.MetadataChanged.name(),
              HopGuiEvents.MetadataCreated.name(),
              HopGuiEvents.MetadataDeleted.name());
      host.getHopGui()
          .getEventsHandler()
          .addEventListener(
              eventListenerId + "-project",
              e ->
                  host.asyncExec(
                      () -> {
                        clearSearchFilter(false);
                        closeSqlEditorTabs();
                        operationsPanel.cancelAll();
                        operationsPanel.clearAll();
                        reloadConnections();
                        if (DatabaseSqlTabMemory.isOwner(this)) {
                          DatabaseSqlTabMemory.restore(this);
                        }
                      }),
              HopGuiEvents.ProjectActivated.name());
    }

    addDisposeListener(
        e -> {
          boolean wasOwner = DatabaseSqlTabMemory.isOwner(this);
          DatabaseSqlTabMemory.saveNow(this);
          operationsPanel.cancelAll();
          DatabaseSqlTabMemory.unregister(this);
          if (wasOwner) {
            DatabaseSqlTabMemory.restoreIntoRemaining(this);
          }
          if (host.getHopGui() != null && host.getHopGui().getEventsHandler() != null) {
            host.getHopGui().getEventsHandler().removeEventListeners(eventListenerId);
            host.getHopGui().getEventsHandler().removeEventListeners(eventListenerId + "-project");
          }
        });

    DatabaseSqlTabMemory.register(this);
    reloadConnections();
    DatabaseSqlTabMemory.restore(this);
  }

  HopGui hopGui() {
    return host.getHopGui();
  }

  public DatabaseSqlFileType getSqlFileType() {
    return sqlFileType;
  }

  public void reloadConnections() {
    if (isDisposed()) {
      return;
    }
    Map<String, DatabaseConnectionState> previous = new LinkedHashMap<>(connections);
    connections.clear();
    try {
      List<DatabaseMeta> metas =
          host.getMetadataProvider().getSerializer(DatabaseMeta.class).loadAll();
      metas.sort(DatabaseMeta.comparator);
      for (DatabaseMeta meta : metas) {
        DatabaseConnectionState state = previous.get(meta.getName());
        if (state == null) {
          state = new DatabaseConnectionState(meta);
        } else {
          state.setDatabaseMeta(meta);
        }
        connections.put(meta.getName(), state);
        updateTabsDatabaseMeta(meta);
      }
    } catch (Exception e) {
      new ErrorDialog(
          host.getShell(),
          BaseMessages.getString(PKG, CONST_DATABASE_PERSPECTIVE_ERROR_TITLE),
          BaseMessages.getString(PKG, "DatabasePerspective.Error.LoadConnections"),
          e);
    }
    rebuildTree();
  }

  public void updateTabsDatabaseMeta(DatabaseMeta freshMeta) {
    updateTabsDatabaseMeta(freshMeta, items);
  }

  static void updateTabsDatabaseMeta(DatabaseMeta freshMeta, List<TabItemHandler> items) {
    if (freshMeta == null || items == null) {
      return;
    }
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab sqlTab) {
        if (sqlTab.getDatabaseMeta() != null
            && Objects.equals(sqlTab.getDatabaseMeta().getName(), freshMeta.getName())) {
          sqlTab.setDatabaseMeta(freshMeta);
        }
      } else if (item.getTypeHandler() instanceof DatabaseTableInfoTab tableTab) {
        if (tableTab.getDatabaseMeta() != null
            && Objects.equals(tableTab.getDatabaseMeta().getName(), freshMeta.getName())) {
          tableTab.setDatabaseMeta(freshMeta);
        }
      }
    }
  }

  private void safeRebuildTree() {
    if (isDisposed()) {
      return;
    }
    if (Display.getCurrent() != null) {
      rebuildTree();
    } else {
      host.asyncExec(this::rebuildTree);
    }
  }

  public DatabaseMeta reloadConnectionMeta(String connectionName) {
    return reloadConnectionMeta(connectionName, host, connections, items, this::safeRebuildTree);
  }

  static DatabaseMeta reloadConnectionMeta(
      String connectionName,
      IDatabaseWorkbenchHost host,
      Map<String, DatabaseConnectionState> connections,
      List<TabItemHandler> items,
      Runnable onTreeChanged) {
    if (Utils.isEmpty(connectionName)) {
      return null;
    }
    if (host == null || host.getMetadataProvider() == null) {
      DatabaseConnectionState state = connections == null ? null : connections.get(connectionName);
      return state == null ? null : state.getDatabaseMeta();
    }
    try {
      IHopMetadataSerializer<DatabaseMeta> serializer =
          host.getMetadataProvider().getSerializer(DatabaseMeta.class);
      if (!serializer.exists(connectionName)) {
        if (connections != null) {
          connections.remove(connectionName);
        }
        if (onTreeChanged != null) {
          onTreeChanged.run();
        }
        return null;
      }
      DatabaseMeta freshMeta = serializer.load(connectionName);
      if (freshMeta == null) {
        if (connections != null) {
          connections.remove(connectionName);
        }
        if (onTreeChanged != null) {
          onTreeChanged.run();
        }
        return null;
      }
      if (connections != null) {
        DatabaseConnectionState state = connections.get(connectionName);
        if (state == null) {
          state = new DatabaseConnectionState(freshMeta);
          connections.put(connectionName, state);
          if (onTreeChanged != null) {
            onTreeChanged.run();
          }
        } else {
          state.setDatabaseMeta(freshMeta);
        }
      }
      updateTabsDatabaseMeta(freshMeta, items);
      return freshMeta;
    } catch (Exception e) {
      if (host != null && host.getShell() != null) {
        new ErrorDialog(
            host.getShell(),
            BaseMessages.getString(PKG, CONST_DATABASE_PERSPECTIVE_ERROR_TITLE),
            BaseMessages.getString(PKG, "DatabasePerspective.Error.LoadConnections"),
            e);
      }
      DatabaseConnectionState state = connections == null ? null : connections.get(connectionName);
      return state == null ? null : state.getDatabaseMeta();
    }
  }

  public void clearSearchFilter() {
    clearSearchFilter(true);
  }

  public void clearSearchFilter(boolean rebuildTree) {
    if (searchText != null && !searchText.isDisposed()) {
      searchText.setText("");
    }
    cancelScheduledFilterApply();
    filterText = "";
    filterMatcher = new SearchMatcher("", false, false, false);
    if (rebuildTree) {
      rebuildTree();
    }
  }

  private void scheduleFilterApply() {
    Display display = getDisplay();
    if (display == null || display.isDisposed()) {
      return;
    }
    display.timerExec(-1, applyFilterRunnable);
    display.timerExec(ConstUi.FILTER_DEBOUNCE_MS, applyFilterRunnable);
  }

  private void cancelScheduledFilterApply() {
    Display display = getDisplay();
    if (display == null || display.isDisposed()) {
      return;
    }
    display.timerExec(-1, applyFilterRunnable);
  }

  private void rebuildTree() {
    if (tree.isDisposed()) {
      return;
    }
    filterText = Const.NVL(searchText.getText(), "");
    filterMatcher = new SearchMatcher(filterText, false, false, false);
    tree.setRedraw(false);
    applyingTreeState = true;
    try {
      tree.removeAll();
      for (DatabaseConnectionState state : connections.values()) {
        TreeItem connectionItem = new TreeItem(tree, SWT.NONE);
        connectionItem.setText(state.getDatabaseMeta().getName());
        connectionItem.setImage(
            GuiResource.getInstance().getImage(state.getDatabaseMeta().getIDatabase()));
        connectionItem.setData(
            DatabaseTreeNode.connection(state.getDatabaseMeta().getName(), state.isConnected()));
        if (state.isConnected() && state.getInformation() != null) {
          fillConnectionChildren(connectionItem, state);
          FolderTreeIcons.setExpanded(connectionItem, true);
        }
      }
      restoreSchemaExpandState();
      if (!Utils.isEmpty(filterText)) {
        expandMatchingSchemaItems();
      }
    } finally {
      applyingTreeState = false;
      tree.setRedraw(true);
    }
    updateToolbar();
  }

  private void rememberTreeExpand(TreeItem item, boolean expanded) {
    if (applyingTreeState || item == null || item.isDisposed()) {
      return;
    }
    Object data = item.getData();
    if (data instanceof DatabaseTreeNode node && remembersExpandState(node.getKind())) {
      TreeMemory.getInstance().storeExpanded(TREE_MEMORY_KEY, item, expanded);
    }
  }

  static boolean remembersExpandState(DatabaseTreeNode.Kind kind) {
    return kind == DatabaseTreeNode.Kind.SCHEMA || kind == DatabaseTreeNode.Kind.CATALOG;
  }

  private void restoreSchemaExpandState() {
    for (TreeItem connection : tree.getItems()) {
      restoreSchemaExpandState(connection);
    }
  }

  private void restoreSchemaExpandState(TreeItem parent) {
    for (TreeItem child : parent.getItems()) {
      Object data = child.getData();
      if (data instanceof DatabaseTreeNode node && remembersExpandState(node.getKind())) {
        FolderTreeIcons.setExpanded(
            child,
            TreeMemory.getInstance().isExpanded(TREE_MEMORY_KEY, ConstUi.getTreeStrings(child)));
      }
      restoreSchemaExpandState(child);
    }
  }

  /**
   * While a filter is active, open schema/catalog folders that still have visible children so
   * matches are not hidden. Those expands are not stored (see {@link #applyingTreeState}).
   */
  private void expandMatchingSchemaItems() {
    for (TreeItem connection : tree.getItems()) {
      boolean any = false;
      for (TreeItem child : connection.getItems()) {
        Object data = child.getData();
        if (data instanceof DatabaseTreeNode node
            && remembersExpandState(node.getKind())
            && child.getItemCount() > 0) {
          FolderTreeIcons.setExpanded(child, true);
          any = true;
        }
      }
      if (any) {
        FolderTreeIcons.setExpanded(connection, true);
      }
    }
  }

  private void fillConnectionChildren(TreeItem connectionItem, DatabaseConnectionState state) {
    DatabaseMetaInformation info = state.getInformation();
    String connectionName = state.getDatabaseMeta().getName();
    Schema[] schemas = info.getSchemas();
    if (schemas != null && schemas.length > 0) {
      for (Schema schema : schemas) {
        if (!schemaOrChildMatches(schema, info)) {
          continue;
        }
        TreeItem schemaItem = new TreeItem(connectionItem, SWT.NONE);
        schemaItem.setText(Const.NVL(schema.getSchemaName(), ""));
        schemaItem.setImage(GuiResource.getInstance().getImageSchema());
        schemaItem.setData(DatabaseTreeNode.schema(connectionName, schema.getSchemaName()));
        addSchemaObjects(
            schemaItem, connectionName, schema.getSchemaName(), schema.getItems(), info);
      }
      return;
    }
    Catalog[] catalogs = info.getCatalogs();
    if (catalogs != null && catalogs.length > 0) {
      for (Catalog catalog : catalogs) {
        if (!catalogOrChildMatches(catalog, info)) {
          continue;
        }
        TreeItem catalogItem = new TreeItem(connectionItem, SWT.NONE);
        catalogItem.setText(Const.NVL(catalog.getCatalogName(), ""));
        catalogItem.setImage(GuiResource.getInstance().getImageFolder());
        catalogItem.setData(DatabaseTreeNode.catalog(connectionName, catalog.getCatalogName()));
        addSchemaObjects(
            catalogItem, connectionName, catalog.getCatalogName(), catalog.getItems(), info);
      }
      return;
    }
    addFolder(
        connectionItem,
        connectionName,
        BaseMessages.getString(PKG, "DatabasePerspective.Tree.Tables"),
        info.getTables(),
        DatabaseTreeNode.Kind.TABLE);
    addFolder(
        connectionItem,
        connectionName,
        BaseMessages.getString(PKG, "DatabasePerspective.Tree.Views"),
        info.getViews(),
        DatabaseTreeNode.Kind.VIEW);
    addFolder(
        connectionItem,
        connectionName,
        BaseMessages.getString(PKG, "DatabasePerspective.Tree.Synonyms"),
        info.getSynonyms(),
        DatabaseTreeNode.Kind.SYNONYM);
  }

  private boolean schemaOrChildMatches(Schema schema, DatabaseMetaInformation info) {
    return schemaOrChildMatches(filterMatcher, filterText, schema, info);
  }

  static boolean schemaOrChildMatches(
      SearchMatcher matcher, String filterText, Schema schema, DatabaseMetaInformation info) {
    if (Utils.isEmpty(filterText)) {
      return true;
    }
    if (matcher.matches(schema.getSchemaName())) {
      return true;
    }
    if (schema.getItems() != null) {
      for (String table : schema.getItems()) {
        if (matcher.matches(table)) {
          return true;
        }
      }
    }
    if (info != null) {
      for (String view :
          DatabaseTreeUtil.namesForSchema(info.getViewMap(), schema.getSchemaName())) {
        if (matcher.matches(view)) {
          return true;
        }
      }
      for (String synonym :
          DatabaseTreeUtil.namesForSchema(info.getSynonymMap(), schema.getSchemaName())) {
        if (matcher.matches(synonym)) {
          return true;
        }
      }
    }
    return false;
  }

  private boolean catalogOrChildMatches(Catalog catalog, DatabaseMetaInformation info) {
    return catalogOrChildMatches(filterMatcher, filterText, catalog, info);
  }

  static boolean catalogOrChildMatches(
      SearchMatcher matcher, String filterText, Catalog catalog, DatabaseMetaInformation info) {
    if (Utils.isEmpty(filterText)) {
      return true;
    }
    if (matcher.matches(catalog.getCatalogName())) {
      return true;
    }
    if (catalog.getItems() != null) {
      for (String table : catalog.getItems()) {
        if (matcher.matches(table)) {
          return true;
        }
      }
    }
    if (info != null) {
      for (String view :
          DatabaseTreeUtil.namesForSchema(info.getViewMap(), catalog.getCatalogName())) {
        if (matcher.matches(view)) {
          return true;
        }
      }
      for (String synonym :
          DatabaseTreeUtil.namesForSchema(info.getSynonymMap(), catalog.getCatalogName())) {
        if (matcher.matches(synonym)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Tables, views and synonyms under a schema (or catalog). Views get {@code view.svg} via {@link
   * DatabaseTreeUtil#kindOf}.
   */
  private void addSchemaObjects(
      TreeItem parent,
      String connectionName,
      String schemaName,
      String[] items,
      DatabaseMetaInformation info) {
    Collection<String> views = DatabaseTreeUtil.namesForSchema(info.getViewMap(), schemaName);
    Collection<String> synonyms = DatabaseTreeUtil.namesForSchema(info.getSynonymMap(), schemaName);
    List<String> names = new ArrayList<>();
    if (items != null) {
      names.addAll(Arrays.asList(items));
    }
    for (String view : views) {
      if (!DatabaseTreeUtil.containsIgnoreCase(names, view)) {
        names.add(view);
      }
    }
    for (String synonym : synonyms) {
      if (!DatabaseTreeUtil.containsIgnoreCase(names, synonym)) {
        names.add(synonym);
      }
    }
    names.sort(String.CASE_INSENSITIVE_ORDER);
    for (String name : names) {
      if (!matchesFilter(name, schemaName)) {
        continue;
      }
      DatabaseTreeNode.Kind kind = DatabaseTreeUtil.kindOf(name, views, synonyms);
      TreeItem item = new TreeItem(parent, SWT.NONE);
      item.setText(name);
      item.setImage(DatabaseTreeUtil.imageFor(kind));
      item.setData(DatabaseTreeNode.table(kind, connectionName, schemaName, name));
    }
  }

  private boolean matchesFilter(String name, String schemaName) {
    return matchesFilter(filterMatcher, filterText, name, schemaName);
  }

  static boolean matchesFilter(
      SearchMatcher matcher, String filterText, String name, String schemaName) {
    if (Utils.isEmpty(filterText)) {
      return true;
    }
    return matcher.matches(name) || (schemaName != null && matcher.matches(schemaName));
  }

  private void addFolder(
      TreeItem parent,
      String connectionName,
      String folderName,
      String[] names,
      DatabaseTreeNode.Kind kind) {
    if (names == null || names.length == 0) {
      return;
    }
    TreeItem folder = new TreeItem(parent, SWT.NONE);
    folder.setText(folderName);
    folder.setImage(GuiResource.getInstance().getImageFolder());
    folder.setData(DatabaseTreeNode.folder(connectionName, folderName));
    addTables(folder, connectionName, null, names, kind);
    if (!Utils.isEmpty(filterText) && folder.getItemCount() == 0) {
      folder.dispose();
      return;
    }
    FolderTreeIcons.setExpanded(folder, true);
  }

  private void addTables(
      TreeItem parent,
      String connectionName,
      String schemaName,
      String[] names,
      DatabaseTreeNode.Kind kind) {
    if (names == null) {
      return;
    }
    for (String name : names) {
      if (!matchesFilter(name, schemaName)) {
        continue;
      }
      TreeItem item = new TreeItem(parent, SWT.NONE);
      item.setText(name);
      item.setImage(DatabaseTreeUtil.imageFor(kind));
      item.setData(DatabaseTreeNode.table(kind, connectionName, schemaName, name));
    }
  }

  private DatabaseTreeNode selectedNode() {
    TreeItem[] selection = tree.getSelection();
    if (selection.length != 1) {
      return null;
    }
    Object data = selection[0].getData();
    return data instanceof DatabaseTreeNode node ? node : null;
  }

  private DatabaseConnectionState selectedState() {
    DatabaseTreeNode node = selectedNode();
    if (node == null) {
      return null;
    }
    return connections.get(node.getConnectionName());
  }

  private void updateToolbar() {
    DatabaseTreeNode node = selectedNode();
    DatabaseConnectionState state = selectedState();
    boolean hasConnection = state != null;
    boolean connected = state != null && state.isConnected();
    boolean table = node != null && node.isTableLike();

    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_CONNECT, hasConnection && !connected);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_DISCONNECT, hasConnection && connected);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_REFRESH, true);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_EDIT_METADATA, hasConnection);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_SQL, hasConnection);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_DDL, table);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_PREVIEW, table);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_SHOW, table);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_FLOAT, true);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_DOCK, true);

    enableMenu(CONTEXT_MENU_CONNECT, hasConnection && !connected);
    enableMenu(CONTEXT_MENU_DISCONNECT, hasConnection && connected);
    enableMenu(CONTEXT_MENU_EDIT_METADATA, hasConnection);
    enableMenu(CONTEXT_MENU_SQL, hasConnection);
    enableMenu(CONTEXT_MENU_DDL, table);
    enableMenu(CONTEXT_MENU_PREVIEW, table);
    enableMenu(CONTEXT_MENU_SHOW, table);
  }

  private void enableMenu(String id, boolean enabled) {
    MenuItem item = menuWidgets.findMenuItem(id);
    if (item != null) {
      item.setEnabled(enabled);
    }
  }

  private void onTreeDefaultSelection() {
    TreeItem[] selection = tree.getSelection();
    TreeItem item = selection.length == 1 ? selection[0] : null;
    DatabaseTreeNode node = selectedNode();
    DatabaseConnectionState state = selectedState();
    if (node != null
        && node.getKind() == DatabaseTreeNode.Kind.CONNECTION
        && state != null
        && !state.isConnected()) {
      connect(state);
      return;
    }
    if (item != null && item.getItemCount() > 0 && (node == null || !node.isTableLike())) {
      FolderTreeIcons.setExpanded(item, !item.getExpanded());
      return;
    }
    previewTable();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CONNECT,
      toolTip = "i18n::DatabasePerspective.Toolbar.Connect.Tooltip",
      image = "ui/images/connection.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_CONNECT,
      label = "i18n::DatabasePerspective.Menu.Connect",
      image = "ui/images/connection.svg")
  public void connectSelected() {
    DatabaseConnectionState state = selectedState();
    if (state == null) {
      return;
    }
    connect(state);
  }

  public void connect(DatabaseConnectionState state) {
    connect(state, null);
  }

  /**
   * Load schemas/tables for {@code state}. When {@code afterConnected} is set, it runs on the UI
   * thread after a successful connect.
   */
  public void connect(DatabaseConnectionState state, Runnable afterConnected) {
    if (state == null || state.getDatabaseMeta() == null) {
      return;
    }
    String connectionName = state.getDatabaseMeta().getName();
    DatabaseMeta freshMeta = reloadConnectionMeta(connectionName);
    if (freshMeta == null) {
      return;
    }
    DatabaseConnectionState targetState = connections.get(freshMeta.getName());
    if (targetState == null) {
      targetState = state;
    }
    targetState.setDatabaseMeta(freshMeta);
    final DatabaseConnectionState connectState = targetState;
    String description =
        BaseMessages.getString(PKG, "DatabasePerspective.Operation.Connect", freshMeta.getName());
    runOperation(
        description,
        freshMeta.getName(),
        operation -> {
          DatabaseMetaInformation info =
              new DatabaseMetaInformation(host.getVariables(), freshMeta);
          info.getData(host.getLoggingObject(), operation.newMonitor());
          if (operation.isCancelled()) {
            return;
          }
          host.asyncExec(
              () -> {
                connectState.setInformation(info);
                connectState.setConnected(true);
                rebuildTree();
                selectConnection(freshMeta.getName());
                if (afterConnected != null) {
                  afterConnected.run();
                }
              });
        });
  }

  /**
   * If {@code meta} is already connected in this workbench, run {@code afterConnected} immediately.
   * Otherwise ask (or auto-connect from config), connect, then run {@code afterConnected}.
   *
   * @return {@code false} when the user declined to connect
   */
  public boolean ensureConnectedForExecute(DatabaseMeta meta, Runnable afterConnected) {
    if (meta == null || afterConnected == null) {
      return false;
    }
    DatabaseConnectionState state = ensureConnection(meta);
    if (state == null) {
      return false;
    }
    if (state.isConnected()) {
      afterConnected.run();
      return true;
    }
    if (!confirmConnectForExecute(meta)) {
      return false;
    }
    connect(state, afterConnected);
    return true;
  }

  /**
   * @return {@code true} when SQL execution should connect (auto-connect, or the user chose Yes)
   */
  boolean confirmConnectForExecute(DatabaseMeta meta) {
    DatabasePerspectiveConfig config = DatabasePerspectiveConfigSingleton.getConfig();
    if (config.isAutoConnectWhenExecutingSql()) {
      return true;
    }
    MessageDialogWithToggle dialog =
        new MessageDialogWithToggle(
            host.getShell(),
            BaseMessages.getString(PKG, "DatabasePerspective.ConnectToExecute.Title"),
            BaseMessages.getString(
                PKG, "DatabasePerspective.ConnectToExecute.Message", Const.NVL(meta.getName(), "")),
            SWT.ICON_QUESTION,
            new String[] {
              BaseMessages.getString(PKG, "System.Button.Yes"),
              BaseMessages.getString(PKG, "System.Button.No")
            },
            BaseMessages.getString(PKG, "DatabasePerspective.ConnectToExecute.Toggle"),
            false);
    int answer = dialog.open();
    if (dialog.getToggleState()) {
      config.setAutoConnectWhenExecutingSql(true);
      try {
        DatabasePerspectiveConfigSingleton.saveConfig();
      } catch (Exception e) {
        new ErrorDialog(
            host.getShell(),
            BaseMessages.getString(PKG, CONST_DATABASE_PERSPECTIVE_ERROR_TITLE),
            e.getMessage(),
            e);
      }
    }
    return (answer & 0xFF) == 0;
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DISCONNECT,
      toolTip = "i18n::DatabasePerspective.Toolbar.Disconnect.Tooltip",
      image = "ui/images/shutdown.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_DISCONNECT,
      label = "i18n::DatabasePerspective.Menu.Disconnect",
      image = "ui/images/shutdown.svg")
  public void disconnectSelected() {
    DatabaseConnectionState state = selectedState();
    if (state == null) {
      return;
    }
    state.setConnected(false);
    state.setInformation(null);
    rebuildTree();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_REFRESH,
      toolTip = "i18n::DatabasePerspective.Toolbar.Refresh.Tooltip",
      image = "ui/images/refresh.svg")
  public void refreshSelected() {
    DatabaseConnectionState state = selectedState();
    if (state != null && state.isConnected()) {
      connect(state);
      return;
    }
    reloadConnections();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_EDIT_METADATA,
      toolTip = "i18n::DatabasePerspective.Toolbar.EditMetadata.Tooltip",
      image = "ui/images/metadata.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_EDIT_METADATA,
      label = "i18n::DatabasePerspective.Menu.EditMetadata",
      image = "ui/images/metadata.svg")
  public void editSelectedConnection() {
    DatabaseConnectionState state = selectedState();
    if (state == null || state.getDatabaseMeta() == null) {
      return;
    }
    String name = state.getDatabaseMeta().getName();
    if (Utils.isEmpty(name)) {
      return;
    }
    HopGui hopGui = host.getHopGui();
    if (hopGui == null) {
      return;
    }
    MetadataManager<DatabaseMeta> manager =
        new MetadataManager<>(
            host.getVariables(), host.getMetadataProvider(), DatabaseMeta.class, host.getShell());
    MetadataPerspective perspective =
        hopGui.getPerspectiveManager() == null
            ? null
            : hopGui.getPerspectiveManager().findPerspective(MetadataPerspective.class);
    if (perspective != null) {
      perspective.activate();
      manager.editWithEditor(name);
    } else {
      manager.editMetadataInDialog(name);
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_SQL,
      toolTip = "i18n::DatabasePerspective.Toolbar.SqlEditor.Tooltip",
      image = "ui/images/script.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_SQL,
      label = "i18n::DatabasePerspective.Menu.SqlEditor",
      image = "ui/images/script.svg")
  public void openSqlEditor() {
    DatabaseConnectionState state = selectedState();
    if (state == null) {
      return;
    }
    DatabaseMeta freshMeta = reloadConnectionMeta(state.getDatabaseMeta().getName());
    if (freshMeta == null) {
      return;
    }
    DatabaseTreeNode node = selectedNode();
    String sql = "";
    if (node != null && node.isTableLike()) {
      String qualified =
          freshMeta.getQuotedSchemaTableCombination(
              host.getVariables(), node.getSchemaName(), node.getObjectName());
      sql = "SELECT * FROM " + qualified;
    }
    openGeneratedSql(freshMeta, sql);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DDL,
      toolTip = "i18n::DatabasePerspective.Toolbar.GenerateDdl.Tooltip",
      image = "ui/images/script.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_DDL,
      label = "i18n::DatabasePerspective.Menu.GenerateDdl",
      image = "ui/images/script.svg")
  public void generateDdl() {
    DatabaseTreeNode node = selectedNode();
    DatabaseConnectionState state = selectedState();
    if (node == null || state == null || !node.isTableLike()) {
      return;
    }
    DatabaseMeta freshMeta = reloadConnectionMeta(state.getDatabaseMeta().getName());
    if (freshMeta == null) {
      return;
    }
    DatabaseMeta meta = freshMeta;
    String qualified =
        meta.getQuotedSchemaTableCombination(
            host.getVariables(), node.getSchemaName(), node.getObjectName());
    String description =
        BaseMessages.getString(PKG, "DatabasePerspective.Operation.GenerateDdl", qualified);
    runOperation(
        description,
        meta.getName(),
        operation -> {
          String ddl;
          try (Database db = new Database(host.getLoggingObject(), host.getVariables(), meta)) {
            operation.attachDatabase(db);
            db.connect();
            IRowMeta fields = db.getTableFields(qualified);
            // getTableFields hands out a copy of the cached layout, so quoting it is safe.
            meta.quoteReservedWords(fields);
            ddl = db.getCreateTableStatement(qualified, fields, null, false, null, true);
          }
          String sql = ddl;
          host.asyncExec(() -> openGeneratedSql(meta, sql));
        });
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_PREVIEW,
      toolTip = "i18n::DatabasePerspective.Toolbar.Preview.Tooltip",
      image = "ui/images/preview.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_PREVIEW,
      label = "i18n::DatabasePerspective.Menu.Preview",
      image = "ui/images/preview.svg")
  public void previewTable() {
    DatabaseTreeNode node = selectedNode();
    DatabaseConnectionState state = selectedState();
    if (node == null || state == null || !node.isTableLike()) {
      return;
    }
    DatabaseMeta freshMeta = reloadConnectionMeta(state.getDatabaseMeta().getName());
    if (freshMeta == null) {
      return;
    }
    DatabaseMeta meta = freshMeta;
    String sql =
        previewSelectSql(
            meta,
            host.getVariables(),
            node.getSchemaName(),
            node.getObjectName(),
            DatabaseSqlEditorTab.queryRowLimit());
    DatabaseSqlEditorTab tab = openSqlTab(meta, sql, null, sql, false);
    tab.executeSql();
  }

  /**
   * {@code SELECT * FROM schema.table} plus the dialect's row limit. Some databases put the clause
   * after {@code SELECT} ({@link DatabaseMeta#getLimitClausePrefix(int)}); others append it ({@link
   * DatabaseMeta#getLimitClause(int)}). Matches {@code Database.getFirstRows}.
   */
  static String previewSelectSql(
      DatabaseMeta meta, IVariables variables, String schemaName, String tableName, int rowLimit) {
    String qualified = meta.getQuotedSchemaTableCombination(variables, schemaName, tableName);
    String prefix = rowLimit > 0 ? Const.NVL(meta.getLimitClausePrefix(rowLimit), "") : "";
    String limit = rowLimit > 0 ? Const.NVL(meta.getLimitClause(rowLimit), "") : "";
    return "SELECT" + prefix + " * FROM " + qualified + limit;
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_SHOW,
      toolTip = "i18n::DatabasePerspective.Toolbar.Show.Tooltip",
      image = "ui/images/show.svg")
  @GuiMenuElement(
      root = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_SHOW,
      label = "i18n::DatabasePerspective.Menu.Show",
      image = "ui/images/show.svg")
  public void showTableInfo() {
    DatabaseTreeNode node = selectedNode();
    DatabaseConnectionState state = selectedState();
    if (node == null || state == null || !node.isTableLike()) {
      return;
    }
    DatabaseMeta freshMeta = reloadConnectionMeta(state.getDatabaseMeta().getName());
    if (freshMeta == null) {
      return;
    }
    openTableInfo(freshMeta, node.getSchemaName(), node.getObjectName(), node.getKind());
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FLOAT,
      toolTip = "i18n::DatabasePerspective.Toolbar.Float.Tooltip",
      image = "ui/images/detach-panel.svg",
      separator = true)
  public void openFloatingWindow() {
    if (DatabaseWorkbenchViews.isDialogOpen(host.getHopGui())) {
      DatabaseWorkbenchViews.openDialog(host.getHopGui());
      return;
    }
    DatabaseSqlTabMemory.handOff(this);
    DatabaseWorkbenchViews.openDialog(host.getHopGui());
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DOCK,
      toolTip = "i18n::DatabasePerspective.Toolbar.Dock.Tooltip",
      image = "ui/images/dock-panel.svg")
  public void openInBottomDock() {
    if (DatabaseWorkbenchViews.isDockOpen(host.getHopGui())) {
      DatabaseWorkbenchViews.openDock(host.getHopGui());
      return;
    }
    DatabaseSqlTabMemory.handOff(this);
    DatabaseWorkbenchViews.openDock(host.getHopGui());
  }

  public DatabaseSqlEditorTab openSqlTab(
      DatabaseMeta meta, String sql, String filename, String buffer, boolean dirty) {
    if (!restoringSqlTabs) {
      DatabaseSqlTabMemory.ensureOwner(this);
    }
    if (!Utils.isEmpty(filename)) {
      for (TabItemHandler item : items) {
        if (item.getTypeHandler() instanceof DatabaseSqlEditorTab tab
            && tab.isSameFile(filename)
            && meta.getName().equals(tab.getDatabaseMeta().getName())) {
          tabFolder.setSelection(item.getTabItem());
          return tab;
        }
      }
    }
    CTabItem tabItem = new CTabItem(tabFolder, SWT.CLOSE);
    DatabaseSqlEditorTab tab = new DatabaseSqlEditorTab(tabFolder, host, this, meta);
    if (!Utils.isEmpty(filename)) {
      tab.setFilename(filename);
      if (buffer != null) {
        tab.applyBuffer(buffer, dirty);
      } else {
        try {
          tab.loadFromVfs();
        } catch (Exception e) {
          new ErrorDialog(
              host.getShell(),
              BaseMessages.getString(PKG, CONST_DATABASE_PERSPECTIVE_ERROR_TITLE),
              BaseMessages.getString(PKG, "DatabasePerspective.Error.OpenFile", filename),
              e);
        }
      }
    } else {
      String text = buffer != null ? buffer : Const.NVL(sql, "");
      tab.applyBuffer(text, dirty);
    }
    tab.setTabItem(tabItem);
    tabItem.setControl(tab.getControl());
    tabItem.setData(tab);
    items.add(new TabItemHandler(tabItem, tab));
    if (!Utils.isEmpty(filename)) {
      host.getHopGui().fileRefreshDelegate.register(filename, tab);
    }
    tabFolder.setSelection(tabItem);
    host.updateGui(tab);
    schedulePersistSqlTabs();
    return tab;
  }

  public void openTableInfo(DatabaseMeta meta, String schemaName, String tableName) {
    openTableInfo(meta, schemaName, tableName, DatabaseTreeNode.Kind.TABLE);
  }

  public void openTableInfo(
      DatabaseMeta meta, String schemaName, String tableName, DatabaseTreeNode.Kind kind) {
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseTableInfoTab tab
          && tab.matches(meta.getName(), schemaName, tableName)) {
        tabFolder.setSelection(item.getTabItem());
        return;
      }
    }
    CTabItem tabItem = new CTabItem(tabFolder, SWT.CLOSE);
    DatabaseTableInfoTab tab =
        new DatabaseTableInfoTab(tabFolder, host, this, meta, schemaName, tableName, kind);
    tab.setTabItem(tabItem);
    tabItem.setControl(tab.getControl());
    tabItem.setData(tab);
    items.add(new TabItemHandler(tabItem, tab));
    tabFolder.setSelection(tabItem);
    host.updateGui(tab);
    tab.loadDetails();
  }

  public DatabaseSqlEditorTab openSqlFile(
      String filename, DatabaseMeta meta, String buffer, boolean dirty) {
    if (meta != null) {
      selectConnection(meta.getName());
    }
    return openSqlTab(meta, null, filename, buffer, dirty);
  }

  /**
   * Connection for a SQL file opened while this workbench is showing. The selected tree connection
   * wins, then the active editor, then the only connection in the project. Returns null when the
   * user must pick, or when there is no connection.
   */
  DatabaseMeta chooseConnectionForSqlFile() {
    String chosenName =
        connectionNameForOpenedSqlFile(
            nameOf(selectedDatabaseMeta()), nameOf(activeEditorDatabaseMeta()), connectionNames());
    if (!Utils.isEmpty(chosenName)) {
      DatabaseMeta chosen = findConnection(chosenName);
      if (chosen != null) {
        return chosen;
      }
    }
    List<String> names = connectionNames();
    if (names.isEmpty()) {
      MessageBox box = new MessageBox(host.getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(
          BaseMessages.getString(PKG, "DatabasePerspective.OpenSqlFile.NoConnection.Title"));
      box.setMessage(
          BaseMessages.getString(PKG, "DatabasePerspective.OpenSqlFile.NoConnection.Message"));
      box.open();
      return null;
    }
    EnterSelectionDialog dialog =
        new EnterSelectionDialog(
            host.getShell(),
            names.toArray(new String[0]),
            BaseMessages.getString(PKG, "DatabasePerspective.OpenSqlFile.SelectConnection.Title"),
            BaseMessages.getString(
                PKG, "DatabasePerspective.OpenSqlFile.SelectConnection.Message"));
    String selected = dialog.open();
    if (selected == null) {
      return null;
    }
    return findConnection(selected);
  }

  static String connectionNameForOpenedSqlFile(
      String selectedName, String activeEditorName, List<String> connectionNames) {
    if (!Utils.isEmpty(selectedName)) {
      return selectedName;
    }
    if (!Utils.isEmpty(activeEditorName)) {
      return activeEditorName;
    }
    String only = null;
    if (connectionNames != null) {
      for (String name : connectionNames) {
        if (Utils.isEmpty(name)) {
          continue;
        }
        if (only != null) {
          return null;
        }
        only = name;
      }
    }
    return only;
  }

  private static String nameOf(DatabaseMeta meta) {
    return meta == null ? null : meta.getName();
  }

  private DatabaseMeta selectedDatabaseMeta() {
    DatabaseConnectionState state = selectedState();
    return state == null ? null : state.getDatabaseMeta();
  }

  private DatabaseMeta activeEditorDatabaseMeta() {
    IHopFileTypeHandler handler = getActiveFileTypeHandler();
    if (handler instanceof DatabaseSqlEditorTab tab) {
      return tab.getDatabaseMeta();
    }
    if (handler instanceof DatabaseTableInfoTab tab) {
      return tab.getDatabaseMeta();
    }
    return null;
  }

  /**
   * Select {@code meta} in the tree, start a background connect/refresh if needed, and open a SQL
   * tab with {@code sql} immediately so the user can edit and run while schemas load. Generated SQL
   * is not a user edit, so the tab stays clean.
   */
  public void openSuggestedSql(DatabaseMeta meta, String sql) {
    if (meta == null || isDisposed()) {
      return;
    }
    DatabaseConnectionState state = ensureConnection(meta);
    if (state == null) {
      return;
    }
    DatabaseMeta effectiveMeta = state.getDatabaseMeta();
    selectConnection(effectiveMeta.getName());
    openGeneratedSql(effectiveMeta, sql);
    if (!state.isConnected()) {
      connect(state);
    }
  }

  /**
   * Open generated SQL (DDL, a suggested query, truncate) without marking the tab changed, and put
   * the caret on the last line of the script.
   */
  private DatabaseSqlEditorTab openGeneratedSql(DatabaseMeta meta, String sql) {
    String text = Const.NVL(sql, "");
    DatabaseSqlEditorTab tab = openSqlTab(meta, text, null, text, false);
    if (!text.isEmpty()) {
      focusGeneratedSqlEditor(tab);
    }
    return tab;
  }

  /**
   * Move focus off the tree filter after the shell's initial focus and any activation that follows
   * it. One async run loses to that first-child focus on GTK.
   */
  private void focusGeneratedSqlEditor(DatabaseSqlEditorTab tab) {
    if (tab == null || host == null) {
      return;
    }
    host.asyncExec(
        () -> {
          if (!generatedSqlEditorAlive(tab)) {
            return;
          }
          tab.focusEndOfScript();
          host.asyncExec(
              () -> {
                if (generatedSqlEditorAlive(tab)) {
                  tab.focusEndOfScript();
                }
              });
        });
  }

  private boolean generatedSqlEditorAlive(DatabaseSqlEditorTab tab) {
    return !isDisposed() && tab.getControl() != null && !tab.getControl().isDisposed();
  }

  DatabaseConnectionState ensureConnection(DatabaseMeta meta) {
    return ensureConnection(meta, host, connections, items, this::safeRebuildTree);
  }

  static DatabaseConnectionState ensureConnection(
      DatabaseMeta meta,
      IDatabaseWorkbenchHost host,
      Map<String, DatabaseConnectionState> connections,
      List<TabItemHandler> items,
      Runnable onTreeChanged) {
    if (meta == null || connections == null) {
      return null;
    }
    if (Utils.isEmpty(meta.getName())) {
      return null;
    }
    DatabaseMeta freshMeta =
        reloadConnectionMeta(meta.getName(), host, connections, items, onTreeChanged);
    // Not in the serializer: still use the caller-supplied definition (unsaved editor, explorer).
    DatabaseMeta effectiveMeta = freshMeta != null ? freshMeta : meta;
    DatabaseConnectionState state = connections.get(effectiveMeta.getName());
    if (state == null) {
      state = new DatabaseConnectionState(effectiveMeta);
      connections.put(effectiveMeta.getName(), state);
      if (onTreeChanged != null) {
        onTreeChanged.run();
      }
    } else {
      state.setDatabaseMeta(effectiveMeta);
    }
    return state;
  }

  void schedulePersistSqlTabs() {
    DatabaseSqlTabMemory.scheduleSave(this);
  }

  boolean hasSqlEditorTabs() {
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab) {
        return true;
      }
    }
    return false;
  }

  boolean restoreSqlTab(DatabaseSqlTabMemory.Snapshot snapshot) {
    DatabaseMeta meta = findConnection(snapshot.connection);
    if (meta == null) {
      return false;
    }
    boolean dirty = DatabaseSqlTabMemory.restoredTabIsDirty(snapshot);
    DatabaseSqlEditorTab tab;
    if (!Utils.isEmpty(snapshot.filename) && !dirty) {
      tab = openSqlTab(meta, null, snapshot.filename, null, false);
    } else if (!Utils.isEmpty(snapshot.filename)) {
      tab = openSqlTab(meta, null, snapshot.filename, snapshot.sql, true);
      if (snapshot.fileHash != null) {
        // Something else may have changed the file since
        tab.getFileGuard().setHash(snapshot.fileHash);
      }
    } else {
      tab = openSqlTab(meta, Const.NVL(snapshot.sql, ""), null, Const.NVL(snapshot.sql, ""), false);
      if (!Utils.isEmpty(snapshot.name)) {
        tab.setName(snapshot.name);
      }
    }
    if (!dirty) {
      tab.markClean();
    }
    return true;
  }

  void markRestoredSqlTabsClean() {
    if (isDisposed()) {
      return;
    }
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab tab
          && (Utils.isEmpty(tab.getFilename()) || !tab.hasChanged())) {
        tab.markClean();
      }
    }
  }

  void selectSqlTabIndex(int index) {
    int sqlIndex = 0;
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab) {
        if (sqlIndex == index && item.getTabItem() != null && !item.getTabItem().isDisposed()) {
          tabFolder.setSelection(item.getTabItem());
          return;
        }
        sqlIndex++;
      }
    }
  }

  List<DatabaseSqlTabMemory.Snapshot> snapshotSqlTabs() {
    List<DatabaseSqlTabMemory.Snapshot> snapshots = new ArrayList<>();
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab tab) {
        snapshots.add(DatabaseSqlTabMemory.snapshotOf(tab));
      }
    }
    return snapshots;
  }

  int selectedSqlTabIndex() {
    CTabItem selected = tabFolder.getSelection();
    int index = 0;
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab) {
        if (item.getTabItem() == selected) {
          return index;
        }
        index++;
      }
    }
    return 0;
  }

  void closeSqlEditorTabs() {
    restoringSqlTabs = true;
    try {
      List<TabItemHandler> copy = new ArrayList<>(items);
      for (TabItemHandler item : copy) {
        if (item.getTypeHandler() instanceof DatabaseSqlEditorTab) {
          disposeTab(item);
        }
      }
    } finally {
      restoringSqlTabs = false;
    }
  }

  void selectConnection(String name) {
    if (tree == null || tree.isDisposed() || Utils.isEmpty(name)) {
      return;
    }
    for (TreeItem item : tree.getItems()) {
      Object data = item.getData();
      if (data instanceof DatabaseTreeNode node
          && node.getKind() == DatabaseTreeNode.Kind.CONNECTION
          && name.equals(node.getConnectionName())) {
        tree.setSelection(item);
        tree.showItem(item);
        updateToolbar();
        return;
      }
    }
  }

  public List<String> connectionNames() {
    return new ArrayList<>(connections.keySet());
  }

  public DatabaseMeta findConnection(String name) {
    DatabaseConnectionState state = connections.get(name);
    return state == null ? null : state.getDatabaseMeta();
  }

  private void layoutOperationsPane(boolean expanded) {
    if (rightSash.isDisposed() || rightComposite.isDisposed()) {
      return;
    }
    Composite statusBar = operationsPanel.getStatusBar();
    if (expanded) {
      statusBar.setVisible(false);
      statusBar.setLayoutData(new FormDataBuilder().left().bottom().height(0).width(0).result());
      rightSash.setLayoutData(new FormDataBuilder().fullSize().result());
      rightSash.setMaximizedControl(null);
      SashFormMemory.restore(rightSash, RIGHT_SASH_KEY, 80, 20);
    } else {
      statusBar.setVisible(true);
      statusBar.setLayoutData(new FormDataBuilder().bottom().fullWidth().result());
      rightSash.setLayoutData(
          new FormDataBuilder().top().fullWidth().bottom(statusBar, 0).result());
      rightSash.setMaximizedControl(tabFolder);
    }
    rightComposite.layout(true, true);
  }

  public void runOperation(String description, String connectionName, DatabaseOperation.Work work) {
    DatabaseOperation operation = new DatabaseOperation(description, connectionName);
    operationsPanel.addOperation(operation);
    BackgroundThreadFacade.start(
        () -> {
          try {
            try {
              work.run(operation);
              operation.complete();
            } catch (Exception e) {
              // The SQL editor records a statement failure itself and does not throw. Anything
              // that still escapes is unexpected.
              if (operation.getStatus() == DatabaseOperation.Status.RUNNING) {
                LogChannel.UI.logError(description, e);
                operation.fail(Const.NVL(e.getMessage(), e.toString()));
              }
            }
            host.asyncExec(this::refreshOperationsQuietly);
          } catch (RuntimeException e) {
            if (operation.getStatus() == DatabaseOperation.Status.RUNNING) {
              operation.fail(Const.NVL(e.getMessage(), e.toString()));
            }
            if (!DatabaseSqlEditorTab.isShutdownRace(e)) {
              LogChannel.UI.logError(description, e);
            }
          }
        },
        "hop-database-op");
  }

  private void refreshOperationsQuietly() {
    if (operationsPanel.isDisposed()) {
      return;
    }
    operationsPanel.refresh();
  }

  /** Runs a UI callback without letting a disposed widget or image kill the Hop Web session. */
  static void runSafely(Runnable runnable) {
    try {
      if (runnable != null) {
        runnable.run();
      }
    } catch (RuntimeException e) {
      if (!DatabaseSqlEditorTab.isShutdownRace(e)) {
        LogChannel.UI.logError("Database workbench UI update failed", e);
      }
    }
  }

  public void refreshTab(DatabaseSqlEditorTab tab) {
    tab.setTabItem(tab.getTabItem());
    host.updateGui(tab);
  }

  public IHopFileTypeHandler getActiveFileTypeHandler() {
    CTabItem selected = tabFolder.getSelection();
    if (selected == null || selected.isDisposed()) {
      return new EmptyHopFileTypeHandler();
    }
    Object data = selected.getData();
    if (data instanceof IHopFileTypeHandler handler) {
      return handler;
    }
    return new EmptyHopFileTypeHandler();
  }

  public void setActiveFileTypeHandler(IHopFileTypeHandler handler) {
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() == handler) {
        tabFolder.setSelection(item.getTabItem());
        return;
      }
    }
  }

  public boolean remove(IHopFileTypeHandler handler) {
    if (handler == null || !handler.isCloseable()) {
      return false;
    }
    TabItemHandler found = null;
    for (TabItemHandler item : items) {
      if (item.getTypeHandler() == handler) {
        found = item;
        break;
      }
    }
    if (found == null) {
      return true;
    }
    disposeTab(found);
    return true;
  }

  private void disposeTab(TabItemHandler item) {
    items.remove(item);
    IHopFileTypeHandler handler = item.getTypeHandler();
    if (handler != null && handler.getFilename() != null) {
      host.getHopGui().fileRefreshDelegate.remove(handler.getFilename(), handler);
    }
    if (item.getTabItem() != null && !item.getTabItem().isDisposed()) {
      Control content = item.getTabItem().getControl();
      if (content != null && !content.isDisposed()) {
        content.dispose();
      }
      item.getTabItem().dispose();
    }
    host.updateGui(getActiveFileTypeHandler());
    schedulePersistSqlTabs();
  }

  boolean canCloseSqlTabs() {
    for (TabItemHandler item : new ArrayList<>(items)) {
      if (item.getTypeHandler() instanceof DatabaseSqlEditorTab tab && !tab.isCloseable()) {
        return false;
      }
    }
    return true;
  }

  @Override
  public void closeTab(CTabFolderEvent event, CTabItem tabItem) {
    if (tabItem == null || tabItem.isDisposed()) {
      return;
    }
    Object data = tabItem.getData();
    boolean removed = true;
    if (data instanceof IHopFileTypeHandler handler) {
      removed = remove(handler);
    }
    if (removed && !tabItem.isDisposed()) {
      tabItem.dispose();
    }
    if (!removed && event != null) {
      event.doit = false;
    }
  }

  @Override
  public CTabFolder getTabFolder() {
    return tabFolder;
  }
}
