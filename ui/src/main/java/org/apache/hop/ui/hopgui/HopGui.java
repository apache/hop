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

package org.apache.hop.ui.hopgui;

import static org.apache.hop.core.Const.getDocUrl;

import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.io.output.TeeOutputStream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.ai.advisor.AiAdvisorOpenRequest;
import org.apache.hop.core.Const;
import org.apache.hop.core.DbCache;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.Props;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.gui.IUndo;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.KeyboardShortcut;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElementType;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.DefaultLogLevel;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.parameters.INamedParameterDefinitions;
import org.apache.hop.core.plugins.JarCache;
import org.apache.hop.core.plugins.Plugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.search.ISearchableProvider;
import org.apache.hop.core.search.ISearchablesLocation;
import org.apache.hop.core.security.HopJdbcTokenService;
import org.apache.hop.core.security.HopSecurity;
import org.apache.hop.core.security.HopSecurityContext;
import org.apache.hop.core.security.HopSecurityPrivilegeMode;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.svg.SvgCache;
import org.apache.hop.core.undo.ChangeAction;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.vfs.HopVfsNamespace;
import org.apache.hop.core.vfs.HopVfsNamespaces;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.i18n.RegionalSettings;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.HopMetadataUtil;
import org.apache.hop.metadata.util.SharedMetadata;
import org.apache.hop.partition.PartitionSchema;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.bus.HopGuiEvents;
import org.apache.hop.ui.core.bus.HopGuiEventsHandler;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.HopDescribedVariablesDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiMenuWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.HopNamespace;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.core.gui.WindowProperty;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.security.HopSecurityUi;
import org.apache.hop.ui.core.widget.OsHelper;
import org.apache.hop.ui.core.widget.svg.SvgLabelFacade;
import org.apache.hop.ui.core.widget.svg.SvgLabelListener;
import org.apache.hop.ui.hopgui.context.GuiContextUtil;
import org.apache.hop.ui.hopgui.context.IActionContextHandlersProvider;
import org.apache.hop.ui.hopgui.context.IGuiContextHandler;
import org.apache.hop.ui.hopgui.context.menu.MenuContextHandler;
import org.apache.hop.ui.hopgui.context.metadata.MetadataContext;
import org.apache.hop.ui.hopgui.delegates.HopGuiAuditDelegate;
import org.apache.hop.ui.hopgui.delegates.HopGuiContextDelegate;
import org.apache.hop.ui.hopgui.delegates.HopGuiFileDelegate;
import org.apache.hop.ui.hopgui.delegates.HopGuiFileRefreshDelegate;
import org.apache.hop.ui.hopgui.delegates.HopGuiUndoDelegate;
import org.apache.hop.ui.hopgui.dialog.AboutDialog;
import org.apache.hop.ui.hopgui.file.HopFileTypeRegistry;
import org.apache.hop.ui.hopgui.file.IGraphSnapAlignDistribute;
import org.apache.hop.ui.hopgui.file.IHopFileType;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.empty.EmptyFileType;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.apache.hop.ui.hopgui.file.shared.ISnapshotUndoSupport;
import org.apache.hop.ui.hopgui.file.workflow.HopGuiWorkflowGraph;
import org.apache.hop.ui.hopgui.perspective.EmptyHopPerspective;
import org.apache.hop.ui.hopgui.perspective.HopPerspectiveManager;
import org.apache.hop.ui.hopgui.perspective.HopPerspectivePlugin;
import org.apache.hop.ui.hopgui.perspective.HopPerspectivePluginType;
import org.apache.hop.ui.hopgui.perspective.IHopPerspective;
import org.apache.hop.ui.hopgui.perspective.configuration.ConfigurationPerspective;
import org.apache.hop.ui.hopgui.perspective.database.DatabasePerspective;
import org.apache.hop.ui.hopgui.perspective.database.DatabaseSqlEditorTab;
import org.apache.hop.ui.hopgui.perspective.execution.ExecutionPerspective;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.hopgui.perspective.metadata.MetadataPerspective;
import org.apache.hop.ui.hopgui.search.HopGuiSearchLocation;
import org.apache.hop.ui.hopgui.search.SearchEverywhereDialog;
import org.apache.hop.ui.hopgui.terminal.HopGuiBottomDock;
import org.apache.hop.ui.hopgui.welcome.WelcomeDialog;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.ui.util.HelpUtils;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.StackLayout;
import org.eclipse.swt.events.ShellAdapter;
import org.eclipse.swt.events.ShellEvent;
import org.eclipse.swt.graphics.Color;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Canvas;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.ToolBar;
import org.eclipse.swt.widgets.ToolItem;

@GuiPlugin(name = "Hop Gui", description = "The main hop graphical user interface")
@SuppressWarnings("java:S1104")
@Getter
@Setter
public class HopGui
    implements IActionContextHandlersProvider, ISearchableProvider, IHasHopMetadataProvider {
  private static final String CONST_HOP_GUI_TOOLBAR_PRIVILEGE_FULL =
      "HopGui.Toolbar.Privilege.Full";
  private static final String CONST_SIDEBAR_BUTTON = "sidebarButton";
  private static final String CONST_ORG_ECLIPSE_RAP_RWT_CUSTOM_VARIANT =
      "org.eclipse.rap.rwt.customVariant";
  private static final String CONST_DESCRIPTOR = "descriptor";
  private static final String CONST_HOVERED = "hovered";
  private static final String CONST_SELECTED = "selected";

  /**
   * What a perspective's sidebar button is called in the browser, plus the perspective's plugin id.
   * Switching perspective is the first thing any Hop Web test has to do, and the buttons are icons
   * with no text to go by.
   */
  public static final String PERSPECTIVE_TEST_ID_PREFIX = "perspective-";

  /**
   * What a perspective's own content area is called in the browser. Exactly one is visible at a
   * time, so it says which perspective is showing rather than which button was pressed.
   */
  public static final String PERSPECTIVE_CONTENT_TEST_ID_PREFIX = "perspective-content-";

  private static final Class<?> PKG = HopGui.class;

  public static final String TEXT_EDITOR_FOCUS_DATA = HopGui.class.getName() + ".textEditorFocus";

  // The main Menu IDs
  public static final String ID_MAIN_MENU = "HopGui-Menu";
  public static final String ID_MAIN_MENU_FILE = "10000-menu-file";
  public static final String ID_MAIN_MENU_FILE_NEW = "10010-menu-file-new";
  public static final String ID_MAIN_MENU_FILE_OPEN = "10020-menu-file-open";
  public static final String ID_MAIN_MENU_FILE_OPEN_RECENT = "10025-menu-file-open-recent";
  public static final String ID_MAIN_MENU_FILE_SAVE = "10030-menu-file-save";
  public static final String ID_MAIN_MENU_FILE_SAVE_AS = "10040-menu-file-save-as";
  public static final String ID_MAIN_MENU_FILE_EXPORT_TO_SVG = "10050-menu-file-export-to-svg";
  public static final String ID_MAIN_MENU_FILE_CLOSE = "10090-menu-file-close";
  public static final String ID_MAIN_MENU_FILE_CLOSE_ALL = "10100-menu-file-close-all";
  public static final String ID_MAIN_MENU_FILE_COPY_JDBC_TOKEN = "10840-menu-file-copy-jdbc-token";
  public static final String ID_MAIN_MENU_FILE_LOG_OFF = "10850-menu-file-log-off";
  public static final String ID_MAIN_MENU_FILE_EXIT = "10900-menu-file-exit";

  public static final String ID_MAIN_MENU_FILE_USER_NEW = "15010-menu-file-user-new";
  public static final String ID_MAIN_MENU_FILE_USER_OPEN = "15020-menu-file-user-open";
  public static final String ID_MAIN_MENU_FILE_USER_SAVE = "15030-menu-file-user-save";
  public static final String ID_MAIN_MENU_FILE_USER_SAVE_AS = "15040-menu-file-user-save-as";
  public static final String ID_MAIN_MENU_FILE_USER_EXPORT_TO_SVG =
      "15050-menu-file-user-export-svg";
  public static final String ID_MAIN_MENU_FILE_USER_EXPORT_PROJECT =
      "15060-menu-file-user-export-project";
  public static final String ID_MAIN_MENU_FILE_USER_IMPORT_KETTLE =
      "15070-menu-file-user-import-kettle-zip";

  private static final String ID_MAIN_MENU_PROJECT_EXPORT_PLUGIN = "10055-menu-file-export-to-svg";
  private static final String ID_MAIN_MENU_KETTLE_IMPORT_PLUGIN = "10060-menu-tools-import";

  public static final String ID_MAIN_MENU_EDIT_PARENT_ID = "20000-menu-edit";
  public static final String ID_MAIN_MENU_EDIT_UNDO = "20010-menu-edit-undo";
  public static final String ID_MAIN_MENU_EDIT_REDO = "20020-menu-edit-redo";
  public static final String ID_MAIN_MENU_EDIT_SELECT_ALL = "20050-menu-edit-select-all";
  public static final String ID_MAIN_MENU_EDIT_UNSELECT_ALL = "20060-menu-edit-unselect-all";
  public static final String ID_MAIN_MENU_EDIT_FIND = "20070-menu-edit-find";
  public static final String ID_MAIN_MENU_EDIT_COPY = "20080-menu-edit-copy";
  public static final String ID_MAIN_MENU_EDIT_PASTE = "20090-menu-edit-paste";
  public static final String ID_MAIN_MENU_EDIT_CUT = "20100-menu-edit-cut";
  public static final String ID_MAIN_MENU_EDIT_DELETE = "20110-menu-edit-delete";

  public static final String ID_MAIN_MENU_EDIT_SNAP_TO_GRID = "20200-menu-edit-snap-to-grid";
  public static final String ID_MAIN_MENU_EDIT_ALIGN_LEFT = "20210-menu-edit-align-left";
  public static final String ID_MAIN_MENU_EDIT_ALIGN_RIGHT = "20220-menu-edit-align-right";
  public static final String ID_MAIN_MENU_EDIT_ALIGN_TOP = "20230-menu-edit-align-top";
  public static final String ID_MAIN_MENU_EDIT_ALIGN_BOTTOM = "20240-menu-edit-align-bottom";
  public static final String ID_MAIN_MENU_EDIT_DISTRIBUTE_HORIZONTAL =
      "20300-menu-edit-distribute-horizontal";
  public static final String ID_MAIN_MENU_EDIT_DISTRIBUTE_VERTICAL =
      "20320-menu-edit-distribute-vertical";

  public static final String ID_MAIN_MENU_EDIT_NAV_PREV = "20400-menu-edit-nav-previous";
  public static final String ID_MAIN_MENU_EDIT_NAV_NEXT = "20410-menu-edit-nav-next";

  public static final String ID_MAIN_MENU_VIEW_PARENT_ID = "25000-menu-view";
  public static final String ID_MAIN_MENU_VIEW_FULL_SCREEN = "25010-menu-view-full-screen";

  /** View → Show or hide the bottom panel. */
  public static final String ID_MAIN_MENU_VIEW_BOTTOM_PANEL = "25020-menu-view-bottom-panel";

  /** View → Show or hide the descriptions of transforms and actions on the canvas. */
  public static final String ID_MAIN_MENU_VIEW_DESCRIPTIONS = "25030-menu-view-descriptions";

  public static final String ID_MAIN_MENU_RUN_PARENT_ID = "30000-menu-run";
  public static final String ID_MAIN_MENU_RUN_START = "30010-menu-run-execute";
  public static final String ID_MAIN_MENU_RUN_PAUSE = "30030-menu-run-pause";
  public static final String ID_MAIN_MENU_RUN_RESUME = "30035-menu-run-resume";
  public static final String ID_MAIN_MENU_RUN_STOP = "30040-menu-run-stop";
  public static final String ID_MAIN_MENU_RUN_PREVIEW = "30050-menu-run-preview";

  public static final String ID_MAIN_MENU_TOOLS_PARENT_ID = "40000-menu-tools";
  public static final String ID_MAIN_MENU_TOOLS_DATABASE_CLEAR_CACHE =
      "40030-menu-tools-database-clearcache";

  public static final String ID_MAIN_MENU_HELP_PARENT_ID = "90000-menu-help";
  public static final String ID_MAIN_MENU_HELP_ABOUT = "90009-menu-help-about";

  // The main toolbar IDs
  public static final String ID_MAIN_TOOLBAR = "HopGui-Toolbar";
  public static final String ID_MAIN_TOOLBAR_MENU = "toolbar-10000-menu";
  public static final String ID_MAIN_TOOLBAR_NEW = "toolbar-10010-new";
  public static final String ID_MAIN_TOOLBAR_OPEN = "toolbar-10020-open";
  public static final String ID_MAIN_TOOLBAR_SAVE = "toolbar-10040-save";
  public static final String ID_MAIN_TOOLBAR_SAVE_AS = "toolbar-10050-save-as";

  /**
   * Temporary privilege mode combo (left of username). Id sorts before {@link
   * #ID_MAIN_TOOLBAR_USER}.
   */
  public static final String ID_MAIN_TOOLBAR_PRIVILEGE = "toolbar-10880-privilege";

  /**
   * hop-config.json option to show the session controls ({@link #ID_MAIN_TOOLBAR_PRIVILEGE} and log
   * off) in the desktop Hop GUI. There is no session to speak of there: the privilege combo only
   * simulates roles and logging off does nothing, so both are hidden unless someone explicitly
   * wants them to debug the different privilege modes.
   */
  public static final String HOP_CONFIG_SHOW_SESSION_CONTROLS = "showSessionControls";

  /** Username label immediately left of {@link #ID_MAIN_TOOLBAR_LOG_OFF}. */
  public static final String ID_MAIN_TOOLBAR_USER = "toolbar-10890-user";

  public static final String ID_MAIN_TOOLBAR_COPY_JDBC_TOKEN = "toolbar-10895-copy-jdbc-token";

  public static final String ID_MAIN_TOOLBAR_LOG_OFF = "toolbar-10900-log-off";

  public static final String ID_STATUS_TOOLBAR = "HopGui-Status-Toolbar";

  /**
   * The status bar label showing the outcome of the last action, see {@link #showStatusMessage}.
   */
  public static final String ID_STATUS_TOOLBAR_MESSAGE = "toolbar-item-90000-status-message";

  /** How long a status message stays before it is cleared, in milliseconds. */
  public static final int STATUS_MESSAGE_DURATION_MS = 10_000;

  public static final String ID_NOTIFICATION_TOOLBAR = "HopGui-Notification-Toolbar";

  public static final String GUI_PLUGIN_PERSPECTIVES_PARENT_ID = "HopGui-Perspectives";

  /** Perspective id for the file explorer / data orchestration perspective. */
  public static final String PERSPECTIVE_ID_EXPLORER = "explorer-perspective";

  /** Id for the execution results toggle button in the sidebar bottom toolbar. */
  public static final String SIDEBAR_TOOLBAR_ITEM_EXECUTION_RESULTS =
      "HopGui-SidebarToolbar-ExecutionResults";

  /** Id for the bottom-panel show/hide button in the sidebar bottom toolbar. */
  public static final String SIDEBAR_TOOLBAR_ITEM_PANEL = "HopGui-SidebarToolbar-Panel";

  public static final String DEFAULT_HOP_GUI_NAMESPACE = "hop-gui";

  public boolean firstShowing = true;

  private static final String UNDO_UNAVAILABLE =
      BaseMessages.getString(PKG, "HopGui.Menu.Undo.NotAvailable");
  private static final String REDO_UNAVAILABLE =
      BaseMessages.getString(PKG, "HopGui.Menu.Redo.NotAvailable");

  public static final String APP_NAME = "Hop";

  private final String id;

  private MultiMetadataProvider metadataProvider;

  private HopGuiEventsHandler eventsHandler;

  private final ILoggingObject loggingObject;
  private final ILogChannel log;

  private Shell shell;
  private final Display display;
  private List<String> commandLineArguments;
  private IVariables variables;
  private PropsUi props;

  private Menu mainMenu;
  private GuiMenuWidgets mainMenuWidgets;
  private Composite toolbarComposite;
  private Composite mainHopGuiComposite;

  private Control mainToolbar;
  private GuiToolbarWidgets mainToolbarWidgets;

  private Control statusToolbar;
  private GuiToolbarWidgets statusToolbarWidgets;

  /** Clears the status message once its time is up. Replaced by every new message. */
  @Getter(AccessLevel.NONE)
  @Setter(AccessLevel.NONE)
  private Runnable statusMessageClearer;

  private Control notificationToolbar;
  private GuiToolbarWidgets notificationToolbarWidgets;

  private Composite perspectivesSidebar;
  private Composite bottomToolbar;
  private final java.util.List<SidebarToolbarItemDescriptor> sidebarToolbarDescriptors =
      new java.util.ArrayList<>();
  private java.util.List<SidebarButton> sidebarButtons = new java.util.ArrayList<>();

  public ToolBar getNotificationToolbar() {
    return (ToolBar) notificationToolbar;
  }

  public GuiToolbarWidgets getNotificationToolbarWidgets() {
    return notificationToolbarWidgets;
  }

  private Composite mainPerspectivesComposite;
  private HopPerspectiveManager perspectiveManager;
  private IHopPerspective activePerspective;
  private IHopFileTypeHandler capabilityFileTypeHandler;
  private org.apache.hop.ui.hopgui.terminal.HopGuiBottomDock terminalPanel;

  public org.apache.hop.ui.hopgui.terminal.HopGuiBottomDock getTerminalPanel() {
    return terminalPanel;
  }

  /**
   * Apply the embedded-terminal option to the dock, the Tools menu, and the sidebar button. Safe to
   * call before the dock exists.
   */
  public void applyEmbeddedTerminalOption() {
    boolean enabled = HopGuiBottomDock.isTerminalCapabilityEnabled();
    if (terminalPanel != null && !terminalPanel.isDisposed()) {
      terminalPanel.setTerminalsEnabled(enabled);
    }
    if (mainMenuWidgets != null) {
      mainMenuWidgets.enableMenuItem(HopGuiBottomDock.ID_MAIN_MENU_TOOLS_TERMINAL, enabled);
    }
    refreshBottomToolbarItems();
  }

  @SuppressWarnings("java:S106") // keeps the real stdout before the tee
  private static final PrintStream originalSystemOut = System.out;

  @SuppressWarnings("java:S106") // keeps the real stderr before the tee
  private static final PrintStream originalSystemErr = System.err;

  public MetadataManager<DatabaseMeta> databaseMetaManager;
  public MetadataManager<HopServerMeta> hopServerManager;
  public MetadataManager<PartitionSchema> partitionManager;

  public HopGuiFileDelegate fileDelegate;
  public HopGuiUndoDelegate undoDelegate;
  public HopGuiContextDelegate contextDelegate;
  public HopGuiAuditDelegate auditDelegate;
  public HopGuiFileRefreshDelegate fileRefreshDelegate;

  private boolean openingLastFiles;
  private boolean reOpeningFiles;

  /**
   * When set by Hop Web, called when the user changes the theme preference so the client can
   * redirect to /ui or /ui-dark. Not used in desktop.
   */
  private Consumer<Boolean> webThemeRedirectCallback;

  /**
   * Session security context (Hop Web). Unrestricted / null on desktop or when authentication is
   * not configured. Used for window title and available to UI code that needs the current user.
   */
  @Setter private HopSecurityContext securityContext;

  /**
   * Per-HopGui (per RAP UISession) plugin/UI singletons that cannot use RAP {@code SingletonUtil}
   * because they live in plugin classloaders.
   */
  private final Map<Class<?>, Object> sessionSingletons = new ConcurrentHashMap<>();

  /**
   * The file dialog currently open in this session, so toolbar plugins can navigate it without a
   * process-wide static.
   */
  @Getter @Setter private org.apache.hop.ui.core.vfs.HopVfsFileDialog openVfsFileDialog;

  /** Active namespace for this GUI session (project id, or {@link #DEFAULT_HOP_GUI_NAMESPACE}). */
  @Getter @Setter private String activeNamespace = DEFAULT_HOP_GUI_NAMESPACE;

  protected HopGui() {
    this(Display.getCurrent());
  }

  private HopGui(Display display) {
    System.setProperty(Const.HOP_PLATFORM_RUNTIME, "GUI");
    this.display = display;
    this.id = UUID.randomUUID().toString();

    commandLineArguments = new ArrayList<>();
    setVariables(Variables.getADefaultVariableSpace());

    loggingObject = new LoggingObject(APP_NAME);
    log = new LogChannel(APP_NAME, null, false, true);

    activePerspective = new EmptyHopPerspective();

    fileDelegate = new HopGuiFileDelegate(this);
    undoDelegate = new HopGuiUndoDelegate(this);
    contextDelegate = new HopGuiContextDelegate(this);
    auditDelegate = new HopGuiAuditDelegate(this);
    fileRefreshDelegate = new HopGuiFileRefreshDelegate(this);

    // TODO: create metadata plugin system
    //
    metadataProvider = HopMetadataUtil.getStandardHopMetadataProvider(variables);
    HopMetadataInstance.setMetadataProvider(metadataProvider);

    eventsHandler = new HopGuiEventsHandler();

    updateMetadataManagers();

    this.activeNamespace = DEFAULT_HOP_GUI_NAMESPACE;
    HopNamespace.setNamespace(DEFAULT_HOP_GUI_NAMESPACE);
    shell = new Shell(display, SWT.DIALOG_TRIM | SWT.RESIZE | SWT.MIN | SWT.MAX);
  }

  private void updateMetadataManagers() {
    databaseMetaManager =
        new MetadataManager<>(variables, metadataProvider, DatabaseMeta.class, shell);
    hopServerManager =
        new MetadataManager<>(variables, metadataProvider, HopServerMeta.class, shell);
    partitionManager =
        new MetadataManager<>(variables, metadataProvider, PartitionSchema.class, shell);
  }

  private static final ISingletonProvider PROVIDER;

  static {
    PROVIDER = (ISingletonProvider) ImplementationLoader.newInstance(HopGui.class);
  }

  /**
   * Sits behind this GUI's variables and answers with the metadata of the project it has open, so
   * that everything resolving a file through those variables lands in the right VFS namespace. In
   * Hop Web every session has its own HopGui, so this is also what keeps one user's named VFS
   * connections apart from another's. See issue #8106.
   *
   * <p>It is reached by walking the parent chain, never for looking a variable value up - {@link
   * Variables#getVariable(String)} reads its own properties only - so variable inheritance is
   * untouched.
   */
  private final IVariables metadataAnchor =
      new Variables() {
        @Override
        public IHopMetadataProvider getMetadataProvider() {
          return HopGui.this.metadataProvider;
        }
      };

  /** The metadata this GUI took a VFS namespace for, so it can let go of it again. */
  private IHopMetadataProvider vfsNamespaceProvider;

  /**
   * Take the VFS namespace of the project this GUI now has open, and let go of the previous one.
   *
   * <p>Only does anything where tenants share the JVM: in Hop Web this is what gives each session
   * its own named VFS connections, so two people can both have a connection called {@code mydata}
   * pointing somewhere different. On the desktop there is one project in the process and the
   * process wide file system manager already holds its connections, so this reads them again
   * instead. See Apache Hop issue #8106.
   */
  public void useVfsNamespaceOfOpenProject() {
    IHopMetadataProvider previousProvider = vfsNamespaceProvider;
    HopVfsNamespace namespace =
        HopVfsNamespaces.acquire(variables, metadataProvider, "Hop GUI " + id);
    vfsNamespaceProvider = namespace == null ? null : metadataProvider;

    // Bind it for this session, so the call sites that resolve a file with no variables in hand
    // land in it too. Deliberately not restored afterwards: it stays for as long as the session.
    // With no namespace of its own the binding is cleared rather than left alone: what is bound now
    // is the previous project's namespace, which is about to be released and closed. Leaving it
    // would send every file this thread - and every thread it starts - resolves through a closed
    // manager.
    if (namespace == null) {
      HopVfsNamespaces.restoreThread(null);
    } else {
      HopVfsNamespaces.bindThread(namespace);
    }

    if (previousProvider != null) {
      HopVfsNamespaces.release(previousProvider);
    }
    if (namespace == null) {
      HopVfs.refresh(variables);
    }
  }

  /** Let go of the VFS namespace of this GUI, when its session ends. */
  public void releaseVfsNamespace() {
    if (vfsNamespaceProvider != null) {
      HopVfsNamespaces.release(vfsNamespaceProvider);
      vfsNamespaceProvider = null;
    }
    // Put back nothing: this session is going away.
    HopVfsNamespaces.restoreThread(null);
  }

  /**
   * Give this GUI a new set of variables, as loading a project does. The metadata of the open
   * project stays reachable from them either way.
   *
   * @param variables the variables to use
   */
  public void setVariables(IVariables variables) {
    this.variables = variables;
    if (variables != null) {
      variables.setParentVariables(metadataAnchor);
    }
  }

  public static HopGui getInstance() {
    return (HopGui) PROVIDER.getInstanceInternal();
  }

  /**
   * The HopGui of this process/session if it already exists. Does not construct a GUI. Use this
   * from {@code getInstance()} helpers that must stay inert in unit tests.
   */
  public static HopGui peekInstance() {
    try {
      return (HopGui) PROVIDER.peekInstanceInternal();
    } catch (Throwable e) {
      return null;
    }
  }

  /**
   * Open or reuse an AI advisor session. No-op when {@code hop-tech-ai} is not installed. Other
   * plugins should call this instead of compiling against the AI tech plugin.
   */
  public void openAiAdvisorSession(AiAdvisorOpenRequest request) throws HopException {
    ExtensionPointHandler.callExtensionPoint(
        getLog(), getVariables(), HopExtensionPoint.HopGuiAiAdvisorOpenSession.id, request);
  }

  /**
   * Returns a singleton owned by this HopGui / RAP UISession. Desktop has one HopGui, so this is
   * equivalent to a process-wide singleton there. Plugins cannot use RAP {@code SingletonUtil}
   * through {@link ImplementationLoader} because they load from a different classloader.
   */
  @SuppressWarnings("unchecked")
  public <T> T getSessionSingleton(Class<T> type, Supplier<T> factory) {
    return (T) sessionSingletons.computeIfAbsent(type, key -> factory.get());
  }

  /**
   * Looks up a perspective on the current session's HopGui. Returns null when the GUI or its
   * perspective manager is not ready (tests, disabled perspectives).
   */
  public static <T extends IHopPerspective> T findSessionPerspective(Class<T> type) {
    try {
      HopGui hopGui = peekInstance();
      if (hopGui == null || hopGui.getPerspectiveManager() == null) {
        return null;
      }
      return hopGui.getPerspectiveManager().findPerspective(type);
    } catch (Throwable e) {
      return null;
    }
  }

  public void setWebThemeRedirectCallback(Consumer<Boolean> callback) {
    this.webThemeRedirectCallback = callback;
  }

  /**
   * Called when the user changes the theme (dark mode) preference in Hop Web. If a redirect
   * callback is set, triggers a full-page redirect so the new theme takes effect.
   *
   * @param darkMode true = dark, false = light, null = follow system (Hop Web only)
   */
  public void notifyWebThemePreferenceChanged(Boolean darkMode) {
    if (webThemeRedirectCallback != null) {
      webThemeRedirectCallback.accept(darkMode);
    }
  }

  /** Overload for primitive boolean (delegates to Boolean version). */
  public void notifyWebThemePreferenceChanged(boolean darkMode) {
    notifyWebThemePreferenceChanged(Boolean.valueOf(darkMode));
  }

  /**
   * Apply a startup log level from the {@code HOP_LOG_LEVEL} system property (e.g. set by {@code
   * hop-gui.sh debug}). Sets the default level so newly created channels inherit it, and updates
   * the already-created static UI/GENERAL channels so GUI-side debug logging becomes visible.
   */
  private static void applyStartupLogLevel() {
    String levelCode = System.getProperty("HOP_LOG_LEVEL");
    if (StringUtils.isEmpty(levelCode)) {
      return;
    }
    LogLevel level = LogLevel.lookupCode(levelCode);
    DefaultLogLevel.setLogLevel(level);
    LogChannel.UI.setLogLevel(level);
    LogChannel.GENERAL.setLogLevel(level);
  }

  public static void main(String[] arguments) {
    final var owner = HopLifecycle.openOwner(HopLifecycle.OWNER_HOP_GUI);
    try {
      applyStartupLogLevel();
      setupConsoleLogging();
      if (!HopEnvironment.isInitialized()) {
        HopEnvironment.init();
      }

      OsHelper.setAppName();
      Display display = setupDisplay();

      // The common GUI images are loaded a little later: parse their SVGs meanwhile (SvgCache, not
      // SwtSvgImageUtil: initialising that class before the display exists would create one).
      // Batik sets up AWT (toolkit, graphics environment, cursors) the first time it measures an
      // image. On macOS that has to run on this first thread, so do it here and not in the
      // background thread.
      initializeBatikAwt();
      SvgCache.preloadFolderInBackground(GuiResource.class, "ui/images/");

      // Note: this needs to be done before the look and feel is set
      OsHelper.initOsHandlers(display);

      // Initialize the logging backend
      //
      if (!HopLogStore.isInitialized()) {
        HopLogStore.init();
      }
      RegionalSettings.getInstance().applyGui();

      SharedMetadata.install(Variables.getADefaultVariableSpace());

      HopGui hopGui = HopGui.getInstance();
      HopLifecycle.bindOwner(hopGui.getLog(), owner);
      hopGui.getCommandLineArguments().addAll(Arrays.asList(arguments));
      PropsUi props = PropsUi.getInstance();
      hopGui.setProps(props);
      props.clearPersistedDialogPositionsOnStartupIfConfigured();

      // Add and load the Hop GUI Plugins...
      // - Load perspectives
      //
      HopGuiEnvironment.init();

      // Clear the jar file cache so that we don't waste memory...
      //
      JarCache.getInstance().clear();

      try {
        ExtensionPointHandler.callExtensionPoint(
            hopGui.getLog(), hopGui.variables, HopExtensionPoint.HopGuiInit.id, hopGui);
      } catch (Exception e) {
        hopGui.getLog().logError("Error calling extension point plugin(s) for HopGuiInit", e);
      }

      boolean errors = false;
      try {
        hopGui.open();
      } catch (Throwable e) {
        originalSystemErr.println(
            "Serious error detected in the Hop GUI: "
                + e.getMessage()
                + Const.CR
                + Const.getStackTracker(e));
        errors = true;
      }

      owner.close();
      System.exit(errors ? 1 : 0);
    } catch (Throwable e) {
      originalSystemErr.println("Error starting the Hop GUI: " + e.getMessage());
      e.printStackTrace(originalSystemErr);
      owner.close();
      System.exit(1);
    }
  }

  /**
   * Returns the main window title, including the Apache Hop version when it is available from the
   * runtime manifest ({@link HopVersionProvider}). If no implementation version is present (for
   * example when running from the IDE classpath), only the localized application name is returned.
   *
   * @return window title such as {@code Hop - 2.19.0}, or {@code Hop} when the version is unknown
   */
  protected String getApplicationWindowTitle() {
    String appName = BaseMessages.getString(PKG, "HopGui.Application.Name");
    String version = new HopVersionProvider().getVersion()[0];
    StringBuilder title = new StringBuilder(appName);
    if (StringUtils.isNotEmpty(version)) {
      title.append(" - ").append(version);
    }
    // Show authenticated username when Hop Web is fronted by container auth (EXTERNAL)
    HopSecurityContext ctx = securityContext;
    if (ctx != null && ctx.isAuthenticated()) {
      title.append(" [").append(ctx.getUsername()).append(']');
    }
    return title.toString();
  }

  /** Build the shell */
  protected void open() {
    // Hand Windows a multi-resolution icon set so it can pick the right size for each slot
    // (title bar, taskbar, alt-tab, jump-list). Passing only one 16x16 image left Windows
    // scaling up to 64x64 for the taskbar, which sometimes worked and sometimes fell back
    // to a generic icon depending on DPI and the icon cache state.
    shell.setImages(GuiResource.getInstance().getImagesHopUiTaskbar());

    /*
     * On macOs the image gets loaded too soon, add a listener to set the image when the shell is
     * loaded
     */
    if (OsHelper.isMac()) {
      shell
          .getShell()
          .addShellListener(
              new ShellAdapter() {
                @Override
                public void shellActivated(ShellEvent shellevent) {
                  if (firstShowing) {
                    shell.setImage(GuiResource.getInstance().getImageHopUiTaskbar());
                    firstShowing = false;
                  }
                }
              });
    }

    PropsUi.setLook(shell);

    shell.setText(getApplicationWindowTitle());
    addMainMenu();
    addMainToolbar();
    addStatusToolbar();
    addPerspectivesToolbar();
    addMainPerspectivesComposite();

    loadPerspectives();

    handleFileCapabilities(new EmptyFileType(), false, false, false);

    replaceKeyboardShortcutListeners(this);

    shell.addListener(SWT.Close, this::closeEvent);

    BaseTransformDialog.setSize(shell);

    // Open the Hop GUI shell
    //
    shell.open();
    if (EnvironmentUtils.getInstance().isWeb()) {
      shell.setMaximized(true);
    }

    // The transform and action icons are loaded on first use: parse them now, in the background
    GuiResource.getInstance().preloadPluginIconsInBackground();

    display.asyncExec(
        () -> {
          openingLastFiles = true;

          // We keep track of the fact that we might be re-opening files at this time.
          // If we change the open files list while we're re-opening files things get chaotic and
          // buggy.
          //
          reOpeningFiles = true;

          // Here the 'projects' plugin opens up the last project/environment.
          // It sets openingLastFiles to false so the block below is not executed.
          //
          try {
            ExtensionPointHandler.callExtensionPoint(
                log, variables, HopExtensionPoint.HopGuiStart.id, this);
          } catch (Exception e) {
            new ErrorDialog(
                shell,
                "Error",
                "Error calling extension point '" + HopExtensionPoint.HopGuiStart.id + "'",
                e);
          }

          // Open the previously used files. Extension points can disable this
          // (e.g. projects plugin sets openingLastFiles=false when loading a project).
          // When the URL has ?file=..., we still restore last files first, then open/switch to
          // that file so the user gets their previous tabs plus the requested file.
          //
          if (openingLastFiles || hasFileInCommandLineArgs()) {
            auditDelegate.openLastFiles();
          }

          // Terminal restoration is handled by the Projects plugin

          // Restore explorer perspective state (file explorer panel visibility) for current
          // namespace (default or project set by extension point). Skip when a perspective was
          // not loaded (disabled, or Hop Web init before loadPerspectives(); issue #8477).
          //
          if (perspectiveManager != null) {
            ExplorerPerspective explorerPerspective =
                perspectiveManager.findPerspective(ExplorerPerspective.class);
            if (explorerPerspective != null) {
              explorerPerspective.applyRestoredState();
            }
            ExecutionPerspective executionPerspective =
                perspectiveManager.findPerspective(ExecutionPerspective.class);
            if (executionPerspective != null) {
              executionPerspective.restoreState();
            }
          }

          // We need to start tracking file history again.
          //
          reOpeningFiles = false;

          // Open file from URL/command line if -file= was provided (e.g. Hop Web ?file=...)
          //
          openFileFromCommandLineArgs();
        });

    // Activate the default perspective
    //
    IHopPerspective defaultPerspective = getDefaultPerspective();
    if (defaultPerspective != null) {
      defaultPerspective.activate();
    }

    // See if we need to show the Welcome dialog
    //

    boolean doNotShowWelcomeDialog =
        HopConfig.readOptionBoolean(WelcomeDialog.HOP_CONFIG_NO_SHOW_OPTION, false);
    doNotShowWelcomeDialog |=
        Const.toBoolean(variables.getVariable(WelcomeDialog.VARIABLE_HOP_NO_WELCOME_DIALOG));
    if (!doNotShowWelcomeDialog) {
      new WelcomeDialog().open();
    }

    // On RAP, return here otherwise UIThread doesn't get terminated properly.
    if (EnvironmentUtils.getInstance().isWeb()) {
      return;
    }
    boolean retry = true;
    while (retry) {
      try {
        // Wait until the Hop GUI is closed/disposed/killed
        //
        while (!shell.isDisposed()) {
          if (!display.readAndDispatch()) {
            display.sleep();
          }
        }
        retry = false;
      } catch (Throwable throwable) {
        log.logError("Error in the Hop GUI", throwable);
      }
    }
    display.dispose();
  }

  private void closeEvent(Event event) {
    boolean shouldExit = fileDelegate.fileExit();
    event.doit = shouldExit;

    if (shouldExit) {
      // Save the shell size and position before closing
      props.setScreen(new WindowProperty(shell));
    }
  }

  /**
   * If -file= / --file / -f was passed in command line args (e.g. from Hop Web URL ?file=... or
   * {@code hop gui -f}), open that file once and remove the arg so the URL can later reflect the
   * current tab.
   */
  private void openFileFromCommandLineArgs() {
    List<String> args = getCommandLineArguments();
    if (args == null) {
      return;
    }
    String filePath = HopGuiCommandLine.takeOption(args, HopGuiCommandLine.FILE_OPTION_NAMES);
    if (StringUtils.isEmpty(filePath)) {
      return;
    }
    try {
      String resolved = HopGuiCommandLine.resolveFile(variables, filePath);
      if (StringUtils.isNotEmpty(resolved)) {
        fileDelegate.fileOpen(resolved, true);
      }
    } catch (Exception e) {
      log.logError("Error opening file from command line '" + filePath + "'", e);
    }
  }

  /** True if command line args contain a file to open. */
  private boolean hasFileInCommandLineArgs() {
    return StringUtils.isNotEmpty(
        HopGuiCommandLine.findOption(
            getCommandLineArguments(), HopGuiCommandLine.FILE_OPTION_NAMES));
  }

  private void loadPerspectives() {
    List<String> excludedGuiElements = GuiRegistry.getDisabledGuiElements();

    try {
      // Preload the perspectives and store them in the manager as well as the GuiRegistry
      //
      perspectiveManager = new HopPerspectiveManager(this);
      PluginRegistry pluginRegistry = PluginRegistry.getInstance();
      List<Plugin> perspectivePlugins = pluginRegistry.getPlugins(HopPerspectivePluginType.class);

      // Sort by id
      //
      perspectivePlugins.sort(Comparator.comparing(p -> p.getIds()[0]));

      for (Plugin perspectivePlugin : perspectivePlugins) {

        if (excludedGuiElements.contains(perspectivePlugin.getIds()[0])) {
          continue;
        }

        Class<IHopPerspective> perspectiveClass =
            pluginRegistry.getClass(perspectivePlugin, IHopPerspective.class);

        // Create a new instance and initialize.
        //
        final IHopPerspective perspective = perspectiveClass.getConstructor().newInstance();
        perspective.initialize(this, mainPerspectivesComposite);
        perspectiveManager.addPerspective(perspective);

        // Create a toolbar item
        //
        String tooltip =
            Const.NVL(
                TranslateUtil.translate(perspectivePlugin.getName(), perspectiveClass),
                perspective.getId());
        ClassLoader classLoader = pluginRegistry.getClassLoader(perspectivePlugin);

        int sidebarIconSize = 21;
        Image image =
            GuiResource.getInstance()
                .getImage(
                    perspectivePlugin.getImageFile(),
                    classLoader,
                    sidebarIconSize,
                    sidebarIconSize);
        // See if there's a shortcut for the perspective, add it to tooltip...
        KeyboardShortcut shortcut =
            GuiRegistry.getInstance()
                .findKeyboardShortcut(perspectiveClass.getName(), "activate", Const.isOSX());
        if (shortcut == null) {
          // A perspective can open itself from a method of its own, which does more than
          // activate it.
          shortcut = findGlobalShortcut(perspectiveClass.getName());
        }

        if (shortcut != null) {
          tooltip += " (" + shortcut + ")";
        }

        // Create styled sidebar button with hover, selection, and rounded corners
        // This works for both desktop SWT and web/RAP modes
        // Get the perspectives container from the sidebar
        Composite perspectivesContainer =
            (Composite) perspectivesSidebar.getData("perspectivesContainer");
        createStyledSidebarButton(
            perspectivesContainer,
            image,
            perspectivePlugin.getImageFile(),
            sidebarIconSize,
            tooltip,
            perspective);
      }

      perspectivesSidebar.layout(true, true);
    } catch (Exception e) {
      new ErrorDialog(shell, "Error", "Error loading perspectives", e);
    }
  }

  /** The first global keyboard shortcut of a class for this platform, or null. */
  private static KeyboardShortcut findGlobalShortcut(String className) {
    List<KeyboardShortcut> shortcuts = GuiRegistry.getInstance().getKeyboardShortcuts(className);
    if (shortcuts != null) {
      for (KeyboardShortcut shortcut : shortcuts) {
        if (shortcut.isGlobal() && shortcut.isOsx() == Const.isOSX()) {
          return shortcut;
        }
      }
    }
    return null;
  }

  private ToolItem addWebToolbarButton(
      String id, ToolBar toolBar, String filename, String tooltip, Listener listener) {
    ToolItem item = new ToolItem(toolBar, SWT.SEPARATOR);

    Label label = new Label(toolBar, SWT.NONE);
    Listener webListener = SvgLabelListener.getInstance();
    label.addListener(SWT.MouseDown, webListener);
    label.addListener(SWT.Hide, webListener);
    label.addListener(SWT.Show, webListener);
    label.addListener(SWT.MouseDown, listener);
    if (StringUtils.isNotEmpty(tooltip)) {
      label.setToolTipText(tooltip);
    }
    label.pack();
    int size = (int) (ConstUi.SMALL_ICON_SIZE * PropsUi.getNativeZoomFactor());
    // Just make the items a tad wider.
    // Hop Web/RAP isn't smart enough to know that the toolbar is vertical and this should be
    // higher.
    // We use this glitch to give the icons a tad more room on the right.
    //
    item.setWidth(size + 2);
    item.setControl(label);

    SvgLabelFacade.setData(id, label, filename, size);
    item.setData("id", id);
    return item;
  }

  /**
   * Create a styled sidebar button with modern appearance. Features rounded corners, hover effects,
   * and selection colors.
   */
  private void createStyledSidebarButton(
      Composite parent,
      Image image,
      String imagePath,
      int imageSize,
      String tooltip,
      IHopPerspective perspective) {

    SidebarButton button =
        new SidebarButton(parent, image, imagePath, imageSize, tooltip, perspective);
    sidebarButtons.add(button);

    GridData gd = new GridData();
    gd.widthHint = (int) (34 * PropsUi.getNativeZoomFactor());
    gd.heightHint = (int) (34 * PropsUi.getNativeZoomFactor());
    button.composite.setLayoutData(gd);
  }

  /** Custom sidebar button class with hover, selection, and rounded corners */
  private class SidebarButton {
    Control composite; // Use Control to allow both Composite (RAP) and Canvas (desktop)
    Image image;
    IHopPerspective perspective;
    boolean isHovered = false;
    boolean isSelected = false;

    Color selectionBg = GuiResource.getInstance().getColorLightBlue();
    Color hoverBg = GuiResource.getInstance().getColorGray();
    Color normalBg = GuiResource.getInstance().getWidgetBackGroundColor();

    public SidebarButton(
        Composite parent,
        Image image,
        String imagePath,
        int imageSize,
        String tooltip,
        IHopPerspective perspective) {
      this.image = image;
      this.perspective = perspective;

      // Create a label inside the composite to display the image (only for RAP)
      final Label imageLabel;
      if (EnvironmentUtils.getInstance().isWeb()) {
        // For RAP/web: use Composite with Label child
        Composite comp = new Composite(parent, SWT.NONE);
        composite = comp;
        comp.setToolTipText(tooltip);
        comp.setBackground(normalBg);

        // Set custom variant for CSS styling in RAP
        comp.setData(CONST_ORG_ECLIPSE_RAP_RWT_CUSTOM_VARIANT, CONST_SIDEBAR_BUTTON);

        // Use GridLayout to center the image without stretching
        GridLayout layout = new GridLayout(1, false);
        layout.marginWidth = 0;
        layout.marginHeight = 0;
        layout.horizontalSpacing = 0;
        layout.verticalSpacing = 0;
        comp.setLayout(layout);

        imageLabel = new Label(comp, SWT.NONE);
        imageLabel.setBackground(normalBg);
        imageLabel.setToolTipText(tooltip);
        imageLabel.setData(CONST_ORG_ECLIPSE_RAP_RWT_CUSTOM_VARIANT, CONST_SIDEBAR_BUTTON);
        SvgLabelFacade.setData(perspective.getId() + "-sidebar", imageLabel, imagePath, imageSize);
        // The composite is what a click has to land on; the image only draws the icon.
        TestIdFacade.set(comp, PERSPECTIVE_TEST_ID_PREFIX + perspective.getId());
        TestIdFacade.set(imageLabel, PERSPECTIVE_TEST_ID_PREFIX + perspective.getId() + "-icon");

        // Center the label in the composite
        GridData gd = new GridData(SWT.CENTER, SWT.CENTER, true, true);
        imageLabel.setLayoutData(gd);
      } else {
        Canvas canvas = new Canvas(parent, SWT.NONE);
        composite = canvas;
        TestIdFacade.set(canvas, PERSPECTIVE_TEST_ID_PREFIX + perspective.getId());
        canvas.setToolTipText(tooltip);
        canvas.setBackground(normalBg);
        imageLabel = null;
      }

      // Update background colors method for both RAP and desktop
      final Runnable updateColors =
          () -> {
            if (EnvironmentUtils.getInstance().isWeb()) {
              // For RAP, update composite background color (rounded corners applied via CSS)
              Color bgColor;
              if (isSelected) {
                bgColor = selectionBg;
              } else if (isHovered) {
                bgColor = hoverBg;
              } else {
                bgColor = normalBg;
              }
              composite.setBackground(bgColor);
              // Keep label background transparent/matching to show composite background
              if (imageLabel != null) {
                imageLabel.setBackground(bgColor);
              }
              // Force redraw in RAP
              composite.redraw();
              if (composite instanceof Composite) {
                ((Composite) composite).layout();
              }
            } else {
              // For desktop Canvas, trigger repaint
              composite.redraw();
            }
          };

      // Only add paint listener for desktop SWT (RAP doesn't support it)
      if (!EnvironmentUtils.getInstance().isWeb()) {
        composite.addPaintListener(
            e -> {
              GC gc = e.gc;
              Point size = composite.getSize();

              gc.setAntialias(SWT.ON);

              // Choose background color
              if (isSelected) {
                gc.setBackground(selectionBg);
              } else if (isHovered) {
                gc.setBackground(hoverBg);
              } else {
                gc.setBackground(normalBg);
              }

              // Fill rounded rectangle
              gc.fillRoundRectangle(4, 4, size.x - 8, size.y - 8, 8, 8);

              // Draw image centered
              if (image != null && !image.isDisposed()) {
                Rectangle imgBounds = image.getBounds();
                int x = (size.x - imgBounds.width) / 2;
                int y = (size.y - imgBounds.height) / 2;
                gc.drawImage(image, x, y);
              }
            });
      }

      // Mouse listeners
      composite.addListener(
          SWT.MouseEnter,
          e -> {
            isHovered = true;
            updateColors.run();
          });

      composite.addListener(
          SWT.MouseExit,
          e -> {
            isHovered = false;
            updateColors.run();
          });

      composite.addListener(
          SWT.MouseDown,
          e -> {
            // Deselect all other buttons
            for (SidebarButton btn : sidebarButtons) {
              btn.setSelected(false);
            }

            // Select this button
            setSelected(true);

            // Handle perspective activation
            if (perspective instanceof ExplorerPerspective explorerPerspective
                && mainPerspectivesComposite != null
                && !mainPerspectivesComposite.isDisposed()) {
              StackLayout layout = (StackLayout) mainPerspectivesComposite.getLayout();
              if (layout.topControl == explorerPerspective.getControl()) {
                explorerPerspective.toggleFileExplorerPanel();
                return;
              }
            }
            setActivePerspective(perspective);
          });

      // Also attach listeners to the image label for better hit detection (RAP only)
      if (imageLabel != null) {
        imageLabel.addListener(
            SWT.MouseEnter,
            e -> {
              isHovered = true;
              updateColors.run();
            });
        imageLabel.addListener(
            SWT.MouseExit,
            e -> {
              isHovered = false;
              updateColors.run();
            });
        imageLabel.addListener(
            SWT.MouseDown,
            e -> {
              // Deselect all other buttons
              for (SidebarButton btn : sidebarButtons) {
                btn.setSelected(false);
              }

              // Select this button
              setSelected(true);

              // Handle perspective activation
              if (perspective instanceof ExplorerPerspective explorerPerspective
                  && mainPerspectivesComposite != null
                  && !mainPerspectivesComposite.isDisposed()) {
                StackLayout layout = (StackLayout) mainPerspectivesComposite.getLayout();
                if (layout.topControl == explorerPerspective.getControl()) {
                  explorerPerspective.toggleFileExplorerPanel();
                  return;
                }
              }
              setActivePerspective(perspective);
            });
      }

      // Store the update method for later use
      composite.setData("updateColors", updateColors);
    }

    public void setSelected(boolean selected) {
      this.isSelected = selected;
      if (!composite.isDisposed()) {
        Runnable updateColors = (Runnable) composite.getData("updateColors");
        if (updateColors != null) {
          updateColors.run();
        }
      }
    }
  }

  private static void initializeBatikAwt() {
    try {
      Class.forName("org.apache.batik.bridge.CursorManager", true, HopGui.class.getClassLoader());
    } catch (Throwable e) {
      // Batik then sets AWT up when it first needs it, as before
    }
  }

  private static Display setupDisplay() {
    // Bootstrap Hop
    //
    Display display = new Display();

    // Initialize early for some tweaks (before shell creation)
    //
    PropsUi.getInstance();

    return display;
  }

  // the stream backs System.out/err for the lifetime of the process
  @SuppressWarnings({"java:S106", "java:S2095"})
  private static void setupConsoleLogging() {
    boolean doConsoleRedirect = !Boolean.getBoolean("HopUi.Console.Redirect.Disabled");
    if (doConsoleRedirect) {
      try {
        Path parent = Paths.get(Const.HOP_AUDIT_FOLDER);
        Files.createDirectories(parent);
        Files.deleteIfExists(Paths.get(parent.toString(), "hopui.log"));
        Path path = Files.createFile(Paths.get(parent.toString(), "hopui.log"));
        System.setProperty("LOG_PATH", path.toString());
        final FileOutputStream fos = new FileOutputStream(path.toFile());
        System.setOut(new PrintStream(new TeeOutputStream(originalSystemOut, fos)));
        System.setErr(new PrintStream(new TeeOutputStream(originalSystemErr, fos)));
        HopLogStore.OriginalSystemOut = System.out;
        HopLogStore.OriginalSystemErr = System.err;
      } catch (Throwable ignored) {
        // ignored
      }
    }
  }

  private void addMainMenu() {

    mainMenuWidgets = new GuiMenuWidgets();
    mainMenuWidgets.registerGuiPluginObject(this);

    mainMenu = new Menu(shell, SWT.BAR);
    mainMenuWidgets.createMenuWidgets(ID_MAIN_MENU, shell, mainMenu);
    updateWebUserFileMenuItems();
    mainMenuWidgets.ensureShortcutPluginInstancesRegistered();

    eventsHandler.addEventListener(
        getClass().getName() + "WebProjectMenuItems",
        event -> updateWebUserFileMenuItems(),
        HopGuiEvents.ProjectActivated.name(),
        HopGuiEvents.ProjectDeactivated.name());

    if (EnvironmentUtils.getInstance().isWeb()) {
      mainMenuWidgets.enableMenuItem(HopGui.ID_MAIN_MENU_FILE_EXIT, false);
    } else if (areSessionControlsVisible()) {
      // Log off / JDBC token are Hop Web only
      mainMenuWidgets.enableMenuItem(HopGui.ID_MAIN_MENU_FILE_LOG_OFF, false);
      mainMenuWidgets.enableMenuItem(HopGui.ID_MAIN_MENU_FILE_COPY_JDBC_TOKEN, false);
    } else {
      mainMenuWidgets.removeMenuItem(HopGui.ID_MAIN_MENU_FILE_LOG_OFF);
      mainMenuWidgets.removeMenuItem(HopGui.ID_MAIN_MENU_FILE_COPY_JDBC_TOKEN);
    }

    // We build the menu items but don't attach them to the shell.
    // This preserves the shortcuts of the menu items.
    //
    if (props.isHidingMenuBar()) {
      return;
    }

    shell.setMenuBar(mainMenu);
    setUndoMenu(null);
  }

  /** A toolbar which shows all the menu item options in a context dialog. */
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_MENU,
      image = "ui/images/logo_bw.svg",
      toolTip = "i18n::HopGui.Menu")
  public void menu() {
    GuiContextUtil.getInstance()
        .handleActionSelection(
            shell, "Menu actions...", null, new MenuContextHandler(ID_MAIN_MENU, mainMenuWidgets));
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE,
      label = "i18n::HopGui.Menu.File",
      parentId = ID_MAIN_MENU)
  public void menuFile() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_NEW,
      label = "i18n::HopGui.Menu.File.New",
      image = "ui/images/add.svg",
      parentId = ID_MAIN_MENU_FILE)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_NEW,
      image = "ui/images/add.svg",
      toolTip = "i18n::HopGui.Menu.File.New")
  @GuiKeyboardShortcut(control = true, key = 'n')
  @GuiOsxKeyboardShortcut(command = true, key = 'n')
  public void menuFileNew() {
    if (!HopSecurityUi.check(Permission.FILE_CREATE)
        && !HopSecurity.allows(Permission.METADATA_WRITE)) {
      // Neither new files nor new metadata allowed
      HopSecurityUi.deny(Permission.FILE_CREATE);
      return;
    }
    contextDelegate.fileNew();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_OPEN,
      label = "i18n::HopGui.Menu.File.Open",
      image = "ui/images/open.svg",
      parentId = ID_MAIN_MENU_FILE)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_OPEN,
      image = "ui/images/open.svg",
      toolTip = "i18n::HopGui.Menu.File.Open",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'o')
  @GuiOsxKeyboardShortcut(command = true, key = 'o')
  public void menuFileOpen() {
    fileDelegate.fileOpen();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_OPEN_RECENT,
      label = "i18n::HopGui.Menu.File.Open.Recent",
      image = "ui/images/open.svg",
      parentId = ID_MAIN_MENU_FILE)
  public void menuFileOpenRecent() {
    fileDelegate.fileOpenRecent();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_SAVE,
      label = "i18n::HopGui.Menu.File.Save",
      image = "ui/images/save.svg",
      parentId = ID_MAIN_MENU_FILE)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_SAVE,
      image = "ui/images/save.svg",
      toolTip = "i18n::HopGui.Menu.File.Save")
  @GuiKeyboardShortcut(control = true, key = 's')
  @GuiOsxKeyboardShortcut(command = true, key = 's')
  public void menuFileSave() {
    fileDelegate.fileSave();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_SAVE_AS,
      label = "i18n::HopGui.Menu.File.SaveAs",
      image = "ui/images/save-as.svg",
      parentId = ID_MAIN_MENU_FILE)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_SAVE_AS,
      image = "ui/images/save-as.svg",
      toolTip = "i18n::HopGui.Menu.File.SaveAs")
  @GuiKeyboardShortcut(control = true, shift = true, key = 's')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 's')
  public void menuFileSaveAs() {
    fileDelegate.fileSaveAs();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_EXPORT_TO_SVG,
      separator = true,
      label = "i18n::HopGui.Menu.File.ExportDiagram",
      image = "ui/images/image.svg",
      parentId = ID_MAIN_MENU_FILE)
  public void menuFileExportToSvg() {
    fileDelegate.exportToSvg();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_CLOSE,
      label = "i18n::HopGui.Menu.File.Close",
      parentId = ID_MAIN_MENU_FILE,
      image = "ui/images/close.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'w')
  @GuiOsxKeyboardShortcut(command = true, key = 'w')
  public void menuFileClose() {
    fileDelegate.fileClose();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_CLOSE_ALL,
      label = "i18n::HopGui.Menu.File.Close.All",
      parentId = ID_MAIN_MENU_FILE,
      image = "ui/images/close.svg")
  @GuiKeyboardShortcut(control = true, shift = true, key = 'w')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'w')
  public void menuFileCloseAll() {
    if (fileDelegate.saveGuardAllFiles()) {
      fileDelegate.closeAllFiles();
    }
  }

  /**
   * The privilege mode combo and the log off action belong with the security configuration, which
   * is only available in Hop Web. In the desktop Hop GUI they are hidden unless option {@link
   * #HOP_CONFIG_SHOW_SESSION_CONTROLS} is enabled in hop-config.json.
   */
  public static boolean areSessionControlsVisible() {
    return EnvironmentUtils.getInstance().isWeb()
        || HopConfig.readOptionBoolean(HOP_CONFIG_SHOW_SESSION_CONTROLS, false);
  }

  /**
   * Temporary session privilege mode (Full / Operator / Read-only). Values from {@link
   * #getPrivilegeModeList()}.
   */
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_PRIVILEGE,
      type = GuiToolbarElementType.COMBO,
      comboValuesMethod = "getPrivilegeModeList",
      extraWidth = 140,
      toolTip = "i18n::HopGui.Toolbar.Privilege.Tooltip",
      separator = true)
  public void toolbarPrivilegeMode() {
    if (!HopWebPrivilegeFacade.isAvailable() || mainToolbarWidgets == null) {
      return;
    }
    Control control = mainToolbarWidgets.getWidgetsMap().get(ID_MAIN_TOOLBAR_PRIVILEGE);
    if (!(control instanceof Combo combo) || combo.isDisposed()) {
      return;
    }
    String label = combo.getText();
    String modeId = HopWebPrivilegeFacade.labelToModeId(label);
    if (HopWebPrivilegeFacade.setMode(modeId)) {
      setSecurityContext(HopSecurity.getContext());
      shell.setText(getApplicationWindowTitle());
      updateLoggedInUserToolbar();
      updatePrivilegeModeToolbar();
      IHopFileTypeHandler handler = getActiveFileTypeHandler();
      if (handler != null && handler.getFileType() != null) {
        handleFileCapabilities(handler.getFileType(), handler, handler.hasChanged(), false, false);
      } else {
        handleFileCapabilities(new EmptyFileType(), false, false, false);
      }
      log.logBasic(
          "Session privilege mode set to ''{0}'' (effective roles={1})",
          modeId, HopSecurity.getContext().getRoleIds());
    } else {
      updatePrivilegeModeToolbar();
    }
  }

  /**
   * Combo values for {@link #toolbarPrivilegeMode()}. Return type must be {@code List<String>}
   * because {@code BaseGuiWidgets.getComboItems} casts the reflected result to List.
   */
  public List<String> getPrivilegeModeList() {
    if (!HopWebPrivilegeFacade.isAvailable()) {
      return List.of(BaseMessages.getString(PKG, CONST_HOP_GUI_TOOLBAR_PRIVILEGE_FULL));
    }
    return Arrays.asList(HopWebPrivilegeFacade.getModeComboLabels());
  }

  /**
   * Toolbar label showing the authenticated username (Hop Web). Text is set in {@link
   * #updateLoggedInUserToolbar()}. Click is a no-op.
   */
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_USER,
      type = GuiToolbarElementType.LABEL,
      label = "",
      toolTip = "i18n::HopGui.Toolbar.User.Tooltip")
  public void toolbarLoggedInUser() {
    // Display-only label; no action
  }

  /**
   * Status bar label with the outcome of the last action, such as "3 files restored". Text and icon
   * are set by {@link #showStatusMessage(Image, String)}. Click is a no-op.
   */
  @GuiToolbarElement(
      root = ID_STATUS_TOOLBAR,
      id = ID_STATUS_TOOLBAR_MESSAGE,
      type = GuiToolbarElementType.LABEL,
      label = "",
      separator = true)
  public void statusToolbarMessage() {
    // Display-only label; no action
  }

  /**
   * Tell the user what an action did, in the status bar at the bottom of the window. Use it for an
   * outcome the user doesn't have to act on; an error belongs in an {@link ErrorDialog}. Only the
   * first line is shown, the whole message is the tooltip. The message is also written to the log,
   * and it is cleared after {@link #STATUS_MESSAGE_DURATION_MS} or by the next message.
   *
   * @param image the icon in front of the message, for example {@link
   *     GuiResource#getImageSuccess()}; null for none
   * @param message the message; null or empty clears the status bar
   */
  public void showStatusMessage(Image image, String message) {
    if (statusToolbarWidgets == null || display == null || display.isDisposed()) {
      return;
    }
    if (display.getThread() != Thread.currentThread()) {
      display.asyncExec(() -> showStatusMessage(image, message));
      return;
    }
    if (statusMessageClearer != null) {
      display.timerExec(-1, statusMessageClearer);
      statusMessageClearer = null;
    }
    if (StringUtils.isEmpty(message)) {
      statusToolbarWidgets.setToolbarLabelImage(ID_STATUS_TOOLBAR_MESSAGE, null);
      statusToolbarWidgets.setToolbarLabelText(ID_STATUS_TOOLBAR_MESSAGE, "", "");
      return;
    }
    getLog().logBasic(message);

    statusToolbarWidgets.setToolbarLabelImage(ID_STATUS_TOOLBAR_MESSAGE, image);
    statusToolbarWidgets.setToolbarLabelText(
        ID_STATUS_TOOLBAR_MESSAGE, StatusLine.of(message), message);

    Runnable clearer = () -> showStatusMessage(null, null);
    statusMessageClearer = clearer;
    display.timerExec(STATUS_MESSAGE_DURATION_MS, clearer);
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_COPY_JDBC_TOKEN,
      label = "i18n::HopGui.Menu.File.CopyJdbcToken",
      parentId = ID_MAIN_MENU_FILE,
      image = "ui/images/copy.svg",
      separator = true)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_COPY_JDBC_TOKEN,
      image = "ui/images/copy.svg",
      toolTip = "i18n::HopGui.Menu.File.CopyJdbcToken")
  public void menuFileCopyJdbcToken() {
    if (!EnvironmentUtils.getInstance().isWeb()) {
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Desktop.Title"));
      box.setMessage(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Desktop.Message"));
      box.open();
      return;
    }
    HopSecurityContext ctx = HopSecurity.getContext();
    if (ctx == null || !ctx.isAuthenticated()) {
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_WARNING);
      box.setText(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Unauthenticated.Title"));
      box.setMessage(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Unauthenticated.Message"));
      box.open();
      return;
    }
    try {
      HopJdbcTokenService.IssuedToken issued =
          HopJdbcTokenService.issue(
              ctx.getUsername(), ctx.getRoleIds(), HopJdbcTokenService.DEFAULT_TTL);
      GuiResource.getInstance().toClipboard(issued.token());
      long minutes = Math.max(1L, issued.expiresInSeconds() / 60L);
      MessageBox box = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Copied.Title"));
      box.setMessage(BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Copied.Message", minutes));
      box.open();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Error.Title"),
          BaseMessages.getString(PKG, "HopGui.CopyJdbcToken.Error.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_LOG_OFF,
      label = "i18n::HopGui.Menu.File.LogOff",
      parentId = ID_MAIN_MENU_FILE,
      image = "ui/images/shutdown.svg",
      separator = true)
  @GuiToolbarElement(
      root = ID_MAIN_TOOLBAR,
      id = ID_MAIN_TOOLBAR_LOG_OFF,
      image = "ui/images/shutdown.svg",
      toolTip = "i18n::HopGui.Menu.File.LogOff")
  public void menuFileLogOff() {
    // Confirm when there may be unsaved work (same guard as exit on desktop)
    if (EnvironmentUtils.getInstance().isWeb()) {
      if (!fileDelegate.saveGuardAllFiles()) {
        return;
      }
    }
    HopWebLogoutFacade.logOff();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_FILE_EXIT,
      label = "i18n::HopGui.Menu.File.Quit",
      parentId = ID_MAIN_MENU_FILE,
      image = "ui/images/shutdown.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'q')
  @GuiOsxKeyboardShortcut(command = true, key = 'q')
  public void menuFileExit() {

    if (fileDelegate.fileExit()) {
      // Save the shell size and position
      //
      props.setScreen(new WindowProperty(shell));

      shell.dispose();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit",
      parentId = ID_MAIN_MENU)
  public void menuEdit() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_UNDO,
      label = "i18n::HopGui.Menu.Edit.Undo",
      image = "ui/images/undo.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(control = true, key = 'z')
  @GuiOsxKeyboardShortcut(command = true, key = 'z')
  public void menuEditUndo() {
    getActiveFileTypeHandler().undo();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_REDO,
      label = "i18n::HopGui.Menu.Edit.Redo",
      image = "ui/images/redo.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(control = true, shift = true, key = 'z')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'z')
  public void menuEditRedo() {
    getActiveFileTypeHandler().redo();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_SELECT_ALL,
      label = "i18n::HopGui.Menu.Edit.SelectAll",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      image = "ui/images/select-all.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'a')
  @GuiOsxKeyboardShortcut(command = true, key = 'a')
  public void menuEditSelectAll() {
    getActiveFileTypeHandler().selectAll();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_UNSELECT_ALL,
      label = "i18n::HopGui.Menu.Edit.ClearSelection",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      image = "ui/images/unselect-all.svg")
  @GuiKeyboardShortcut(key = SWT.ESC)
  @GuiOsxKeyboardShortcut(key = SWT.ESC)
  public void menuEditUnselectAll() {
    getActiveFileTypeHandler().unselectAll();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_FIND,
      label = "i18n::HopGui.Menu.Edit.Find",
      image = "ui/images/search.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(key = 'f', control = true)
  @GuiOsxKeyboardShortcut(key = 'f', command = true)
  public void menuEditFind() {
    new SearchEverywhereDialog(getActiveShell(), this).open();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_COPY,
      label = "i18n::HopGui.Menu.Edit.CopyToClipboard",
      image = "ui/images/copy.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'c')
  @GuiOsxKeyboardShortcut(command = true, key = 'c')
  public void menuEditCopySelected() {
    if (TextEditingControlUtil.isTextEditingControl(display.getFocusControl())
        || isWebTextEditorFocused()) {
      return;
    }

    // Otherwise, delegate to the active file type handler (pipeline/workflow)
    getActiveFileTypeHandler().copySelectedToClipboard();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_PASTE,
      label = "i18n::HopGui.Menu.Edit.PasteFromClipboard",
      image = "ui/images/paste.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(control = true, key = 'v')
  @GuiOsxKeyboardShortcut(command = true, key = 'v')
  public void menuEditPaste() {
    if (TextEditingControlUtil.isTextEditingControl(display.getFocusControl())
        || isWebTextEditorFocused()) {
      return;
    }

    // Otherwise, delegate to the active file type handler (pipeline/workflow)
    getActiveFileTypeHandler().pasteFromClipboard();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_CUT,
      label = "i18n::HopGui.Menu.Edit.Cut",
      image = "ui/images/cut.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(control = true, key = 'x')
  @GuiOsxKeyboardShortcut(command = true, key = 'x')
  public void menuEditCutSelected() {
    if (TextEditingControlUtil.isTextEditingControl(display.getFocusControl())
        || isWebTextEditorFocused()) {
      return;
    }

    getActiveFileTypeHandler().cutSelectedToClipboard();
  }

  private boolean isWebTextEditorFocused() {
    return display.getData(TEXT_EDITOR_FOCUS_DATA) != null;
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_DELETE,
      label = "i18n::HopGui.Menu.Edit.Delete",
      image = "ui/images/delete.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID)
  @GuiKeyboardShortcut(control = false, key = SWT.DEL)
  @GuiOsxKeyboardShortcut(command = false, key = SWT.DEL)
  public void menuEditDeleteSelected() {
    getActiveFileTypeHandler().deleteSelected();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_SNAP_TO_GRID,
      label = "i18n::HopGui.Menu.Edit.SnapToGrid",
      image = "ui/images/snap-to-grid.svg",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      separator = true)
  @GuiKeyboardShortcut(control = true, key = SWT.HOME)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.HOME)
  public void menuEditSnapToGrid() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.snapToGrid();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_ALIGN_LEFT,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.AlignLeft",
      image = "ui/images/align-left.svg")
  @GuiKeyboardShortcut(control = true, key = SWT.ARROW_LEFT)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.ARROW_LEFT)
  public void menuEditAlignLeft() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.alignLeft();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_ALIGN_RIGHT,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.AlignRight",
      image = "ui/images/align-right.svg")
  @GuiKeyboardShortcut(control = true, key = SWT.ARROW_RIGHT)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.ARROW_RIGHT)
  public void menuEditAlignRight() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.alignRight();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_ALIGN_TOP,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.AlignTop",
      image = "ui/images/align-top.svg")
  @GuiKeyboardShortcut(control = true, key = SWT.ARROW_UP)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.ARROW_UP)
  public void menuEditAlignTop() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.alignTop();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_ALIGN_BOTTOM,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.AlignBottom",
      image = "ui/images/align-bottom.svg")
  @GuiKeyboardShortcut(control = true, key = SWT.ARROW_DOWN)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.ARROW_DOWN)
  public void menuEditAlignBottom() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.alignBottom();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_DISTRIBUTE_HORIZONTAL,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.DistributeHorizontally",
      image = "ui/images/distribute-horizontally.svg")
  @GuiKeyboardShortcut(alt = true, key = SWT.ARROW_RIGHT)
  @GuiOsxKeyboardShortcut(alt = true, key = SWT.ARROW_RIGHT)
  public void menuEditDistributeHorizontal() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.distributeHorizontal();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_DISTRIBUTE_VERTICAL,
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      label = "i18n::HopGui.Menu.Edit.DistributeVertically",
      image = "ui/images/distribute-vertically.svg")
  @GuiKeyboardShortcut(alt = true, key = SWT.ARROW_UP)
  @GuiOsxKeyboardShortcut(alt = true, key = SWT.ARROW_UP)
  public void menuEditDistributeVertical() {
    IHopFileTypeHandler activeFileTypeHandler = getActiveFileTypeHandler();
    if (activeFileTypeHandler instanceof IGraphSnapAlignDistribute iGraphSnapAlignDistribute) {
      iGraphSnapAlignDistribute.distributeVertical();
      activeFileTypeHandler.updateGui();
    }
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_NAV_PREV,
      label = "i18n::HopGui.Menu.Edit.Navigate.Previous",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      image = "ui/images/arrow-left.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, alt = true, key = SWT.ARROW_LEFT)
  @GuiOsxKeyboardShortcut(command = true, alt = true, key = SWT.ARROW_LEFT)
  public void menuEditNavigatePreviousFile() {
    getActivePerspective().navigateToPreviousFile();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_EDIT_NAV_NEXT,
      label = "i18n::HopGui.Menu.Edit.Navigate.Next",
      parentId = ID_MAIN_MENU_EDIT_PARENT_ID,
      image = "ui/images/arrow-right.svg")
  @GuiKeyboardShortcut(control = true, alt = true, key = SWT.ARROW_RIGHT)
  @GuiOsxKeyboardShortcut(command = true, alt = true, key = SWT.ARROW_RIGHT)
  public void menuEditNavigateNextFile() {
    getActivePerspective().navigateToNextFile();
  }

  // ======================== View Menu ========================

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_VIEW_PARENT_ID,
      label = "i18n::HopGui.Menu.View",
      parentId = ID_MAIN_MENU)
  public void menuView() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_VIEW_FULL_SCREEN,
      label = "i18n::HopGui.Menu.View.FullScreen",
      image = "ui/images/fullscreen.svg",
      parentId = ID_MAIN_MENU_VIEW_PARENT_ID)
  @GuiKeyboardShortcut(alt = true, key = SWT.F11)
  @GuiOsxKeyboardShortcut(command = true, control = true, key = 'F')
  public void menuViewFullScreen() {
    if (!shell.isDisposed()) {
      shell.setFullScreen(!shell.getFullScreen());
    }
  }

  /** Show or hide the bottom panel, like the panel button of the sidebar. */
  @GuiMenuElement(
      root = HopGui.ID_MAIN_MENU,
      id = ID_MAIN_MENU_VIEW_BOTTOM_PANEL,
      label = "i18n::HopGui.Menu.View.ShowOrHideBottomPanel",
      image = "ui/images/dock-panel.svg",
      parentId = HopGui.ID_MAIN_MENU_VIEW_PARENT_ID)
  @GuiKeyboardShortcut(control = true, key = 'j', global = true)
  @GuiOsxKeyboardShortcut(command = true, key = 'j', global = true)
  public void menuViewShowOrHideBottomPanel() {
    if (terminalPanel != null) {
      terminalPanel.toggleDock();
    }
  }

  /** Show or hide the descriptions of transforms and actions below their name on the canvas. */
  @GuiMenuElement(
      root = HopGui.ID_MAIN_MENU,
      id = ID_MAIN_MENU_VIEW_DESCRIPTIONS,
      label = "i18n::HopGui.Menu.View.ShowOrHideDescriptions",
      image = "ui/images/info.svg",
      parentId = HopGui.ID_MAIN_MENU_VIEW_PARENT_ID)
  public void menuViewShowOrHideDescriptions() {
    PropsUi propsUi = PropsUi.getInstance();
    propsUi.setShowingCanvasDescriptions(!propsUi.isShowingCanvasDescriptions());
    IHopFileTypeHandler handler = getActiveFileTypeHandler();
    if (handler != null) {
      handler.redraw();
    }
  }

  // ======================== Run Menu ========================

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_PARENT_ID,
      label = "i18n::HopGui.Menu.Run",
      parentId = ID_MAIN_MENU)
  public void menuRun() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_START,
      label = "i18n::HopGui.Menu.Run.StartExecution",
      image = "ui/images/run.svg",
      parentId = ID_MAIN_MENU_RUN_PARENT_ID)
  @GuiKeyboardShortcut(key = SWT.F8)
  @GuiOsxKeyboardShortcut(key = SWT.F8)
  public void menuRunStart() {
    if (!HopSecurityUi.check(Permission.RUN_EXECUTE)) {
      return;
    }
    getActiveFileTypeHandler().start();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_STOP,
      label = "i18n::HopGui.Menu.Run.StopExecution",
      image = "ui/images/stop.svg",
      parentId = ID_MAIN_MENU_RUN_PARENT_ID)
  public void menuRunStop() {
    if (!HopSecurityUi.check(Permission.RUN_STOP)) {
      return;
    }
    getActiveFileTypeHandler().stop();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_PAUSE,
      label = "i18n::HopGui.Menu.Run.PauseExecution",
      image = "ui/images/pause.svg",
      parentId = ID_MAIN_MENU_RUN_PARENT_ID,
      separator = true)
  public void menuRunPause() {
    if (!HopSecurityUi.check(Permission.RUN_STOP)) {
      return;
    }
    getActiveFileTypeHandler().pause();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_RESUME,
      label = "i18n::HopGui.Menu.Run.ResumeExecution",
      image = "ui/images/run.svg",
      parentId = ID_MAIN_MENU_RUN_PARENT_ID)
  public void menuRunResume() {
    getActiveFileTypeHandler().pause();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_RUN_PREVIEW,
      label = "i18n::HopGui.Menu.Run.Preview",
      image = "ui/images/preview.svg",
      parentId = ID_MAIN_MENU_RUN_PARENT_ID,
      separator = true)
  public void menuRunPreview() {
    getActiveFileTypeHandler().preview();
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_TOOLS_PARENT_ID,
      label = "i18n::HopGui.Menu.Tools",
      parentId = ID_MAIN_MENU)
  public void menuTools() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_TOOLS_DATABASE_CLEAR_CACHE,
      label = "i18n::HopGui.Menu.Tools.DatabaseClearCache",
      parentId = ID_MAIN_MENU_TOOLS_PARENT_ID,
      separator = true,
      image = "ui/images/clear.svg")
  public void menuToolsDatabaseClearCache() {
    DbCache.getInstance().clear(null);
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_HELP_PARENT_ID,
      label = "i18n::HopGui.Menu.Help",
      parentId = ID_MAIN_MENU)
  public void menuHelp() {
    // Nothing is done here.
  }

  @GuiMenuElement(
      root = ID_MAIN_MENU,
      id = ID_MAIN_MENU_HELP_ABOUT,
      label = "i18n::HopGui.Menu.Help.About",
      parentId = ID_MAIN_MENU_HELP_PARENT_ID,
      image = "ui/images/help.svg")
  public void menuHelpAbout() {
    AboutDialog dialog = new AboutDialog(getShell());
    dialog.open();
  }

  protected void addMainToolbar() {
    // Create a composite to hold both main toolbar and notification toolbar
    toolbarComposite = new Composite(shell, SWT.NONE);
    toolbarComposite.setLayout(new FormLayout());
    FormData fdToolbarComposite = new FormData();
    fdToolbarComposite.left = new FormAttachment(0, 0);
    fdToolbarComposite.top = new FormAttachment(0, 0);
    fdToolbarComposite.right = new FormAttachment(100, 0);
    toolbarComposite.setLayoutData(fdToolbarComposite);

    // Main toolbar (left side, fills remaining space) - use ToolbarFacade for SWT/RAP compatibility
    IToolbarContainer mainToolbarContainer =
        ToolbarFacade.createToolbarContainer(
            toolbarComposite, SWT.WRAP | SWT.RIGHT | SWT.HORIZONTAL);
    mainToolbar = mainToolbarContainer.getControl();
    FormData fdToolBar = new FormData();
    fdToolBar.left = new FormAttachment(0, 0);
    fdToolBar.top = new FormAttachment(0, 0);
    fdToolBar.bottom = new FormAttachment(100, 0);
    mainToolbar.setLayoutData(fdToolBar);
    PropsUi.setLook(mainToolbar, Props.WIDGET_STYLE_TOOLBAR);

    mainToolbarWidgets = new GuiToolbarWidgets();
    mainToolbarWidgets.registerGuiPluginObject(this);
    List<String> hiddenToolbarItems = new ArrayList<>();
    if (!areSessionControlsVisible()) {
      hiddenToolbarItems.add(ID_MAIN_TOOLBAR_PRIVILEGE);
      hiddenToolbarItems.add(ID_MAIN_TOOLBAR_COPY_JDBC_TOKEN);
      hiddenToolbarItems.add(ID_MAIN_TOOLBAR_LOG_OFF);
    }
    mainToolbarWidgets.createToolbarWidgets(
        mainToolbarContainer, ID_MAIN_TOOLBAR, hiddenToolbarItems);
    updateLoggedInUserToolbar();
    updatePrivilegeModeToolbar();
    if (!EnvironmentUtils.getInstance().isWeb()) {
      mainToolbarWidgets.enableToolbarItem(ID_MAIN_TOOLBAR_COPY_JDBC_TOKEN, false);
      mainToolbarWidgets.enableToolbarItem(ID_MAIN_TOOLBAR_LOG_OFF, false);
    }
    mainToolbar.pack();

    // Notification toolbar (right side, fixed width)
    IToolbarContainer notificationToolbarContainer =
        ToolbarFacade.createToolbarContainer(
            toolbarComposite, SWT.WRAP | SWT.RIGHT | SWT.HORIZONTAL);
    notificationToolbar = notificationToolbarContainer.getControl();
    FormData fdNotificationToolBar = new FormData();
    fdNotificationToolBar.right = new FormAttachment(100, 0);
    fdNotificationToolBar.top = new FormAttachment(0, 0);
    fdNotificationToolBar.bottom = new FormAttachment(100, 0);
    notificationToolbar.setLayoutData(fdNotificationToolBar);
    PropsUi.setLook(notificationToolbar, Props.WIDGET_STYLE_TOOLBAR);

    notificationToolbarWidgets = new GuiToolbarWidgets();
    notificationToolbarWidgets.registerGuiPluginObject(this);
    notificationToolbarWidgets.createToolbarWidgets(
        notificationToolbarContainer, ID_NOTIFICATION_TOOLBAR);
    notificationToolbar.pack();

    // Make main toolbar end before notification toolbar
    fdToolBar.right = new FormAttachment(notificationToolbar, 0);
  }

  /**
   * Show the authenticated username on the main toolbar (left of Log off). Hidden when the session
   * is unrestricted (desktop / no auth).
   */
  protected void updateLoggedInUserToolbar() {
    if (mainToolbarWidgets == null) {
      return;
    }
    HopSecurityContext ctx = HopSecurity.getContext();
    if (ctx == null || !ctx.isAuthenticated()) {
      mainToolbarWidgets.setToolbarLabelText(ID_MAIN_TOOLBAR_USER, "", null);
      return;
    }
    String username = Const.NVL(ctx.getUsername(), "");
    String roles =
        ctx.getRoleIds() == null || ctx.getRoleIds().isEmpty()
            ? ""
            : String.join(", ", ctx.getRoleIds());
    HopSecurityContext base = HopWebPrivilegeFacade.getBaseContext();
    boolean downgraded = HopSecurityPrivilegeMode.isDowngraded(base, ctx);
    String toolTip;
    if (downgraded) {
      toolTip =
          BaseMessages.getString(
              PKG,
              "HopGui.Toolbar.User.TooltipDowngraded",
              username,
              roles,
              String.join(", ", base.getRoleIds()));
    } else if (StringUtils.isEmpty(roles)) {
      toolTip = BaseMessages.getString(PKG, "HopGui.Toolbar.User.Tooltip", username);
    } else {
      toolTip =
          BaseMessages.getString(PKG, "HopGui.Toolbar.User.TooltipWithRoles", username, roles);
    }
    mainToolbarWidgets.setToolbarLabelText(ID_MAIN_TOOLBAR_USER, username, toolTip);
  }

  /** Refresh privilege-mode combo items and selection from the session. */
  protected void updatePrivilegeModeToolbar() {
    if (mainToolbarWidgets == null) {
      return;
    }
    Control control = mainToolbarWidgets.getWidgetsMap().get(ID_MAIN_TOOLBAR_PRIVILEGE);
    if (!(control instanceof Combo combo) || combo.isDisposed()) {
      return;
    }
    boolean available = HopWebPrivilegeFacade.isAvailable();
    combo.setEnabled(available);
    if (!available) {
      combo.setItems(
          new String[] {BaseMessages.getString(PKG, CONST_HOP_GUI_TOOLBAR_PRIVILEGE_FULL)});
      combo.setText(BaseMessages.getString(PKG, CONST_HOP_GUI_TOOLBAR_PRIVILEGE_FULL));
      return;
    }
    String[] items = HopWebPrivilegeFacade.getModeComboLabels();
    combo.setItems(items);
    String current = HopWebPrivilegeFacade.modeIdToLabel(HopWebPrivilegeFacade.getModeId());
    combo.setText(current);
  }

  protected void addStatusToolbar() {
    IToolbarContainer statusToolbarContainer =
        ToolbarFacade.createToolbarContainer(shell, SWT.WRAP | SWT.RIGHT | SWT.HORIZONTAL);
    statusToolbar = statusToolbarContainer.getControl();
    FormData fdToolBar = new FormData();
    // Span the full width of the shell, like the main toolbar at the top. Insetting this bar by
    // the sidebar width leaves a strip of shell background in the bottom left corner which does
    // not match the toolbar background.
    fdToolBar.left = new FormAttachment(0, 0);
    fdToolBar.right = new FormAttachment(100, 0);
    fdToolBar.bottom = new FormAttachment(100, 0);
    statusToolbar.setLayoutData(fdToolBar);
    PropsUi.setLook(statusToolbar, Props.WIDGET_STYLE_TOOLBAR);

    statusToolbarWidgets = new GuiToolbarWidgets();
    statusToolbarWidgets.registerGuiPluginObject(this);
    statusToolbarWidgets.createToolbarWidgets(statusToolbarContainer, ID_STATUS_TOOLBAR);
    statusToolbar.pack();
  }

  protected void addPerspectivesToolbar() {
    shell.setLayout(new FormLayout());
    mainHopGuiComposite = new Composite(shell, SWT.NO_BACKGROUND);
    mainHopGuiComposite.setLayout(new FormLayout());
    FormData formData = new FormData();
    formData.left = new FormAttachment(0, 0);
    formData.right = new FormAttachment(100, 0);
    formData.top = new FormAttachment(toolbarComposite, 0);
    formData.bottom = new FormAttachment(statusToolbar, 0);
    mainHopGuiComposite.setLayoutData(formData);

    // Create custom sidebar composite instead of ToolBar for better control
    perspectivesSidebar = new Composite(mainHopGuiComposite, SWT.NONE);
    PropsUi.setLook(perspectivesSidebar);
    perspectivesSidebar.setLayout(new FormLayout());

    // Container for perspective buttons (uses GridLayout for stacking)
    Composite perspectivesContainer = new Composite(perspectivesSidebar, SWT.NONE);
    org.eclipse.swt.layout.GridLayout perspectivesLayout =
        new org.eclipse.swt.layout.GridLayout(1, false);
    perspectivesLayout.marginWidth = 1;
    perspectivesLayout.marginHeight = 2;
    perspectivesLayout.verticalSpacing = 1; // Minimal spacing between buttons
    perspectivesContainer.setLayout(perspectivesLayout);
    FormData fdPerspectivesContainer = new FormData();
    fdPerspectivesContainer.left = new FormAttachment(0, 0);
    fdPerspectivesContainer.top = new FormAttachment(0, 0);
    fdPerspectivesContainer.right = new FormAttachment(100, 0);
    perspectivesContainer.setLayoutData(fdPerspectivesContainer);

    bottomToolbar = new Composite(perspectivesSidebar, SWT.NONE);
    GridLayout bottomLayout = new GridLayout(1, true);
    bottomLayout.marginWidth = 0;
    bottomLayout.marginHeight = 0;
    bottomLayout.verticalSpacing = 1;
    bottomToolbar.setLayout(bottomLayout);
    // Use the toolbar background so this strip matches the main and status toolbars instead of
    // the sidebar behind it.
    PropsUi.setLook(bottomToolbar, Props.WIDGET_STYLE_TOOLBAR);
    FormData fdBottomToolbar = new FormData();
    fdBottomToolbar.left = new FormAttachment(0, 0);
    fdBottomToolbar.right = new FormAttachment(100, 0);
    fdBottomToolbar.bottom = new FormAttachment(100, -4);
    bottomToolbar.setLayoutData(fdBottomToolbar);

    // Register built-in sidebar toolbar items. The first item added sits at the bottom because
    // refresh lays the list out in reverse. Execution results stays File Explorer only and is
    // added last so it sits above the panel button. Tools in the bottom panel are added from the
    // "+" tab, not from here.
    int sidebarIconSize = 24;
    sidebarToolbarDescriptors.add(
        SidebarToolbarItemDescriptor.builder()
            .id(SIDEBAR_TOOLBAR_ITEM_PANEL)
            .imagePath("ui/images/dock-panel-open.svg")
            .activeImagePath("ui/images/dock-panel-close.svg")
            .imageSize(sidebarIconSize)
            .tooltip(BaseMessages.getString(PKG, "HopGui.Sidebar.BottomPanel.Tooltip"))
            .onSelect(
                () -> {
                  if (terminalPanel != null) {
                    terminalPanel.toggleDock();
                  }
                })
            .selectedSupplier(() -> terminalPanel != null && terminalPanel.isDockVisible())
            .available(true)
            .build());
    sidebarToolbarDescriptors.add(
        SidebarToolbarItemDescriptor.builder()
            .id(SIDEBAR_TOOLBAR_ITEM_EXECUTION_RESULTS)
            .visibleForPerspectiveIds(Set.of(PERSPECTIVE_ID_EXPLORER))
            .imagePath("ui/images/show-results.svg")
            .activeImagePath("ui/images/hide-results.svg")
            .imageSize(sidebarIconSize)
            .tooltip("Toggle Execution Results (Logging/Metrics/Problems)")
            .onSelect(this::toggleExecutionResults)
            .selectedSupplier(
                () -> {
                  HopGuiPipelineGraph pg = getActivePipelineGraph();
                  if (pg != null) return pg.isExecutionResultsPaneVisible();
                  HopGuiWorkflowGraph wg = getActiveWorkflowGraph();
                  if (wg != null) return wg.isExecutionResultsPaneVisible();
                  return false;
                })
            .available(true)
            .build());

    refreshBottomToolbarItems();

    // Anchor perspectives container above bottom toolbar
    fdPerspectivesContainer.bottom = new FormAttachment(bottomToolbar, 0);

    // Store perspectivesContainer for use in loadPerspectives
    perspectivesSidebar.setData("perspectivesContainer", perspectivesContainer);

    FormData fdSidebar = new FormData();
    fdSidebar.left = new FormAttachment(0, 0);
    fdSidebar.top = new FormAttachment(0, 0);
    fdSidebar.bottom = new FormAttachment(100, 0);
    fdSidebar.width = (int) (34 * PropsUi.getNativeZoomFactor());
    perspectivesSidebar.setLayoutData(fdSidebar);
  }

  /**
   * Add a main composite where the various perspectives can parent on to show stuff... Its area is
   * to just below the main toolbar and to the right of the perspectives toolbar.
   *
   * <p>Wraps everything in a {@link HopGuiBottomDock} which hosts the perspectives in its top
   * section and a tabbed bottom panel (terminal, search, database, VFS file explorer, and other
   * tools) below that. The integrated terminal is off on Hop Web, when excluded in {@code
   * disabledGuiElements.xml}, and when the user clears Enable embedded terminal.
   */
  private void addMainPerspectivesComposite() {
    boolean terminalsEnabled = HopGuiBottomDock.isTerminalCapabilityEnabled();

    terminalPanel = new HopGuiBottomDock(mainHopGuiComposite, this, terminalsEnabled);
    FormData fdTerminalPanel = new FormData();
    fdTerminalPanel.top = new FormAttachment(0, 0);
    fdTerminalPanel.left = new FormAttachment(perspectivesSidebar, 0);
    fdTerminalPanel.bottom = new FormAttachment(100, 0);
    fdTerminalPanel.right = new FormAttachment(100, 0);
    terminalPanel.setLayoutData(fdTerminalPanel);

    // Register so Tools > Terminal menu items can invoke dock methods
    String menuInstanceId = mainMenuWidgets.getInstanceId();
    org.apache.hop.core.gui.plugin.GuiRegistry.getInstance()
        .registerGuiPluginObject(
            getId(),
            org.apache.hop.ui.hopgui.terminal.HopGuiBottomDock.class.getName(),
            menuInstanceId,
            terminalPanel);
    terminalPanel.addDisposeListener(
        e ->
            org.apache.hop.core.gui.plugin.GuiRegistry.getInstance()
                .removeGuiPluginObject(
                    getId(),
                    org.apache.hop.ui.hopgui.terminal.HopGuiBottomDock.class.getName(),
                    menuInstanceId));

    mainPerspectivesComposite = terminalPanel.getPerspectiveComposite();
    mainPerspectivesComposite.setLayout(new StackLayout());
    applyEmbeddedTerminalOption();
  }

  public void setUndoMenu(IUndo undoInterface) {
    try {
      IHopFileTypeHandler handler = getActiveFileTypeHandler();
      if (handler instanceof ISnapshotUndoSupport support
          && (undoInterface == null || support.isUndoMeta(undoInterface))) {
        setUndoMenu(support.canUndo(), support.canRedo());
        return;
      }
    } catch (Exception e) {
      // Menu is built before a file handler exists.
    }

    ChangeAction prev = undoInterface != null ? undoInterface.viewThisUndo() : null;
    ChangeAction next = undoInterface != null ? undoInterface.viewNextUndo() : null;
    setUndoMenuItems(prev != null, next != null, prev, next);
  }

  public void setUndoMenu(boolean canUndo, boolean canRedo) {
    setUndoMenuItems(canUndo, canRedo, null, null);
  }

  private void setUndoMenuItems(
      boolean canUndo, boolean canRedo, ChangeAction prev, ChangeAction next) {
    GuiMenuWidgets widgets = getMainMenuWidgets();
    if (widgets == null) {
      return;
    }
    MenuItem undoItem = widgets.findMenuItem(ID_MAIN_MENU_EDIT_UNDO);
    MenuItem redoItem = widgets.findMenuItem(ID_MAIN_MENU_EDIT_REDO);
    if (undoItem == null || redoItem == null || undoItem.isDisposed() || redoItem.isDisposed()) {
      return;
    }

    undoItem.setEnabled(canUndo);
    if (!canUndo) {
      undoItem.setText(UNDO_UNAVAILABLE);
    } else if (prev != null) {
      undoItem.setText(BaseMessages.getString(PKG, "HopGui.Menu.Undo.Available", prev.toString()));
    } else {
      undoItem.setText(BaseMessages.getString(PKG, "HopGui.Menu.Edit.Undo"));
    }
    KeyboardShortcut undoShortcut = widgets.findKeyboardShortcut(ID_MAIN_MENU_EDIT_UNDO);
    if (undoShortcut != null) {
      GuiMenuWidgets.appendShortCut(undoItem, undoShortcut);
    }

    redoItem.setEnabled(canRedo);
    if (!canRedo) {
      redoItem.setText(REDO_UNAVAILABLE);
    } else if (next != null) {
      redoItem.setText(BaseMessages.getString(PKG, "HopGui.Menu.Redo.Available", next.toString()));
    } else {
      redoItem.setText(BaseMessages.getString(PKG, "HopGui.Menu.Edit.Redo"));
    }
    KeyboardShortcut redoShortcut = widgets.findKeyboardShortcut(ID_MAIN_MENU_EDIT_REDO);
    if (redoShortcut != null) {
      GuiMenuWidgets.appendShortCut(redoItem, redoShortcut);
    }
  }

  /**
   * We're given a bunch of capabilities from {@link IHopFileType} In this method we'll
   * enable/disable menu and toolbar items
   *
   * @param fileType The type of file to handle giving you its capabilities to take into account
   *     from {@link IHopFileType} or set by a plugin
   * @param changed set this to true if the file content has changed
   * @param running set this to true if the current file is running
   * @param paused set this to true if the current file is paused
   */
  public void handleFileCapabilities(
      IHopFileType fileType, boolean changed, boolean running, boolean paused) {
    handleFileCapabilities(fileType, null, changed, running, paused);
  }

  /**
   * Same as {@link #handleFileCapabilities(IHopFileType, boolean, boolean, boolean)} but when
   * handler is non-null, Save/SaveAs use the handler's capability (e.g. disabled for binary raw
   * view).
   */
  public void handleFileCapabilities(
      IHopFileType fileType,
      IHopFileTypeHandler handler,
      boolean changed,
      boolean running,
      boolean paused) {

    // Display.dispose() still runs queued asyncExec updates after the shell is gone.
    if (shell == null || shell.isDisposed()) {
      return;
    }

    this.capabilityFileTypeHandler = handler;

    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_FILE_SAVE, IHopFileType.CAPABILITY_SAVE, changed);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_FILE_SAVE_AS, IHopFileType.CAPABILITY_SAVE_AS);

    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_FILE_EXPORT_TO_SVG, IHopFileType.CAPABILITY_EXPORT_TO_SVG);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_FILE_CLOSE, IHopFileType.CAPABILITY_CLOSE);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_FILE_CLOSE_ALL, IHopFileType.CAPABILITY_CLOSE);

    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_SELECT_ALL, IHopFileType.CAPABILITY_SELECT);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_UNSELECT_ALL, IHopFileType.CAPABILITY_SELECT);

    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_COPY, IHopFileType.CAPABILITY_COPY);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_PASTE, IHopFileType.CAPABILITY_PASTE);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_CUT, IHopFileType.CAPABILITY_CUT);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_EDIT_DELETE, IHopFileType.CAPABILITY_DELETE);

    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_RUN_START, IHopFileType.CAPABILITY_START, !running);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_RUN_STOP, IHopFileType.CAPABILITY_STOP, running);
    mainMenuWidgets.enableMenuItem(
        fileType,
        handler,
        ID_MAIN_MENU_RUN_PAUSE,
        IHopFileType.CAPABILITY_PAUSE,
        running && !paused);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_RUN_RESUME, IHopFileType.CAPABILITY_PAUSE, paused);
    mainMenuWidgets.enableMenuItem(
        fileType, handler, ID_MAIN_MENU_RUN_PREVIEW, IHopFileType.CAPABILITY_PREVIEW);

    IHopPerspective perspective = getActivePerspective();
    mainMenuWidgets.enableMenuItem(
        fileType,
        handler,
        ID_MAIN_MENU_EDIT_NAV_PREV,
        IHopFileType.CAPABILITY_FILE_HISTORY,
        perspective != null && perspective.hasNavigationPreviousFile());
    mainMenuWidgets.enableMenuItem(
        fileType,
        handler,
        ID_MAIN_MENU_EDIT_NAV_NEXT,
        IHopFileType.CAPABILITY_FILE_HISTORY,
        perspective != null && perspective.hasNavigationNextFile());

    mainToolbarWidgets.enableToolbarItem(
        fileType, handler, ID_MAIN_TOOLBAR_SAVE, IHopFileType.CAPABILITY_SAVE, changed);
    mainToolbarWidgets.enableToolbarItem(
        fileType, handler, ID_MAIN_TOOLBAR_SAVE_AS, IHopFileType.CAPABILITY_SAVE_AS);

    // New file / metadata: not capability-driven per active file — gate by RBAC only
    boolean canCreate =
        HopSecurity.allows(Permission.FILE_CREATE) || HopSecurity.allows(Permission.METADATA_WRITE);
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_NEW, canCreate);
    mainToolbarWidgets.enableToolbarItem(ID_MAIN_TOOLBAR_NEW, canCreate);

    updateWebUserFileMenuItems();
  }

  private void updateWebUserFileMenuItems() {
    if (!EnvironmentUtils.getInstance().isWeb()) {
      return;
    }

    boolean projectExportAvailable =
        GuiRegistry.getInstance().findGuiMenuItem(ID_MAIN_MENU, ID_MAIN_MENU_PROJECT_EXPORT_PLUGIN)
            != null;
    boolean kettleImportAvailable =
        GuiRegistry.getInstance().findGuiMenuItem(ID_MAIN_MENU, ID_MAIN_MENU_KETTLE_IMPORT_PLUGIN)
            != null;

    boolean showProjectExport =
        HopWebUserFileMenuState.shouldShowProjectExport(
            variables.resolve(Const.VAR_PROJECT_HOME),
            projectExportAvailable,
            HopSecurity.allows(Permission.FILE_EXPORT));
    boolean showKettleImport =
        HopWebUserFileMenuState.shouldShowKettleImport(
            kettleImportAvailable,
            HopSecurity.allows(Permission.FILE_CREATE),
            HopSecurity.allows(Permission.METADATA_WRITE));
    boolean showSvgExport =
        HopWebUserFileMenuState.shouldShowDiagramExport(
            getActiveFileTypeHandler(),
            getActivePipelineGraph() != null,
            getActiveWorkflowGraph() != null,
            HopSecurity.allows(Permission.FILE_EXPORT));

    boolean canDownload =
        HopWebUserFileMenuState.canDownload(
            getActiveFileTypeHandler(), HopSecurity.allows(Permission.FILE_SAVE));
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_USER_SAVE, canDownload);
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_USER_SAVE_AS, canDownload);

    // Keep the enabled-state map in sync for keyboard/menu dispatch and hide unavailable actions.
    // File Server keeps the same actions, but shares the web-only visibility rules for SVG.
    mainMenuWidgets.setMenuItemVisible(ID_MAIN_MENU_FILE_EXPORT_TO_SVG, showSvgExport);
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_EXPORT_TO_SVG, showSvgExport);
    mainMenuWidgets.setMenuItemVisible(ID_MAIN_MENU_FILE_USER_EXPORT_TO_SVG, showSvgExport);
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_USER_EXPORT_TO_SVG, showSvgExport);
    mainMenuWidgets.enableMenuItem(
        ID_MAIN_MENU_FILE_USER_NEW,
        HopSecurity.allows(Permission.FILE_CREATE)
            || HopSecurity.allows(Permission.METADATA_WRITE));
    mainMenuWidgets.enableMenuItem(
        ID_MAIN_MENU_FILE_USER_OPEN, HopSecurity.allows(Permission.FILE_VIEW));
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_USER_EXPORT_PROJECT, showProjectExport);
    mainMenuWidgets.enableMenuItem(ID_MAIN_MENU_FILE_USER_IMPORT_KETTLE, showKettleImport);
    mainMenuWidgets.setMenuItemVisible(ID_MAIN_MENU_FILE_USER_EXPORT_PROJECT, showProjectExport);
    mainMenuWidgets.setMenuItemVisible(ID_MAIN_MENU_FILE_USER_IMPORT_KETTLE, showKettleImport);
  }

  public IHopFileTypeHandler getActiveFileTypeHandler() {
    if (capabilityFileTypeHandler instanceof DatabaseSqlEditorTab tab
        && tab.getControl() != null
        && !tab.getControl().isDisposed()) {
      return tab;
    }
    return getActivePerspective().getActiveFileTypeHandler();
  }

  /** Register parent and attach key handler to shell + children. */
  public void replaceKeyboardShortcutListeners(Object parentObject) {
    HopGuiKeyHandler keyHandler = HopGuiKeyHandler.getInstance();
    keyHandler.addParentObjectToHandle(parentObject);
    replaceKeyboardShortcutListeners(shell, keyHandler);
  }

  public void replaceKeyboardShortcutListeners(Control control, HopGuiKeyHandler keyHandler) {
    // Something closing in the background perhaps...
    //
    if (control == null || control.isDisposed()) {
      return;
    }

    // Widgets that this shell creates later on (a metadata editor rebuilding a section, ...) are
    // covered when they get the focus.
    //
    keyHandler.addHandledShell(display, control.getShell());

    addKeyboardShortcutListeners(control, keyHandler);
  }

  private void addKeyboardShortcutListeners(Control control, HopGuiKeyHandler keyHandler) {
    if (control == null || control.isDisposed()) {
      return;
    }

    if (control.getData(HopGuiKeyHandler.HOP_TERMINAL_WIDGET) == Boolean.TRUE) {
      return;
    }

    control.removeKeyListener(keyHandler);
    control.addKeyListener(keyHandler);

    // Add it to all the children as well so we don't have any focus issues
    //
    if (control instanceof Composite compositeControl) {
      for (Control child : compositeControl.getChildren()) {
        addKeyboardShortcutListeners(child, keyHandler);
      }
    }
  }

  public Shell getActiveShell() {
    Shell active = display.getActiveShell();
    if (active != null) {
      return active;
    } else {
      return shell;
    }
  }

  /**
   * Gets the widgets of the main menu bar. Used by the global search popup to look up and fire menu
   * commands.
   *
   * @return the main menu widgets
   */
  public GuiMenuWidgets getMainMenuWidgets() {
    return mainMenuWidgets;
  }

  /**
   * Gets metadataProvider
   *
   * @return value of metadataProvider
   */
  @Override
  public MultiMetadataProvider getMetadataProvider() {
    return metadataProvider;
  }

  /**
   * @param metadataProvider The metadataProvider to set
   */
  @Override
  public void setMetadataProvider(MultiMetadataProvider metadataProvider) {
    this.metadataProvider = metadataProvider;
    updateMetadataManagers();
  }

  /**
   * Activates the given perspective.
   *
   * @param perspective The perspective to active
   */
  public void setActivePerspective(IHopPerspective perspective) {

    if (perspective == null) {
      perspective = getDefaultPerspective();
    }
    if (perspective == null) {
      // Every single perspective is disabled: there is nothing to put on top.
      //
      return;
    }

    activePerspective = perspective;

    // Move perspective control on top
    //
    StackLayout layout = (StackLayout) mainPerspectivesComposite.getLayout();
    layout.topControl = perspective.getControl();
    // Only the perspective on top is visible, so naming every perspective's own control is what
    // tells a browser which perspective is showing - the sidebar buttons all look alike.
    TestIdFacade.set(
        perspective.getControl(), PERSPECTIVE_CONTENT_TEST_ID_PREFIX + perspective.getId());
    mainPerspectivesComposite.layout();

    // Notify the perspective that it has been activated.
    //
    perspective.perspectiveActivated();

    perspectiveManager.notifyPerspectiveActivated(perspective);

    updateSidebarButtonSelection(perspective);
    refreshBottomToolbarItems();
  }

  /**
   * Register an item for the bottom-left sidebar toolbar. Visibility is determined by the active
   * perspective (see {@link SidebarToolbarItemDescriptor}). If the toolbar already exists, it is
   * refreshed immediately.
   */
  public void addSidebarToolbarItem(SidebarToolbarItemDescriptor descriptor) {
    if (descriptor != null && !sidebarToolbarDescriptors.contains(descriptor)) {
      sidebarToolbarDescriptors.add(descriptor);
      if (bottomToolbar != null && !bottomToolbar.isDisposed()) {
        refreshBottomToolbarItems();
      }
    }
  }

  /**
   * Refresh the bottom sidebar toolbar so only items visible for the current perspective are shown.
   * Items are added in reverse descriptor order so that the second, third, etc. buttons appear
   * above the first (GridLayout lays out first-added at top). This avoids overlapping and keeps
   * perspective-specific buttons (e.g. execution) above the always-visible ones (e.g. terminal).
   */
  public void refreshBottomToolbarItems() {
    if (bottomToolbar == null || bottomToolbar.isDisposed()) {
      return;
    }
    String activePerspectiveId = activePerspective != null ? activePerspective.getId() : "";
    List<String> disabledGuiElements = GuiRegistry.getDisabledGuiElements();

    // Collect visible descriptors, then add in reverse order so extra buttons go on top
    List<SidebarToolbarItemDescriptor> visible = new ArrayList<>();
    for (SidebarToolbarItemDescriptor d : sidebarToolbarDescriptors) {
      if (!d.isAvailable() || disabledGuiElements.contains(d.getId())) {
        continue;
      }
      boolean show;
      if (!d.getVisibleForPerspectiveIds().isEmpty()) {
        show = d.getVisibleForPerspectiveIds().contains(activePerspectiveId);
      } else if (d.getHiddenForPerspectiveIds().isEmpty()) {
        show = true;
      } else {
        show = !d.getHiddenForPerspectiveIds().contains(activePerspectiveId);
      }
      if (show) {
        visible.add(d);
      }
    }

    // Dispose existing children
    for (Control child : bottomToolbar.getChildren()) {
      child.dispose();
    }

    // Take the background from the strip itself so the buttons stay in step with the toolbar
    // style on every platform and theme.
    Color normalBg = bottomToolbar.getBackground();
    Color selectionBg = GuiResource.getInstance().getColorLightBlue();
    Color hoverBg = GuiResource.getInstance().getColorGray();
    int buttonSize = (int) (34 * PropsUi.getNativeZoomFactor());

    // Add in reverse order: last in list becomes first (top) in toolbar
    for (int i = visible.size() - 1; i >= 0; i--) {
      SidebarToolbarItemDescriptor d = visible.get(i);

      if (EnvironmentUtils.getInstance().isWeb()) {
        // RAP: use Composite + Label (same pattern as SidebarButton)
        Composite comp = new Composite(bottomToolbar, SWT.NONE);
        comp.setToolTipText(d.getTooltip());
        comp.setBackground(normalBg);
        comp.setData(CONST_DESCRIPTOR, d);
        comp.setData(CONST_ORG_ECLIPSE_RAP_RWT_CUSTOM_VARIANT, CONST_SIDEBAR_BUTTON);

        GridLayout gl = new GridLayout(1, false);
        gl.marginWidth = 0;
        gl.marginHeight = 0;
        comp.setLayout(gl);

        Label imgLabel = new Label(comp, SWT.NONE);
        imgLabel.setBackground(normalBg);
        imgLabel.setToolTipText(d.getTooltip());
        imgLabel.setData(CONST_ORG_ECLIPSE_RAP_RWT_CUSTOM_VARIANT, CONST_SIDEBAR_BUTTON);
        imgLabel.setLayoutData(new GridData(SWT.CENTER, SWT.CENTER, true, true));
        String svgId = "sidebar-bottom-" + d.getId();
        SvgLabelFacade.setData(svgId, imgLabel, d.getImagePath(), d.getImageSize());
        TestIdFacade.set(comp, svgId);

        GridData compGd = new GridData();
        compGd.widthHint = buttonSize;
        compGd.heightHint = buttonSize;
        comp.setLayoutData(compGd);

        Runnable updateVisual =
            () -> {
              boolean sel = d.getSelectedSupplier().getAsBoolean();
              boolean hov = Boolean.TRUE.equals(comp.getData(CONST_HOVERED));
              Color bg = sel ? selectionBg : hov ? hoverBg : normalBg;
              comp.setBackground(bg);
              imgLabel.setBackground(bg);
              String newPath =
                  sel && !d.getActiveImagePath().isEmpty()
                      ? d.getActiveImagePath()
                      : d.getImagePath();
              SvgLabelFacade.updateImageSource(svgId, imgLabel, newPath);
              comp.redraw();
            };
        comp.setData("updateVisual", updateVisual);

        comp.addListener(
            SWT.MouseEnter,
            e -> {
              comp.setData(CONST_HOVERED, true);
              updateVisual.run();
            });
        comp.addListener(
            SWT.MouseExit,
            e -> {
              comp.setData(CONST_HOVERED, false);
              updateVisual.run();
            });
        comp.addListener(
            SWT.MouseDown,
            e -> {
              if (d.getOnSelect() != null) d.getOnSelect().run();
              refreshSidebarToolbarButtonStates();
            });
        imgLabel.addListener(
            SWT.MouseEnter,
            e -> {
              comp.setData(CONST_HOVERED, true);
              updateVisual.run();
            });
        imgLabel.addListener(
            SWT.MouseExit,
            e -> {
              comp.setData(CONST_HOVERED, false);
              updateVisual.run();
            });
        imgLabel.addListener(
            SWT.MouseDown,
            e -> {
              if (d.getOnSelect() != null) d.getOnSelect().run();
              refreshSidebarToolbarButtonStates();
            });

        updateVisual.run();
      } else {
        // Desktop SWT: Canvas with custom painting (matches SidebarButton style)
        Canvas canvas = new Canvas(bottomToolbar, SWT.NONE);
        canvas.setToolTipText(d.getTooltip());
        canvas.setBackground(normalBg);
        canvas.setData(CONST_DESCRIPTOR, d);
        TestIdFacade.set(canvas, "sidebar-bottom-" + d.getId());
        canvas.setData(CONST_SELECTED, d.getSelectedSupplier().getAsBoolean());
        canvas.setData(CONST_HOVERED, false);

        GridData gd = new GridData();
        gd.widthHint = buttonSize;
        gd.heightHint = buttonSize;
        canvas.setLayoutData(gd);

        canvas.addPaintListener(
            e -> {
              GC gc = e.gc;
              Point size = canvas.getSize();
              gc.setAntialias(SWT.ON);

              boolean sel = Boolean.TRUE.equals(canvas.getData(CONST_SELECTED));
              boolean hov = Boolean.TRUE.equals(canvas.getData(CONST_HOVERED));
              gc.setBackground(sel ? selectionBg : hov ? hoverBg : normalBg);
              gc.fillRoundRectangle(4, 4, size.x - 8, size.y - 8, 8, 8);

              Image currentImg = resolveButtonImage(d);
              if (currentImg != null && !currentImg.isDisposed()) {
                Rectangle imgBounds = currentImg.getBounds();
                int x = (size.x - imgBounds.width) / 2;
                int y = (size.y - imgBounds.height) / 2;
                gc.drawImage(currentImg, x, y);
              }
            });

        canvas.addListener(
            SWT.MouseEnter,
            e -> {
              canvas.setData(CONST_HOVERED, true);
              canvas.redraw();
            });
        canvas.addListener(
            SWT.MouseExit,
            e -> {
              canvas.setData(CONST_HOVERED, false);
              canvas.redraw();
            });
        canvas.addListener(
            SWT.MouseDown,
            e -> {
              if (d.getOnSelect() != null) {
                d.getOnSelect().run();
              }
              // Refresh every button. Updating only the clicked one left the others highlighted
              // after the panel was hidden and shown again.
              refreshSidebarToolbarButtonStates();
            });
      }
    }
    bottomToolbar.layout(true, true);
    bottomToolbar.getParent().layout(true, true);
  }

  /**
   * Update the visual selected/active state of all bottom sidebar toolbar buttons. Call this after
   * an action that changes the state externally (e.g. terminal toggled via keyboard shortcut).
   */
  public void refreshSidebarToolbarButtonStates() {
    if (bottomToolbar == null || bottomToolbar.isDisposed()) {
      return;
    }
    for (Control child : bottomToolbar.getChildren()) {
      SidebarToolbarItemDescriptor desc =
          (SidebarToolbarItemDescriptor) child.getData(CONST_DESCRIPTOR);
      if (desc != null) {
        boolean selected = desc.getSelectedSupplier().getAsBoolean();
        if (EnvironmentUtils.getInstance().isWeb()) {
          Runnable updateVisual = (Runnable) child.getData("updateVisual");
          if (updateVisual != null) {
            updateVisual.run();
          }
        } else {
          child.setData(CONST_SELECTED, selected);
          child.redraw();
        }
      }
    }
  }

  /** Resolve the correct image for a sidebar toolbar button based on its current selected state. */
  private Image resolveButtonImage(SidebarToolbarItemDescriptor d) {
    boolean active = d.getSelectedSupplier().getAsBoolean();
    String path =
        active && !d.getActiveImagePath().isEmpty() ? d.getActiveImagePath() : d.getImagePath();
    return GuiResource.getInstance().getImage(path, d.getImageSize(), d.getImageSize());
  }

  public boolean isActivePerspective(IHopPerspective perspective) {
    return activePerspective != null && activePerspective.equals(perspective);
  }

  /** Update the visual selection state of sidebar buttons when perspective changes. */
  private void updateSidebarButtonSelection(IHopPerspective activePerspective) {
    for (SidebarButton button : sidebarButtons) {
      button.setSelected(button.perspective.equals(activePerspective));
    }
  }

  @GuiKeyboardShortcut(key = SWT.F1)
  @GuiOsxKeyboardShortcut(key = SWT.F1)
  public void help() {
    HopPerspectivePlugin plugin =
        activePerspective.getClass().getAnnotation(HopPerspectivePlugin.class);
    if (plugin != null) {
      HelpUtils.openHelp(shell, getDocUrl(plugin.documentationUrl()));
    }
  }

  /**
   * What are the contexts to consider: - the file types registered - the available metadata types
   *
   * @return The list of context handlers
   */
  @Override
  public List<IGuiContextHandler> getContextHandlers() {
    List<IGuiContextHandler> contextHandlers = new ArrayList<>();

    // Get all the file context handlers
    //
    HopFileTypeRegistry registry = HopFileTypeRegistry.getInstance();
    List<IHopFileType> hopFileTypes = registry.getFileTypes();
    for (IHopFileType hopFileType : hopFileTypes) {
      contextHandlers.addAll(hopFileType.getContextHandlers());
    }

    // Get all the metadata context handlers...
    //
    contextHandlers.addAll(new MetadataContext(this, metadataProvider).getContextHandlers());

    return contextHandlers;
  }

  public void setParametersAsVariablesInUI(
      INamedParameterDefinitions namedParameters, IVariables variables) {
    for (String param : namedParameters.listParameters()) {
      try {
        variables.setVariable(
            param,
            Const.NVL(
                variables.getVariable(param),
                Const.NVL(namedParameters.getParameterDefault(param), "")));
      } catch (Exception e) {
        // ignore this
      }
    }
  }

  /**
   * Convenience method to pick up the active pipeline graph
   *
   * @return The active pipeline graph or null if none is active
   */
  public static HopGuiPipelineGraph getActivePipelineGraph() {
    IHopPerspective activePerspective = HopGui.getInstance().getActivePerspective();
    if (activePerspective instanceof ExplorerPerspective perspective) {
      IHopFileTypeHandler typeHandler = perspective.getActiveFileTypeHandler();
      if (typeHandler instanceof HopGuiPipelineGraph pipelineGraph) {
        return pipelineGraph;
      }
    }
    return null;
  }

  /**
   * Convenience method to pick up the active workflow graph
   *
   * @return The active workflow graph or null if none is active
   */
  public static HopGuiWorkflowGraph getActiveWorkflowGraph() {
    IHopPerspective activePerspective = HopGui.getInstance().getActivePerspective();
    if (activePerspective instanceof ExplorerPerspective perspective) {
      IHopFileTypeHandler typeHandler = perspective.getActiveFileTypeHandler();
      if (typeHandler instanceof HopGuiWorkflowGraph workflowGraph) {
        return workflowGraph;
      }
    }
    return null;
  }

  /** Toggle execution results panel for the currently active pipeline or workflow */
  public void toggleExecutionResults() {
    HopGuiPipelineGraph pipelineGraph = getActivePipelineGraph();
    if (pipelineGraph != null) {
      pipelineGraph.showExecutionResults();
      refreshSidebarToolbarButtonStates();
      return;
    }

    HopGuiWorkflowGraph workflowGraph = getActiveWorkflowGraph();
    if (workflowGraph != null) {
      workflowGraph.showExecutionResults();
      refreshSidebarToolbarButtonStates();
    }
  }

  public static MetadataPerspective getMetadataPerspective() {
    return HopGui.getInstance().getPerspectiveManager().findPerspective(MetadataPerspective.class);
  }

  public static DatabasePerspective getDatabasePerspective() {
    return HopGui.getInstance().getPerspectiveManager().findPerspective(DatabasePerspective.class);
  }

  public static ExecutionPerspective getExecutionPerspective() {
    return HopGui.getInstance().getPerspectiveManager().findPerspective(ExecutionPerspective.class);
  }

  public static ExplorerPerspective getExplorerPerspective() {
    return HopGui.getInstance().getPerspectiveManager().findPerspective(ExplorerPerspective.class);
  }

  /**
   * The perspective to show when no other one is selected. That is normally the explorer
   * perspective, but it can be switched off with an exclusion in disabledGuiElements.xml, in which
   * case we settle for the first perspective that did get loaded.
   *
   * @return The default perspective, or null if every perspective is disabled.
   */
  public IHopPerspective getDefaultPerspective() {
    ExplorerPerspective explorerPerspective = getExplorerPerspective();
    if (explorerPerspective != null) {
      return explorerPerspective;
    }
    return perspectiveManager.getPerspectives().stream().findFirst().orElse(null);
  }

  public static ConfigurationPerspective getConfigurationPerspective() {
    return HopGui.getInstance()
        .getPerspectiveManager()
        .findPerspective(ConfigurationPerspective.class);
  }

  /**
   * Create a list of all the searcheables locations. By default this means HopGui, the current
   * metadata
   */
  @Override
  public List<ISearchablesLocation> getSearchablesLocations() {
    List<ISearchablesLocation> locations = new ArrayList<>();

    locations.add(new HopGuiSearchLocation(this));

    // Allow plugins to add other locations as well
    //
    try {
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.HopGuiGetSearchablesLocations.name(), locations);
    } catch (Exception e) {
      log.logError("Error adding to the list of searchables locations", e);
    }
    return locations;
  }

  public static boolean editConfigFile(
      Shell shell,
      String configFilename,
      DescribedVariablesConfigFile variablesConfigFile,
      String selectedVariable)
      throws HopException {
    String message = "Editing configuration file: " + configFilename;
    // Read this before getDescribedVariables(): that call can replace the config map with a nested
    // "config" object, which would hide a description stored next to the variables.
    String fileDescription = variablesConfigFile.getDescription();
    HopDescribedVariablesDialog variablesDialog =
        new HopDescribedVariablesDialog(
            shell, message, variablesConfigFile.getDescribedVariables(), selectedVariable);
    variablesDialog.setFileDescriptionEditing(fileDescription);
    List<DescribedVariable> vars = variablesDialog.open();
    if (vars != null) {
      variablesConfigFile.setDescribedVariables(vars);
      variablesConfigFile.setDescription(variablesDialog.getFileDescription());
      variablesConfigFile.saveToFile();
      return true;
    }
    return false;
  }

  @GuiKeyboardShortcut(control = true, shift = true, key = SWT.ARROW_UP)
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = SWT.ARROW_UP)
  public void previousPerspective() {
    IHopPerspective perspective = getActivePerspective();
    getPerspectiveManager().showPreviousPerspective(perspective);
  }

  @GuiKeyboardShortcut(control = true, shift = true, key = SWT.ARROW_DOWN)
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = SWT.ARROW_DOWN)
  public void nextPerspective() {
    IHopPerspective perspective = getActivePerspective();
    getPerspectiveManager().showNextPerspective(perspective);
  }
}
