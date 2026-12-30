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

package org.apache.hop.ui.hopgui.file.workflow;

import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Timer;
import java.util.UUID;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.IEngineMeta;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.Props;
import org.apache.hop.core.Result;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.action.GuiContextAction;
import org.apache.hop.core.action.GuiContextActionFilter;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.file.IHasFilename;
import org.apache.hop.core.gui.AreaOwner;
import org.apache.hop.core.gui.CanvasSvgRenderResult;
import org.apache.hop.core.gui.DPoint;
import org.apache.hop.core.gui.HopLineShape;
import org.apache.hop.core.gui.HopPath;
import org.apache.hop.core.gui.IGc;
import org.apache.hop.core.gui.IRedrawable;
import org.apache.hop.core.gui.IUndo;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.gui.Rectangle;
import org.apache.hop.core.gui.SnapAllignDistribute;
import org.apache.hop.core.gui.WorkflowTracker;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.IGuiActionLambda;
import org.apache.hop.core.gui.plugin.IGuiRefresher;
import org.apache.hop.core.gui.plugin.action.GuiAction;
import org.apache.hop.core.gui.plugin.action.GuiActionType;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.tab.GuiTabItem;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElementType;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.IHasLogChannel;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILogParentProvided;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.svg.SvgFile;
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.history.AuditManager;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.laf.BasePropertyHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelinePainter;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.WidgetUtils;
import org.apache.hop.ui.core.bus.HopGuiEvents;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ContextDialog;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.EnterTextDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.MessageDialogWithToggle;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.HopNamespace;
import org.apache.hop.ui.core.gui.HopToolTip;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.core.security.HopSecurityUi;
import org.apache.hop.ui.hopgui.CanvasFacade;
import org.apache.hop.ui.hopgui.CanvasListener;
import org.apache.hop.ui.hopgui.CanvasSvgFacade;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiExtensionPoint;
import org.apache.hop.ui.hopgui.PaletteEngineFilter;
import org.apache.hop.ui.hopgui.TestIdFacade;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.context.ContextDialogPlacement;
import org.apache.hop.ui.hopgui.context.GuiActionFavorites;
import org.apache.hop.ui.hopgui.context.GuiContextMenu;
import org.apache.hop.ui.hopgui.context.GuiContextUtil;
import org.apache.hop.ui.hopgui.context.IGuiContextHandler;
import org.apache.hop.ui.hopgui.dialog.NotePadDialog;
import org.apache.hop.ui.hopgui.file.IHopFileType;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.delegates.HopGuiNoteLinkSupport;
import org.apache.hop.ui.hopgui.file.delegates.HopGuiNotePadDelegate;
import org.apache.hop.ui.hopgui.file.shared.CanvasToolTip;
import org.apache.hop.ui.hopgui.file.shared.DrillDownGuiPlugin;
import org.apache.hop.ui.hopgui.file.shared.ExecutionGuiSession;
import org.apache.hop.ui.hopgui.file.shared.FileChangeGuard;
import org.apache.hop.ui.hopgui.file.shared.HopGuiAbstractGraph;
import org.apache.hop.ui.hopgui.file.shared.HopGuiGraphSnapshotUndo;
import org.apache.hop.ui.hopgui.file.shared.HopGuiTooltipExtension;
import org.apache.hop.ui.hopgui.file.shared.ISnapshotUndoSupport;
import org.apache.hop.ui.hopgui.file.shared.ReferencedConnectionSaveValidator;
import org.apache.hop.ui.hopgui.file.workflow.context.HopGuiWorkflowActionContext;
import org.apache.hop.ui.hopgui.file.workflow.context.HopGuiWorkflowContext;
import org.apache.hop.ui.hopgui.file.workflow.context.HopGuiWorkflowHopContext;
import org.apache.hop.ui.hopgui.file.workflow.context.HopGuiWorkflowNoteContext;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowActionDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowCheckDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowClipboardDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowGridDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowHopDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowLogDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowRunDelegate;
import org.apache.hop.ui.hopgui.file.workflow.delegates.HopGuiWorkflowUndoDelegate;
import org.apache.hop.ui.hopgui.file.workflow.extension.HopGuiWorkflowGraphExtension;
import org.apache.hop.ui.hopgui.palette.GraphPalette;
import org.apache.hop.ui.hopgui.palette.GraphPaletteTree;
import org.apache.hop.ui.hopgui.palette.IGraphPaletteHost;
import org.apache.hop.ui.hopgui.perspective.execution.ExecutionPerspective;
import org.apache.hop.ui.hopgui.perspective.execution.IExecutionViewer;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.hopgui.shared.CanvasZoomHelper;
import org.apache.hop.ui.hopgui.shared.IWebCanvasGraph;
import org.apache.hop.ui.hopgui.shared.SashFormMemory;
import org.apache.hop.ui.hopgui.shared.SwtGc;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.ui.util.HelpUtils;
import org.apache.hop.ui.workflow.dialog.WorkflowDialog;
import org.apache.hop.workflow.ActionResult;
import org.apache.hop.workflow.IActionListener;
import org.apache.hop.workflow.WorkflowExecutionConfiguration;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.WorkflowMetaLayout;
import org.apache.hop.workflow.WorkflowPainter;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.canvas.WorkflowCanvasSvgRenderer;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEngineFactory;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CLabel;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.dnd.DND;
import org.eclipse.swt.dnd.DropTarget;
import org.eclipse.swt.dnd.DropTargetAdapter;
import org.eclipse.swt.dnd.DropTargetEvent;
import org.eclipse.swt.dnd.TextTransfer;
import org.eclipse.swt.dnd.Transfer;
import org.eclipse.swt.events.MouseAdapter;
import org.eclipse.swt.events.MouseEvent;
import org.eclipse.swt.events.MouseListener;
import org.eclipse.swt.events.MouseMoveListener;
import org.eclipse.swt.events.MouseTrackListener;
import org.eclipse.swt.events.PaintEvent;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.layout.FillLayout;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.widgets.Canvas;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.ToolBar;
import org.eclipse.swt.widgets.ToolItem;

/** Handles the display of Workflows in HopGui, in a graphical form. */
@GuiPlugin(name = "i18n::WorkflowGraph.Name", description = "Workflow Graph GUI plugin")
@SuppressWarnings("java:S1104")
public class HopGuiWorkflowGraph extends HopGuiAbstractGraph
    implements IRedrawable,
        MouseListener,
        MouseMoveListener,
        MouseTrackListener,
        IHasLogChannel,
        ILogParentProvided,
        IHopFileTypeHandler,
        IGuiRefresher,
        IWebCanvasGraph,
        IGraphPaletteHost,
        ISnapshotUndoSupport {
  private static final String CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_TITLE =
      "HopGuiWorkflowGraph.Dialog.SplitHop.Title";
  private static final String CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_MESSAGE =
      "HopGuiWorkflowGraph.Dialog.SplitHop.Message";
  private static final String CONST_SYSTEM_BUTTON_YES = "System.Button.Yes";
  private static final String CONST_SYSTEM_BUTTON_NO = "System.Button.No";
  private static final String CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_OPTION_SPLIT_HOP =
      "HopGuiWorkflowGraph.Dialog.Option.SplitHop.DoNotAskAgain";

  private static final Class<?> PKG = HopGuiWorkflowGraph.class;

  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID = "HopGuiWorkflowGraph-Toolbar";
  public static final String TOOLBAR_ITEM_START = "HopGuiWorkflowGraph-ToolBar-10010-Run";
  public static final String TOOLBAR_ITEM_STOP = "HopGuiWorkflowGraph-ToolBar-10030-Stop";
  public static final String TOOLBAR_ITEM_CHECK = "HopGuiWorkflowGraph-ToolBar-10040-Check";
  public static final String TOOLBAR_ITEM_UNDO_ID = "HopGuiWorkflowGraph-ToolBar-10100-Undo";
  public static final String TOOLBAR_ITEM_REDO_ID = "HopGuiWorkflowGraph-ToolBar-10110-Redo";

  public static final String TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS =
      "HopGuiWorkflowGraph-ToolBar-10400-Execution-Results";

  public static final String TOOLBAR_ITEM_ZOOM_LEVEL =
      "HopGuiWorkflowGraph-ToolBar-10500-Zoom-Level";

  public static final String TOOLBAR_ITEM_ZOOM_OUT = "HopGuiWorkflowGraph-ToolBar-10510-Zoom-Out";

  public static final String TOOLBAR_ITEM_ZOOM_IN = "HopGuiWorkflowGraph-ToolBar-10520-Zoom-In";

  public static final String TOOLBAR_ITEM_ZOOM_100PCT =
      "HopGuiWorkflowGraph-ToolBar-10530-Zoom-100Pct";

  public static final String TOOLBAR_ITEM_ZOOM_TO_FIT =
      "HopGuiWorkflowGraph-ToolBar-10530-Zoom-To-Fit";
  public static final String TOOLBAR_ITEM_AUTO_LAYOUT =
      "HopGuiWorkflowGraph-ToolBar-10535-Auto-Layout";

  public static final String TOOLBAR_ITEM_DESIGN_ENGINE =
      "HopGuiWorkflowGraph-ToolBar-10550-Design-Engine";

  public static final String TOOLBAR_ITEM_PALETTE_TREE =
      "HopGuiWorkflowGraph-ToolBar-10537-Palette-Tree";

  public static final String TOOLBAR_ITEM_EDIT_WORKFLOW =
      "HopGuiWorkflowGraph-ToolBar-10450-EditWorkflow";

  public static final String TOOLBAR_ITEM_TO_EXECUTION_INFO =
      "HopGuiWorkflowGraph-ToolBar-10475-ToExecutionInfo";

  public static final String WORKFLOW_GRAPH_TABS = "HopGuiWorkflowGraph.Tabs.ID";

  private static final String STRING_PARALLEL_WARNING_PARAMETER = "ParallelActionsWarning";

  private static final int HOP_SEL_MARGIN = 9;

  public static final String ACTION_ID_WORKFLOW_GRAPH_HOP_ENABLE =
      "workflow-graph-hop-10010-hop-enable";
  public static final String ACTION_ID_WORKFLOW_GRAPH_HOP_DISABLE =
      "workflow-graph-hop-10000-hop-disable";
  public static final String ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_UNCONDITIONAL =
      "workflow-graph-hop-10030-hop-unconditional";
  public static final String ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_EVALUATION_SUCCESS =
      "workflow-graph-hop-10040-hop-evaluation-success";
  public static final String ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_EVALUATION_FAILURE =
      "workflow-graph-hop-10050-hop-evaluation-failure";
  public static final String ACTION_ID_WORKFLOW_GRAPH_ACTION_VIEW_EXECUTION_INFO =
      "workflow-graph-action-11000-view-execution-info";
  public static final String CONST_ERROR = "Error";
  public static final String CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_MESSAGE =
      "WorkflowGraph.Dialog.LoopAfterHopEnabled.Message";
  public static final String CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_TITLE =
      "WorkflowGraph.Dialog.LoopAfterHopEnabled.Title";
  public static final String START_HOP_NODE = "startHopNode";

  @Getter private final ExplorerPerspective perspective;

  @Setter @Getter protected ILogChannel log;

  @Getter protected WorkflowMeta workflowMeta;

  @Getter protected IWorkflowEngine<WorkflowMeta> workflow;

  @Getter protected Thread workflowThread;

  @Setter @Getter protected PropsUi props;

  protected int iconSize;

  protected int lineWidth;

  protected Point lastClick;

  protected List<ActionMeta> selectedActions;

  protected ActionMeta selectedAction;

  private List<NotePadMeta> selectedNotes;
  protected NotePadMeta selectedNote;

  @Getter @Setter protected Point lastMove;

  protected WorkflowHopMeta hopCandidate;

  @Getter @Setter protected HopGui hopGui;

  protected boolean splitHop;

  // Keep track if a contextual dialog box is open, do not display the tooltip
  private boolean openedContextDialog = false;

  /** Screen position where action icon drag started; drag commits only after movement threshold. */
  private Point actionDragStartScreen;

  /** True once pointer has moved past {@link #ACTION_DRAG_THRESHOLD_PX} and drag has started. */
  private boolean actionDragCommitted;

  /**
   * Display filters used while placing an action dragged from the context dialog (issue #3111).
   * Create happens on mouse-up (drop), not on drag-start.
   */
  private Listener placementDragMoveFilter;

  private Listener placementDragUpFilter;

  private Listener placementDragKeyFilter;

  /** Pending create action while the user drags from the context dialog onto the canvas. */
  private GuiAction pendingPlacementAction;

  /**
   * Ghost action shown while dragging from the context dialog. Created on first move over the
   * canvas so the icon is visible; removed if the drop is cancelled.
   */
  private ActionMeta pendingPlacementGhost;

  /** Last hop highlighted as a split candidate during placement drag. */
  private WorkflowHopMeta pendingPlacementLastHopSplit;

  protected int lastButton;

  protected WorkflowHopMeta lastHopSplit;

  protected org.apache.hop.core.gui.Rectangle selectionRegion;

  protected static final double THETA = Math.toRadians(10); // arrowhead sharpness

  protected static final int SIZE = 30; // arrowhead length

  /** Minimum pointer movement (px) before an action icon mousedown is treated as drag. */
  private static final int ACTION_DRAG_THRESHOLD_PX = 3;

  protected int currentMouseX = 0;

  protected int currentMouseY = 0;

  private NotePadMeta currentNotePad = null;

  @Getter private Object canvasZoomHandler; // For web/RAP zoom handling

  private final SashForm paletteSash;

  private final GraphPaletteTree paletteTree;

  private final SashForm sashForm;

  public CTabFolder extraViewTabFolder;

  /**
   * When the execution results (log/metrics) panel is detached into its own floating window, this
   * holds that window; it is {@code null} while the panel is docked in {@link #sashForm}.
   */
  private Shell extraViewShell;

  private Control toolBar;
  @Getter private GuiToolbarWidgets toolBarWidgets;

  private boolean halting;

  public HopGuiWorkflowLogDelegate workflowLogDelegate;
  public HopGuiWorkflowGridDelegate workflowGridDelegate;
  public HopGuiWorkflowCheckDelegate workflowCheckDelegate;
  public HopGuiWorkflowClipboardDelegate workflowClipboardDelegate;
  public HopGuiWorkflowRunDelegate workflowRunDelegate;
  public HopGuiWorkflowUndoDelegate workflowUndoDelegate;
  private final HopGuiGraphSnapshotUndo<WorkflowMeta> snapshotUndo;

  private final FileChangeGuard fileGuard = new FileChangeGuard();
  public HopGuiWorkflowActionDelegate workflowActionDelegate;
  public HopGuiWorkflowHopDelegate workflowHopDelegate;
  public HopGuiNotePadDelegate notePadDelegate;

  private final Composite mainComposite;

  private ToolItem rotateItem;
  private ToolItem minMaxItem;

  private final List<AreaOwner> areaOwners;

  @Setter private HopWorkflowFileType<WorkflowMeta> fileType;

  private ActionMeta startHopAction;
  private Point endHopLocation;

  private ActionMeta endHopAction;
  private ActionMeta forbiddenAction;
  private Point[] previousActionLocations;
  private Point[] previousNoteLocations;
  private ActionMeta currentAction;
  private boolean ignoreNextClick;
  private boolean avoidContextDialog;
  private boolean doubleClick;
  private Runnable pendingShowContextDialogRunnable;
  private boolean dragSelection;
  private WorkflowHopMeta clickedWorkflowHop;

  /**
   * The hop was clicked through its parallel badge rather than on the line: a badge is a button, so
   * it opens the hop dialog even when the right click is reserved for context dialogs.
   */
  private boolean clickedHopBadge;

  private Timer redrawTimer;

  /** Ties the canvas redraw timer to the workflow currently shown. */
  private final ExecutionGuiSession executionGuiSession = new ExecutionGuiSession();

  public HopGuiWorkflowGraph(
      Composite parent,
      final HopGui hopGui,
      final ExplorerPerspective perspective,
      final WorkflowMeta workflowMeta,
      final HopWorkflowFileType<WorkflowMeta> fileType) {
    super(hopGui, parent, SWT.NO_BACKGROUND);
    this.perspective = perspective;
    this.workflowMeta = workflowMeta;
    this.fileType = fileType;
    this.log = hopGui.getLog();
    this.hopGui = hopGui;

    this.props = PropsUi.getInstance();
    this.areaOwners = new ArrayList<>();

    // Adjust the internal variables
    //
    workflowMeta.setInternalHopVariables(variables);

    workflowLogDelegate = new HopGuiWorkflowLogDelegate(hopGui, this);
    workflowGridDelegate = new HopGuiWorkflowGridDelegate(hopGui, this);
    workflowCheckDelegate = new HopGuiWorkflowCheckDelegate(hopGui, this);
    workflowClipboardDelegate = new HopGuiWorkflowClipboardDelegate(hopGui, this);
    workflowRunDelegate = new HopGuiWorkflowRunDelegate(hopGui, this);
    workflowUndoDelegate = new HopGuiWorkflowUndoDelegate(hopGui, this);
    snapshotUndo =
        new HopGuiGraphSnapshotUndo<>(
            hopGui,
            WorkflowMeta.class,
            WorkflowMeta.XML_TAG,
            (target, node, provider, filename) ->
                target.restoreContentFromXml(node, filename, provider),
            () -> this.workflowMeta,
            this::getFilename,
            this::restoreAfterSnapshot);
    snapshotUndo.initialize();
    fileGuard.remember(workflowMeta.getFilename(), variables);
    workflowActionDelegate = new HopGuiWorkflowActionDelegate(hopGui, this);
    workflowHopDelegate = new HopGuiWorkflowHopDelegate(hopGui, this);
    notePadDelegate = new HopGuiNotePadDelegate(hopGui, this);

    setLayout(new FormLayout());
    setLayoutData(new GridData(GridData.FILL_BOTH));

    // Add a tool-bar at the top of the tab
    // The form-data is set on the native widget automatically
    //
    addToolBar();

    // The main composite contains the graph view, but if needed also
    // a view with an extra tab containing log, etc.
    //
    mainComposite = new Composite(this, SWT.NONE);
    mainComposite.setLayout(new FillLayout());

    FormData toolbarFd = new FormData();
    toolbarFd.left = new FormAttachment(0, 0);
    toolbarFd.top = new FormAttachment(0, 0);
    toolbarFd.right = new FormAttachment(100, 0);
    toolBar.setLayoutData(toolbarFd);

    // ------------------------

    FormData fdMainComposite = new FormData();
    fdMainComposite.left = new FormAttachment(0, 0);
    fdMainComposite.top = new FormAttachment(toolBar, 0);
    fdMainComposite.right = new FormAttachment(100, 0);
    fdMainComposite.bottom = new FormAttachment(100, 0);
    mainComposite.setLayoutData(fdMainComposite);

    // Outer sash: Spoon-style palette tree on the left, graph (+ extra view) on the right.
    //
    paletteSash = new SashForm(mainComposite, SWT.HORIZONTAL);
    paletteTree = new GraphPaletteTree(paletteSash, this);

    sashForm =
        new SashForm(
            paletteSash,
            PropsUi.getInstance().isGraphExtraViewVerticalOrientation()
                ? SWT.VERTICAL
                : SWT.HORIZONTAL);

    // Add a canvas below it, use up all space
    //
    canvas = new Canvas(sashForm, SWT.NO_BACKGROUND | SWT.BORDER);
    canvas.setData("hop-zoom-canvas", "true"); // Mark this canvas for zoom handling
    TestIdFacade.set(canvas, "workflow-graph-canvas");
    Listener listener = CanvasListener.getInstance();
    canvas.addListener(SWT.MouseDown, listener);
    canvas.addListener(SWT.MouseMove, listener);
    canvas.addListener(SWT.MouseUp, listener);
    canvas.addListener(SWT.Paint, listener);
    canvas.addListener(SWT.MouseWheel, listener);
    canvas.addListener(SWT.MouseVerticalWheel, listener);

    // For web/RAP, create a zoom handler to sync mouse wheel zoom back to server
    if (EnvironmentUtils.getInstance().isWeb()) {
      canvasZoomHandler = CanvasZoomHelper.createZoomHandler(this, canvas, this);
      CanvasSvgFacade.registerCanvas(canvas, this);
      CanvasSvgFacade.ensureInteractionHandler(this, canvas);
    }

    FormData fdCanvas = new FormData();
    fdCanvas.left = new FormAttachment(0, 0);
    fdCanvas.top = new FormAttachment(0, 0);
    fdCanvas.right = new FormAttachment(100, 0);
    fdCanvas.bottom = new FormAttachment(100, 0);
    canvas.setLayoutData(fdCanvas);

    sashForm.setWeights(100);
    SashFormMemory.persist(
        paletteSash, GraphPalette.SASH_AUDIT_KEY, GraphPalette.DEFAULT_SASH_WEIGHTS);
    applyPaletteVisibility();
    hopGui
        .getEventsHandler()
        .addEventListener(
            paletteListenerId(),
            e -> applyPaletteVisibility(),
            HopGuiEvents.PaletteTreeVisibilityChanged.name());

    toolTip = new HopToolTip(getShell());
    toolTip.setAutoHide(true);

    newProps();

    selectionRegion = null;
    hopCandidate = null;
    lastHopSplit = null;

    selectedActions = null;
    selectedNote = null;

    setVisible(true);

    // Set canvas background to match application background for web
    if (EnvironmentUtils.getInstance().isWeb()) {
      canvas.setBackground(GuiResource.getInstance().getColorBackground());

      // Notify zoom handler that canvas is ready
      // Tab selection changes are handled by ExplorerPerspective.tabFolder selection listener
      if (canvasZoomHandler != null) {
        getDisplay().asyncExec(() -> CanvasZoomHelper.notifyCanvasReady(canvasZoomHandler));
      }
    }

    canvas.addPaintListener(this::paintControl);
    addListener(
        SWT.Show,
        e ->
            getDisplay()
                .asyncExec(
                    () -> {
                      if (!isDisposed() && canvas != null && !canvas.isDisposed()) {
                        canvas.redraw();
                      }
                    }));

    selectedActions = null;
    lastClick = null;

    canvas.addMouseListener(this);
    canvas.addListener(SWT.MenuDetect, this::menuDetect);
    if (!EnvironmentUtils.getInstance().isWeb()) {
      canvas.addMouseMoveListener(this);
      canvas.addMouseTrackListener(this);
      canvas.addMouseWheelListener(this::mouseScrolled);
    }
    // Palette tree (and Hop Web context dialog) place items via SWT DnD.
    installContextDialogPlacementDropTarget();

    hopGui.replaceKeyboardShortcutListeners(this);
    setBackground(GuiResource.getInstance().getColorBackground());

    canvas.pack();

    addListener(SWT.Resize, e -> redraw());

    updateGui();
  }

  public static HopGuiWorkflowGraph getInstance() {
    return HopGui.getActiveWorkflowGraph();
  }

  @Override
  public void dispose() {
    hopGui.getEventsHandler().removeEventListeners(paletteListenerId());
    if (EnvironmentUtils.getInstance().isWeb() && canvas != null && !canvas.isDisposed()) {
      CanvasSvgFacade.unregisterCanvas(canvas);
    }
    disposeExtraView();
    super.dispose();
  }

  /** Replaces click regions after a server-side SVG render (Hop Web). */
  public void replaceAreaOwners(List<AreaOwner> owners) {
    areaOwners.clear();
    if (owners != null) {
      areaOwners.addAll(owners);
    }
  }

  /** Handles hover events from the Hop Web SVG canvas overlay. */
  public void handleWebCanvasHover(int graphX, int graphY, int screenX, int screenY) {
    // Only the tooltip needs the server. The bold name under the mouse is drawn by canvas-svg.js;
    // re-rendering the whole graph for it cost a full SVG render per name entered or left.
    setToolTip(graphX, graphY, screenX, screenY);
  }

  @Override
  public void handleWebCanvasHoverEnd() {
    hideHoverToolTip();
  }

  protected void hideToolTips() {
    toolTip.setVisible(false);
  }

  @Override
  public void mouseDoubleClick(MouseEvent event) {

    if (!PropsUi.getInstance().useDoubleClick()) {
      return;
    }

    doubleClick = true;
    clearSettings();

    Point real = screen2real(event.x, event.y);

    // Hide the tooltip!
    hideToolTips();

    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);

    try {
      HopGuiWorkflowGraphExtension ext =
          new HopGuiWorkflowGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.WorkflowGraphMouseDoubleClick.id, ext);
      if (ext.isPreventingDefault()) {
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError(
          "Error calling WorkflowGraphMouseDoubleClick extension point", ex);
    }

    ActionMeta action = workflowMeta.getAction(real.x, real.y, iconSize);
    if (action != null) {
      if (event.button == 1) {
        editAction(action);
      } else {
        // open tab in HopGui
        launchStuff(action);
      }
    } else {
      // Check if point lies on one of the many hop-lines...
      WorkflowHopMeta online = findWorkflowHop(real.x, real.y);
      if (online == null) {
        NotePadMeta ni = workflowMeta.getNote(real.x, real.y);
        if (ni != null) {
          editNote(ni);
        } else {
          // Clicked on the background...
          //
          editWorkflowProperties();
        }
      }
    }
  }

  @Override
  public void mouseDown(MouseEvent event) {
    if (EnvironmentUtils.getInstance().isWeb()) {
      // RAP does not support certain mouse events.
      mouseHover(event);
    }
    doubleClick = false;
    if (pendingShowContextDialogRunnable != null) {
      hopGui.getDisplay().timerExec(-1, pendingShowContextDialogRunnable);
      pendingShowContextDialogRunnable = null;
    }
    resize = null;

    if (ignoreNextClick) {
      ignoreNextClick = false;
      return;
    }

    boolean alt = (event.stateMask & SWT.ALT) != 0;
    boolean control = (event.stateMask & SWT.MOD1) != 0;
    boolean shift = (event.stateMask & SWT.SHIFT) != 0;

    Point real = screen2real(event.x, event.y);
    lastClick = new Point(real.x, real.y);
    lastButton = event.button;
    dragSelection = false;
    actionDragStartScreen = null;

    // Hide the tooltip!
    hideToolTips();

    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);

    try {
      HopGuiWorkflowGraphExtension ext =
          new HopGuiWorkflowGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.WorkflowGraphMouseDown.id, ext);
      if (ext.isPreventingDefault()) {
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError("Error calling WorkflowGraphMouseDown extension point", ex);
    }

    // A right click is inert on the canvas (user manual: canvas mouse gestures). It only abandons
    // a hop being drawn. Nothing below may run for it, or a badge acts on it like a left click.
    //
    if (event.button == 3) {
      if (startHopAction != null) {
        cancelHopCandidate();
        redraw();
      }
      lastButton = 0;
      return;
    }

    // Layer 0: See if we're dragging around the view-port over the workflow graph.
    //
    Point clickScreen = new Point(event.x, event.y);
    if (setupDragViewPort(clickScreen)) {
      return;
    }

    // A single left or middle click on one of the area owners...
    //
    boolean done = false;

    // Markdown note hyperlink: open target and do not start note drag/select.
    // MOD1 (Ctrl / Cmd on macOS) + click edits the note instead of following the link.
    if (areaOwner != null
        && areaOwner.getAreaType() == AreaOwner.AreaType.NOTE_LINK
        && event.button == 1) {
      if (control) {
        var linkHit = HopGuiNoteLinkSupport.linkHitFrom(areaOwner);
        if (linkHit != null && linkHit.note() != null) {
          editNote(linkHit.note());
          avoidContextDialog = true;
          return;
        }
      } else if (HopGuiNoteLinkSupport.followLink(
          hopGui,
          variables,
          workflowMeta.getFilename(),
          HopGuiNoteLinkSupport.linkHitFrom(areaOwner))) {
        avoidContextDialog = true;
        done = true;
        return;
      }
    }

    // Layer 1: Click on an area owner except note (else if a note is present in the background,
    // you cannot click the hop link).
    if (areaOwner != null && areaOwner.getAreaType() != null) {
      switch (areaOwner.getAreaType()) {
        case ACTION_ICON:
          if (shift && control) {
            openReferencedObject();
            return;
          }

          currentAction = (ActionMeta) areaOwner.getOwner();

          if (startHopAction != null) {
            // If we click on the start hop action or a forbidden action, then we don't have a
            // candidate hop, but we need to ignore this click to not start a drag operation
            if (hopCandidate != null) {
              // The hop completes on mouseDown and clears startHopAction; without this, the
              // following mouseUp would look like a plain action click and open the context dialog.
              // Claim that release up front: completing the hop can put a dialog on screen - the
              // hop exists already, the hop causes a loop - and a dialog runs its own event loop,
              // which dispatches the release of this very click before we get back here.
              avoidContextDialog = true;
              addCandidateAsHop();
              if (avoidContextDialog && startHopAction != null) {
                // The hop was not made, so the release is an ordinary one after all. Should it
                // already have been handled from a dialog's event loop, the flag is cleared by now
                // and has to stay that way, or it would swallow the next click.
                avoidContextDialog = false;
              }
            }
          } else if (event.button == 1
              && alt
              && DrillDownGuiPlugin.altClickOpensExecution(
                  this,
                  currentAction.getAction() != null
                      && currentAction.getAction().supportsDrillDown())) {
            // Opening the execution is asynchronous, so claim this release. Otherwise mouseUp
            // also opens the action context dialog.
            avoidContextDialog = true;
            openExecution(currentAction);
            return;
          } else if (canEditGraph() && (event.button == 2 || (event.button == 1 && shift))) {
            // SHIFT CLICK is start of drag to create a new hop
            //
            canvas.setData("mode", "hop");
            canvas.setData(START_HOP_NODE, currentAction.getName());
            startHopAction = currentAction;
          } else if (canEditGraph()) {
            // Defer entering drag mode until pointer moves past threshold (avoids drag when
            // clicking on name or making a small movement). Read-only sessions never arm drag.
            actionDragStartScreen = new Point(event.x, event.y);
            actionDragCommitted = false;
            previousActionLocations = workflowMeta.getSelectedLocations();

            Point p = currentAction.getLocation();
            iconOffset = new Point(real.x - p.x, real.y - p.y);

            // The RAP/web client does not deliver mouse-move events while a button is held, so the
            // movement threshold in mouseMove() can never fire during a press. Arm the drag right
            // away on mouse-down so the action follows the cursor and is dropped on mouse-up;
            // native
            // SWT keeps the threshold behaviour to distinguish a click from a drag.
            if (EnvironmentUtils.getInstance().isWeb() && event.button == 1 && !shift && !control) {
              actionDragCommitted = true;
              markPositionUndoPoint();
              dragSelection = true;
              canvas.setData("mode", "drag");
              selectedActions = workflowMeta.getSelectedActions();
              selectedAction = currentAction;
            }
          }
          updateGui();
          done = true;
          break;

        case ACTION_NAME:
          done = true;
          break;

        case ACTION_INFO_ICON:
          // Click on the info icon means: Edit action description. Claim the release before the
          // editor opens: the editor runs its own event loop, which is what dispatches the release
          // of this very click, so a flag set afterwards is set too late and swallows the next
          // click instead.
          //
          avoidContextDialog = true;
          currentAction = null;
          actionDragStartScreen = null;
          editActionDescription((ActionMeta) areaOwner.getOwner());
          done = true;
          break;

        // If you click on an evaluating icon, change the evaluation...
        //
        case WORKFLOW_HOP_ICON:
          WorkflowHopMeta hop = (WorkflowHopMeta) areaOwner.getOwner();
          WorkflowHopMeta originalHop = hop.clone();
          if (hop.getFromAction().isEvaluation()) {
            if (hop.isUnconditional()) {
              hop.setUnconditional(false);
              hop.setEvaluation(true);
            } else {
              if (hop.isEvaluation()) {
                hop.setEvaluation(false);
              } else {
                hop.setUnconditional(true);
              }
            }
            hopGui.undoDelegate.addUndoChange(
                workflowMeta,
                new WorkflowHopMeta[] {originalHop},
                new WorkflowHopMeta[] {hop},
                new int[] {workflowMeta.indexOfWorkflowHop(hop)});
            updateGui();
          }
          // Clicking the icon only changes the hop type, it should not open the context dialog.
          //
          avoidContextDialog = true;
          currentAction = null;
          actionDragStartScreen = null;
          done = true;
          break;
        case WORKFLOW_HOP_PARALLEL_ICON:
          // The parallel badge opens the hop dialog, like the copies badge on a pipeline hop.
          //
          clickedWorkflowHop = (WorkflowHopMeta) areaOwner.getOwner();
          clickedHopBadge = true;
          done = true;
          break;

        case NOTE:
        default:
          break;
      }
    }

    // Layer 2: click on hop links between actions
    if (!done && startHopAction == null) {
      // Hop links between actions are found searching by (x,y) coordinates.
      WorkflowHopMeta hop = findWorkflowHop(real.x, real.y);
      if (hop != null) {
        // Delete hop with on click
        if (event.button == 1 && shift && control) {
          // Delete the hop
          workflowHopDelegate.delHop(workflowMeta, hop);
          updateGui();
        }
        // User held control and clicked a hop between actions - We want to flip the active state
        // of
        // the hop.
        //
        else if (event.button == 2 || (event.button == 1 && control)) {
          hop.setEnabled(!hop.isEnabled());
          updateGui();
        } else {
          // A hop: show the hop context menu in the mouseUp() listener
          //
          clickedWorkflowHop = hop;
        }
        done = true;
      }
    }

    // Layer 3: click on a note
    if (!done
        && startHopAction == null
        && areaOwner != null
        && areaOwner.getAreaType() == AreaOwner.AreaType.NOTE) {
      currentNotePad = (NotePadMeta) areaOwner.getOwner();
      // MOD1 (Ctrl / Cmd on macOS) + left click: edit the note
      if (control && event.button == 1) {
        editNote(currentNotePad);
        avoidContextDialog = true;
        done = true;
      } else {
        selectedNotes = workflowMeta.getSelectedNotes();
        selectedNote = currentNotePad;
        // Track that a note was selected
        Point loc = currentNotePad.getLocation();

        previousNoteLocations = workflowMeta.getSelectedNoteLocations();

        noteOffset = new Point(real.x - loc.x, real.y - loc.y);

        if (canEditGraph()) {
          resize = this.getResize(areaOwner.getArea(), real);

          // For web environment, set canvas mode for visual feedback
          if (EnvironmentUtils.getInstance().isWeb()) {
            if (resize != null) {
              canvas.setData("mode", "resize");
              canvas.setData("resizeDirection", resize.name());
            } else {
              canvas.setData("mode", "drag");
              dragSelection = true;
            }
            // Force immediate sync of mode and resize direction to client
            redraw();
          }
        }

        // Keep the original area of the resizing note
        resizeArea =
            new Rectangle(
                currentNotePad.getLocation().x,
                currentNotePad.getLocation().y,
                currentNotePad.getWidth(),
                currentNotePad.getHeight());

        updateGui();
        done = true;
      }
    }

    // Layer 4: Click on the background of the graph
    if (!done) {

      // If we're dragging a candidate hop around and click on the background it simply needs to
      // go away.
      //
      if (startHopAction != null) {
        cancelHopCandidate();
        avoidContextDialog = true;
        redraw();
        return;
      }

      // Click to drag the background
      if (setupDragView(event.button, control, clickScreen)) {
        return;
      }

      // Click to create a lasso
      //
      canvas.setData("mode", "select");
      if (!control && event.button == 1) {
        selectionRegion = new org.apache.hop.core.gui.Rectangle(real.x, real.y, 0, 0);
        // Change cursor when selecting a region
        setCursor(getDisplay().getSystemCursor(SWT.CURSOR_CROSS));
      }
      updateGui();
    }

    if (EnvironmentUtils.getInstance().isWeb()) {
      // RAP does not support certain mouse events.
      mouseMove(event);
    }
  }

  @SuppressWarnings("java:S115")
  private enum SingleClickType {
    Workflow,
    Action,
    Note,
    Hop,
  }

  @Override
  public void mouseUp(MouseEvent event) {
    // Track if we just completed a resize operation
    boolean wasResizing = false;

    // For web environment, perform final resize if in resize mode
    if (EnvironmentUtils.getInstance().isWeb() && resize != null && selectedNote != null) {
      wasResizing = true;
      Point real = screen2real(event.x, event.y);
      resizeNote(selectedNote, real);
    }

    resize = null;
    dragSelection = false;
    forbiddenAction = null;

    // Only clear mode if we're not in the middle of creating a hop
    // Otherwise shift+click won't work (mode gets cleared before we can select the target)
    if (startHopAction == null && endHopAction == null) {
      canvas.setData("mode", "null");
      canvas.setData(START_HOP_NODE, null);
      canvas.setData("resizeDirection", null);
    }

    // Don't call mouseMove after a resize - it would trigger unwanted drag logic
    if (EnvironmentUtils.getInstance().isWeb() && !wasResizing) {
      // RAP does not support certain mouse events.
      mouseMove(event);
    }

    // Default cursor
    setCursor(null);

    if (viewPortNavigation || viewDrag) {
      viewDrag = false;
      viewDragStart = null;
      viewPortNavigation = false;
      viewPortStart = null;

      // Clear pan mode and feedback data for web environment
      if (EnvironmentUtils.getInstance().isWeb()) {
        canvas.setData("mode", "null");
        canvas.setData("panStartOffset", null);
        canvas.setData("panCurrentOffset", null);
        canvas.setData("panOffsetDelta", null);
        canvas.setData("panBoundaries", null);
      }

      return;
    }

    boolean control = (event.stateMask & SWT.MOD1) != 0;

    boolean singleClick = false;
    SingleClickType singleClickType = null;
    ActionMeta singleClickAction = null;
    NotePadMeta singleClickNote = null;
    WorkflowHopMeta singleClickHop = null;
    mouseOverName = null;

    if (iconOffset == null) {
      iconOffset = new Point(0, 0);
    }
    Point real = screen2real(event.x, event.y);
    Point icon = new Point(real.x - iconOffset.x, real.y - iconOffset.y);
    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);

    try {
      HopGuiWorkflowGraphExtension ext =
          new HopGuiWorkflowGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.WorkflowGraphMouseUp.id, ext);
      if (ext.isPreventingDefault()) {
        redraw();
        clearSettings();
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError("Error calling WorkflowGraphMouseUp extension point", ex);
    }

    // The right click did nothing on the way down (see mouseDown), so there is nothing to finish.
    //
    if (event.button == 3) {
      lastButton = 0;
      return;
    }

    // Did we select a region on the screen? Mark actions in region as selected
    //
    if (selectionRegion != null) {
      selectionRegion.width = real.x - selectionRegion.x;
      selectionRegion.height = real.y - selectionRegion.y;

      if (selectionRegion.isEmpty()) {
        singleClick = true;
        singleClickType = SingleClickType.Workflow;
        selectionRegion = null;
        canvas.setData("mode", "null");
        setCursor(null);
        redraw();
      } else {
        workflowMeta.unselectAll();
        selectInRect(workflowMeta, selectionRegion);
        selectionRegion = null;
        updateGui();
        return;
      }
    }

    // A hop candidate released anywhere but on an action is abandoned. Cancel it here: nothing
    // below completes it, so without this the canvas keeps drawing a hop nobody is drawing any
    // more and the next click still works on a half-finished gesture.
    //
    if (startHopAction != null && workflowMeta.getAction(real.x, real.y, iconSize) == null) {
      cancelHopCandidate();
      lastButton = 0;
      redraw();
      return;
    }

    // Quick new hop option? (drag from one action to another)
    //
    if (areaOwner != null && areaOwner.getAreaType() != null) {
      switch (areaOwner.getAreaType()) {
        case ACTION_ICON:
          if (startHopAction != null) {
            // Mouse up while drawing a hop candidate
            addCandidateAsHop();
            redraw();
            return;
          }
          break;
        case ACTION_NAME:
          if (startHopAction == null
              && selectionRegion == null
              && selectedActions == null
              && selectedNotes == null) {
            ActionMeta actionMeta = (ActionMeta) areaOwner.getParent();
            lastButton = 0;
            editAction(actionMeta);
            return;
          }
          break;
        case ACTION_INFO_ICON:
          // Description edit was handled in mouseDown; do not open the action context menu
          avoidContextDialog = false;
          lastButton = 0;
          return;
        default:
          break;
      }
    }

    // If we mousedown on action icon but never committed to drag, treat as click (promote for click
    // handling below). Do not promote when this mouseUp is already a background click: otherwise
    // stale currentAction makes an empty-canvas release look like an action click and selection is
    // never cleared.
    if (selectedAction == null
        && currentAction != null
        && singleClickType != SingleClickType.Workflow
        && startHopAction == null
        && selectionRegion == null
        && selectedActions == null
        && selectedNotes == null) {
      selectedAction = currentAction;
    }

    // Clicked on an icon?
    //
    if (selectedAction != null && startHopAction == null) {
      if (event.button == 1) {
        Point realclick = screen2real(event.x, event.y);
        if (lastClick.x == realclick.x && lastClick.y == realclick.y) {
          // Flip selection when control is pressed!
          if (control) {
            selectedAction.flipSelected();
          } else {
            singleClick = true;
            singleClickType = SingleClickType.Action;
            singleClickAction = selectedAction;

            // If the clicked action is not part of the current selection, cancel the
            // current selection
            if (!selectedAction.isSelected()) {
              workflowMeta.unselectAll();
              selectedAction.setSelected(true);
            }
            // Track that an action was selected
          }
        } else {
          // Find out which Transforms & Notes are selected
          selectedActions = workflowMeta.getSelectedActions();
          selectedNotes = workflowMeta.getSelectedNotes();
          // Position undo was recorded at drag start via markPositionUndoPoint().
        }
      }

      // OK, we moved the action, did we move it across a hop?
      // If so, ask to split the hop!
      if (splitHop) {
        WorkflowHopMeta hop = findHop(icon.x + iconSize / 2, icon.y + iconSize / 2, selectedAction);
        if (hop != null) {
          int id = 0;
          if (!hopGui.getProps().getAutoSplit()) {
            MessageDialogWithToggle md =
                new MessageDialogWithToggle(
                    hopShell(),
                    BaseMessages.getString(
                        PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_TITLE),
                    BaseMessages.getString(
                            PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_MESSAGE)
                        + Const.CR
                        + hop,
                    SWT.ICON_QUESTION,
                    new String[] {
                      BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_YES),
                      BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_NO)
                    },
                    BaseMessages.getString(
                        PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_OPTION_SPLIT_HOP),
                    hopGui.getProps().getAutoSplit());
            id = md.open();
            hopGui.getProps().setAutoSplit(md.getToggleState());
          }

          if ((id & 0xFF) == 0) { // Means: "Yes" button clicked!
            workflowActionDelegate.insertAction(workflowMeta, hop, selectedAction);
          }
        }
        // Discard this hop-split attempt.
        splitHop = false;
      }

      selectedActions = null;
      selectedNotes = null;
      selectedAction = null;
      selectedNote = null;
      startHopAction = null;
      endHopLocation = null;
      actionDragStartScreen = null;
      actionDragCommitted = false;
      resetPositionUndoMark();
      removePlacementDragFilters();

      updateGui();
    } else {
      // Notes?
      if (selectedNote != null) {
        if (event.button == 1) {
          if (lastClick.x == real.x && lastClick.y == real.y) {
            // Flip selection when control is pressed!
            if (control) {
              selectedNote.flipSelected();
            } else {
              // single click on a note: ask what needs to happen...
              //
              singleClick = true;
              singleClickType = SingleClickType.Note;
              singleClickNote = selectedNote;

              // If the clicked note is not part of the current selection, cancel the
              // current selection
              if (!selectedNote.isSelected()) {
                workflowMeta.unselectAll();
                selectedNote.setSelected(true);
              }
              // Track that a note was selected
            }
          } else {
            // Find out which Transforms & Notes are selected
            selectedActions = workflowMeta.getSelectedActions();
            selectedNotes = workflowMeta.getSelectedNotes();
            // Track that actions/notes were selected
            if (!selectedActions.isEmpty() || !selectedNotes.isEmpty()) {}

            // Position undo was recorded at drag start via markPositionUndoPoint().
          }
        }

        selectedNotes = null;
        selectedActions = null;
        selectedAction = null;
        selectedNote = null;
        startHopAction = null;
        endHopLocation = null;
        actionDragStartScreen = null;
        actionDragCommitted = false;

        updateGui();
      }
    }

    if (clickedWorkflowHop != null) {
      // Clicked on a hop
      //
      singleClick = true;
      singleClickType = SingleClickType.Hop;
      singleClickHop = clickedWorkflowHop;
    }
    clickedWorkflowHop = null;
    final boolean fHopBadge = clickedHopBadge;
    clickedHopBadge = false;

    if (avoidContextDialog) {
      avoidContextDialog = false;
      selectionRegion = null;
      lastButton = 0;
      return;
    }

    // Only do this "mouseUp()" if this is not part of a double click...
    //
    final CanvasTarget target =
        singleClick
            ? new CanvasTarget(
                singleClickType, singleClickAction, singleClickNote, singleClickHop, fHopBadge)
            : null;
    Runnable show = () -> showContextDialog(event, real, target);

    if (PropsUi.getInstance().useDoubleClick()) {
      Display display = hopGui.getDisplay();
      pendingShowContextDialogRunnable =
          () -> {
            pendingShowContextDialogRunnable = null;
            show.run();
          };
      display.timerExec(display.getDoubleClickTime(), pendingShowContextDialogRunnable);
    } else {
      show.run();
    }

    lastButton = 0;
  }

  /**
   * What a click or a context-menu request landed on, and so which context dialog it gets: the
   * workflow itself, an action, a note or a hop. A hop reached through its badge is flagged: a
   * badge is a button, so it opens the hop dialog even when the right click is reserved for context
   * dialogs.
   */
  private record CanvasTarget(
      SingleClickType type,
      ActionMeta action,
      NotePadMeta note,
      WorkflowHopMeta hop,
      boolean hopBadge) {}

  /** A single left click: clears the selection, or opens the context dialog of {@code target}. */
  private void showContextDialog(MouseEvent event, Point real, CanvasTarget target) {

    // In any case clear the selection region...
    //
    selectionRegion = null;
    if (target == null) {
      return;
    }

    // See if there are transforms selected.
    // If we get a background single click then simply clear selection...
    //
    if (target.type == SingleClickType.Workflow
        && (!workflowMeta.getSelectedActions().isEmpty()
            || !workflowMeta.getSelectedNotes().isEmpty())) {
      workflowMeta.unselectAll();
      updateGui();

      // Show a short tooltip
      //
      toolTip.setVisible(false);
      if (isToolTipShown(CanvasToolTip.NOTICE)) {
        toolTip.setText(Const.CR + "  Selection cleared " + Const.CR);
        showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
        toolTip.hideAfter(TRANSIENT_TOOLTIP_MILLIS);
      }

      return;
    }

    // With the right click reserved for the context dialog, a left click has done its work by now:
    // it selected, cleared the selection, or pressed a badge. A hop badge is a button whose job is
    // the hop dialog, so it still opens it.
    //
    if (PropsUi.getInstance().useRightClickForContextDialog() && !target.hopBadge) {
      return;
    }

    if (!doubleClick) {
      openContextDialog(target, real, event.x, event.y);
    }
  }

  /** Opens the context dialog of {@code target} at the canvas coordinate the user pointed at. */
  private void openContextDialog(CanvasTarget target, Point real, int canvasX, int canvasY) {
    IGuiContextHandler contextHandler = null;
    String message = null;
    switch (target.type) {
      case Workflow:
        // Do not show context menu in negative coordinate space (actions cannot be created there)
        if (real.x >= 0 && real.y >= 0) {
          // With the palette tree shown the dialog lists no actions to create (issue #8443)
          message =
              BaseMessages.getString(
                  PKG,
                  GraphPalette.isVisible()
                      ? "HopGuiWorkflowGraph.ContextualActionDialog.WorkflowActions.Header"
                      : "HopGuiWorkflowGraph.ContextualActionDialog.Workflow.Header");
          contextHandler = new HopGuiWorkflowContext(workflowMeta, this, real);
        }
        break;
      case Action:
        message =
            BaseMessages.getString(
                PKG,
                "HopGuiWorkflowGraph.ContextualActionDialog.Action.Header",
                target.action.getName());
        contextHandler = new HopGuiWorkflowActionContext(workflowMeta, target.action, this, real);
        break;
      case Note:
        message =
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ContextualActionDialog.Note.Header");
        contextHandler = new HopGuiWorkflowNoteContext(workflowMeta, target.note, this, real);
        break;
      case Hop:
        message =
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ContextualActionDialog.Hop.Header");
        contextHandler = new HopGuiWorkflowHopContext(workflowMeta, target.hop, this, real);
        break;
      default:
        break;
    }
    if (contextHandler == null) {
      return;
    }
    Shell parent = hopShell();
    org.eclipse.swt.graphics.Point p = parent.getDisplay().map(canvas, null, canvasX, canvasY);

    this.openedContextDialog = true;
    this.hideToolTips();

    // Show the context dialog, or a pop-up menu when the user prefers those
    //
    if (useContextMenu(target.type == SingleClickType.Workflow)) {
      GuiContextMenu.show(parent, contextHandler, p.x, p.y);
      ignoreNextClick = false;
    } else {
      ignoreNextClick =
          GuiContextUtil.getInstance()
              .handleActionSelection(parent, message, new Point(p.x, p.y), contextHandler);
    }

    this.openedContextDialog = false;
  }

  /**
   * "Use right click for the context dialog": whatever the platform treats as asking for a context
   * menu - a right click, Ctrl-click on macOS, the menu key - opens the context dialog of what is
   * under the pointer, the way a left click does otherwise. The right button's own mouse events
   * stay inert either way (see mouseDown), so this is the only place a right click acts.
   */
  private void menuDetect(Event event) {
    // No SWT menu hangs off the canvas, and in Hop Web the browser's own menu is unwanted.
    event.doit = false;
    if (!PropsUi.getInstance().useRightClickForContextDialog()) {
      return;
    }
    org.eclipse.swt.graphics.Point canvasPoint = canvas.toControl(event.x, event.y);
    Point real = screen2real(canvasPoint.x, canvasPoint.y);
    hideToolTips();

    CanvasTarget target = targetUnder(getVisibleAreaOwner(real.x, real.y), real);
    selectAsClicked(target);
    releaseMouseCapture();
    openContextDialog(target, real, canvasPoint.x, canvasPoint.y);
  }

  /**
   * On Windows the canvas captures the mouse while the right button is down and only lets go once
   * the menu detect event has returned. The context dialog runs its event loop inside that event,
   * so without this the canvas keeps the mouse and the dialog never sees it move (issue #8760). Hop
   * Web has no mouse capture.
   */
  private void releaseMouseCapture() {
    if (!EnvironmentUtils.getInstance().isWeb()) {
      canvas.setCapture(false);
    }
  }

  /**
   * What is under the pointer. A badge counts as what it belongs to: a hop badge as the hop, an
   * action badge as the action.
   */
  private CanvasTarget targetUnder(AreaOwner areaOwner, Point real) {
    WorkflowHopMeta hop = hopUnder(areaOwner, real);
    if (hop != null) {
      return new CanvasTarget(SingleClickType.Hop, null, null, hop, false);
    }
    NotePadMeta note = noteUnder(areaOwner, real);
    if (note != null) {
      return new CanvasTarget(SingleClickType.Note, null, note, null, false);
    }
    ActionMeta actionMeta = actionUnder(areaOwner);
    if (actionMeta != null) {
      return new CanvasTarget(SingleClickType.Action, actionMeta, null, null, false);
    }
    return new CanvasTarget(SingleClickType.Workflow, null, null, null, false);
  }

  /** Selects the action or note of {@code target} the way a left click on it would. */
  private void selectAsClicked(CanvasTarget target) {
    if (target.action != null && !target.action.isSelected()) {
      workflowMeta.unselectAll();
      target.action.setSelected(true);
      updateGui();
    } else if (target.note != null && !target.note.isSelected()) {
      workflowMeta.unselectAll();
      target.note.setSelected(true);
      updateGui();
    }
  }

  /** The hop under the pointer: the hop line itself or the badge drawn on it. */
  private WorkflowHopMeta hopUnder(AreaOwner areaOwner, Point real) {
    if (areaOwner == null) {
      return findWorkflowHop(real.x, real.y);
    }
    if (areaOwner.getOwner() instanceof WorkflowHopMeta owner) {
      return owner;
    }
    if (areaOwner.getParent() instanceof WorkflowHopMeta parent) {
      return parent;
    }
    return null;
  }

  private NotePadMeta noteUnder(AreaOwner areaOwner, Point real) {
    if (areaOwner == null) {
      return null;
    }
    return switch (areaOwner.getAreaType()) {
      case NOTE -> (NotePadMeta) areaOwner.getOwner();
      case NOTE_LINK -> workflowMeta.getNote(real.x, real.y);
      default -> null;
    };
  }

  private static ActionMeta actionUnder(AreaOwner areaOwner) {
    if (areaOwner == null) {
      return null;
    }
    if (areaOwner.getOwner() instanceof ActionMeta owner) {
      return owner;
    }
    if (areaOwner.getParent() instanceof ActionMeta parent) {
      return parent;
    }
    return null;
  }

  /**
   * Install a DropTarget so Hop Web can drop a context-dialog create action onto this canvas (issue
   * #3111). Native Hop GUI uses Display-filter placement instead.
   */
  private void installContextDialogPlacementDropTarget() {
    DropTarget dropTarget = new DropTarget(canvas, DND.DROP_COPY);
    dropTarget.setTransfer(new Transfer[] {TextTransfer.getInstance()});
    dropTarget.addDropListener(
        new DropTargetAdapter() {
          @Override
          public void dragEnter(DropTargetEvent event) {
            acceptPlacementDrop(event);
          }

          @Override
          public void dragOperationChanged(DropTargetEvent event) {
            acceptPlacementDrop(event);
          }

          @Override
          public void dragOver(DropTargetEvent event) {
            acceptPlacementDrop(event);
          }

          @Override
          public void drop(DropTargetEvent event) {
            if (!TextTransfer.getInstance().isSupportedType(event.currentDataType)) {
              event.detail = DND.DROP_NONE;
              return;
            }
            String actionId = ContextDialogPlacement.decodeActionId(event.data);
            if (actionId == null) {
              event.detail = DND.DROP_NONE;
              return;
            }
            // DropTargetEvent x/y are relative to the Display in SWT/RAP — convert to canvas.
            org.eclipse.swt.graphics.Point canvasPos = canvas.toControl(event.x, event.y);
            boolean chainHop = ContextDialogPlacement.isChainPayload(event.data);
            boolean placed =
                placeFromContextDialogActionId(actionId, canvasPos.x, canvasPos.y, chainHop);
            if (placed) {
              ContextDialogPlacement.markDropCompletedOnActiveDialog();
              event.detail = DND.DROP_COPY;
            } else {
              event.detail = DND.DROP_NONE;
            }
          }

          private void acceptPlacementDrop(DropTargetEvent event) {
            if (event.currentDataType != null
                && TextTransfer.getInstance().isSupportedType(event.currentDataType)) {
              event.detail = DND.DROP_COPY;
              event.feedback = DND.FEEDBACK_SELECT;
            } else {
              event.detail = DND.DROP_NONE;
            }
          }
        });
  }

  /**
   * Create a workflow action from a context-dialog action id at canvas coordinates (Hop Web DnD
   * drop path for issue #3111).
   *
   * @return true if an action was created
   */
  public boolean placeFromContextDialogActionId(String actionId, int canvasX, int canvasY) {
    return placeFromContextDialogActionId(actionId, canvasX, canvasY, false);
  }

  public boolean placeFromContextDialogActionId(
      String actionId, int canvasX, int canvasY, boolean chainHop) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromId(actionId);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.WORKFLOW_ACTION) {
      return false;
    }
    if (canvas == null || canvas.isDisposed()) {
      return false;
    }
    return placeActionFromPalette(
        resolved.pluginId(), placementLocationFromCanvas(canvasX, canvasY), chainHop);
  }

  @Override
  public String getPaletteHostId() {
    return getId();
  }

  @Override
  public GuiActionFavorites.Kind getPaletteKind() {
    return GuiActionFavorites.Kind.WORKFLOW_ACTION;
  }

  @Override
  public boolean placePaletteAction(String actionId, Point graphLocation, boolean chainHop) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromId(actionId);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.WORKFLOW_ACTION) {
      return false;
    }
    // Keep a null location: placeActionFromPalette then sits the item to the right of the
    // chain source. Filling in lastClick here is what put Shift-double-click at (0,0).
    return placeActionFromPalette(resolved.pluginId(), graphLocation, chainHop);
  }

  @Override
  public Point getPaletteDropLocation() {
    if (lastClick != null) {
      return new Point(lastClick.x, lastClick.y);
    }
    if (canvas == null || canvas.isDisposed()) {
      return new Point(50, 50);
    }
    org.eclipse.swt.graphics.Rectangle client = canvas.getClientArea();
    Point real = screen2real(Math.max(client.width / 2, 0), Math.max(client.height / 2, 0));
    int half = Math.max(iconSize / 2, 1);
    return new Point(Math.max(0, real.x - half), Math.max(0, real.y - half));
  }

  @Override
  public void applyPaletteVisibility() {
    if (paletteSash == null || paletteSash.isDisposed()) {
      return;
    }
    boolean visible = GraphPalette.isVisible();
    if (visible) {
      if (paletteTree != null && !paletteTree.isDisposed()) {
        paletteTree.ensurePopulated();
      }
      paletteSash.setMaximizedControl(null);
      SashFormMemory.restore(
          paletteSash, GraphPalette.SASH_AUDIT_KEY, GraphPalette.DEFAULT_SASH_WEIGHTS);
    } else {
      paletteSash.setMaximizedControl(sashForm);
    }
    updatePaletteToolbarButton(visible);
  }

  @Override
  public void persistFavoritesChange() {
    try {
      HopConfig.getInstance().saveToFile();
    } catch (Exception e) {
      log.logError("Error saving favorites", e);
    }
    GraphPalette.fireFavoritesChanged(hopGui);
  }

  private String paletteListenerId() {
    return "HopGuiWorkflowGraph-Palette-" + getId();
  }

  private void updatePaletteToolbarButton(boolean visible) {
    if (toolBarWidgets == null) {
      return;
    }
    toolBarWidgets.setToolbarItemToolTip(
        TOOLBAR_ITEM_PALETTE_TREE,
        BaseMessages.getString(
            org.apache.hop.ui.hopgui.palette.GraphPaletteTree.class,
            visible ? "GraphPalette.Toolbar.Hide.Tooltip" : "GraphPalette.Toolbar.Show.Tooltip"));
    toolBarWidgets.setToolbarItemImage(
        TOOLBAR_ITEM_PALETTE_TREE,
        visible ? "ui/images/palette-active.svg" : "ui/images/palette.svg");
  }

  private boolean placeActionFromPalette(String pluginId, Point location, boolean chainHop) {
    ActionMeta chainSource = chainHop ? resolveChainSource() : null;
    if (location == null) {
      location = chainHop ? locationAfter(chainSource) : getPaletteDropLocation();
    }
    int half = Math.max(iconSize / 2, 1);
    String pluginName = pluginId;
    try {
      IPlugin plugin =
          PluginRegistry.getInstance().findPluginWithId(ActionPluginType.class, pluginId);
      if (plugin != null && plugin.getName() != null) {
        pluginName = plugin.getName();
      }
    } catch (Exception e) {
      // Keep plugin id as name fallback.
    }

    ActionMeta actionMeta =
        workflowActionDelegate.newAction(workflowMeta, pluginId, pluginName, false, location);
    if (actionMeta == null) {
      return false;
    }

    WorkflowHopMeta hop = findHop(location.x + half, location.y + half, actionMeta);
    if (hop != null) {
      int id = 0;
      if (!hopGui.getProps().getAutoSplit()) {
        MessageDialogWithToggle md =
            new MessageDialogWithToggle(
                hopShell(),
                BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_TITLE),
                BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_MESSAGE)
                    + Const.CR
                    + hop,
                SWT.ICON_QUESTION,
                new String[] {
                  BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_YES),
                  BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_NO)
                },
                BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_OPTION_SPLIT_HOP),
                hopGui.getProps().getAutoSplit());
        id = md.open();
        hopGui.getProps().setAutoSplit(md.getToggleState());
      }
      if ((id & 0xFF) == 0) {
        workflowActionDelegate.insertAction(workflowMeta, hop, actionMeta);
      }
    } else if (chainHop
        && chainSource != null
        && chainSource != actionMeta
        && workflowMeta.findWorkflowHop(chainSource, actionMeta) == null) {
      workflowHopDelegate.newHop(workflowMeta, chainSource, actionMeta);
    }

    lastChained = actionMeta;
    lastClick = new Point(location.x, location.y);
    workflowMeta.unselectAll();
    actionMeta.setSelected(true);
    avoidContextDialog = true;
    updateGui();
    return true;
  }

  private ActionMeta resolveChainSource() {
    if (lastChained != null && workflowMeta.findAction(lastChained.getName()) == null) {
      lastChained = null;
    }
    List<ActionMeta> selected = workflowMeta.getSelectedActions();
    if (selected != null && selected.size() == 1) {
      return selected.get(0);
    }
    if (lastChained != null) {
      return lastChained;
    }
    int n = workflowMeta.nrActions();
    return n > 0 ? workflowMeta.getAction(n - 1) : null;
  }

  /**
   * Place the next chained action to the right of {@code source}. When hopping from an existing
   * action the new icon sits {@link GraphPalette#CHAIN_OFFSET_X} further right.
   */
  private Point locationAfter(ActionMeta source) {
    if (source == null) {
      Point p = workflowMeta.getMaximum();
      p.x -= 100;
      p.x += 200;
      return p;
    }
    Point loc = source.getLocation();
    return new Point(loc.x + GraphPalette.CHAIN_OFFSET_X, loc.y);
  }

  /**
   * Start a placement drag from the context dialog (issue #3111). The dialog has already closed. A
   * ghost action is created when the pointer first moves over the canvas so the icon is visible
   * while dragging; it is committed on mouse-up or removed on cancel. Used by native Hop GUI (not
   * Hop Web DnD).
   *
   * @param action the selected GuiAction (must be a placeable workflow-action create action)
   * @return true if this graph accepted the placement gesture
   */
  public boolean beginPlacementDragFromAction(GuiAction action) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromAction(action);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.WORKFLOW_ACTION) {
      return false;
    }
    if (canvas == null || canvas.isDisposed()) {
      return true;
    }

    pendingPlacementAction = action;
    pendingPlacementGhost = null;
    pendingPlacementLastHopSplit = null;
    avoidContextDialog = true;
    canvas.setData("mode", "drag");
    canvas.setFocus();
    setCursor(hopGui.getDisplay().getSystemCursor(SWT.CURSOR_CROSS));
    installPlacementDragFilters();
    updatePendingPlacementPreview(hopGui.getDisplay());
    return true;
  }

  private void installPlacementDragFilters() {
    removePlacementDragFilters();
    Display display = hopGui.getDisplay();
    placementDragMoveFilter =
        event -> {
          if (event.type != SWT.MouseMove || pendingPlacementAction == null) {
            return;
          }
          if (canvas == null || canvas.isDisposed()) {
            cancelPendingPlacement();
            return;
          }
          updatePendingPlacementPreview(display);
        };
    placementDragUpFilter =
        event -> {
          if (event.type != SWT.MouseUp || event.button != 1) {
            return;
          }
          if (pendingPlacementAction == null) {
            removePlacementDragFilters();
            return;
          }
          event.doit = false;
          finishPendingPlacementDrop(display);
        };
    placementDragKeyFilter =
        event -> {
          if (event.type == SWT.KeyDown && event.keyCode == SWT.ESC) {
            event.doit = false;
            cancelPendingPlacement();
          }
        };
    display.addFilter(SWT.MouseMove, placementDragMoveFilter);
    display.addFilter(SWT.MouseUp, placementDragUpFilter);
    display.addFilter(SWT.KeyDown, placementDragKeyFilter);
  }

  private void updatePendingPlacementPreview(Display display) {
    if (pendingPlacementAction == null || canvas == null || canvas.isDisposed()) {
      return;
    }

    org.eclipse.swt.graphics.Point cursor = display.getCursorLocation();
    org.eclipse.swt.graphics.Point canvasPos = display.map(null, canvas, cursor);
    org.eclipse.swt.graphics.Rectangle bounds = canvas.getClientArea();
    boolean overCanvas =
        canvasPos.x >= 0
            && canvasPos.y >= 0
            && canvasPos.x < bounds.width
            && canvasPos.y < bounds.height;

    if (!overCanvas) {
      setCursor(display.getSystemCursor(SWT.CURSOR_NO));
      clearPendingPlacementHopSplitHighlight();
      return;
    }

    setCursor(display.getSystemCursor(SWT.CURSOR_CROSS));
    Point location = placementLocationFromCanvas(canvasPos.x, canvasPos.y);
    int half = Math.max(iconSize / 2, 1);

    if (pendingPlacementGhost == null) {
      ensurePendingPlacementGhost(location);
      if (pendingPlacementGhost == null) {
        return;
      }
    } else {
      PropsUi.setLocation(pendingPlacementGhost, location.x, location.y);
    }

    WorkflowHopMeta hi = findHop(location.x + half, location.y + half, pendingPlacementGhost);
    if (hi != null) {
      if (pendingPlacementLastHopSplit != null && pendingPlacementLastHopSplit != hi) {
        pendingPlacementLastHopSplit.setSplit(false);
      }
      pendingPlacementLastHopSplit = hi;
      hi.setSplit(true);
    } else {
      clearPendingPlacementHopSplitHighlight();
    }

    redraw();
  }

  private Point placementLocationFromCanvas(int canvasX, int canvasY) {
    Point real = screen2real(canvasX, canvasY);
    int half = Math.max(iconSize / 2, 1);
    Point location = new Point(real.x - half, real.y - half);
    if (location.x < 0) {
      location.x = 0;
    }
    if (location.y < 0) {
      location.y = 0;
    }
    return location;
  }

  private void ensurePendingPlacementGhost(Point location) {
    GuiActionFavorites.KindAndPluginId resolved =
        GuiActionFavorites.resolveFromAction(pendingPlacementAction);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.WORKFLOW_ACTION) {
      return;
    }
    ActionMeta actionMeta =
        workflowActionDelegate.newAction(
            workflowMeta, resolved.pluginId(), pendingPlacementAction.getName(), false, location);
    if (actionMeta == null) {
      return;
    }
    workflowMeta.unselectAll();
    actionMeta.setSelected(true);
    pendingPlacementGhost = actionMeta;
    selectedAction = actionMeta;
    currentAction = actionMeta;
    selectedActions = workflowMeta.getSelectedActions();
    canvas.setData("mode", "drag");
    updateGui();
  }

  private void clearPendingPlacementHopSplitHighlight() {
    if (pendingPlacementLastHopSplit != null) {
      pendingPlacementLastHopSplit.setSplit(false);
      pendingPlacementLastHopSplit = null;
    }
  }

  private void finishPendingPlacementDrop(Display display) {
    GuiAction action = pendingPlacementAction;
    ActionMeta ghost = pendingPlacementGhost;
    pendingPlacementAction = null;
    pendingPlacementGhost = null;
    removePlacementDragFilters();
    setCursor(null);
    if (canvas != null && !canvas.isDisposed()) {
      canvas.setData("mode", "null");
    }

    if (action == null || canvas == null || canvas.isDisposed()) {
      clearPendingPlacementHopSplitHighlight();
      return;
    }

    org.eclipse.swt.graphics.Point cursor = display.getCursorLocation();
    org.eclipse.swt.graphics.Point canvasPos = display.map(null, canvas, cursor);
    org.eclipse.swt.graphics.Rectangle bounds = canvas.getClientArea();
    boolean overCanvas =
        canvasPos.x >= 0
            && canvasPos.y >= 0
            && canvasPos.x < bounds.width
            && canvasPos.y < bounds.height;

    if (!overCanvas) {
      clearPendingPlacementHopSplitHighlight();
      if (ghost != null) {
        workflowActionDelegate.deleteAction(workflowMeta, ghost);
      }
      selectedAction = null;
      currentAction = null;
      selectedActions = null;
      avoidContextDialog = true;
      updateGui();
      return;
    }

    Point location = placementLocationFromCanvas(canvasPos.x, canvasPos.y);
    int half = Math.max(iconSize / 2, 1);

    ActionMeta actionMeta = ghost;
    if (actionMeta == null) {
      GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromAction(action);
      if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.WORKFLOW_ACTION) {
        return;
      }
      actionMeta =
          workflowActionDelegate.newAction(
              workflowMeta, resolved.pluginId(), action.getName(), false, location);
      if (actionMeta == null) {
        return;
      }
    } else {
      PropsUi.setLocation(actionMeta, location.x, location.y);
    }

    boolean doSplit =
        pendingPlacementLastHopSplit != null && pendingPlacementLastHopSplit.isSplit();
    clearPendingPlacementHopSplitHighlight();
    if (doSplit) {
      WorkflowHopMeta hop = findHop(location.x + half, location.y + half, actionMeta);
      if (hop != null) {
        int id = 0;
        if (!hopGui.getProps().getAutoSplit()) {
          MessageDialogWithToggle md =
              new MessageDialogWithToggle(
                  hopShell(),
                  BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_TITLE),
                  BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_SPLIT_HOP_MESSAGE)
                      + Const.CR
                      + hop,
                  SWT.ICON_QUESTION,
                  new String[] {
                    BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_YES),
                    BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_NO)
                  },
                  BaseMessages.getString(PKG, CONST_HOP_GUI_WORKFLOW_GRAPH_DIALOG_OPTION_SPLIT_HOP),
                  hopGui.getProps().getAutoSplit());
          id = md.open();
          hopGui.getProps().setAutoSplit(md.getToggleState());
        }
        if ((id & 0xFF) == 0) {
          workflowActionDelegate.insertAction(workflowMeta, hop, actionMeta);
        }
      }
    }

    workflowMeta.unselectAll();
    actionMeta.setSelected(true);
    selectedAction = null;
    currentAction = null;
    selectedActions = null;
    avoidContextDialog = true;
    updateGui();
  }

  private void cancelPendingPlacement() {
    ActionMeta ghost = pendingPlacementGhost;
    pendingPlacementAction = null;
    pendingPlacementGhost = null;
    clearPendingPlacementHopSplitHighlight();
    removePlacementDragFilters();
    if (canvas != null && !canvas.isDisposed()) {
      canvas.setData("mode", "null");
    }
    setCursor(null);
    selectedAction = null;
    currentAction = null;
    selectedActions = null;
    if (ghost != null) {
      workflowActionDelegate.deleteAction(workflowMeta, ghost);
    }
    avoidContextDialog = true;
    updateGui();
  }

  private void removePlacementDragFilters() {
    Display display = hopGui.getDisplay();
    if (display == null || display.isDisposed()) {
      placementDragMoveFilter = null;
      placementDragUpFilter = null;
      placementDragKeyFilter = null;
      return;
    }
    if (placementDragMoveFilter != null) {
      display.removeFilter(SWT.MouseMove, placementDragMoveFilter);
      placementDragMoveFilter = null;
    }
    if (placementDragUpFilter != null) {
      display.removeFilter(SWT.MouseUp, placementDragUpFilter);
      placementDragUpFilter = null;
    }
    if (placementDragKeyFilter != null) {
      display.removeFilter(SWT.KeyDown, placementDragKeyFilter);
      placementDragKeyFilter = null;
    }
  }

  @Override
  public void mouseMove(MouseEvent event) {
    boolean shift = (event.stateMask & SWT.SHIFT) != 0;
    boolean doRedraw = false;

    // disable the tooltip
    //
    hideHoverToolTip();

    // First, check for operations that have been started, such as move selection, dragging the
    // view, creating a hop or resizing a note.

    // Drag the view around with middle button on the background?
    //
    if (viewDrag && lastClick != null) {
      dragView(viewDragStart, new Point(event.x, event.y));
      return;
    }

    // Check to see if we're navigating with the view port
    //
    if (viewPortNavigation) {
      dragViewPort(new Point(event.x, event.y));
      return;
    }

    Point real = screen2real(event.x, event.y);

    // Remember the last position of the mouse for paste with keyboard
    //
    lastMove = real;

    // Resizing the current note
    // For web, don't resize during mouse move - let client handle preview
    if (resize != null && !EnvironmentUtils.getInstance().isWeb()) {
      resizeNote(selectedNote, real);
      return;
    }

    if (iconOffset == null) {
      iconOffset = new Point(0, 0);
    }
    Point icon = new Point(real.x - iconOffset.x, real.y - iconOffset.y);

    if (noteOffset == null) {
      noteOffset = new Point(0, 0);
    }
    Point note = new Point(real.x - noteOffset.x, real.y - noteOffset.y);

    // Moved over an area?
    //
    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);
    Resize resizeOver = null;

    boolean interactionInProgress =
        startHopAction != null || selectionRegion != null || dragSelection;
    if (areaOwner != null
        && !interactionInProgress
        && areaOwner.getAreaType() == AreaOwner.AreaType.NOTE) {
      resizeOver = getResize(areaOwner.getArea(), real);
    }
    if (applyMouseOverNameHover(areaOwner, interactionInProgress)) {
      doRedraw = true;
    }
    if (applyMouseOverNoteLinkHover(areaOwner, interactionInProgress)) {
      doRedraw = true;
    }

    //
    // Commit to drag mode only after pointer moves past threshold while primary button is still
    // down (avoids drag on click jitter; threshold distinguishes click vs intentional drag).
    //
    if (canEditGraph()
        && currentAction != null
        && iconOffset != null
        && !actionDragCommitted
        && actionDragStartScreen != null
        && startHopAction == null
        && selectionRegion == null
        && (event.stateMask & SWT.BUTTON1) != 0) {
      int dx = event.x - actionDragStartScreen.x;
      int dy = event.y - actionDragStartScreen.y;
      int thresholdSq = ACTION_DRAG_THRESHOLD_PX * ACTION_DRAG_THRESHOLD_PX;
      if (dx * dx + dy * dy > thresholdSq) {
        actionDragCommitted = true;
        markPositionUndoPoint();
        canvas.setData("mode", "drag");
        dragSelection = true;
        selectedActions = workflowMeta.getSelectedActions();
        selectedAction = currentAction;
        doRedraw = true;
      }
    }

    //
    // First see if the icon we clicked on was selected.
    // If the icon was not selected, we should un-select all other
    // icons, selected and move only the one icon
    //
    if (selectedAction != null && !selectedAction.isSelected()) {
      workflowMeta.unselectAll();
      selectedAction.setSelected(true);
      selectedActions = new ArrayList<>();
      selectedActions.add(selectedAction);
      previousActionLocations = new Point[] {selectedAction.getLocation()};
      doRedraw = true;
    } else if (selectedNote != null && !selectedNote.isSelected()) {
      workflowMeta.unselectAll();
      selectedNote.setSelected(true);
      selectedNotes = new ArrayList<>();
      selectedNotes.add(selectedNote);
      previousNoteLocations = new Point[] {selectedNote.getLocation()};
      doRedraw = true;
    } else if (selectionRegion != null
        && startHopAction == null
        && (event.stateMask & SWT.BUTTON1) != 0) {
      // Did we select a region...?
      //
      selectionRegion.width = real.x - selectionRegion.x;
      selectionRegion.height = real.y - selectionRegion.y;
      doRedraw = true;
    } else if (selectedAction != null && lastButton == 1 && !shift && startHopAction == null) {
      // Move around actions & notes
      //
      //
      // One or more icons are selected and moved around...
      //
      // new : new position of the ICON (not the mouse pointer) dx : difference with previous
      // position
      //
      int dx = icon.x - selectedAction.getLocation().x;
      int dy = icon.y - selectedAction.getLocation().y;

      // See if we have a hop-split candidate
      //
      WorkflowHopMeta hi = findHop(icon.x + iconSize / 2, icon.y + iconSize / 2, selectedAction);
      if (hi != null) {
        // OK, we want to split the hop in 2

        // Check if we can split A-->--B and insert the selected transform C if
        // C-->--A or C-->--B or A-->--C or B-->--C don't exists...
        //
        if (workflowMeta.findWorkflowHop(selectedAction, hi.getFromAction()) == null
            && workflowMeta.findWorkflowHop(selectedAction, hi.getToAction()) == null
            && workflowMeta.findWorkflowHop(hi.getToAction(), selectedAction) == null
            && workflowMeta.findWorkflowHop(hi.getFromAction(), selectedAction) == null) {
          splitHop = true;
          lastHopSplit = hi;
          hi.setSplit(true);
        }
      } else {
        if (lastHopSplit != null) {
          lastHopSplit.setSplit(false);
          lastHopSplit = null;
          splitHop = false;
        }
      }

      moveSelected(dx, dy);
      applyEdgeScrollWhileDragging(event.x, event.y);

      doRedraw = true;
    } else if ((startHopAction != null && endHopAction == null)
        || (endHopAction != null && startHopAction == null)) {

      // Are we creating a new hop with the middle button or pressing SHIFT?
      //
      ActionMeta actionMeta = workflowMeta.getAction(real.x, real.y, iconSize);
      endHopLocation = new Point(real.x, real.y);
      if (actionMeta != null) {

        // Checks if mouse over another action
        if ((startHopAction != null && !startHopAction.equals(actionMeta))
            || (endHopAction != null && !endHopAction.equals(actionMeta))) {

          if (startHopAction != null) {
            // Check if the start action
            if (actionMeta.isStart()) {
              forbiddenAction = actionMeta;
              toolTip.setText(
                  BaseMessages.getString(PKG, "WorkflowGraph.Hop.CreateHopToStartAction.Tooltip"));
              showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
            }
            // Check if the hop already exists
            else if (workflowMeta.findWorkflowHop(startHopAction, actionMeta, true) != null) {
              forbiddenAction = actionMeta;
              toolTip.setText(
                  BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopExists.Message"));
              showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
            }
            // Check if the hop candidate creates a loop
            else {
              hopCandidate = new WorkflowHopMeta(startHopAction, actionMeta);
              workflowMeta.addWorkflowHop(hopCandidate);
              boolean hasLoop = workflowMeta.hasLoop(actionMeta);
              workflowMeta.removeWorkflowHop(hopCandidate);
              if (hasLoop) {
                hopCandidate = null;
                forbiddenAction = actionMeta;
                toolTip.setText(
                    BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopCausesLoop.Message"));
                showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
              }
            }
          } else if (endHopAction != null) {
            hopCandidate = new WorkflowHopMeta(actionMeta, endHopAction);
            endHopLocation = null;
          }
        }
      } else {
        hopCandidate = null;
        forbiddenAction = null;
      }

      doRedraw = true;
    }

    // Move around notes & actions
    //
    if (selectedNote != null && lastButton == 1 && !shift) {
      /*
       * One or more notes are selected and moved around...
       *
       * new : new position of the note (not the mouse pointer) dx : difference with previous position
       */
      markPositionUndoPoint();
      int dx = note.x - selectedNote.getLocation().x;
      int dy = note.y - selectedNote.getLocation().y;

      moveSelected(dx, dy);
      applyEdgeScrollWhileDragging(event.x, event.y);

      doRedraw = true;
    }

    //  If an operation is already in progress, do not change the cursor.
    if (this.startHopAction == null && this.selectionRegion == null && !dragSelection) {
      // Change the cursor when the mouse is on the resize edge of a note
      if (resizeOver != null) {
        setCursor(getDisplay().getSystemCursor(resizeOver.getCursor()));
      } else if (isOverNavigationView(new Point(event.x, event.y))) {
        setCursor(getDisplay().getSystemCursor(SWT.CURSOR_SIZEALL));
      }
      // Change cursor when the mouse is on a hop, note link, or an area that support hovering
      else if (mouseOverNoteLink != null
          || (areaOwner != null
              && areaOwner.getAreaType() != null
              && areaOwner.getAreaType().isSupportHover())
          || findWorkflowHop(real.x, real.y) != null) {
        setCursor(getDisplay().getSystemCursor(SWT.CURSOR_HAND));
      } else {
        // Reset cursor after mouse hover
        setCursor(null);
      }
    }

    if (doRedraw) {
      redraw();
    }
  }

  @Override
  public void mouseHover(MouseEvent event) {

    boolean tip = true;

    Point real = screen2real(event.x, event.y);

    // Show a tool tip upon mouse-over of an object on the canvas
    if (tip) {
      setToolTip(real.x, real.y, event.x, event.y);
    }
  }

  @Override
  public void mouseEnter(MouseEvent event) {
    // Do nothing
  }

  @Override
  public void mouseExit(MouseEvent event) {
    // Do nothing
  }

  private void addCandidateAsHop() {

    if (hopCandidate == null) {
      return;
    }

    // A couple of sanity checks...
    //
    if (hopCandidate.getFromAction() == null || hopCandidate.getToAction() == null) {
      return;
    }
    if (hopCandidate.getFromAction().equals(hopCandidate.getToAction())) {
      return;
    }

    if (!hopCandidate.getFromAction().isEvaluation()
        && hopCandidate.getFromAction().isUnconditional()) {
      hopCandidate.setUnconditional();
    } else {
      hopCandidate.setConditional();
      int nr = workflowMeta.findNrNextActions(hopCandidate.getFromAction());

      // If there is one green link: make this one red! (or
      // vice-versa)
      if (nr == 1) {
        ActionMeta actionMeta = workflowMeta.findNextAction(hopCandidate.getFromAction(), 0);
        WorkflowHopMeta other =
            workflowMeta.findWorkflowHop(hopCandidate.getFromAction(), actionMeta);
        if (other != null) {
          hopCandidate.setEvaluation(!other.isEvaluation());
        }
      }
    }

    // Stop drawing the hop candidate
    startHopAction = null;

    workflowHopDelegate.newHop(workflowMeta, hopCandidate);
    clearSettings();
  }

  public boolean checkIfHopAlreadyExists(WorkflowMeta workflowMeta, WorkflowHopMeta newHop) {

    return workflowMeta.findWorkflowHop(newHop.getFromAction(), newHop.getToAction(), true) == null;
  }

  /**
   * Find the last area owner, the one drawn last, for the given coordinate. In other words, this
   * searches the provided list back-to-front.
   *
   * @param x The x coordinate
   * @param y The y coordinate
   * @return The area owner or null if nothing could be found
   */
  public synchronized AreaOwner getVisibleAreaOwner(int x, int y) {
    for (int i = areaOwners.size() - 1; i >= 0; i--) {
      AreaOwner areaOwner = areaOwners.get(i);
      if (areaOwner.contains(x, y)) {
        return areaOwner;
      }
    }
    return null;
  }

  protected void asyncRedraw() {
    hopGui
        .getDisplay()
        .asyncExec(
            () -> {
              if (!isDisposed()) {
                redraw();
              }
            });
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_LEVEL,
      label = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.Zoom",
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.ZoomInOut.Tooltip",
      type = GuiToolbarElementType.COMBO,
      alignRight = true,
      comboValuesMethod = "getZoomLevels")
  public void zoomLevel() {
    readMagnification();
    setFocus();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_IN,
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.ZoomIn.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-in.svg")
  public void zoomIn() {
    super.zoomIn();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_OUT,
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.ZoomOut.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-out.svg")
  public void zoomOut() {
    super.zoomOut();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_100PCT,
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.Zoom100.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-100.svg")
  public void zoom100Percent() {
    super.zoom100Percent();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_TO_FIT,
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.ZoomFitToScreen.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-fit.svg")
  public void zoomFitToScreen() {
    super.zoomFitToScreen();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_AUTO_LAYOUT,
      toolTip = "i18n::HopGuiWorkflowGraph.GuiAction.AutoLayout.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/auto-layout.svg")
  public void autoLayoutWorkflow(Event e) {
    // Click arranges the whole graph; Shift-click arranges only the selected actions.
    boolean selectionOnly = e != null && (e.stateMask & SWT.SHIFT) != 0;
    applyAutoLayout(selectionOnly);
  }

  @GuiKeyboardShortcut(control = true, shift = true, key = 'l')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'l')
  public void autoLayoutWorkflowShortcut() {
    applyAutoLayout(false);
  }

  /**
   * Auto-layout the workflow, recording all the moves as a single undo action.
   *
   * @param selectionOnly when true only the selected actions are arranged (anchored to where the
   *     selection was); otherwise the whole workflow is arranged.
   */
  private void applyAutoLayout(boolean selectionOnly) {
    List<ActionMeta> subset = null;
    if (selectionOnly) {
      subset = workflowMeta.getSelectedActions();
      if (subset == null || subset.size() < 2) {
        return; // Nothing meaningful to arrange.
      }
    } else if (workflowMeta.nrActions() == 0) {
      return;
    }

    byte[] beforeSnapshot = captureUndoSnapshot();
    WorkflowMetaLayout.layout(workflowMeta, PropsUi.getInstance().getAutoLayoutOptions(), subset);
    commitDialogUndo(beforeSnapshot);

    workflowMeta.setChanged();
    updateGui();
  }

  private static Point[] captureLocations(List<ActionMeta> actions) {
    Point[] points = new Point[actions.size()];
    for (int i = 0; i < actions.size(); i++) {
      Point p = actions.get(i).getLocation();
      points[i] = new Point(p.x, p.y);
    }
    return points;
  }

  private static Point[] captureNoteLocations(List<NotePadMeta> notes) {
    Point[] points = new Point[notes.size()];
    for (int i = 0; i < notes.size(); i++) {
      Point p = notes.get(i).getLocation();
      points[i] = new Point(p.x, p.y);
    }
    return points;
  }

  /**
   * Lets the user pick which workflow engine they are designing for. The selection persists across
   * Hop restarts and the right-click palette filters out actions the engine marks UNSUPPORTED.
   */
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DESIGN_ENGINE,
      label = "Design for:",
      toolTip =
          "Filter the right-click action palette to the workflow engine you are designing for. The selection persists across restarts.",
      type = GuiToolbarElementType.COMBO,
      alignRight = true,
      comboValuesMethod = "getDesignEngineLabels")
  public void designEngineChanged() {
    Combo combo = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_DESIGN_ENGINE);
    if (combo == null || combo.isDisposed()) {
      return;
    }
    String selected = combo.getText();
    String engineId = PaletteEngineFilter.getWorkflowEngineIdForLabel(selected);
    PaletteEngineFilter.setWorkflowDesignEngineId(engineId);
    if (paletteTree != null && !paletteTree.isDisposed()) {
      paletteTree.refresh();
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_PALETTE_TREE,
      toolTip = "i18n:org.apache.hop.ui.hopgui.palette:GraphPalette.Toolbar.Show.Tooltip",
      image = "ui/images/palette.svg",
      separator = true)
  public void togglePaletteTree() {
    GraphPalette.setVisible(!GraphPalette.isVisible());
    GraphPalette.fireVisibilityChanged(hopGui);
  }

  /** Combo values for {@link #TOOLBAR_ITEM_DESIGN_ENGINE} — referenced by reflection. */
  public List<String> getDesignEngineLabels() {
    return PaletteEngineFilter.getWorkflowEngineLabels();
  }

  /** See {@code HopGuiPipelineGraph#disposeDesignEngineToolbarItem} — same shape, workflow side. */
  private void disposeDesignEngineToolbarItem() {
    ToolItem comboItem = toolBarWidgets.findToolItem(TOOLBAR_ITEM_DESIGN_ENGINE);
    if (comboItem == null || comboItem.isDisposed()) {
      return;
    }
    ToolBar parentBar = comboItem.getParent();
    if (parentBar != null && !parentBar.isDisposed()) {
      int idx = parentBar.indexOf(comboItem);
      if (idx > 0) {
        ToolItem maybeLabel = parentBar.getItem(idx - 1);
        if (maybeLabel != null
            && !maybeLabel.isDisposed()
            && (maybeLabel.getStyle() & SWT.SEPARATOR) != 0
            && maybeLabel.getControl() instanceof CLabel labelControl) {
          if (!labelControl.isDisposed()) {
            labelControl.dispose();
          }
          maybeLabel.dispose();
        }
      }
    }
    Control wrappedCombo = comboItem.getControl();
    if (wrappedCombo != null && !wrappedCombo.isDisposed()) {
      wrappedCombo.dispose();
    }
    comboItem.dispose();
    if (parentBar != null && !parentBar.isDisposed()) {
      parentBar.pack();
    }
  }

  private void setDesignEngineComboFromConfig() {
    Combo combo = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_DESIGN_ENGINE);
    if (combo == null || combo.isDisposed()) {
      return;
    }
    String engineId = PaletteEngineFilter.getWorkflowDesignEngineId();
    combo.setText(PaletteEngineFilter.getWorkflowEngineLabelForId(engineId));
  }

  public List<String> getZoomLevels() {
    return Arrays.asList(PipelinePainter.magnificationDescriptions);
  }

  private void addToolBar() {

    try {
      // Create a new toolbar at the top of the main composite...
      //
      IToolbarContainer toolBarContainer =
          ToolbarFacade.createToolbarContainer(this, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
      toolBar = toolBarContainer.getControl();
      toolBarWidgets = new GuiToolbarWidgets();
      toolBarWidgets.registerGuiPluginObject(this);
      toolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_TOOLBAR_PARENT_ID);
      if (org.apache.hop.ui.hopgui.PaletteEngineFilter.shouldShowWorkflowComboFilter()) {
        setDesignEngineComboFromConfig();
      } else {
        disposeDesignEngineToolbarItem();
      }
      FormData layoutData = new FormData();
      layoutData.left = new FormAttachment(0, 0);
      layoutData.top = new FormAttachment(0, 0);
      layoutData.right = new FormAttachment(100, 0);
      toolBar.setLayoutData(layoutData);
      toolBar.pack();
      PropsUi.setLook(toolBar, Props.WIDGET_STYLE_TOOLBAR);

      // enable / disable the icons in the toolbar too.
      //
      updateGui();

    } catch (Throwable t) {
      log.logError("Error setting up the navigation toolbar for HopUI", t);
      new ErrorDialog(
          hopShell(),
          CONST_ERROR,
          "Error setting up the navigation toolbar for HopGUI",
          new Exception(t));
    }
  }

  @Override
  public void setZoomLabel() {
    Combo zoomLabel = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_ZOOM_LEVEL);
    if (zoomLabel == null || zoomLabel.isDisposed()) {
      return;
    }
    String newString = Math.round(magnification * 100) + "%";
    String oldString = zoomLabel.getText();
    if (!newString.equals(oldString)) {
      zoomLabel.setText(Math.round(magnification * 100) + "%");
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_START,
      // label = "Start",
      toolTip = "i18n::WorkflowGraph.Toolbar.Start.Tooltip",
      image = "ui/images/run.svg")
  @Override
  public void start() {
    Thread thread =
        new Thread(
            () ->
                getDisplay()
                    .asyncExec(
                        () -> {
                          try {
                            workflowRunDelegate.executeWorkflow(
                                hopGui.getVariables(), workflowMeta, null);
                          } catch (Exception e) {
                            stopRedrawTimer();
                            new ErrorDialog(
                                getShell(),
                                "Execute workflow",
                                "There was an error during workflow execution",
                                e);
                          }
                        }));
    thread.start();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_STOP,
      // label = "Stop",
      toolTip = "i18n::WorkflowGraph.Toolbar.Stop.Tooltip",
      image = "ui/images/stop.svg")
  @Override
  public void stop() {

    if ((isRunning() && !halting)) {
      halting = true;
      workflow.stopExecution();

      halting = false;

      updateGui();
    }
  }

  @Override
  public void pause() {
    // Not possible for workflows
  }

  @Override
  public void resume() {
    // Not possible for workflows
  }

  @Override
  public void preview() {
    // Not possible for workflows
  }

  @Override
  public void debug() {
    // Not possible for workflows (yet)
  }

  /** Allows for magnifying to any percentage entered by the user... */
  private void readMagnification() {
    Combo zoomLabel = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_ZOOM_LEVEL);
    if (zoomLabel == null || zoomLabel.isDisposed()) {
      return;
    }
    String possibleText = zoomLabel.getText();
    possibleText = possibleText.replace("%", "");

    float possibleFloatMagnification;
    try {
      possibleFloatMagnification = Float.parseFloat(possibleText) / 100;
      magnification = possibleFloatMagnification;
      if (zoomLabel.getText().indexOf('%') < 0) {
        zoomLabel.setText(zoomLabel.getText().concat("%"));
      }
    } catch (Exception e) {
      MessageBox mb = new MessageBox(hopShell(), SWT.YES | SWT.ICON_ERROR);
      mb.setMessage(
          BaseMessages.getString(
              PKG, "WorkflowGraph.Dialog.InvalidZoomMeasurement.Message", zoomLabel.getText()));
      mb.setText(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.InvalidZoomMeasurement.Title"));
      mb.open();
    }

    redraw();
  }

  /**
   * Select all the actions and notes in a certain (screen) rectangle
   *
   * @param rect The selection area as a rectangle
   */
  public void selectInRect(WorkflowMeta workflowMeta, Rectangle rect) {

    // Normalize the selection area
    // Only for people not dragging from left top to right bottom
    if (rect.height < 0) {
      rect.y = rect.y + rect.height;
      rect.height = -rect.height;
    }
    if (rect.width < 0) {
      rect.x = rect.x + rect.width;
      rect.width = -rect.width;
    }

    for (ActionMeta action : workflowMeta.getActions()) {
      if (rect.contains(action.getLocation())) {
        action.setSelected(true);
      }
    }
    for (NotePadMeta note : workflowMeta.getNotes()) {
      Point a = note.getLocation();
      Point b = new Point(a.x + note.width, a.y + note.height);
      if (rect.contains(a) && rect.contains(b)) {
        note.setSelected(true);
      }
    }
  }

  @Override
  public boolean setFocus() {
    return (canvas != null && !canvas.isDisposed()) ? canvas.setFocus() : false;
  }

  public static void showOnlyStartOnceMessage(Shell shell) {
    MessageBox mb = new MessageBox(shell, SWT.YES | SWT.ICON_ERROR);
    mb.setMessage(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.OnlyUseStartOnce.Message"));
    mb.setText(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.OnlyUseStartOnce.Title"));
    mb.open();
  }

  public void deleteSelected(ActionMeta selectedAction) {
    if (!HopSecurityUi.check(Permission.FILE_EDIT)) {
      return;
    }
    List<ActionMeta> selection = workflowMeta.getSelectedActions();
    if (currentAction == null
        && selectedAction == null
        && selection.isEmpty()
        && workflowMeta.getSelectedNotes().isEmpty()) {
      return; // nothing to do
    }

    if (selectedAction != null && selection.isEmpty()) {
      workflowActionDelegate.deleteAction(workflowMeta, selectedAction);
      return;
    }

    if (!selection.isEmpty()) {
      workflowActionDelegate.deleteActions(workflowMeta, selection);
    }
    if (!workflowMeta.getSelectedNotes().isEmpty()) {
      notePadDelegate.deleteNotes(workflowMeta, workflowMeta.getSelectedNotes());
    }
  }

  /**
   * Drop the hop that was being drawn. Every field the gesture touched goes back to its initial
   * value, including the action the mouse went down on: a stale one makes the next mouse-up look
   * like a click on that action.
   */
  private void cancelHopCandidate() {
    canvas.setData("mode", "null");
    canvas.setData(START_HOP_NODE, null);
    startHopAction = null;
    endHopAction = null;
    endHopLocation = null;
    hopCandidate = null;
    forbiddenAction = null;
    currentAction = null;
  }

  public void clearSettings() {
    selectedAction = null;
    currentAction = null;
    endHopLocation = null;
    selectedNote = null;
    selectedActions = null;
    selectedNotes = null;
    selectionRegion = null;
    hopCandidate = null;
    lastHopSplit = null;
    lastButton = 0;
    actionDragStartScreen = null;
    actionDragCommitted = false;
    canvas.setData("mode", "null");
    canvas.setData(START_HOP_NODE, null);
    startHopAction = null;
    endHopAction = null;
    iconOffset = null;
    dragSelection = false;
    workflowMeta.unselectAll();
    for (WorkflowHopMeta hop : workflowMeta.getWorkflowHops()) {
      hop.setSplit(false);
    }
  }

  public Point getRealPosition(Composite canvas, int x, int y) {
    Point p = new Point(0, 0);
    Composite follow = canvas;
    while (follow != null) {
      Point xy = new Point(follow.getLocation().x, follow.getLocation().y);
      p.x += xy.x;
      p.y += xy.y;
      follow = follow.getParent();
    }

    p.x = x - p.x - 8;
    p.y = y - p.y - 48;

    return screen2real(p.x, p.y);
  }

  /**
   * See if the location (x,y) is on a line between two actions: the hop!
   *
   * @param x coordinate
   * @param y coordinate
   * @return the workflow hop on the specified location, otherwise: null
   */
  private WorkflowHopMeta findWorkflowHop(int x, int y) {
    return findHop(x, y, null);
  }

  /**
   * See if the location (x,y) is on a line between two actions: the hop!
   *
   * @param x coordinate
   * @param y coordinate
   * @param exclude the action to exclude from the hops (from or to location). Specify null if no
   *     action is to be excluded.
   * @return the workflow hop on the specified location, otherwise: null
   */
  private WorkflowHopMeta findHop(int x, int y, ActionMeta exclude) {
    WorkflowHopMeta online = null;
    for (WorkflowHopMeta hop : workflowMeta.getWorkflowHops()) {
      ActionMeta fs = hop.getFromAction();
      ActionMeta ts = hop.getToAction();

      if (fs == null || ts == null) {
        return null;
      }

      // If either the "from" or "to" transform is excluded, skip this hop.
      //
      if (exclude != null && (exclude.equals(fs) || exclude.equals(ts))) {
        continue;
      }

      int[] line = getLine(fs, ts);

      if (pointOnLine(x, y, line)) {
        online = hop;
      }
    }
    return online;
  }

  protected int[] getLine(ActionMeta fs, ActionMeta ts) {
    if (fs == null || ts == null) {
      return null;
    }

    Point from = fs.getLocation();
    Point to = ts.getLocation();

    int x1 = from.x + iconSize / 2;
    int y1 = from.y + iconSize / 2;

    int x2 = to.x + iconSize / 2;
    int y2 = to.y + iconSize / 2;

    return new int[] {x1, y1, x2, y2};
  }

  @GuiContextAction(
      id = "workflow-graph-action-10040-start-workflow-here",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.StartWorkflowHere.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.StartWorkflowHere.Tooltip",
      image = "ui/images/run.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void startWorkflowHere(HopGuiWorkflowActionContext context) {
    Thread thread =
        new Thread(
            () ->
                hopGui
                    .getDisplay()
                    .asyncExec(
                        () -> {
                          try {
                            workflowRunDelegate.executeWorkflow(
                                hopGui.getVariables(),
                                workflowMeta,
                                context.getActionMeta().getName());
                          } catch (Exception e) {
                            new ErrorDialog(
                                hopGui.getActiveShell(),
                                "Execute workflow",
                                "There was an error during workflow execution",
                                e);
                          }
                        }));
    thread.start();
  }

  @GuiContextAction(
      id = "workflow-graph-action-10050-create-hop",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Create,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.CreateHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.CreateHop.Tooltip",
      image = "ui/images/hop.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void newHopCandidate(HopGuiWorkflowActionContext context) {
    startHopAction = context.getActionMeta();
    endHopAction = null;
    canvas.setData("mode", "hop");
    canvas.setData(START_HOP_NODE, startHopAction.getName());
    redraw();
  }

  @GuiContextAction(
      id = "workflow-graph-action-10800-edit-description",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EditActionDescription.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EditActionDescription.Tooltip",
      image = "ui/images/edit-description.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editActionDescription(HopGuiWorkflowActionContext context) {
    this.editActionDescription(context.getActionMeta());
  }

  public void editActionDescription(ActionMeta actionMeta) {
    String title = BaseMessages.getString(PKG, "WorkflowGraph.Dialog.EditDescription.Title");
    String message = BaseMessages.getString(PKG, "WorkflowGraph.Dialog.EditDescription.Message");
    EnterTextDialog dialog =
        new EnterTextDialog(hopShell(), title, message, actionMeta.getDescription());
    String description = dialog.open();
    if (description != null) {
      actionMeta.setDescription(description);
      actionMeta.setChanged();
      updateGui();
    }
  }

  /** Go from serial to parallel to serial execution */
  @GuiContextAction(
      id = "workflow-graph-transform-10600-parallel",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.ParallelExecution.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.ParallelExecution.Tooltip",
      image = "ui/images/parallel.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Advanced.Text",
      categoryOrder = "3")
  public void editActionParallel(HopGuiWorkflowActionContext context) {

    ActionMeta action = context.getActionMeta();
    ActionMeta originalAction = (ActionMeta) action.cloneDeep();

    action.setLaunchingInParallel(!action.isLaunchingInParallel());
    ActionMeta jeNew = (ActionMeta) action.cloneDeep();

    hopGui.undoDelegate.addUndoChange(
        workflowMeta,
        new ActionMeta[] {originalAction},
        new ActionMeta[] {jeNew},
        new int[] {workflowMeta.indexOfAction(jeNew)});
    workflowMeta.setChanged();

    if (action.isLaunchingInParallel()
        && "Y"
            .equalsIgnoreCase(
                hopGui.getProps().getCustomParameter(STRING_PARALLEL_WARNING_PARAMETER, "Y"))) {
      // Show a warning (optional)
      MessageDialogWithToggle md =
          new MessageDialogWithToggle(
              hopShell(),
              BaseMessages.getString(PKG, "WorkflowGraph.ParallelActionsWarning.DialogTitle"),
              BaseMessages.getString(
                      PKG, "WorkflowGraph.ParallelActionsWarning.DialogMessage", Const.CR)
                  + Const.CR,
              SWT.ICON_WARNING,
              new String[] {
                BaseMessages.getString(PKG, "WorkflowGraph.ParallelActionsWarning.Option1")
              },
              BaseMessages.getString(PKG, "WorkflowGraph.ParallelActionsWarning.Option2"),
              "N"
                  .equalsIgnoreCase(
                      hopGui
                          .getProps()
                          .getCustomParameter(STRING_PARALLEL_WARNING_PARAMETER, "Y")));
      md.open();
      hopGui
          .getProps()
          .setCustomParameter(STRING_PARALLEL_WARNING_PARAMETER, md.getToggleState() ? "N" : "Y");
    }
    redraw();
  }

  @GuiContextAction(
      id = "workflow-graph-action-10900-delete",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteAction.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteAction.Tooltip",
      image = "ui/images/delete.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void deleteAction(HopGuiWorkflowActionContext context) {
    deleteSelected(context.getActionMeta());
    redraw();
  }

  @GuiContextAction(
      id = "workflow-graph-action-90000-help",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::System.Button.Help",
      tooltip = "i18n::System.Tooltip.Help",
      image = "ui/images/help.svg",
      category = "Basic",
      categoryOrder = "1")
  public void openActionHelp(HopGuiWorkflowActionContext context) {
    IPlugin plugin =
        PluginRegistry.getInstance()
            .getPlugin(ActionPluginType.class, context.getActionMeta().getAction());

    HelpUtils.openHelp(getShell(), plugin);
  }

  @Override
  @GuiKeyboardShortcut(control = true, key = 'a')
  @GuiOsxKeyboardShortcut(command = true, key = 'a')
  public void selectAll() {
    workflowMeta.selectAll();
    updateGui();
  }

  @GuiKeyboardShortcut(key = SWT.ESC)
  @GuiOsxKeyboardShortcut(key = SWT.ESC)
  @Override
  public void unselectAll() {
    clearSettings();
    updateGui();
  }

  @GuiKeyboardShortcut(control = true, key = 'c')
  @GuiOsxKeyboardShortcut(command = true, key = 'c')
  @Override
  public void copySelectedToClipboard() {
    if (workflowLogDelegate.hasSelectedText()) {
      workflowLogDelegate.copySelected();
    } else {
      workflowClipboardDelegate.copySelected(
          workflowMeta, workflowMeta.getSelectedActions(), workflowMeta.getSelectedNotes());
    }
  }

  @GuiKeyboardShortcut(control = true, key = 'x')
  @GuiOsxKeyboardShortcut(command = true, key = 'x')
  @Override
  public void cutSelectedToClipboard() {
    if (!workflowClipboardDelegate.copySelected(
        workflowMeta, workflowMeta.getSelectedActions(), workflowMeta.getSelectedNotes())) {
      return;
    }
    deleteSelected();
  }

  @GuiKeyboardShortcut(key = SWT.DEL)
  @GuiOsxKeyboardShortcut(key = SWT.DEL)
  @Override
  public void deleteSelected() {
    // Shortcut only fires when focus is in this graph
    deleteSelected(null);
  }

  @GuiKeyboardShortcut(control = true, key = 'v')
  @GuiOsxKeyboardShortcut(command = true, key = 'v')
  @Override
  public void pasteFromClipboard() {
    workflowClipboardDelegate.pasteXml(
        workflowMeta,
        workflowClipboardDelegate.fromClipboard(),
        lastMove == null ? new Point(50, 50) : lastMove);
  }

  @GuiContextAction(
      id = "workflow-graph-workflow-clipboard-paste",
      parentId = HopGuiWorkflowContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.PasteFromClipboard.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.PasteFromClipboard.Tooltip",
      image = "ui/images/paste.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void pasteFromClipboard(HopGuiWorkflowContext context) {
    workflowClipboardDelegate.pasteXml(
        workflowMeta, workflowClipboardDelegate.fromClipboard(), context.getClick());
  }

  @GuiContextAction(
      id = "workflow-graph-transform-10110-copy-notepad-to-clipboard",
      parentId = HopGuiWorkflowNoteContext.CONTEXT_ID,
      type = GuiActionType.Custom,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.CopyToClipboard.Name",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.CopyToClipboard.Tooltip",
      image = "ui/images/copy.svg",
      category = "Basic",
      categoryOrder = "1")
  public void copyNotePadToClipboard(HopGuiWorkflowNoteContext context) {
    workflowClipboardDelegate.copySelected(
        workflowMeta, Collections.emptyList(), Arrays.asList(context.getNotePadMeta()));
  }

  @GuiContextAction(
      id = "workflow-graph-edit-workflow",
      parentId = HopGuiWorkflowContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EditWorkflow.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EditWorkflow.Tooltip",
      image = "ui/images/workflow.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editWorkflowProperties(HopGuiWorkflowContext context) {
    editProperties(workflowMeta, hopGui, true);
  }

  @GuiContextAction(
      id = "workflow-graph-zzz-auto-layout",
      parentId = HopGuiWorkflowContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.AutoLayout.Name",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.AutoLayout.Tooltip",
      image = "ui/images/auto-layout.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1",
      keywords = {"auto", "layout", "arrange", "align", "tidy", "sugiyama"})
  public void autoLayout(HopGuiWorkflowContext context) {
    applyAutoLayout(false);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_EDIT_WORKFLOW,
      toolTip = "i18n::WorkflowGraph.Toolbar.EditWorkflow.Tooltip",
      image = "ui/images/workflow.svg")
  @GuiKeyboardShortcut(control = true, key = 'l')
  @GuiOsxKeyboardShortcut(command = true, key = 'l')
  public void editWorkflowProperties() {
    editProperties(workflowMeta, hopGui, true);
  }

  @GuiContextAction(
      id = "workflow-graph-new-note",
      parentId = HopGuiWorkflowContext.CONTEXT_ID,
      type = GuiActionType.Create,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.CreateNote.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.CreateNote.Tooltip",
      image = "ui/images/note-add.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void newNote(HopGuiWorkflowContext context) {
    String title = BaseMessages.getString(PKG, "WorkflowGraph.Dialog.EditNote.Title");
    NotePadDialog dialog =
        new NotePadDialog(variables, hopShell(), title, workflowMeta.getFilename());
    NotePadMeta note = dialog.open();
    if (note != null) {
      NotePadMeta newNote =
          new NotePadMeta(
              note.getNote(),
              context.getClick().x,
              context.getClick().y,
              ConstUi.NOTE_MIN_SIZE,
              ConstUi.NOTE_MIN_SIZE,
              note.getFontName(),
              note.getFontSize(),
              note.isFontBold(),
              note.isFontItalic(),
              note.getFontColorRed(),
              note.getFontColorGreen(),
              note.getFontColorBlue(),
              note.getBackGroundColorRed(),
              note.getBackGroundColorGreen(),
              note.getBackGroundColorBlue(),
              note.getBorderColorRed(),
              note.getBorderColorGreen(),
              note.getBorderColorBlue());
      newNote.setMarkdown(note.isMarkdown());
      newNote.setNoteType(note.getNoteType());
      // Apply grid snapping; default width is readable for Markdown wrapping
      PropsUi.setSize(newNote, HopGuiNotePadDelegate.defaultNoteWidth(), ConstUi.NOTE_MIN_SIZE);
      workflowMeta.addNote(newNote);
      hopGui.undoDelegate.addUndoNew(
          workflowMeta, new NotePadMeta[] {newNote}, new int[] {workflowMeta.indexOfNote(newNote)});
      redraw();
    }
  }

  public void setCurrentNote(NotePadMeta notePad) {
    this.currentNotePad = notePad;
  }

  public NotePadMeta getCurrentNote() {
    return currentNotePad;
  }

  @GuiContextAction(
      id = "workflow-graph-10-edit-note",
      parentId = HopGuiWorkflowNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EditNote.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EditNote.Tooltip",
      image = "ui/images/edit.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editNote(HopGuiWorkflowNoteContext context) {
    selectionRegion = null;
    editNote(context.getNotePadMeta());
  }

  @GuiContextAction(
      id = "workflow-graph-20-delete-note",
      parentId = HopGuiWorkflowNoteContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteNote.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteNote.Tooltip",
      image = "ui/images/delete.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void deleteNote(HopGuiWorkflowNoteContext context) {
    selectionRegion = null;
    NotePadMeta note = context.getNotePadMeta();
    int idx = workflowMeta.indexOfNote(note);
    if (idx >= 0) {
      workflowMeta.removeNote(idx);
      hopGui.undoDelegate.addUndoDelete(workflowMeta, new NotePadMeta[] {note}, new int[] {idx});
    }
    redraw();
  }

  @GuiContextAction(
      id = "workflow-graph-30-bring-note-to-front",
      parentId = HopGuiWorkflowNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.BringNoteToFront.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.BringNoteToFront.Tooltip",
      image = "ui/images/bring-to-front.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Arrange.Text",
      categoryOrder = "2")
  public void bringNoteToFront(HopGuiWorkflowNoteContext context) {
    selectionRegion = null;
    NotePadMeta note = context.getNotePadMeta();
    int idx = workflowMeta.indexOfNote(note);
    if (idx >= 0) {
      workflowMeta.raiseNote(idx);
      hopGui.undoDelegate.addUndoDelete(workflowMeta, new NotePadMeta[] {note}, new int[] {idx});
    }
    redraw();
  }

  @GuiContextAction(
      id = "workflow-graph-40-send-note-to-back",
      parentId = HopGuiWorkflowNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.SendNoteToBack.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.SendNoteToBack.Tooltip",
      image = "ui/images/send-to-back.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Arrange.Text",
      categoryOrder = "2")
  public void sendNoteToBack(HopGuiWorkflowNoteContext context) {
    selectionRegion = null;
    NotePadMeta note = context.getNotePadMeta();
    int idx = workflowMeta.indexOfNote(note);
    if (idx >= 0) {
      workflowMeta.lowerNote(idx);
      hopGui.undoDelegate.addUndoDelete(workflowMeta, new NotePadMeta[] {note}, new int[] {idx});
    }
    redraw();
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_HOP_ENABLE,
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableHop.Tooltip",
      image = "ui/images/hop.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void enableHop(HopGuiWorkflowHopContext context) {
    WorkflowHopMeta hop = context.getHopMeta();
    if (!hop.isEnabled()) {
      WorkflowHopMeta before = hop.clone();
      hop.setEnabled(true);
      if (checkHopLoop(hop, false)) {
        WorkflowHopMeta after = hop.clone();
        hopGui.undoDelegate.addUndoChange(
            workflowMeta,
            new WorkflowHopMeta[] {before},
            new WorkflowHopMeta[] {after},
            new int[] {workflowMeta.indexOfWorkflowHop(hop)});
      }
      updateGui();
    }
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_HOP_DISABLE,
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableHop.Tooltip",
      image = "ui/images/hop-disable.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void disableHop(HopGuiWorkflowHopContext context) {
    WorkflowHopMeta hop = context.getHopMeta();
    if (hop.isEnabled()) {
      WorkflowHopMeta before = hop.clone();
      hop.setEnabled(false);
      updateGui();
      WorkflowHopMeta after = hop.clone();
      hopGui.undoDelegate.addUndoChange(
          workflowMeta,
          new WorkflowHopMeta[] {before},
          new WorkflowHopMeta[] {after},
          new int[] {workflowMeta.indexOfWorkflowHop(hop)});
    }
  }

  private boolean checkHopLoop(WorkflowHopMeta hop, boolean originalState) {
    if (!originalState && (workflowMeta.hasLoop(hop.getToAction()))) {
      MessageBox mb = new MessageBox(hopShell(), SWT.CANCEL | SWT.OK | SWT.ICON_WARNING);
      mb.setMessage(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_MESSAGE));
      mb.setText(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_TITLE));
      int choice = mb.open();
      if (choice == SWT.CANCEL) {
        hop.setEnabled(originalState);
        return false;
      }
    }
    return true;
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10020-hop-delete",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DeleteHop.Tooltip",
      image = "ui/images/hop-delete.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void deleteHop(HopGuiWorkflowHopContext context) {
    workflowHopDelegate.delHop(workflowMeta, context.getHopMeta());
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_UNCONDITIONAL,
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.UnconditionalHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.UnconditionalHop.Tooltip",
      image = "ui/images/unconditional.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopUnconditional(HopGuiWorkflowHopContext context) {
    WorkflowHopMeta hop = context.getHopMeta();
    WorkflowHopMeta before = hop.clone();
    if (!hop.isUnconditional()) {
      hop.setUnconditional();
      WorkflowHopMeta after = hop.clone();
      hopGui.undoDelegate.addUndoChange(
          workflowMeta,
          new WorkflowHopMeta[] {before},
          new WorkflowHopMeta[] {after},
          new int[] {workflowMeta.indexOfWorkflowHop(hop)});
    }
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_EVALUATION_SUCCESS,
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.SuccessHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.SuccessHop.Tooltip",
      image = "ui/images/true.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopEvaluationTrue(HopGuiWorkflowHopContext context) {
    WorkflowHopMeta hop = context.getHopMeta();
    WorkflowHopMeta before = hop.clone();
    hop.setConditional();
    hop.setEvaluation(true);
    WorkflowHopMeta after = hop.clone();
    hopGui.undoDelegate.addUndoChange(
        workflowMeta,
        new WorkflowHopMeta[] {before},
        new WorkflowHopMeta[] {after},
        new int[] {workflowMeta.indexOfWorkflowHop(hop)});

    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_HOP_HOP_EVALUATION_FAILURE,
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.FailureHop.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.FailureHop.Tooltip",
      image = "ui/images/false.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopEvaluationFalse(HopGuiWorkflowHopContext context) {
    WorkflowHopMeta hop = context.getHopMeta();
    WorkflowHopMeta before = hop.clone();
    hop.setConditional();
    hop.setEvaluation(false);
    WorkflowHopMeta after = hop.clone();
    hopGui.undoDelegate.addUndoChange(
        workflowMeta,
        new WorkflowHopMeta[] {before},
        new WorkflowHopMeta[] {after},
        new int[] {workflowMeta.indexOfWorkflowHop(hop)});

    updateGui();
  }

  /**
   * We're filtering out the disable action for hops which are already disabled. The same for the
   * enabled hops.
   *
   * @param contextActionId
   * @param context
   * @return True if the action should be shown and false otherwise.
   */
  @GuiContextActionFilter(parentId = HopGuiWorkflowHopContext.CONTEXT_ID)
  public boolean filterWorkflowHopActions(
      String contextActionId, HopGuiWorkflowHopContext context) {

    // Enable / disable
    //
    if (contextActionId.equals(ACTION_ID_WORKFLOW_GRAPH_HOP_ENABLE)) {
      return !context.getHopMeta().isEnabled();
    }
    if (contextActionId.equals(ACTION_ID_WORKFLOW_GRAPH_HOP_DISABLE)) {
      return context.getHopMeta().isEnabled();
    }
    return true;
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10065-hop-enable-between-selected-actions",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableBetweenSelectedActions.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableBetweenSelectedActions.Tooltip",
      image = "ui/images/hop-enable-between-selected.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "3")
  public void enableHopsBetweenSelectedActions(final HopGuiWorkflowHopContext context) {
    enableHopsBetweenSelectedActions(true);
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10075-hop-disable-between-selected-actions",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableBetweenSelectedActions.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableBetweenSelectedActions.Tooltip",
      image = "ui/images/hop-disable-between-selected.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "3")
  public void disableHopsBetweenSelectedActions(final HopGuiWorkflowHopContext context) {
    enableHopsBetweenSelectedActions(false);
  }

  /** This method enables or disables all the hops between the selected Actions. */
  public void enableHopsBetweenSelectedActions(boolean enabled) {
    List<ActionMeta> list = workflowMeta.getSelectedActions();

    boolean hasLoop = false;

    for (int i = 0; i < workflowMeta.nrWorkflowHops(); i++) {
      WorkflowHopMeta hop = workflowMeta.getWorkflowHop(i);
      if (list.contains(hop.getFromAction()) && list.contains(hop.getToAction())) {

        WorkflowHopMeta before = hop.clone();
        hop.setEnabled(enabled);
        WorkflowHopMeta after = hop.clone();
        hopGui.undoDelegate.addUndoChange(
            workflowMeta,
            new WorkflowHopMeta[] {before},
            new WorkflowHopMeta[] {after},
            new int[] {workflowMeta.indexOfWorkflowHop(hop)});
        if (workflowMeta.hasLoop(hop.getToAction())) {
          hasLoop = true;
        }
      }
    }

    if (hasLoop && enabled) {
      MessageBox mb = new MessageBox(hopShell(), SWT.OK | SWT.ICON_WARNING);
      mb.setMessage(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_MESSAGE));
      mb.setText(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_TITLE));
      mb.open();
    }

    updateGui();
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10060-hop-enable-downstream",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableDownstream.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EnableDownstream.Tooltip",
      image = "ui/images/hop-enable-downstream.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "3")
  public void enableHopsDownstream(HopGuiWorkflowHopContext context) {
    enableDisableHopsDownstream(context.getHopMeta(), true);
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10070-hop-disable-downstream",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableDownstream.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DisableDownstream.Tooltip",
      image = "ui/images/hop-disable-downstream.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "3")
  public void disableHopsDownstream(HopGuiWorkflowHopContext context) {
    enableDisableHopsDownstream(context.getHopMeta(), false);
  }

  @GuiContextAction(
      id = "workflow-graph-hop-10080-hop-insert-action",
      parentId = HopGuiWorkflowHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.InsetAction.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.InsetAction.Tooltip",
      image = "ui/images/add-item.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "3")
  public void insertAction(HopGuiWorkflowHopContext context) {

    // Build actions list
    //
    List<GuiAction> guiActions = new ArrayList<>();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : registry.getPlugins(ActionPluginType.class)) {

      GuiAction guiAction =
          new GuiAction(
              "workflow-graph-insert-action-" + plugin.getIds()[0],
              GuiActionType.Create,
              plugin.getName(),
              plugin.getDescription(),
              plugin.getImageFile(),
              (shiftClicked, controlClicked, t) ->
                  workflowActionDelegate.insertAction(
                      workflowMeta,
                      context.getHopMeta(),
                      plugin.getIds()[0],
                      plugin.getName(),
                      context.getClick()));
      guiAction.getKeywords().addAll(Arrays.asList(plugin.getKeywords()));
      guiAction.getKeywords().add(plugin.getCategory());
      // Also search on the English name/category/keywords for non-English locales (issue #2633)
      guiAction.getKeywords().addAll(Arrays.asList(plugin.getEnglishKeywords()));
      guiAction.setCategory(plugin.getCategory());
      guiAction.setCategoryOrder(plugin.getCategory());

      try {
        guiAction.setClassLoader(registry.getClassLoader(plugin));
      } catch (HopPluginException e) {
        LogChannel.UI.logError(
            "Unable to get classloader for action plugin " + plugin.getIds()[0], e);
      }

      guiActions.add(guiAction);
    }

    String message =
        BaseMessages.getString(
            PKG, "HopGuiWorkflowGraph.ContextualActionDialog.InsertAction.Header");

    ContextDialog contextDialog =
        new ContextDialog(
            hopShell(), message, context.getClick(), guiActions, HopGuiWorkflowContext.CONTEXT_ID);

    GuiAction selectedAction = contextDialog.open();

    if (selectedAction != null) {
      IGuiActionLambda<?> actionLambda = selectedAction.getActionLambda();
      actionLambda.executeAction(contextDialog.isShiftClicked(), contextDialog.isCtrlClicked());
    }
  }

  public void enableDisableHopsDownstream(WorkflowHopMeta hop, boolean enabled) {
    if (hop == null) {
      return;
    }
    WorkflowHopMeta before = hop.clone();
    hop.setEnabled(enabled);
    WorkflowHopMeta after = hop.clone();
    hopGui.undoDelegate.addUndoChange(
        workflowMeta,
        new WorkflowHopMeta[] {before},
        new WorkflowHopMeta[] {after},
        new int[] {workflowMeta.indexOfWorkflowHop(hop)});

    Set<ActionMeta> checkedActions =
        enableDisableNextHops(hop.getToAction(), enabled, new HashSet<>());

    if (checkedActions.stream().anyMatch(action -> workflowMeta.hasLoop(action))) {
      MessageBox mb = new MessageBox(hopShell(), SWT.OK | SWT.ICON_WARNING);
      mb.setMessage(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_MESSAGE));
      mb.setText(
          BaseMessages.getString(PKG, CONST_WORKFLOW_GRAPH_DIALOG_LOOP_AFTER_HOP_ENABLED_TITLE));
      mb.open();
    }

    updateGui();
  }

  private Set<ActionMeta> enableDisableNextHops(
      ActionMeta from, boolean enabled, Set<ActionMeta> checkedActions) {
    checkedActions.add(from);
    workflowMeta.getWorkflowHops().stream()
        .filter(hop -> from.equals(hop.getFromAction()))
        .forEach(
            hop -> {
              if (hop.isEnabled() != enabled) {
                WorkflowHopMeta before = hop.clone();
                hop.setEnabled(enabled);
                WorkflowHopMeta after = hop.clone();
                hopGui.undoDelegate.addUndoChange(
                    workflowMeta,
                    new WorkflowHopMeta[] {before},
                    new WorkflowHopMeta[] {after},
                    new int[] {workflowMeta.indexOfWorkflowHop(hop)});
              }
              if (!checkedActions.contains(hop.getToAction())) {
                enableDisableNextHops(hop.getToAction(), enabled, checkedActions);
              }
            });
    return checkedActions;
  }

  protected void moveSelected(int dx, int dy) {
    if (!canEditGraph()) {
      return;
    }
    selectedNotes = workflowMeta.getSelectedNotes();
    selectedActions = workflowMeta.getSelectedActions();

    // Check minimum location of selected elements
    if (selectedActions != null) {
      for (ActionMeta action : selectedActions) {
        Point location = action.getLocation();
        if (location.x + dx < 0) {
          dx = -location.x;
        }
        if (location.y + dy < 0) {
          dy = -location.y;
        }
      }
    }
    if (selectedNotes != null) {
      for (NotePadMeta notePad : selectedNotes) {
        Point location = notePad.getLocation();
        if (location.x + dx < 0) {
          dx = -location.x;
        }
        if (location.y + dy < 0) {
          dy = -location.y;
        }
      }
    }

    // Adjust location of selected actions...
    if (selectedActions != null) {
      for (ActionMeta action : selectedActions) {
        PropsUi.setLocation(action, action.getLocation().x + dx, action.getLocation().y + dy);
      }
    }
    // Adjust location of selected notes...
    if (selectedNotes != null) {
      for (NotePadMeta notePad : selectedNotes) {
        PropsUi.setLocation(notePad, notePad.getLocation().x + dx, notePad.getLocation().y + dy);
      }
    }
  }

  /** Move the selected actions and notes with the arrow keys, as a single undo action. */
  @Override
  protected boolean nudgeSelectedElements(int dx, int dy) {
    List<ActionMeta> actions = workflowMeta.getSelectedActions();
    List<NotePadMeta> notes = workflowMeta.getSelectedNotes();
    if (Utils.isEmpty(actions) && Utils.isEmpty(notes)) {
      return false;
    }

    Point[] actionsBefore = captureLocations(actions);
    Point[] notesBefore = captureNoteLocations(notes);
    byte[] beforeSnapshot = captureUndoSnapshot();

    moveSelected(dx, dy);

    Point[] actionsAfter = captureLocations(actions);
    Point[] notesAfter = captureNoteLocations(notes);
    if (Arrays.equals(actionsBefore, actionsAfter) && Arrays.equals(notesBefore, notesAfter)) {
      // Nothing moved: the selection is up against the top or left side of the canvas.
      return true;
    }

    commitDialogUndo(beforeSnapshot);
    workflowMeta.setChanged();
    updateGui();
    return true;
  }

  private void modalMessageDialog(String title, String message, int swtFlags) {
    MessageBox messageBox = new MessageBox(hopShell(), swtFlags);
    messageBox.setMessage(message);
    messageBox.setText(title);
    messageBox.open();
  }

  @SuppressWarnings({"java:S1854", "java:S1481"})
  // Ignore warning of setting tipImage
  protected void setToolTip(int x, int y, int screenX, int screenY) {
    if (!hopGui.getProps().showToolTips() || openedContextDialog) {
      return;
    }

    canvas.setToolTipText(null);

    Image tipImage = null;
    WorkflowHopMeta hi = findWorkflowHop(x, y);

    // check the area owner list...
    //
    StringBuilder tip = new StringBuilder();
    AreaOwner areaOwner = getVisibleAreaOwner(x, y);
    if (isAreaToolTipShown(areaOwner)) {
      ActionMeta actionCopy;
      switch (areaOwner.getAreaType()) {
        case NOTE_LINK:
          String noteLinkTip =
              HopGuiNoteLinkSupport.tooltipFor(HopGuiNoteLinkSupport.linkHitFrom(areaOwner));
          if (noteLinkTip != null) {
            tip.append(noteLinkTip);
          }
          break;
        case WORKFLOW_HOP_ICON:
          hi = (WorkflowHopMeta) areaOwner.getOwner();
          if (hi.isUnconditional()) {
            tipImage = GuiResource.getInstance().getImageUnconditionalHop();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "WorkflowGraph.Hop.Tooltip.Unconditional",
                    hi.getFromAction().getName(),
                    Const.CR));
          } else {
            if (hi.isEvaluation()) {
              tip.append(
                  BaseMessages.getString(
                      PKG,
                      "WorkflowGraph.Hop.Tooltip.EvaluatingTrue",
                      hi.getFromAction().getName(),
                      Const.CR));
              tipImage = GuiResource.getInstance().getImageTrue();
            } else {
              tip.append(
                  BaseMessages.getString(
                      PKG,
                      "WorkflowGraph.Hop.Tooltip.EvaluatingFalse",
                      hi.getFromAction().getName(),
                      Const.CR));
              tipImage = GuiResource.getInstance().getImageFalse();
            }
          }
          break;

        case WORKFLOW_HOP_PARALLEL_ICON:
          hi = (WorkflowHopMeta) areaOwner.getOwner();
          tip.append(
              BaseMessages.getString(
                  PKG,
                  "WorkflowGraph.Hop.Tooltip.Parallel",
                  hi.getFromAction().getName(),
                  Const.CR));
          tipImage = GuiResource.getInstance().getImageParallelHop();
          break;

        case CUSTOM:
          // A plain message is shown as is; anything else, such as the debug level bee, is
          // described by the plugin that drew it.
          //
          if (areaOwner.getOwner() instanceof String message) {
            tip.append(message);
          }
          tipImage = callAreaHoverExtension(x, y, screenX, screenY, areaOwner, tip);
          break;

        case ACTION_RESULT_FAILURE, ACTION_RESULT_SUCCESS:
          ActionResult actionResult = (ActionResult) areaOwner.getOwner();
          actionCopy = (ActionMeta) areaOwner.getParent();
          Result result = actionResult.getResult();
          tip.append("'").append(actionCopy.getName()).append("' ");
          if (result.isResult()) {
            tipImage = GuiResource.getInstance().getImageSuccess();
            tip.append("finished successfully.");
          } else {
            tipImage = GuiResource.getInstance().getImageFailure();
            tip.append("failed.");
          }
          tip.append(Const.CR).append("------------------------").append(Const.CR).append(Const.CR);
          tip.append("Result         : ").append(result.isResult()).append(Const.CR);
          tip.append("Errors         : ").append(result.getNrErrors()).append(Const.CR);

          if (result.getNrLinesRead() > 0) {
            tip.append("Lines read     : ").append(result.getNrLinesRead()).append(Const.CR);
          }
          if (result.getNrLinesWritten() > 0) {
            tip.append("Lines written  : ").append(result.getNrLinesWritten()).append(Const.CR);
          }
          if (result.getNrLinesInput() > 0) {
            tip.append("Lines input    : ").append(result.getNrLinesInput()).append(Const.CR);
          }
          if (result.getNrLinesOutput() > 0) {
            tip.append("Lines output   : ").append(result.getNrLinesOutput()).append(Const.CR);
          }
          if (result.getNrLinesUpdated() > 0) {
            tip.append("Lines updated  : ").append(result.getNrLinesUpdated()).append(Const.CR);
          }
          if (result.getNrLinesDeleted() > 0) {
            tip.append("Lines deleted  : ").append(result.getNrLinesDeleted()).append(Const.CR);
          }
          if (result.getNrLinesRejected() > 0) {
            tip.append("Lines rejected : ").append(result.getNrLinesRejected()).append(Const.CR);
          }
          if (!Utils.isEmpty(result.getResultFiles())) {
            tip.append(Const.CR).append("Result files:").append(Const.CR);
            if (result.getResultFiles().size() > 10) {
              tip.append(" (10 files of ").append(result.getResultFiles().size()).append(" shown");
            }
            List<ResultFile> files = new ArrayList<>(result.getResultFiles().values());
            for (ResultFile file : files) {
              tip.append("  - ").append(file.toString()).append(Const.CR);
            }
          }
          if (!Utils.isEmpty(result.getRows())) {
            tip.append(Const.CR).append("Result rows: ");
            if (result.getRows().size() > 10) {
              tip.append(" (10 rows of ").append(result.getRows().size()).append(" shown");
            }
            tip.append(Const.CR);
            for (int i = 0; i < result.getRows().size() && i < 10; i++) {
              RowMetaAndData row = result.getRows().get(i);
              tip.append("  - ").append(row.toString()).append(Const.CR);
            }
          }
          break;

        case ACTION_RESULT_CHECKPOINT:
          tip.append(
              "The workflow started here since this is the furthest checkpoint "
                  + "that was reached last time the pipeline was executed.");
          tipImage = GuiResource.getInstance().getImageCheckpoint();
          break;
        case ACTION_INFO_ICON, ACTION_ICON:
          ActionMeta actionMetaInfo = (ActionMeta) areaOwner.getOwner();

          // If transform is deprecated, display first
          if (actionMetaInfo.isDeprecated() && isToolTipShown(CanvasToolTip.DEPRECATION)) {
            tip.append(BaseMessages.getString(PKG, "WorkflowGraph.DeprecatedEntry.Tooltip.Title"))
                .append(Const.CR);
            String tipNext =
                BaseMessages.getString(
                    PKG,
                    "WorkflowGraph.DeprecatedEntry.Tooltip.Message1",
                    actionMetaInfo.getName());
            int length = tipNext.length() + 5;
            for (int i = 0; i < length; i++) {
              tip.append("-");
            }
            tip.append(Const.CR).append(tipNext).append(Const.CR);
            tip.append(
                BaseMessages.getString(PKG, "WorkflowGraph.DeprecatedEntry.Tooltip.Message2"));
            if (!Utils.isEmpty(actionMetaInfo.getSuggestion())
                && !(actionMetaInfo.getSuggestion().startsWith("!")
                    && actionMetaInfo.getSuggestion().endsWith("!"))) {
              tip.append(" ");
              tip.append(
                  BaseMessages.getString(
                      PKG,
                      "WorkflowGraph.DeprecatedEntry.Tooltip.Message3",
                      actionMetaInfo.getSuggestion()));
            }
            tipImage = GuiResource.getInstance().getImageDeprecated();
          } else if (isToolTipShown(CanvasToolTip.DESCRIPTION)
              && !Utils.isEmpty(actionMetaInfo.getDescription())) {
            tip.append(actionMetaInfo.getDescription());
          }
          break;
        case ACTION_NAME:
          // A single click on the name opens the action dialog: say so.
          tip.append(BaseMessages.getString(PKG, "WorkflowGraph.ActionName.Tooltip"));
          break;
        default:
          // For plugins...
          //
          tipImage = callAreaHoverExtension(x, y, screenX, screenY, areaOwner, tip);
          break;
      }
    }

    if (hi != null && tip.isEmpty() && isToolTipShown(CanvasToolTip.HOP)) {
      // Set the tooltip for the hop:
      tip.append(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo")).append(Const.CR);
      tip.append(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo.SourceEntry"))
          .append(" ")
          .append(hi.getFromAction().getName())
          .append(Const.CR);
      tip.append(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo.TargetEntry"))
          .append(" ")
          .append(hi.getToAction().getName())
          .append(Const.CR);
      tip.append(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo.Status")).append(" ");
      tip.append(
          (hi.isEnabled()
              ? BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo.Enable")
              : BaseMessages.getString(PKG, "WorkflowGraph.Dialog.HopInfo.Disable")));
      if (hi.isUnconditional()) {
        tipImage = GuiResource.getInstance().getImageUnconditionalHop();
      } else {
        if (hi.isEvaluation()) {
          tipImage = GuiResource.getInstance().getImageTrue();
        } else {
          tipImage = GuiResource.getInstance().getImageFalse();
        }
      }
    }

    if (Utils.isEmpty(tip)) {
      hideHoverToolTip();
    } else {
      if (!tip.toString().equalsIgnoreCase(getToolTipText())) {
        toolTip.setText(tip.toString());
        toolTip.setVisible(false);
        showToolTip(new org.eclipse.swt.graphics.Point(screenX, screenY));
      }
    }
  }

  /**
   * Lets plugins describe an area they drew on the canvas: they append to the tip and may set an
   * image.
   *
   * @return the image the plugins set for the tooltip, or null
   */
  private Image callAreaHoverExtension(
      int x, int y, int screenX, int screenY, AreaOwner areaOwner, StringBuilder tip) {
    try {
      HopGuiTooltipExtension tooltipExt =
          new HopGuiTooltipExtension(x, y, screenX, screenY, areaOwner, tip);
      ExtensionPointHandler.callExtensionPoint(
          hopGui.getLog(),
          variables,
          HopExtensionPoint.HopGuiWorkflowGraphAreaHover.name(),
          tooltipExt);
      return tooltipExt.tooltipImage;
    } catch (Exception ex) {
      hopGui
          .getLog()
          .logError(
              "Error calling extension point "
                  + HopExtensionPoint.HopGuiWorkflowGraphAreaHover.name(),
              ex);
      return null;
    }
  }

  public void launchStuff(ActionMeta actionCopy) {
    String[] references = actionCopy.getAction().getReferencedObjectDescriptions();
    if (!Utils.isEmpty(references)) {
      loadReferencedObject(actionCopy, 0);
    }
  }

  protected void loadReferencedObject(ActionMeta actionCopy, int index) {
    try {
      IHasFilename referencedMeta =
          actionCopy
              .getAction()
              .loadReferencedObject(index, hopGui.getMetadataProvider(), variables);
      if (referencedMeta == null) {
        return; // Sorry, nothing loaded
      }
      IHopFileType fileType = hopGui.getPerspectiveManager().findFileTypeHandler(referencedMeta);
      fileType.openFile(hopGui, referencedMeta.getFilename(), hopGui.getVariables());
    } catch (Exception e) {
      new ErrorDialog(
          hopShell(),
          BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.FileNotLoaded.Header"),
          BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.FileNotLoaded.Message"),
          e);
    }
  }

  @SuppressWarnings("java:S2583") // null in a graph built without its constructor, as tests do
  public synchronized void setWorkflow(IWorkflowEngine<WorkflowMeta> workflow) {
    if (executionGuiSession != null) {
      executionGuiSession.adopt(workflow, () -> this.workflow = workflow);
    } else {
      this.workflow = workflow;
    }
  }

  public void paintControl(PaintEvent e) {
    Point area = getArea();
    if (area.x == 0 || area.y == 0) {
      return; // nothing to do!
    }

    if (EnvironmentUtils.getInstance().isWeb()) {
      try {
        drawWorkflowImageWeb(area.x, area.y);
      } catch (HopException ex) {
        new ErrorDialog(
            hopGui.getActiveShell(),
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.WorkflowDrawing.Header"),
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.WorkflowDrawing.Message"),
            ex);
      }
      e.gc.setBackground(GuiResource.getInstance().getColorBackground());
      e.gc.fillRectangle(0, 0, area.x, area.y);
      return;
    }

    // Do double buffering to prevent flickering on Windows
    //
    boolean needsDoubleBuffering = Const.isWindows() && Const.isGuiRuntime();

    Image image = null;
    GC swtGc = e.gc;

    if (needsDoubleBuffering) {
      image = new Image(hopDisplay(), area.x, area.y);
      swtGc = new GC(image);
    }

    try {
      drawWorkflowImage(swtGc, area.x, area.y, magnification);

      if (needsDoubleBuffering) {
        // Draw the image onto the canvas and get rid of the resources
        //
        e.gc.drawImage(image, 0, 0);
        swtGc.dispose();
        image.dispose();
      }

    } catch (Exception ex) {
      new ErrorDialog(
          hopGui.getActiveShell(),
          BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.WorkflowDrawing.Header"),
          BaseMessages.getString(PKG, "HopGuiWorkflowGraph.ErrorDialog.WorkflowDrawing.Message"),
          ex);
    }
  }

  private void drawWorkflowImageWeb(int width, int height) throws HopException {
    areaOwners.clear();
    WorkflowCanvasSvgRenderer.Context context = buildWorkflowSvgContext(width, height);
    CanvasSvgRenderResult result =
        CanvasSvgFacade.renderWorkflow(canvas, context, magnification, offset);
    if (result != null) {
      areaOwners.addAll(result.getAreaOwners());
      viewPort = result.getViewPort();
      graphPort = result.getGraphPort();
    }
    canvas.setData("viewPort", viewPort);
    canvas.setData("graphPort", graphPort);
    CanvasFacade.setData(canvas, magnification, offset, workflowMeta);
  }

  private WorkflowCanvasSvgRenderer.Context buildWorkflowSvgContext(int width, int height) {
    PropsUi propsUi = PropsUi.getInstance();
    maximum = workflowMeta.getMaximum();
    int gridSize = propsUi.isShowCanvasGridEnabled() ? propsUi.getCanvasGridSize() : 1;

    WorkflowCanvasSvgRenderer.Context context = new WorkflowCanvasSvgRenderer.Context();
    context.variables = variables;
    context.workflowMeta = workflowMeta;
    context.canvasSize = new Point(width, height);
    context.offset = new DPoint(offset.x, offset.y);
    context.candidate = hopCandidate;
    context.selectionRegion = selectionRegion;
    context.iconSize = propsUi.getIconSize();
    context.lineWidth = propsUi.getLineWidth();
    context.gridSize = gridSize;
    context.noteFontName = propsUi.getNoteFont().getName();
    context.noteFontHeight = propsUi.getNoteFont().getHeight();
    context.zoomFactor = propsUi.getZoomFactor();
    context.drawingBorderAroundName = propsUi.isBorderDrawnAroundCanvasNames();
    context.showingDescriptions = propsUi.isShowingCanvasDescriptions();
    context.mouseOverName = mouseOverName;
    context.mouseOverNoteLink = mouseOverNoteLink;
    context.magnification = (float) (magnification * PropsUi.getNativeZoomFactor());
    context.screenMagnification = magnification;
    context.startHopAction = startHopAction;
    context.endHopLocation = endHopLocation;
    context.endHopAction = endHopAction;
    context.forbiddenAction = forbiddenAction;
    context.workflow = workflow;
    context.maximum = maximum;
    context.showingNavigationView = !propsUi.isHideViewportEnabled();
    context.showOriginBoundary = propsUi.isInfiniteCanvasMoveEnabled();
    context.emptyWorkflowImagePath = BasePropertyHandler.getProperty("WorkflowCanvas_image");
    context.emptyWorkflowImageClassLoader = getClass().getClassLoader();
    context.emptyWorkflowMessage =
        BaseMessages.getString(PKG, "HopGuiWorkflowGraph.NewWorkflowBackgroundMessage");
    context.darkMode = propsUi.isDarkMode();
    context.contrastingColorStrings =
        propsUi.isDarkMode() ? propsUi.getContrastingColorStrings() : null;
    org.apache.hop.core.gui.NotePadStyle.setDarkMode(propsUi.isDarkMode());
    return context;
  }

  public void drawWorkflowImage(GC swtGc, int width, int height, float magnificationFactor)
      throws HopException {

    IGc gc = new SwtGc(swtGc, width, height, iconSize);
    try {
      PropsUi propsUi = PropsUi.getInstance();
      org.apache.hop.core.gui.NotePadStyle.setDarkMode(propsUi.isDarkMode());

      maximum = workflowMeta.getMaximum();
      int gridSize = propsUi.isShowCanvasGridEnabled() ? propsUi.getCanvasGridSize() : 1;

      WorkflowPainter workflowPainter =
          new WorkflowPainter(
              gc,
              variables,
              workflowMeta,
              new Point(width, height),
              offset,
              hopCandidate,
              selectionRegion,
              areaOwners,
              propsUi.getIconSize(),
              propsUi.getLineWidth(),
              gridSize,
              propsUi.getNoteFont().getName(),
              propsUi.getNoteFont().getHeight(),
              propsUi.getZoomFactor(),
              propsUi.isBorderDrawnAroundCanvasNames(),
              mouseOverName);

      // correct the magnification with the overall zoom factor
      //
      float correctedMagnification = (float) (magnificationFactor * propsUi.getZoomFactor());

      workflowPainter.setMagnification(correctedMagnification);
      workflowPainter.setMouseOverNoteLink(mouseOverNoteLink);
      workflowPainter.setStartHopAction(startHopAction);
      workflowPainter.setEndHopLocation(endHopLocation);
      workflowPainter.setEndHopAction(endHopAction);
      workflowPainter.setNoInputAction(forbiddenAction);
      if (workflow != null) {
        workflowPainter.setActionResults(workflow.getActionResults());
      } else {
        workflowPainter.setActionResults(new ArrayList<>());
      }

      List<ActionMeta> activeActions = new ArrayList<>();
      if (workflow != null) {
        activeActions.addAll(workflow.getActiveActions());
      }
      workflowPainter.setActiveActions(activeActions);
      workflowPainter.setMaximum(maximum);
      workflowPainter.setShowingNavigationView(true);
      workflowPainter.setScreenMagnification(magnification);
      workflowPainter.setShowingNavigationView(!PropsUi.getInstance().isHideViewportEnabled());
      workflowPainter.setShowOriginBoundary(PropsUi.getInstance().isInfiniteCanvasMoveEnabled());
      workflowPainter.setShowingDescriptions(PropsUi.getInstance().isShowingCanvasDescriptions());

      try {
        workflowPainter.drawWorkflow();

        // Keep the rectangles of the navigation view around
        //
        this.viewPort = workflowPainter.getViewPort();
        this.graphPort = workflowPainter.getGraphPort();

        if (workflowMeta.isEmpty()
            || (workflowMeta.nrNotes() == 0
                && workflowMeta.nrActions() == 1
                && workflowMeta.getAction(0).isStart())) {
          SvgFile svgFile =
              new SvgFile(
                  BasePropertyHandler.getProperty("WorkflowCanvas_image"),
                  getClass().getClassLoader());
          gc.setTransform(0.0f, 0.0f, (float) (magnification * PropsUi.getNativeZoomFactor()));
          int iconX = 150 + (int) Math.round(offset.x);
          int iconY = 150 + (int) Math.round(offset.y);
          gc.drawImage(svgFile, iconX, iconY, 32, 40, gc.getMagnification(), 0);
          gc.drawText(
              BaseMessages.getString(PKG, "HopGuiWorkflowGraph.NewWorkflowBackgroundMessage"),
              155 + (int) Math.round(offset.x),
              125 + (int) Math.round(offset.y),
              true);
        }
      } catch (Exception e) {
        throw new HopException("Error drawing workflow", e);
      }

    } finally {
      gc.dispose();
    }
    canvas.setData("viewPort", viewPort);
    canvas.setData("graphPort", graphPort);
    CanvasFacade.setData(canvas, magnification, offset, workflowMeta);
  }

  @Override
  public boolean hasChanged() {
    return workflowMeta.hasChanged();
  }

  @Override
  public void setChanged() {
    workflowMeta.setChanged();
  }

  protected void newHop() {
    List<ActionMeta> selection = workflowMeta.getSelectedActions();
    if (selection == null || selection.size() < 2) {
      return;
    }
    ActionMeta fr = selection.get(0);
    ActionMeta to = selection.get(1);
    workflowHopDelegate.newHop(workflowMeta, fr, to);
  }

  @GuiContextAction(
      id = "workflow-graph-action-10000-edit",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.EditAction.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.EditAction.Tooltip",
      image = "ui/images/edit.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editAction(HopGuiWorkflowActionContext context) {
    workflowMeta.unselectAll();
    updateGui();
    workflowActionDelegate.editAction(workflowMeta, context.getActionMeta());
  }

  public void editAction(ActionMeta actionMeta) {
    workflowMeta.unselectAll();
    updateGui();
    workflowActionDelegate.editAction(workflowMeta, actionMeta);
  }

  protected void editNote(NotePadMeta notePadMeta) {
    NotePadMeta before = notePadMeta.clone();
    String title = BaseMessages.getString(PKG, "WorkflowGraph.Dialog.EditNote.Title");

    NotePadDialog dd =
        new NotePadDialog(variables, hopShell(), title, notePadMeta, workflowMeta.getFilename());
    NotePadMeta n = dd.open();
    if (n != null) {
      notePadMeta.setChanged();
      notePadMeta.setNote(n.getNote());
      notePadMeta.setMarkdown(n.isMarkdown());
      notePadMeta.setNoteType(n.getNoteType());
      notePadMeta.setFontName(n.getFontName());
      notePadMeta.setFontSize(n.getFontSize());
      notePadMeta.setFontBold(n.isFontBold());
      notePadMeta.setFontItalic(n.isFontItalic());
      // font color
      notePadMeta.setFontColorRed(n.getFontColorRed());
      notePadMeta.setFontColorGreen(n.getFontColorGreen());
      notePadMeta.setFontColorBlue(n.getFontColorBlue());
      // background color
      notePadMeta.setBackGroundColorRed(n.getBackGroundColorRed());
      notePadMeta.setBackGroundColorGreen(n.getBackGroundColorGreen());
      notePadMeta.setBackGroundColorBlue(n.getBackGroundColorBlue());
      // border color
      notePadMeta.setBorderColorRed(n.getBorderColorRed());
      notePadMeta.setBorderColorGreen(n.getBorderColorGreen());
      notePadMeta.setBorderColorBlue(n.getBorderColorBlue());

      hopGui.undoDelegate.addUndoChange(
          workflowMeta,
          new NotePadMeta[] {before},
          new NotePadMeta[] {notePadMeta},
          new int[] {workflowMeta.indexOfNote(notePadMeta)});

      updateGui();
    }
  }

  protected boolean pointOnLine(int x, int y, int[] line) {
    if (HopLineShape.getConfigured() == HopLineShape.CURVED) {
      HopPath path = HopPath.curved(line[0], line[1], line[2], line[3], iconSize, true, true);
      return path.distanceTo(x, y) <= HOP_SEL_MARGIN / 2.0 + 1;
    }
    int dx;
    int dy;
    int pm = HOP_SEL_MARGIN / 2;
    boolean retval = false;

    for (dx = -pm; dx <= pm && !retval; dx++) {
      for (dy = -pm; dy <= pm && !retval; dy++) {
        retval = pointOnThinLine(x + dx, y + dy, line);
      }
    }

    return retval;
  }

  @SuppressWarnings("java:S2184") // pixel values, cannot overflow
  protected boolean pointOnThinLine(int x, int y, int[] line) {
    int x1 = line[0];
    int y1 = line[1];
    int x2 = line[2];
    int y2 = line[3];

    // Not in the square formed by these 2 points: ignore!
    if (!(((x >= x1 && x <= x2) || (x >= x2 && x <= x1))
        && ((y >= y1 && y <= y2) || (y >= y2 && y <= y1)))) {
      return false;
    }

    double angleLine = Math.atan2(y2 - y1, x2 - x1) + Math.PI;
    double anglePoint = Math.atan2(y - y1, x - x1) + Math.PI;

    // Same angle, or close enough?
    return anglePoint >= angleLine - 0.01 && anglePoint <= angleLine + 0.01;
  }

  @Override
  public SnapAllignDistribute createSnapAlignDistribute() {
    List<ActionMeta> elements = workflowMeta.getSelectedActions();
    int[] indices = workflowMeta.getActionIndexes(elements);
    return new SnapAllignDistribute(workflowMeta, elements, indices, null, this);
  }

  @GuiContextAction(
      id = "workflow-graph-action-10100-action-detach",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.DetachAction.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.DetachAction.Tooltip",
      image = "ui/images/hop-delete.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void detachAction(HopGuiWorkflowActionContext context) {
    ActionMeta actionMeta = context.getActionMeta();
    WorkflowHopMeta fromHop = workflowMeta.findWorkflowHopTo(actionMeta);
    WorkflowHopMeta toHop = workflowMeta.findWorkflowHopFrom(actionMeta);

    for (int i = workflowMeta.nrWorkflowHops() - 1; i >= 0; i--) {
      WorkflowHopMeta hop = workflowMeta.getWorkflowHop(i);
      if (actionMeta.equals(hop.getFromAction()) || actionMeta.equals(hop.getToAction())) {
        // Action is connected with a hop, remove this hop.
        //
        hopGui.undoDelegate.addUndoNew(workflowMeta, new WorkflowHopMeta[] {hop}, new int[] {i});
        workflowMeta.removeWorkflowHop(i);
      }
    }

    // If the transform was part of a chain, re-connect it.
    //
    if (fromHop != null && toHop != null) {
      workflowHopDelegate.newHop(
          workflowMeta, new WorkflowHopMeta(fromHop.getFromAction(), toHop.getToAction()));
    }

    updateGui();
  }

  @GuiContextAction(
      id = "workflow-graph-action-10010-copy-notepad-to-clipboard",
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Custom,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.CopyAction.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.CopyAction.Tooltip",
      image = "ui/images/copy.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void copyActionToClipboard(HopGuiWorkflowActionContext context) {
    workflowClipboardDelegate.copySelected(
        workflowMeta, Arrays.asList(context.getActionMeta()), workflowMeta.getSelectedNotes());
  }

  public void newProps() {
    iconSize = hopGui.getProps().getIconSize();
    lineWidth = hopGui.getProps().getLineWidth();
  }

  @Override
  public String toString() {
    if (workflowMeta == null) {
      return HopGui.APP_NAME;
    } else {
      return workflowMeta.getName();
    }
  }

  public IEngineMeta getMeta() {
    return workflowMeta;
  }

  /**
   * @param workflowMeta the workflowMeta to set
   */
  public void setWorkflowMeta(WorkflowMeta workflowMeta) {
    this.workflowMeta = workflowMeta;
    if (workflowMeta != null) {
      workflowMeta.setInternalHopVariables(variables);
    }
  }

  @Override
  public boolean isUndoMeta(IUndo undoInterface) {
    return undoInterface == workflowMeta;
  }

  @Override
  public void markUndoPoint() {
    snapshotUndo.markUndoPoint();
  }

  @Override
  public byte[] captureUndoSnapshot() {
    return snapshotUndo.captureUndoSnapshot();
  }

  @Override
  public void commitDialogUndo(byte[] before) {
    snapshotUndo.commitDialogUndo(before);
  }

  @Override
  public void recordAfterChange(boolean nextAlso) {
    snapshotUndo.recordAfterChange(nextAlso);
  }

  @Override
  public void markPositionUndoPoint() {
    snapshotUndo.markPositionUndoPoint();
  }

  @Override
  public void resetPositionUndoMark() {
    snapshotUndo.resetPositionUndoMark();
  }

  @Override
  public void rememberSavedSnapshot() {
    snapshotUndo.rememberSavedSnapshot();
  }

  @Override
  public boolean canUndo() {
    return snapshotUndo.canUndo();
  }

  @Override
  public boolean canRedo() {
    return snapshotUndo.canRedo();
  }

  private void restoreAfterSnapshot() {
    workflowMeta.setInternalHopVariables(variables);
    clearSettings();
    snapshotUndo.resetPositionUndoMark();
    updateGui();
    redraw();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_UNDO_ID,
      // label = "Undo",
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.Undo.Tooltip",
      image = "ui/images/undo.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'z')
  @GuiOsxKeyboardShortcut(command = true, key = 'z')
  @Override
  public void undo() {
    snapshotUndo.undo();
    forceFocus();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_REDO_ID,
      // label = "Redo",
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.Redo.Tooltip",
      image = "ui/images/redo.svg")
  @GuiKeyboardShortcut(control = true, shift = true, key = 'z')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'z')
  @Override
  public void redo() {
    snapshotUndo.redo();
    forceFocus();
  }

  public boolean isRunning() {
    if (workflow == null) {
      return false;
    }
    if (workflow.isFinished()) {
      return false;
    }
    if (workflow.isStopped()) {
      return false;
    }
    if (workflow.isActive()) {
      return true;
    }
    return workflow.isInitialized();
  }

  /**
   * Update the representation, toolbar, menus and so on. This is needed after a file, context or
   * capabilities changes
   */
  @Override
  public void updateGui() {

    if (hopGui == null || toolBarWidgets == null || toolBar == null || toolBar.isDisposed()) {
      return;
    }

    hopDisplay()
        .asyncExec(
            () -> {
              // The checks above can go stale: this runnable also runs during Display.dispose().
              if (!isUiAlive()
                  || toolBarWidgets == null
                  || toolBar == null
                  || toolBar.isDisposed()) {
                return;
              }

              setZoomLabel();

              // Enable/disable the undo/redo toolbar buttons...
              //
              snapshotUndo.refreshLastSnapshot();
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_UNDO_ID, snapshotUndo.canUndo());
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_REDO_ID, snapshotUndo.canRedo());

              // Enable/disable the execution toolbar buttons
              //
              boolean running = isRunning() && !workflow.isStopped();
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_START, !running);
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_STOP, running);

              // Enable/disable the navigate to execution info button
              //
              boolean hasExecutionInfoLocations = false;
              try {
                IHopMetadataSerializer<ExecutionInfoLocation> serializer =
                    hopGui.getMetadataProvider().getSerializer(ExecutionInfoLocation.class);
                List<String> locationNames = serializer.listObjectNames();
                hasExecutionInfoLocations = !locationNames.isEmpty();
              } catch (Exception e) {
                // Ignore, button will be disabled
              }
              toolBarWidgets.enableToolbarItem(
                  TOOLBAR_ITEM_TO_EXECUTION_INFO, hasExecutionInfoLocations);

              hopGui.setUndoMenu(snapshotUndo.canUndo(), snapshotUndo.canRedo());
              hopGui.handleFileCapabilities(fileType, workflowMeta.hasChanged(), running, false);

              // Enable the align/distribute toolbar menus if one or more actions are selected.
              //
              super.enableSnapAlignDistributeMenuItems(
                  fileType, !workflowMeta.getSelectedActions().isEmpty());

              try {
                ExtensionPointHandler.callExtensionPoint(
                    LogChannel.UI,
                    variables,
                    HopGuiExtensionPoint.HopGuiWorkflowGraphUpdateGui.id,
                    this);
              } catch (Exception xe) {
                LogChannel.UI.logError(
                    "Error handling extension point 'HopGuiWorkflowGraphUpdateGui'", xe);
              }

              perspective.updateTabItem(this);
              perspective.updateTreeItem(this);

              HopGuiWorkflowGraph.super.redraw();
            });
  }

  public boolean canBeClosed() {
    return !workflowMeta.hasChanged();
  }

  public WorkflowMeta getManagedObject() {
    return workflowMeta;
  }

  /**
   * @deprecated Use method hasChanged()
   */
  @Deprecated(since = "2.10")
  public boolean hasContentChanged() {
    return workflowMeta.hasChanged();
  }

  public static int showChangedWarning(Shell shell, String name) {
    MessageBox mb = new MessageBox(shell, SWT.YES | SWT.NO | SWT.CANCEL | SWT.ICON_WARNING);
    mb.setMessage(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.PromptSave.Message", name));
    mb.setText(BaseMessages.getString(PKG, "WorkflowGraph.Dialog.PromptSave.Title"));
    return mb.open();
  }

  public boolean editProperties(
      WorkflowMeta workflowMeta, HopGui hopGui, boolean allowDirectoryChange) {
    if (workflowMeta == null) {
      return false;
    }

    Shell shell = hopGui.getActiveShell();
    if (shell == null) {
      shell = hopGui.getShell();
    }
    WorkflowDialog jd = new WorkflowDialog(shell, SWT.NONE, variables, workflowMeta);
    if (jd.open() != null) {
      // If we added properties, add them to the variables too, so that they appear in the
      // CTRL-SPACE variable completion.
      //
      hopGui.setParametersAsVariablesInUI(workflowMeta, variables);

      updateGui();
      return true;
    }
    return false;
  }

  @Override
  public synchronized void save() throws HopException {
    try {
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.WorkflowBeforeSave.id, workflowMeta);

      if (StringUtils.isEmpty(workflowMeta.getFilename())) {
        throw new HopException("No filename: please specify a filename for this workflow");
      }

      IHopMetadataProvider saveMetadataProvider = workflowMeta.getMetadataProvider();
      if (saveMetadataProvider == null) {
        saveMetadataProvider = hopGui.getMetadataProvider();
      }
      if (!ReferencedConnectionSaveValidator.confirmSave(
          hopShell(), workflowMeta, variables, saveMetadataProvider)) {
        return;
      }
      if (!fileGuard.confirmSave(hopShell(), workflowMeta.getFilename(), variables)) {
        return;
      }

      // Keep track of save
      //
      AuditManager.registerEvent(
          HopNamespace.getNamespace(), "file", workflowMeta.getFilename(), "save");

      boolean fileExist = HopVfs.fileExists(workflowMeta.getFilename());

      // Record who saved this workflow, when, and with which version of Hop
      //
      if (workflowMeta.needsModificationStamp(fileExist)) {
        workflowMeta.stampModified();
        workflowMeta.setModifiedHopVersion(Const.NVL(Const.getHopVersion(), ""));
      }

      String xml = workflowMeta.getXml(variables);
      OutputStream out = HopVfs.getOutputStream(workflowMeta.getFilename(), false);
      try {
        out.write(XmlHandler.getXmlHeader(Const.UTF_8).getBytes(StandardCharsets.UTF_8));
        out.write(xml.getBytes(StandardCharsets.UTF_8));
        workflowMeta.forgetHopsDroppedOnLoad();
        workflowMeta.clearChanged();
        rememberSavedSnapshot();
        updateGui();
      } finally {
        out.flush();
        out.close();

        ExtensionPointHandler.callExtensionPoint(
            log, variables, HopExtensionPoint.WorkflowAfterSave.id, workflowMeta);

        // If we create a new file, refresh the explorer perspective tree
        if (!fileExist) {
          perspective.refresh();
        }
      }
      fileGuard.remember(workflowMeta.getFilename(), variables);
    } catch (Exception e) {
      throw new HopException(
          "Error saving workflow to file '" + workflowMeta.getFilename() + "'", e);
    }
  }

  @Override
  public void saveAs(String filename) throws HopException {
    try {

      // Enforce file extension
      if (!filename.toLowerCase().endsWith(this.getFileType().getDefaultFileExtension())) {
        filename = filename + this.getFileType().getDefaultFileExtension();
      }

      // Normalize file name
      filename = HopVfs.normalize(filename);

      FileObject fileObject = HopVfs.getFileObject(filename);
      if (fileObject.exists()) {
        MessageBox box =
            new MessageBox(hopGui.getActiveShell(), SWT.YES | SWT.NO | SWT.ICON_QUESTION);
        box.setText("Overwrite?");
        box.setMessage("Are you sure you want to overwrite file '" + filename + "'?");
        int answer = box.open();
        if ((answer & SWT.YES) == 0) {
          return;
        }
      }

      workflowMeta.setFilename(filename);
      // Replacing what is in that file is what was asked for
      fileGuard.remember(filename, variables);
      save();
      hopGui.fileRefreshDelegate.register(filename, this);
    } catch (Exception e) {
      throw new HopException("Error validating file existence for '" + filename + "'", e);
    }
  }

  /** Add an extra view to the main composite SashForm */
  public void addExtraView() {
    addExtraView(sashForm);
  }

  /**
   * Build the execution-results tab folder inside the given parent. When {@code parent} is the
   * workflow's own {@link #sashForm} the panel is docked (with min/max, rotate and detach
   * controls); otherwise it is being hosted in a floating window (with a dock control instead). The
   * delegates always (re)build their tabs into the {@link #extraViewTabFolder} field, so switching
   * parents is a dispose-and-rebuild rather than an SWT reparent.
   *
   * @param parent the composite to host the tab folder (the sash when docked, a floating shell
   *     otherwise)
   */
  public void addExtraView(Composite parent) {
    boolean detached = parent != sashForm;

    extraViewTabFolder = new CTabFolder(parent, SWT.MULTI);
    PropsUi.setLook(extraViewTabFolder, Props.WIDGET_STYLE_TAB);

    // Layout the tab folder to fill its parent
    FormData fdTabFolder = new FormData();
    fdTabFolder.left = new FormAttachment(0, 0);
    fdTabFolder.right = new FormAttachment(100, 0);
    fdTabFolder.top = new FormAttachment(0, 0);
    fdTabFolder.bottom = new FormAttachment(100, 0);
    extraViewTabFolder.setLayoutData(fdTabFolder);

    // Double-click to maximize only makes sense while docked in the sash.
    if (!detached) {
      extraViewTabFolder.addMouseListener(
          new MouseAdapter() {

            @Override
            public void mouseDoubleClick(MouseEvent arg0) {
              if (sashForm.getMaximizedControl() == null) {
                sashForm.setMaximizedControl(extraViewTabFolder);
              } else {
                sashForm.setMaximizedControl(null);
              }
            }
          });
    }

    // Create toolbar for the panel controls in the upper right corner...
    ToolBar extraViewToolBar = WidgetUtils.createCenteredTopRightToolBar(extraViewTabFolder);

    if (detached) {
      ToolItem dockItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      dockItem.setImage(GuiResource.getInstance().getImageDockPanel());
      dockItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.DockButton.Tooltip"));
      dockItem.addListener(SWT.Selection, e -> dockExtraView());
    } else {
      minMaxItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      minMaxItem.setImage(GuiResource.getInstance().getImageMaximizePanel());
      minMaxItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.MaxButton.Tooltip"));
      minMaxItem.addListener(SWT.Selection, e -> minMaxExtraView());

      rotateItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      rotateItem.setImage(
          PropsUi.getInstance().isGraphExtraViewVerticalOrientation()
              ? GuiResource.getInstance().getImageRotateRight()
              : GuiResource.getInstance().getImageRotateLeft());
      rotateItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.RotateButton.Tooltip"));
      rotateItem.addListener(SWT.Selection, e -> rotateExtraView());

      ToolItem detachItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      detachItem.setImage(GuiResource.getInstance().getImageDetachPanel());
      detachItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.DetachButton.Tooltip"));
      detachItem.addListener(SWT.Selection, e -> detachExtraView());
    }

    ToolItem closeItem = new ToolItem(extraViewToolBar, SWT.PUSH);
    closeItem.setImage(GuiResource.getInstance().getImageClose());
    closeItem.setToolTipText(
        BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.CloseButton.Tooltip"));
    closeItem.addListener(SWT.Selection, e -> disposeExtraView());

    int height = extraViewToolBar.computeSize(SWT.DEFAULT, SWT.DEFAULT).y;
    extraViewTabFolder.setTabHeight(Math.max(height, extraViewTabFolder.getTabHeight()));

    if (!detached) {
      // Refresh layout of the docked sash
      sashForm.layout(true, true);
      sashForm.setWeights(new int[] {60, 40});
    }
  }

  /**
   * Detach the execution-results panel into a floating window that stays bound to this workflow.
   * The live log sniffer and metrics grid pull from the running workflow (log channel id / engine
   * metrics), not from their parent widget, so the feed keeps working after the move. Implemented
   * as dispose-and-rebuild to avoid the reparenting fragility of {@code Control.setParent()}.
   */
  public void detachExtraView() {
    if (extraViewShell != null || extraViewTabFolder == null || extraViewTabFolder.isDisposed()) {
      return;
    }
    String selection = selectedExtraViewTab();

    // Tear down the docked folder without flipping the "show results" toolbar state.
    extraViewTabFolder.dispose();
    extraViewTabFolder = null;
    sashForm.setWeights(100);
    sashForm.layout();

    extraViewShell = new Shell(getShell(), SWT.SHELL_TRIM);
    extraViewShell.setText(
        BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.Window.Title", getName()));
    extraViewShell.setImage(GuiResource.getInstance().getImageWorkflow());
    extraViewShell.setLayout(new FormLayout());

    addExtraView(extraViewShell);
    addAllTabs();
    selectExtraViewTab(selection);

    // The window's close box re-docks the panel rather than destroying it.
    extraViewShell.addListener(
        SWT.Close,
        e -> {
          e.doit = false;
          dockExtraView();
        });

    extraViewShell.setSize(900, 400);
    extraViewShell.setLocation(getShell().getLocation().x + 60, getShell().getLocation().y + 60);
    extraViewShell.open();
  }

  /** Re-dock the floating execution-results panel back into the workflow's sash. */
  public void dockExtraView() {
    if (extraViewShell == null) {
      return;
    }
    String selection = extraViewTabFolder == null ? null : selectedExtraViewTab();

    if (extraViewTabFolder != null && !extraViewTabFolder.isDisposed()) {
      extraViewTabFolder.dispose();
    }
    extraViewTabFolder = null;

    Shell shell = extraViewShell;
    extraViewShell = null;
    if (!shell.isDisposed()) {
      shell.dispose();
    }

    addExtraView(sashForm);
    addAllTabs();
    selectExtraViewTab(selection);
  }

  /** The title of the selected execution-results tab, or null when none is selected. */
  private String selectedExtraViewTab() {
    CTabItem item = extraViewTabFolder.getSelection();
    return item == null ? null : item.getText();
  }

  /**
   * Select the tab with this title. Found by title, not by position: detaching rebuilds every tab,
   * so a panel which only showed Problems opened on Logging instead.
   */
  private void selectExtraViewTab(String title) {
    if (extraViewTabFolder == null
        || extraViewTabFolder.isDisposed()
        || extraViewTabFolder.getItemCount() == 0) {
      return;
    }
    for (CTabItem item : extraViewTabFolder.getItems()) {
      if (item.getText().equals(title)) {
        extraViewTabFolder.setSelection(item);
        return;
      }
    }
    if (extraViewTabFolder.getSelectionIndex() < 0) {
      extraViewTabFolder.setSelection(0);
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CHECK,
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Tooltip.VerifyWorkflow",
      image = "ui/images/check.svg",
      separator = true)
  @GuiKeyboardShortcut(key = SWT.F7)
  @GuiOsxKeyboardShortcut(key = SWT.F7)
  public void checkWorkflow() {
    // Show the results views
    //
    addAllTabs();

    workflowCheckDelegate.checkWorkflow();
  }

  /** If the extra tab view at the bottom is empty, we close it. */
  public void checkEmptyExtraView() {
    if (extraViewTabFolder != null && extraViewTabFolder.getItemCount() == 0) {
      disposeExtraView();
    }
  }

  private void rotateExtraView() {
    // Toggle orientation
    boolean orientation = !PropsUi.getInstance().isGraphExtraViewVerticalOrientation();
    PropsUi.getInstance().setGraphExtraViewVerticalOrientation(orientation);

    if (orientation) {
      sashForm.setOrientation(SWT.VERTICAL);
      rotateItem.setImage(GuiResource.getInstance().getImageRotateRight());
    } else {
      sashForm.setOrientation(SWT.HORIZONTAL);
      rotateItem.setImage(GuiResource.getInstance().getImageRotateLeft());
    }
  }

  private void disposeExtraView() {
    if (extraViewTabFolder == null) {
      return;
    }

    extraViewTabFolder.dispose();
    extraViewTabFolder = null;

    // If the panel was floating, close its window too.
    if (extraViewShell != null && !extraViewShell.isDisposed()) {
      Shell shell = extraViewShell;
      extraViewShell = null;
      shell.dispose();
    }

    sashForm.layout();
    sashForm.setWeights(100);

    toolBarWidgets.setToolbarItemToolTip(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS,
        TranslateUtil.translate(
            "i18n:org.apache.hop.ui.hopgui:HopGui.Tooltip.ShowExecutionResults", PKG));
    toolBarWidgets.setToolbarItemImage(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS, "ui/images/show-results.svg");
    hopGui.refreshSidebarToolbarButtonStates();
  }

  private void minMaxExtraView() {
    // What is the state?
    //
    boolean maximized = sashForm.getMaximizedControl() != null;
    if (maximized) {
      // Restore
      sashForm.setMaximizedControl(null);
      minMaxItem.setImage(GuiResource.getInstance().getImageMaximizePanel());
      minMaxItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.MaxButton.Tooltip"));
    } else {
      // Maximize
      sashForm.setMaximizedControl(extraViewTabFolder);
      minMaxItem.setImage(GuiResource.getInstance().getImageMinimizePanel());
      minMaxItem.setToolTipText(
          BaseMessages.getString(PKG, "WorkflowGraph.ExecutionResultsPanel.MinButton.Tooltip"));
    }
  }

  public boolean isExecutionResultsPaneVisible() {
    return extraViewTabFolder != null && !extraViewTabFolder.isDisposed();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS,
      // label = "HopGui.Menu.ShowExecutionResults",
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Tooltip.ShowExecutionResults",
      image = "ui/images/show-results.svg",
      separator = true)
  public void showExecutionResults() {
    if (isExecutionResultsPaneVisible()) {
      disposeExtraView();
    } else {
      addAllTabs();
    }
  }

  public void addAllTabs() {

    workflowLogDelegate.addWorkflowLog();
    workflowGridDelegate.addWorkflowGrid();
    workflowCheckDelegate.addWorkflowCheck();
    addPluginTabs();
    if (extraViewTabFolder.getSelectionIndex() == -1) {
      extraViewTabFolder.setSelection(0);
    }

    toolBarWidgets.setToolbarItemToolTip(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS,
        TranslateUtil.translate(
            "i18n:org.apache.hop.ui.hopgui:HopGui.Tooltip.HideExecutionResults", PKG));
    toolBarWidgets.setToolbarItemImage(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS, "ui/images/hide-results.svg");
    hopGui.refreshSidebarToolbarButtonStates();
  }

  private static final String EXTRA_TAB_ID = "EXTRA_TAB_ID";

  private void addPluginTabs() {
    List<GuiTabItem> tabsList = GuiRegistry.getInstance().getGuiTabsMap().get(WORKFLOW_GRAPH_TABS);
    if (tabsList != null) {
      tabsList.sort(Comparator.comparing(GuiTabItem::getId));
      for (GuiTabItem tabItem : tabsList) {

        // Check if tab already exists
        if (checkTabExist(tabItem)) {
          continue;
        }

        // Create the tab
        try {
          Class<?> pluginTabClass = tabItem.getMethod().getDeclaringClass();
          Constructor<?> constructor =
              pluginTabClass.getConstructor(HopGui.class, HopGuiWorkflowGraph.class);
          Object object = constructor.newInstance(hopGui, this);
          CTabItem tab = (CTabItem) tabItem.getMethod().invoke(object, extraViewTabFolder);
          // Some plugins may return `null`, for example, if a feature is not enabled.
          if (tab != null) {
            tab.setData(EXTRA_TAB_ID, tabItem.getId());
          }
        } catch (Exception e) {
          new ErrorDialog(
              getShell(),
              CONST_ERROR,
              "Hop was unable to invoke @GuiTab method "
                  + tabItem.getMethod().getName()
                  + " with the parent composite as argument",
              e);
        }
      }
      extraViewTabFolder.layout();
    }
  }

  private boolean checkTabExist(GuiTabItem guiTabItem) {
    if (extraViewTabFolder != null) {
      for (CTabItem item : this.extraViewTabFolder.getItems()) {
        if (guiTabItem.getId().equals(item.getData(EXTRA_TAB_ID))) {
          return true;
        }
      }
    }
    return false;
  }

  @Override
  public void close() {
    perspective.remove(this);
  }

  @Override
  public boolean isCloseable() {
    try {
      // If we're in the middle of a closeAllFiles operation, skip the dialog
      // (it was already shown in saveGuardAllFiles)
      if (hopGui.fileDelegate.isClosing()) {
        return true;
      }

      // Check if the file is saved. If not, ask for it to be stopped before closing.
      // Only show for top-level runs; sub-workflows are managed by their parent.
      //
      if (workflow != null
          && workflow.isActive()
          && workflow.getParentPipeline() == null
          && workflow.getParentWorkflow() == null) {
        MessageBox messageDialog =
            new MessageBox(hopShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO | SWT.CANCEL);
        messageDialog.setText(
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.RunningFile.Dialog.Header"));
        messageDialog.setMessage(
            BaseMessages.getString(
                PKG, "HopGuiWorkflowGraph.RunningFile.Dialog.Message", buildTabName()));
        int answer = messageDialog.open();
        // The NO answer means: ignore the state of the workflow and just let it run in the
        // background
        // It can be seen in the execution information perspective if a location was set up.
        //
        if ((answer & SWT.YES) != 0) {
          // Stop the execution and close if the file hasn't been changed
          workflow.stopExecution();
        } else if ((answer & SWT.CANCEL) != 0) {
          return false;
        }
      }
      // Check if the file is saved. If not, ask for it to be saved.
      //
      if (workflowMeta.hasChanged()) {
        MessageBox messageDialog =
            new MessageBox(hopShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO | SWT.CANCEL);
        messageDialog.setText(
            BaseMessages.getString(PKG, "HopGuiWorkflowGraph.SaveFile.Dialog.Header"));
        messageDialog.setMessage(
            BaseMessages.getString(
                PKG, "HopGuiWorkflowGraph.SaveFile.Dialog.Message", buildTabName()));
        int answer = messageDialog.open();
        if ((answer & SWT.YES) != 0) {
          if (StringUtils.isEmpty(this.getFilename())) {
            // Ask for the filename
            //
            String filename =
                BaseDialog.presentFileDialog(
                    true,
                    hopGui.getShell(),
                    fileType.getFilterExtensions(),
                    fileType.getFilterNames(),
                    true);
            if (filename == null) {
              return false;
            }

            filename = hopGui.getVariables().resolve(filename);
            saveAs(filename);
          } else {
            save();
          }
          // Not when the save was called off after all
          return !workflowMeta.hasChanged();
        }
        // User doesn't want to save but close
        return (answer & SWT.NO) != 0;
      } else {
        return true;
      }
    } catch (Exception e) {
      new ErrorDialog(hopShell(), CONST_ERROR, "Error preparing file close", e);
    }
    return false;
  }

  public String buildTabName() throws HopException {
    String tabName = null;
    String realFilename = variables.resolve(workflowMeta.getFilename());
    if (StringUtils.isEmpty(realFilename)) {
      tabName = workflowMeta.getName();
    } else {
      try {
        FileObject fileObject = HopVfs.getFileObject(workflowMeta.getFilename());
        FileName fileName = fileObject.getName();
        tabName = fileName.getBaseName();
      } catch (Exception e) {
        throw new HopException(
            "Unable to get information from file name '" + workflowMeta.getFilename() + "'", e);
      }
    }
    return tabName;
  }

  public synchronized void start(WorkflowExecutionConfiguration executionConfiguration)
      throws HopException {

    // If filename set & not changed ?
    //
    if (handleWorkflowMetaChanges(workflowMeta)) {

      // If the workflow is not running, start the workflow...
      //
      if (!isRunning()) {
        try {

          // Make sure we clear the log before executing again...
          //
          if (executionConfiguration.isClearingLog()) {
            workflowLogDelegate.clearLog();
          }

          // Also make sure to clear the old log actions in the central log
          // store & registry
          //
          if (workflow != null) {
            DrillDownGuiPlugin.cleanupOnRunStart(hopGui.getId());
            HopLogStore.discardLines(workflow.getLogChannelId(), true);
          }

          WorkflowMeta runWorkflowMeta;

          runWorkflowMeta =
              new WorkflowMeta(
                  variables, workflowMeta.getFilename(), workflowMeta.getMetadataProvider());

          String hopGuiObjectId = UUID.randomUUID().toString();
          SimpleLoggingObject hopGuiLoggingObject =
              new SimpleLoggingObject("HOPGUI", LoggingObjectType.HOP_GUI, null);
          hopGuiLoggingObject.setContainerObjectId(hopGuiObjectId);
          hopGuiLoggingObject.setLogLevel(executionConfiguration.getLogLevel());
          hopGuiLoggingObject.setLogChannelId(
              LoggingRegistry.getInstance().registerLoggingSource(hopGuiLoggingObject, true));
          final var owner = HopLifecycle.executionOwner(hopGui.getLog());
          if (owner != null) {
            HopLifecycle.bindOwner(hopGuiLoggingObject, owner);
          }

          // Set the start transform name
          //
          if (executionConfiguration.getStartActionName() != null) {
            workflowMeta.setStartActionName(executionConfiguration.getStartActionName());
          }

          // Set the run options
          //
          workflowMeta.setClearingLog(executionConfiguration.isClearingLog());

          // Allow plugins to change the workflow metadata
          //
          ExtensionPointHandler.callExtensionPoint(
              log, variables, HopExtensionPoint.HopGuiWorkflowMetaExecutionStart.id, workflowMeta);

          setWorkflow(
              WorkflowEngineFactory.createWorkflowEngine(
                  variables,
                  variables.resolve(executionConfiguration.getRunConfiguration()),
                  hopGui.getMetadataProvider(),
                  runWorkflowMeta,
                  hopGuiLoggingObject));

          workflow.setLogLevel(executionConfiguration.getLogLevel());
          workflow.setGatheringMetrics(executionConfiguration.isGatheringMetrics());

          // Set the variables that where specified...
          //
          for (String varName : executionConfiguration.getVariablesMap().keySet()) {
            String varValue = executionConfiguration.getVariablesMap().get(varName);
            if (StringUtils.isNotEmpty(varValue)) {
              workflow.setVariable(varName, varValue);
            }
          }

          // Set and activate the parameters...
          //
          for (String paramName : executionConfiguration.getParametersMap().keySet()) {
            String paramValue = executionConfiguration.getParametersMap().get(paramName);
            workflow.setParameterValue(paramName, paramValue);
          }
          workflow.activateParameters(workflow);

          // Pass specific extension points...
          //
          workflow.getExtensionDataMap().putAll(executionConfiguration.getExtensionOptions());
          DrillDownGuiPlugin.bindToHopGui(workflow, hopGui.getId());

          // Add action listeners
          //
          workflow.addActionListener(createRefreshActionListener());

          // If there is an alternative start action, pass it to the workflow
          //
          if (!Utils.isEmpty(executionConfiguration.getStartActionName())) {
            ActionMeta startActionMeta =
                runWorkflowMeta.findAction(executionConfiguration.getStartActionName());
            workflow.setStartActionMeta(startActionMeta);
          }

          // Set the named parameters
          Map<String, String> paramMap = executionConfiguration.getParametersMap();
          Set<String> keys = paramMap.keySet();
          for (String key : keys) {
            workflow.setParameterValue(key, Const.NVL(paramMap.get(key), ""));
          }
          workflow.activateParameters(workflow);

          try {
            ExtensionPointHandler.callExtensionPoint(
                LogChannel.UI, variables, HopExtensionPoint.HopGuiWorkflowBeforeStart.id, workflow);
          } catch (HopException e) {
            LogChannel.UI.logError(e.getMessage(), workflowMeta.getFilename());
            return;
          }

          log.logBasic(BaseMessages.getString(PKG, "WorkflowLog.Log.StartingWorkflow"));

          // Listeners before the thread and the timer. A workflow that finishes in between would
          // otherwise leave the redraw timer running.
          //
          workflow.addExecutionFinishedListener(this::onWorkflowFinished);
          workflow.addExecutionStoppedListener(this::onWorkflowStopped);

          workflowThread = new Thread(() -> workflow.startExecution());
          workflowThread.start();

          // Link to the new workflow tracker
          workflowGridDelegate.setWorkflowTracker(workflow.getWorkflowTracker());

          startRedrawTimer();

          updateGui();
          // Show the execution results views
          //
          addAllTabs();
        } catch (HopException e) {
          new ErrorDialog(
              hopShell(),
              BaseMessages.getString(PKG, "WorkflowLog.Dialog.CanNotOpenWorkflow.Title"),
              BaseMessages.getString(PKG, "WorkflowLog.Dialog.CanNotOpenWorkflow.Message"),
              e);
          setWorkflow(null);
        }
      } else {
        MessageBox m = new MessageBox(hopShell(), SWT.OK | SWT.ICON_WARNING);
        m.setText(BaseMessages.getString(PKG, "WorkflowLog.Dialog.WorkflowIsAlreadyRunning.Title"));
        m.setMessage(
            BaseMessages.getString(PKG, "WorkflowLog.Dialog.WorkflowIsAlreadyRunning.Message"));
        m.open();
      }
    } else {
      showSaveFileMessage();
    }
  }

  public void showSaveFileMessage() {
    MessageBox m = new MessageBox(hopShell(), SWT.OK | SWT.ICON_WARNING);
    m.setText(BaseMessages.getString(PKG, "WorkflowLog.Dialog.WorkflowHasChangedSave.Title"));
    m.setMessage(BaseMessages.getString(PKG, "WorkflowLog.Dialog.WorkflowHasChangedSave.Message"));
    m.open();
  }

  private IActionListener createRefreshActionListener() {
    return new IActionListener<>() {

      @Override
      public void beforeExecution(
          IWorkflowEngine<WorkflowMeta> workflow, ActionMeta actionCopy, IAction action) {
        asyncRedraw();
      }

      @Override
      public void afterExecution(
          IWorkflowEngine<WorkflowMeta> workflow,
          ActionMeta actionCopy,
          IAction action,
          Result result) {
        asyncRedraw();
      }
    };
  }

  /** This gets called at the very end, when everything is done. */
  protected void workflowFinished() {
    onWorkflowFinished(workflow);
  }

  private void onWorkflowFinished(IWorkflowEngine<WorkflowMeta> finished) {
    if (!executionGuiSession.isCurrentEngine(finished)) {
      return;
    }
    if (finished.isInitialized() && finished.isFinished()) {
      log.logBasic(
          BaseMessages.getString(PKG, "WorkflowLog.Log.WorkflowHasEnded", workflowMeta.getName()));
    }
    updateGui();
    executionGuiSession.stopIfCurrent(finished, this::stopRedrawTimer);
  }

  protected void workflowStopped() {
    onWorkflowStopped(workflow);
  }

  private void onWorkflowStopped(IWorkflowEngine<WorkflowMeta> stopped) {
    if (!executionGuiSession.isCurrentEngine(stopped)) {
      return;
    }
    if (stopped.isInitialized() && stopped.isStopped()) {
      log.logBasic(
          BaseMessages.getString(
              PKG, "WorkflowLog.Log.ProcessingOfWorkflowStopped", workflowMeta.getName()));
    }
    updateGui();
    executionGuiSession.stopIfCurrent(stopped, this::stopRedrawTimer);
  }

  @Override
  public IHasLogChannel getLogChannelProvider() {
    return () -> getWorkflow() != null ? getWorkflow().getLogChannel() : LogChannel.GENERAL;
  }

  public void addUndoPosition(Object[] obj, int[] pos, Point[] prev, Point[] curr) {
    addUndoPosition(obj, pos, prev, curr, false);
  }

  public void addUndoPosition(
      Object[] obj, int[] pos, Point[] prev, Point[] curr, boolean nextAlso) {
    recordAfterChange(nextAlso);
    hopGui.setUndoMenu(canUndo(), canRedo());
  }

  /**
   * Handle if workflow filename is set and changed saved
   *
   * <p>Prompt auto save feature...
   *
   * @param workflowMeta
   * @return true if workflow meta has name and if changed is saved
   * @throws HopException
   */
  public boolean handleWorkflowMetaChanges(WorkflowMeta workflowMeta) throws HopException {
    if (workflowMeta.hasChanged()) {
      if (StringUtils.isNotEmpty(workflowMeta.getFilename()) && hopGui.getProps().getAutoSave()) {
        if (log.isDetailed()) {
          log.logDetailed(BaseMessages.getString(PKG, "WorkflowLog.Log.AutoSaveFileBeforeRunning"));
        }
        save();
      } else {
        MessageDialogWithToggle md =
            new MessageDialogWithToggle(
                hopShell(),
                BaseMessages.getString(PKG, "WorkflowLog.Dialog.SaveChangedFile.Title"),
                BaseMessages.getString(PKG, "WorkflowLog.Dialog.SaveChangedFile.Message")
                    + Const.CR
                    + BaseMessages.getString(PKG, "WorkflowLog.Dialog.SaveChangedFile.Message2")
                    + Const.CR,
                SWT.ICON_QUESTION,
                new String[] {
                  BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_YES),
                  BaseMessages.getString(PKG, CONST_SYSTEM_BUTTON_NO)
                },
                BaseMessages.getString(PKG, "WorkflowLog.Dialog.SaveChangedFile.Toggle"),
                hopGui.getProps().getAutoSave());
        int answer = md.open();

        if (answer == 0) { // Yes button
          String filename = workflowMeta.getFilename();
          if (StringUtils.isEmpty(filename)) {
            // Ask for the filename: saveAs
            //
            filename =
                BaseDialog.presentFileDialog(
                    true,
                    hopGui.getShell(),
                    fileType.getFilterExtensions(),
                    fileType.getFilterNames(),
                    true);
            if (filename != null) {
              filename = hopGui.getVariables().resolve(filename);
              saveAs(filename);
            }
          } else {
            save();
          }
        }
        hopGui.getProps().setAutoSave(md.getToggleState());
      }
    }

    return StringUtils.isNotEmpty(workflowMeta.getFilename()) && !workflowMeta.hasChanged();
  }

  private ActionMeta lastChained = null;

  public void addActionToChain(String typeDesc, boolean shift) {

    // Is the lastChained action still valid?
    //
    if (lastChained != null && workflowMeta.findAction(lastChained.getName()) == null) {
      lastChained = null;
    }

    // If there is exactly one selected transform, pick that one as last chained.
    //
    List<ActionMeta> sel = workflowMeta.getSelectedActions();
    if (sel.size() == 1) {
      lastChained = sel.get(0);
    }

    // Where do we add this?

    Point p = null;
    if (lastChained == null) {
      p = workflowMeta.getMaximum();
      p.x -= 100;
    } else {
      p = new Point(lastChained.getLocation().x, lastChained.getLocation().y);
    }

    p.x += 200;

    // Which is the new action?

    ActionMeta newEntry = workflowActionDelegate.newAction(workflowMeta, null, typeDesc, false, p);
    if (newEntry == null) {
      return;
    }
    newEntry.setLocation(p.x, p.y);

    if (lastChained != null) {
      workflowHopDelegate.newHop(workflowMeta, lastChained, newEntry);
    }

    lastChained = newEntry;
    updateGui();

    if (shift) {
      editAction(newEntry);
    }

    workflowMeta.unselectAll();
    newEntry.setSelected(true);
    updateGui();
  }

  @GuiKeyboardShortcut(key = 'z')
  @GuiOsxKeyboardShortcut(key = 'z')
  public void openReferencedObject() {
    if (lastMove != null) {

      // Hide the tooltip!
      hideToolTips();

      // Find the transform
      ActionMeta action = workflowMeta.getAction(lastMove.x, lastMove.y, iconSize);
      if (action != null) {
        // Open referenced object...
        //
        IAction iAction = action.getAction();
        String[] objectDescriptions = iAction.getReferencedObjectDescriptions();
        if (objectDescriptions == null || objectDescriptions.length == 0) {
          return;
        }
        // Only one reference?: open immediately
        //
        if (objectDescriptions.length == 1) {
          HopGuiWorkflowActionContext.openReferencedObject(
              workflowMeta, variables, iAction, objectDescriptions[0], 0);
        } else {
          // Show Selection dialog...
          //
          EnterSelectionDialog dialog =
              new EnterSelectionDialog(
                  getShell(),
                  objectDescriptions,
                  BaseMessages.getString(
                      PKG, "HopGuiWorkflowGraph.OpenReferencedObject.Selection.Title"),
                  BaseMessages.getString(
                      PKG, "HopGuiWorkflowGraph.OpenReferencedObject.Selection.Message"));
          String answer = dialog.open(0);
          if (answer != null) {
            int index = dialog.getSelectionNr();
            HopGuiWorkflowActionContext.openReferencedObject(
                workflowMeta, variables, iAction, answer, index);
          }
        }
      }
    }
  }

  /**
   * Hover the icon and press {@code x}: open the running child execution. Same action as the "Open
   * execution" context menu and as Alt-click while a run is active.
   */
  @GuiKeyboardShortcut(key = 'x')
  @GuiOsxKeyboardShortcut(key = 'x')
  public void openExecution() {
    if (lastMove == null) {
      return;
    }
    hideToolTips();
    openExecution(workflowMeta.getAction(lastMove.x, lastMove.y, iconSize));
  }

  private void openExecution(ActionMeta actionMeta) {
    if (actionMeta == null
        || actionMeta.getAction() == null
        || !actionMeta.getAction().supportsDrillDown()) {
      return;
    }
    Point click = lastMove != null ? lastMove : new Point(0, 0);
    new DrillDownGuiPlugin()
        .openActionExecution(
            new HopGuiWorkflowActionContext(workflowMeta, actionMeta, this, click));
  }

  @Override
  public Object getSubject() {
    return workflowMeta;
  }

  @Override
  public ILogChannel getLogChannel() {
    return log;
  }

  // TODO
  public void editAction(WorkflowMeta workflowMeta, ActionMeta actionCopy) {
    // Do nothing
  }

  @Override
  public String getName() {
    return workflowMeta.getName();
  }

  @Override
  public void setName(String name) {
    workflowMeta.setName(name);
  }

  @Override
  public String getFilename() {
    return workflowMeta.getFilename();
  }

  @Override
  public void setFilename(String filename) {
    workflowMeta.setFilename(filename);
  }

  /**
   * Gets id
   *
   * @return value of id
   */
  @Override
  public String getId() {
    return id;
  }

  /**
   * Gets fileType
   *
   * @return value of fileType
   */
  @Override
  public HopWorkflowFileType<WorkflowMeta> getFileType() {
    return fileType;
  }

  @Override
  public List<IGuiContextHandler> getContextHandlers() {
    return new ArrayList<>();
  }

  @GuiContextAction(
      id = "workflow-graph-navigate-to-execution-info",
      parentId = HopGuiWorkflowContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiWorkflowGraph.ContextualAction.NavigateToExecutionInfo.Text",
      tooltip = "i18n::HopGuiWorkflowGraph.ContextualAction.NavigateToExecutionInfo.Tooltip",
      image = "ui/images/execution.svg",
      category = "i18n::HopGuiWorkflowGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void navigateToExecutionInfo(HopGuiWorkflowContext context) {
    navigateToExecutionInfo();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_TO_EXECUTION_INFO,
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.ToExecutionInfo",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/execution.svg")
  public void navigateToExecutionInfo() {
    try {
      // Is there an active IWorkflow?
      //
      ExecutionPerspective executionPerspective = HopGui.getExecutionPerspective();

      if (workflow != null) {
        IExecutionViewer viewer =
            executionPerspective.findViewer(workflow.getLogChannelId(), workflowMeta.getName());
        if (viewer != null) {
          executionPerspective.setActiveViewer(viewer);
          executionPerspective.activate();
          return;
        } else {
          // We know the location, look it up
          //
          executionPerspective.refresh();

          // Get the location
          String locationName =
              variables.resolve(
                  workflow.getWorkflowRunConfiguration().getExecutionInfoLocationName());
          if (StringUtils.isNotEmpty(locationName)) {
            ExecutionInfoLocation location = executionPerspective.lookupLocation(locationName);
            if (location != null) {
              IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();
              Execution execution = iLocation.getExecution(workflow.getLogChannelId());
              if (execution != null) {
                ExecutionState executionState = iLocation.getExecutionState(execution.getId());
                executionPerspective.createExecutionViewer(locationName, execution, executionState);
                executionPerspective.activate();
                return;
              }
            }
          }
        }
      }

      MultiMetadataProvider metadataProvider = hopGui.getMetadataProvider();

      // As a fallback, try to open the last execution info for this workflow
      //
      IHopMetadataSerializer<ExecutionInfoLocation> serializer =
          metadataProvider.getSerializer(ExecutionInfoLocation.class);
      List<String> locationNames = serializer.listObjectNames();
      if (locationNames.isEmpty()) {
        return;
      }
      String locationName;
      if (locationNames.size() == 1) {
        // No need to ask which location, just pick this one
        locationName = locationNames.get(0);
      } else {
        EnterSelectionDialog dialog =
            new EnterSelectionDialog(
                getShell(),
                locationNames.toArray(new String[0]),
                "Select location",
                "Select the execution information location to query");
        locationName = dialog.open();
        if (locationName == null) {
          return;
        }
      }

      // This activates the perspective, refreshes elements.
      //
      executionPerspective.activate();

      // The refresh means the location is available over there now.
      //
      executionPerspective.createLastExecutionView(
          locationName, ExecutionType.Workflow, workflowMeta.getName());

    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          CONST_ERROR,
          "Error navigating to the latest execution information for this workflow",
          e);
    }
  }

  @Override
  public void reload() {
    try {
      fileGuard.remember(getFilename(), variables);
      workflowMeta.loadXml(hopGui.getVariables(), getFilename(), hopGui.getMetadataProvider());
    } catch (HopXmlException e) {
      LogChannel.GENERAL.logError("Error reloading workflow xml file", e);
    }
    redraw();
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_WORKFLOW_GRAPH_ACTION_VIEW_EXECUTION_INFO,
      parentId = HopGuiWorkflowActionContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiWorkflowGraph.ActionAction.ViewExecutionInfo.Name",
      tooltip = "i18n::HopGuiWorkflowGraph.ActionAction.ViewExecutionInfo.Tooltip",
      image = "ui/images/execution.svg",
      category = "Basic",
      categoryOrder = "1")
  public void viewActionExecutionInfo(HopGuiWorkflowActionContext context) {
    try {
      if (workflow == null) {
        return;
      }
      WorkflowRunConfiguration runConfiguration = workflow.getWorkflowRunConfiguration();
      String locationName = variables.resolve(runConfiguration.getExecutionInfoLocationName());
      if (StringUtils.isEmpty(locationName)) {
        return;
      }

      ExecutionPerspective executionPerspective = HopGui.getExecutionPerspective();
      executionPerspective.refresh();

      ExecutionInfoLocation location = executionPerspective.getLocationMap().get(locationName);
      if (location == null) {
        throw new HopException(
            "Unable to find execution information location '"
                + locationName
                + "' in the execution information perspective");
      }
      IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();

      ActionMeta actionMeta = context.getActionMeta();
      WorkflowTracker<WorkflowMeta> workflowTracker = workflow.getWorkflowTracker();
      WorkflowTracker<WorkflowMeta> actionTracker = workflowTracker.findWorkflowTracker(actionMeta);
      if (actionTracker == null) {
        throw new HopException(
            "Unable to find the execution information for action '"
                + actionMeta
                + "'. "
                + "Has it been executed yet?");
      }
      ActionResult actionResult = actionTracker.getActionResult();
      if (actionResult == null) {
        throw new HopException("There is no action result yet for action '" + actionMeta + "'.");
      }
      String actionId = actionResult.getLogChannelId();

      List<Execution> executions = iLocation.findExecutions(actionId);
      if (!executions.isEmpty()) {
        Execution execution = executions.get(0);
        ExecutionState executionState = iLocation.getExecutionState(execution.getId());
        executionPerspective.createExecutionViewer(locationName, execution, executionState);
        executionPerspective.activate();
      }
    } catch (Exception e) {
      new ErrorDialog(getShell(), CONST_ERROR, "Error looking up execution information", e);
    }
  }

  @GuiContextActionFilter(parentId = HopGuiWorkflowActionContext.CONTEXT_ID)
  public boolean filterWorkflowAction(String contextActionId, HopGuiWorkflowActionContext context) {
    ActionMeta actionMeta = context.getActionMeta();

    if (contextActionId.equals(ACTION_ID_WORKFLOW_GRAPH_ACTION_VIEW_EXECUTION_INFO)) {
      if (workflow == null) {
        return false;
      }
      WorkflowRunConfiguration runConfiguration = workflow.getWorkflowRunConfiguration();
      String locationName = variables.resolve(runConfiguration.getExecutionInfoLocationName());
      if (StringUtils.isEmpty(locationName)) {
        return false;
      }

      WorkflowTracker<WorkflowMeta> workflowTracker = workflow.getWorkflowTracker();
      WorkflowTracker<WorkflowMeta> actionTracker = workflowTracker.findWorkflowTracker(actionMeta);
      if (actionTracker == null) {
        // Not executed yet, not started.
        return false;
      }
      ActionResult actionResult = actionTracker.getActionResult();
      // No execution information available yet (not started)
      return actionResult != null;
    }
    return true;
  }

  /**
   * Attach to an already-running workflow engine to display its execution state. This sets up all
   * the necessary GUI components and listeners to monitor the workflow.
   *
   * @param runningWorkflow The workflow engine instance that is already executing
   */
  public void attachToRunningWorkflow(IWorkflowEngine<WorkflowMeta> runningWorkflow) {
    if (runningWorkflow == null) {
      return;
    }

    // Set the workflow instance
    this.setWorkflow(runningWorkflow);

    // Add all the execution result tabs (logging, metrics, etc.)
    addAllTabs();

    // Force refresh of the log browser to use the new workflow's log channel
    // This ensures logs are filtered correctly for this specific workflow
    if (workflowLogDelegate != null && workflowLogDelegate.getLogBrowser() != null) {
      workflowLogDelegate.getLogBrowser().resetLogChannels();
    }

    // Set the workflow tracker for the metrics/grid tab
    if (workflowGridDelegate != null && workflow != null && workflow.getWorkflowTracker() != null) {
      workflowGridDelegate.setWorkflowTracker(workflow.getWorkflowTracker());
    }

    // Check if workflow is still running or already finished
    boolean isRunning = runningWorkflow.isActive() || runningWorkflow.isInitialized();
    boolean isFinished = runningWorkflow.isFinished();

    if (isRunning) {
      // Add listeners for when the workflow finishes (only if still running)
      workflow.addExecutionFinishedListener(this::onWorkflowFinished);

      workflow.addExecutionStoppedListener(this::onWorkflowStopped);

      // Start the redraw timer to continuously update the GUI
      startRedrawTimer();
    } else if (isFinished) {
      // Workflow already finished, just show final state
      workflowFinished();
    }

    // Trigger an immediate update
    updateGui();
    redraw();
  }

  private void startRedrawTimer() {
    ExecutionGuiSession.Snapshot snapshot = executionGuiSession.current();
    if (!(snapshot.engine() instanceof IWorkflowEngine<?> engine)) {
      return;
    }
    executionGuiSession.scheduleWhileCurrent(
        snapshot,
        "WorkflowGraph auto refresh: " + engine.getWorkflowName(),
        ConstUi.INTERVAL_MS_PIPELINE_CANVAS_REFRESH,
        () -> !engine.isFinished(),
        timer -> {
          ExecutorUtil.cleanup(redrawTimer);
          redrawTimer = timer;
        },
        () -> {
          if (hopDisplay().isDisposed()) {
            return;
          }
          hopDisplay()
              .asyncExec(
                  () -> {
                    if (!executionGuiSession.isCurrent(engine, snapshot.generation())) {
                      return;
                    }
                    if (!HopGuiWorkflowGraph.this.canvas.isDisposed()
                        && perspective.isActive()
                        && HopGuiWorkflowGraph.this.isVisible()) {
                      updateGui();
                    }
                  });
        });
  }

  protected void stopRedrawTimer() {
    ExecutorUtil.cleanup(redrawTimer);
    redrawTimer = null;
  }
}
