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

package org.apache.hop.ui.hopgui.file.pipeline;

import com.google.common.util.concurrent.Uninterruptibles;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.IEngineMeta;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.Props;
import org.apache.hop.core.SwtUniversalImage;
import org.apache.hop.core.action.GuiContextAction;
import org.apache.hop.core.action.GuiContextActionFilter;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopMissingPluginsException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.gui.AreaOwner;
import org.apache.hop.core.gui.AreaOwner.AreaType;
import org.apache.hop.core.gui.BasePainter;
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
import org.apache.hop.core.logging.DefaultLogLevel;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.IHasLogChannel;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILogParentProvided;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.svg.SvgFile;
import org.apache.hop.core.util.ExecutorUtil;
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
import org.apache.hop.pipeline.DatabaseImpact;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineExecutionConfiguration;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.PipelineMetaLayout;
import org.apache.hop.pipeline.PipelinePainter;
import org.apache.hop.pipeline.TransformCopyCompletion;
import org.apache.hop.pipeline.canvas.PipelineCanvasSvgRenderer;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.debug.DebugController;
import org.apache.hop.pipeline.debug.DebugSession;
import org.apache.hop.pipeline.debug.DebugSessionStore;
import org.apache.hop.pipeline.debug.PipelineDebugMeta;
import org.apache.hop.pipeline.debug.TransformDebugMeta;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration.SampleType;
import org.apache.hop.pipeline.transform.IRowDistribution;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.InlineChainingPolicy;
import org.apache.hop.pipeline.transform.RowDistributionPluginType;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformPartitioningMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transform.stream.IStream.StreamType;
import org.apache.hop.pipeline.transform.stream.Stream;
import org.apache.hop.pipeline.transform.stream.StreamIcon;
import org.apache.hop.ui.core.ConstUi;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.WidgetUtils;
import org.apache.hop.ui.core.bus.HopGuiEvents;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ContextDialog;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.EnterStringDialog;
import org.apache.hop.ui.core.dialog.EnterTextDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.dialog.MessageDialogWithToggle;
import org.apache.hop.ui.core.dialog.PreviewRowsDialog;
import org.apache.hop.ui.core.dialog.ProgressMonitorDialog;
import org.apache.hop.ui.core.dialog.ShowRowsDialog;
import org.apache.hop.ui.core.dialog.TransformFieldsDialog;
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
import org.apache.hop.ui.hopgui.delegates.HopGuiServerDelegate;
import org.apache.hop.ui.hopgui.delegates.HopGuiUndoDelegate;
import org.apache.hop.ui.hopgui.dialog.EnterPreviewRowsDialog;
import org.apache.hop.ui.hopgui.dialog.NotePadDialog;
import org.apache.hop.ui.hopgui.dialog.SearchFieldsProgressDialog;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.delegates.HopGuiNoteLinkSupport;
import org.apache.hop.ui.hopgui.file.delegates.HopGuiNotePadDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.context.HopGuiPipelineContext;
import org.apache.hop.ui.hopgui.file.pipeline.context.HopGuiPipelineHopContext;
import org.apache.hop.ui.hopgui.file.pipeline.context.HopGuiPipelineNoteContext;
import org.apache.hop.ui.hopgui.file.pipeline.context.HopGuiPipelineTransformContext;
import org.apache.hop.ui.hopgui.file.pipeline.debug.DebugFailureText;
import org.apache.hop.ui.hopgui.file.pipeline.debug.DebugSessionUi;
import org.apache.hop.ui.hopgui.file.pipeline.debug.HopGuiPipelineDebugDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.debug.config.DebugSessionsConfigPlugin;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineCheckDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineClipboardDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineGridDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineHopDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineLogDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineRunDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineTransformDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.delegates.HopGuiPipelineUndoDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.extension.HopGuiPipelineFinishedExtension;
import org.apache.hop.ui.hopgui.file.pipeline.extension.HopGuiPipelineGraphExtension;
import org.apache.hop.ui.hopgui.file.pipeline.extension.PipelineRenamedExtension;
import org.apache.hop.ui.hopgui.file.shared.CanvasToolTip;
import org.apache.hop.ui.hopgui.file.shared.DrillDownGuiPlugin;
import org.apache.hop.ui.hopgui.file.shared.ExecutionGuiSession;
import org.apache.hop.ui.hopgui.file.shared.HopGuiAbstractGraph;
import org.apache.hop.ui.hopgui.file.shared.HopGuiGraphSnapshotUndo;
import org.apache.hop.ui.hopgui.file.shared.HopGuiTooltipExtension;
import org.apache.hop.ui.hopgui.file.shared.ISnapshotUndoSupport;
import org.apache.hop.ui.hopgui.file.shared.PipelineRowSamplerHelper;
import org.apache.hop.ui.hopgui.file.shared.ReferencedConnectionSaveValidator;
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
import org.apache.hop.ui.pipeline.dialog.PipelineDialog;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.ui.util.HelpUtils;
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
import org.eclipse.swt.events.SelectionAdapter;
import org.eclipse.swt.events.SelectionEvent;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Canvas;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Listener;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.ToolBar;
import org.eclipse.swt.widgets.ToolItem;

/**
 * This class handles the display of the pipelines in a graphical way using icons, arrows, etc. One
 * pipeline is handled per HopGuiPipelineGraph
 */
@GuiPlugin(name = "i18n::PipelineGraph.Name", description = "The pipeline graph GUI plugin")
@SuppressWarnings("java:S1104")
public class HopGuiPipelineGraph extends HopGuiAbstractGraph
    implements IRedrawable,
        MouseListener,
        MouseMoveListener,
        MouseTrackListener,
        IHasLogChannel,
        ILogParentProvided,
        IHopFileTypeHandler,
        IGuiRefresher,
        IWebCanvasGraph,
        ISnapshotUndoSupport,
        IGraphPaletteHost {
  private static final String CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING =
      "PipelineLog.Dialog.DoNoPreviewWhileRunning.Title";
  private static final String CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING_MESSAGE =
      "PipelineLog.Dialog.DoNoPreviewWhileRunning.Message";
  private static final String CONST_RESIZE_DIRECTION = "resizeDirection";

  private static final Class<?> PKG = HopGui.class;

  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID = "HopGuiPipelineGraph-Toolbar";
  public static final String TOOLBAR_ITEM_START = "HopGuiPipelineGraph-ToolBar-10010-Run";
  public static final String TOOLBAR_ITEM_STOP = "HopGuiPipelineGraph-ToolBar-10030-Stop";
  public static final String TOOLBAR_ITEM_PAUSE = "HopGuiPipelineGraph-ToolBar-10020-Pause";
  public static final String TOOLBAR_ITEM_CHECK = "HopGuiPipelineGraph-ToolBar-10040-Check";
  public static final String TOOLBAR_ITEM_PREVIEW = "HopGuiPipelineGraph-ToolBar-10050-Preview";

  public static final String TOOLBAR_ITEM_UNDO_ID = "HopGuiPipelineGraph-ToolBar-10100-Undo";
  public static final String TOOLBAR_ITEM_REDO_ID = "HopGuiPipelineGraph-ToolBar-10110-Redo";

  public static final String TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS =
      "HopGuiPipelineGraph-ToolBar-10400-Execution-Results";

  public static final String TOOLBAR_ITEM_ZOOM_LEVEL =
      "HopGuiPipelineGraph-ToolBar-10500-Zoom-Level";

  public static final String TOOLBAR_ITEM_ZOOM_OUT = "HopGuiPipelineGraph-ToolBar-10510-Zoom-Out";

  public static final String TOOLBAR_ITEM_ZOOM_IN = "HopGuiPipelineGraph-ToolBar-10520-Zoom-In";

  public static final String TOOLBAR_ITEM_ZOOM_100PCT =
      "HopGuiPipelineGraph-ToolBar-10530-Zoom-100Pct";
  public static final String TOOLBAR_ITEM_ZOOM_TO_FIT =
      "HopGuiPipelineGraph-ToolBar-10540-Zoom-To-Fit";
  public static final String TOOLBAR_ITEM_AUTO_LAYOUT =
      "HopGuiPipelineGraph-ToolBar-10545-Auto-Layout";

  public static final String TOOLBAR_ITEM_PALETTE_TREE =
      "HopGuiPipelineGraph-ToolBar-10547-Palette-Tree";

  public static final String TOOLBAR_ITEM_DESIGN_ENGINE =
      "HopGuiPipelineGraph-ToolBar-10550-Design-Engine";

  public static final String TOOLBAR_ITEM_EDIT_PIPELINE =
      "HopGuiPipelineGraph-ToolBar-10450-EditPipeline";

  public static final String TOOLBAR_ITEM_TO_EXECUTION_INFO =
      "HopGuiPipelineGraph-ToolBar-10475-ToExecutionInfo";

  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_ENABLE =
      "pipeline-graph-hop-10010-hop-enable";
  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_DISABLE =
      "pipeline-graph-hop-10015-hop-disable";
  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_DISTRIBUTE =
      "pipeline-graph-hop-10600-rows-distribute";
  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_COPY =
      "pipeline-graph-hop-10650-rows-copy";
  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_SET_PARTITIONING =
      "pipeline-graph-hop-10700-set-partitioning";
  public static final String ACTION_ID_PIPELINE_GRAPH_HOP_REMOVE_PARTITIONING =
      "pipeline-graph-hop-10710-remove-partitioning";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_COPY =
      "pipeline-graph-transform-10650-rows-copy";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_DISTRIBUTE =
      "pipeline-graph-transform-10600-rows-distribute";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_SPECIFY_COPIES =
      "pipeline-graph-transform-10100-copies";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ERROR_HANDLING =
      "pipeline-graph-transform-10800-error-handling";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING =
      "pipeline-graph-transform-10890-auto-upstream-chaining";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING =
      "pipeline-graph-transform-10900-allow-upstream-chaining";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING =
      "pipeline-graph-transform-10910-block-upstream-chaining";
  public static final String ACTION_ID_PIPELINE_GRAPH_TRANSFORM_VIEW_EXECUTION_INFO =
      "pipeline-graph-transform-11000-view-execution-info";
  public static final String CONST_ERROR = "Error";
  public static final String CONST_ERROR_PREVIEWING_PIPELINE = "Error previewing pipeline";
  public static final String START_HOP_NODE = "startHopNode";
  public static final String PIPELINE_GRAPH_DIALOG_HOP_CAUSES_LOOP_MESSAGE =
      "PipelineGraph.Dialog.HopCausesLoop.Message";

  public static final String PIPELINE_GRAPH_TABS = "HopGuiPipelineGraph.Tabs.ID";

  private final ILogChannel log;

  private static final int HOP_SEL_MARGIN = 9;

  /** Minimum pointer movement (px) before an icon mousedown is treated as drag instead of click. */
  private static final int ICON_DRAG_THRESHOLD_PX = 3;

  @Getter private PipelineMeta pipelineMeta;
  @Getter public IPipelineEngine<PipelineMeta> pipeline;

  @Getter private final ExplorerPerspective perspective;

  @Getter @Setter private Control toolBar;

  @Getter private GuiToolbarWidgets toolBarWidgets;

  private int iconSize;

  private Point lastClick;

  @Getter private Point lastMove;

  private Point[] previousTransformLocations;

  private Point[] previousNoteLocations;

  private List<TransformMeta> selectedTransforms;

  private TransformMeta selectedTransform;

  private List<NotePadMeta> selectedNotes;

  private NotePadMeta selectedNote;

  @Getter private Object canvasZoomHandler; // For web/RAP zoom handling

  private PipelineHopMeta candidate;

  private boolean dragSelection;

  /**
   * Screen position where icon drag started; drag commits only after movement exceeds threshold.
   */
  private Point iconDragStartScreen;

  /** True once pointer has moved past {@link #ICON_DRAG_THRESHOLD_PX} and drag has started. */
  private boolean iconDragCommitted;

  /** Screen position of the current press, used to tell a click from a drag on mouse-up. */
  private Point mouseDownScreen;

  /**
   * The press landed on a transform or hop output-rows badge. The rows open on release only for
   * that press, and only when the pointer did not travel into a drag (issue #8595).
   */
  private boolean outputDataPressed;

  /** The press landed on a debug hop pill. The hop is selected on release, not after a drag. */
  private boolean debugBufferPressed;

  private HopGuiPipelineDebugDelegate debugDelegate;

  /** Set when prepare failed. Load uses it so a busy pipeline is not reported as an init error. */
  private String debugPrepareFailure;

  /** Bumped each time a debug engine is dropped, so a late Reset cannot start a second session. */
  private int debugDiscardGeneration;

  /**
   * Row buffers whose "Output of" window is currently on screen.
   *
   * <p>Opening a preview runs a nested event loop, so the canvas keeps handling clicks while the
   * window is up. The user can still move a transform or open the rows of another transform; a
   * second click on a window that is already open is refused.
   *
   * <p>An entry is removed when its own window is disposed, not when the opening call returns: with
   * several windows the first call only returns once the newest window has closed, see {@link
   * #showOutputDataDialog}.
   *
   * <p>Buffers are tracked by identity rather than with a single boolean flag, because windows for
   * several transforms can be open at once. {@link RowBuffer#equals} compares row values.
   */
  private final Set<RowBuffer> openOutputRowsBuffers =
      Collections.newSetFromMap(new IdentityHashMap<>());

  /**
   * Display filters used while placing a transform dragged from the context dialog (issue #3111).
   * Create happens on mouse-up (drop), not on drag-start.
   */
  private Listener placementDragMoveFilter;

  private Listener placementDragUpFilter;

  private Listener placementDragKeyFilter;

  /** Pending create action while the user drags from the context dialog onto the canvas. */
  private GuiAction pendingPlacementAction;

  /**
   * Ghost transform shown while dragging from the context dialog. Created on first move over the
   * canvas so the icon is visible; removed if the drop is cancelled.
   */
  private TransformMeta pendingPlacementGhost;

  /** Last hop highlighted as a split candidate during placement drag. */
  private PipelineHopMeta pendingPlacementLastHopSplit;

  private boolean splitHop;

  private int lastButton;

  // Keep track if a contextual dialog box is open, do not display the tooltip
  private boolean openedContextDialog = false;

  private PipelineHopMeta lastHopSplit;

  private Rectangle selectionRegion;

  @Getter @Setter private List<ICheckResult> remarks;

  @Getter @Setter private List<DatabaseImpact> impact;

  @Getter @Setter private boolean impactFinished;

  @Getter private PipelineDebugMeta lastPipelineDebugMeta;

  protected int currentMouseX = 0;

  protected int currentMouseY = 0;

  protected NotePadMeta currentNotePad = null;

  @Setter @Getter protected TransformMeta currentTransform;

  private final List<AreaOwner> areaOwners;

  private final SashForm paletteSash;

  private final GraphPaletteTree paletteTree;

  private final SashForm sashForm;

  public CTabFolder extraViewTabFolder;

  /**
   * When the execution results (log/metrics) panel is detached into its own floating window, this
   * holds that window; it is {@code null} while the panel is docked in {@link #sashForm}.
   */
  private Shell extraViewShell;

  private boolean initialized;

  private boolean halted;

  @Getter @Setter private boolean halting;

  private boolean safeStopping;

  private boolean debug;

  public HopGuiPipelineLogDelegate pipelineLogDelegate;
  public HopGuiPipelineGridDelegate pipelineGridDelegate;
  public HopGuiPipelineCheckDelegate pipelineCheckDelegate;
  public HopGuiPipelineRunDelegate pipelineRunDelegate;
  public HopGuiPipelineTransformDelegate pipelineTransformDelegate;
  public HopGuiPipelineClipboardDelegate pipelineClipboardDelegate;
  public HopGuiPipelineHopDelegate pipelineHopDelegate;
  public HopGuiPipelineUndoDelegate pipelineUndoDelegate;
  private final HopGuiGraphSnapshotUndo<PipelineMeta> snapshotUndo;

  public HopGuiServerDelegate serverDelegate;
  public HopGuiNotePadDelegate notePadDelegate;

  public List<ISelectedTransformListener> transformListeners;
  public List<ITransformSelectionListener> currentTransformListeners = new ArrayList<>();

  @Getter @Setter private Map<String, String> transformLogMap;

  private TransformMeta startHopTransform;
  private Point endHopLocation;
  private boolean startErrorHopTransform;

  private TransformMeta forbiddenTransform;

  private TransformMeta endHopTransform;

  private StreamType candidateHopType;

  Timer redrawTimer;

  /** Ties redraw and metrics timers to the engine currently shown. */
  private final ExecutionGuiSession executionGuiSession = new ExecutionGuiSession();

  @Setter private HopPipelineFileType<PipelineMeta> fileType;
  private boolean doubleClick;

  /**
   * Runnable queued for deferred context dialog (double-click mode); cancelled on the next
   * mousedown.
   */
  private Runnable pendingShowActionDialogRunnable;

  private PipelineHopMeta clickedPipelineHop;

  /**
   * The hop was clicked through one of its badges rather than on the line: a badge is a button, so
   * it opens the hop dialog even when the right click is reserved for context dialogs.
   */
  private boolean clickedHopBadge;

  @Getter @Setter protected Map<String, RowBuffer> outputRowsMap;

  /** Hop key (origin\\tdestination) → sampled rows for target hops (Filter, Switch/Case, …). */
  @Getter @Setter protected Map<String, RowBuffer> outputHopRowsMap;

  private boolean avoidContextDialog;

  public void setCurrentNote(NotePadMeta ni) {
    this.currentNotePad = ni;
  }

  public NotePadMeta getCurrentNote() {
    return currentNotePad;
  }

  public void addSelectedTransformListener(ISelectedTransformListener selectedTransformListener) {
    transformListeners.add(selectedTransformListener);
  }

  public void addCurrentTransformListener(ITransformSelectionListener transformSelectionListener) {
    currentTransformListeners.add(transformSelectionListener);
  }

  public HopGuiPipelineGraph(
      Composite parent,
      final HopGui hopGui,
      final ExplorerPerspective perspective,
      final PipelineMeta pipelineMeta,
      final HopPipelineFileType<PipelineMeta> fileType) {
    super(hopGui, parent, SWT.NO_BACKGROUND);
    this.hopGui = hopGui;
    this.perspective = perspective;
    this.pipelineMeta = pipelineMeta;
    this.fileType = fileType;
    this.areaOwners = new ArrayList<>();

    this.log = hopGui.getLog();

    // Adjust the internal variables
    //
    pipelineMeta.setInternalHopVariables(variables);

    pipelineLogDelegate = new HopGuiPipelineLogDelegate(hopGui, this);
    pipelineGridDelegate = new HopGuiPipelineGridDelegate(hopGui, this);
    pipelineCheckDelegate = new HopGuiPipelineCheckDelegate(hopGui, this);
    pipelineClipboardDelegate = new HopGuiPipelineClipboardDelegate(hopGui, this);
    pipelineTransformDelegate = new HopGuiPipelineTransformDelegate(hopGui, this);
    pipelineHopDelegate = new HopGuiPipelineHopDelegate(hopGui, this);
    pipelineUndoDelegate = new HopGuiPipelineUndoDelegate(hopGui, this);
    snapshotUndo =
        new HopGuiGraphSnapshotUndo<>(
            hopGui,
            PipelineMeta.class,
            PipelineMeta.XML_TAG,
            (target, node, provider, filename) ->
                target.restoreContentFromXml(node, filename, provider),
            () -> this.pipelineMeta,
            this::getFilename,
            this::restoreAfterSnapshot);
    snapshotUndo.initialize();
    pipelineRunDelegate = new HopGuiPipelineRunDelegate(hopGui, this);

    serverDelegate = new HopGuiServerDelegate(hopGui, this);
    notePadDelegate = new HopGuiNotePadDelegate(hopGui, this);

    transformListeners = new ArrayList<>();

    // This composite takes up all the variables in the parent
    //
    FormData formData = new FormData();
    formData.left = new FormAttachment(0, 0);
    formData.top = new FormAttachment(0, 0);
    formData.right = new FormAttachment(100, 0);
    formData.bottom = new FormAttachment(100, 0);
    setLayoutData(formData);

    // The layout in the widget is done using a FormLayout
    //
    setLayout(new FormLayout());

    // Add a tool-bar at the top of the tab
    // The form-data is set on the native widget automatically
    //
    addToolBar();

    // The main composite contains the graph view, but if needed also
    // a view with an extra tab containing log, etc.
    //
    Composite mainComposite = new Composite(this, SWT.NONE);
    mainComposite.setLayout(new FormLayout());
    FormData fdMainComposite = new FormData();
    fdMainComposite.left = new FormAttachment(0, 0);

    // Position below the toolbar, following its control so it moves down when the toolbar wraps to
    // a second row rather than using a height captured once at construction time.
    fdMainComposite.top = new FormAttachment(toolBar, 0);
    fdMainComposite.right = new FormAttachment(100, 0);
    fdMainComposite.bottom = new FormAttachment(100, 0);
    mainComposite.setLayoutData(fdMainComposite);

    // Outer sash: Spoon-style palette tree on the left, graph (+ extra view) on the right.
    //
    paletteSash = new SashForm(mainComposite, SWT.HORIZONTAL);
    FormData fdPaletteSash = new FormData();
    fdPaletteSash.left = new FormAttachment(0, 0);
    fdPaletteSash.top = new FormAttachment(0, 0);
    fdPaletteSash.right = new FormAttachment(100, 0);
    fdPaletteSash.bottom = new FormAttachment(100, 0);
    paletteSash.setLayoutData(fdPaletteSash);

    paletteTree = new GraphPaletteTree(paletteSash, this);

    sashForm =
        new SashForm(
            paletteSash,
            PropsUi.getInstance().isGraphExtraViewVerticalOrientation()
                ? SWT.VERTICAL
                : SWT.HORIZONTAL);

    // Add a canvas below it, use up all space initially
    //
    canvas = new Canvas(sashForm, SWT.NO_BACKGROUND | SWT.BORDER);
    canvas.setData("hop-zoom-canvas", "true"); // Mark this canvas for zoom handling
    TestIdFacade.set(canvas, "pipeline-graph-canvas");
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

    iconSize = hopGui.getProps().getIconSize();

    clearSettings();

    remarks = new ArrayList<>();
    impact = new ArrayList<>();
    impactFinished = false;

    setVisible(true);
    newProps();

    // Notify zoom handler that canvas is ready (for web/RAP)
    // Tab selection changes are handled by ExplorerPerspective.tabFolder selection listener
    if (EnvironmentUtils.getInstance().isWeb() && canvasZoomHandler != null) {
      getDisplay().asyncExec(() -> CanvasZoomHelper.notifyCanvasReady(canvasZoomHandler));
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

    selectedTransforms = null;
    lastClick = null;

    /*
     * Handle the mouse...
     */

    canvas.addMouseListener(this);
    canvas.addListener(SWT.MenuDetect, this::menuDetect);
    if (!EnvironmentUtils.getInstance().isWeb()) {
      canvas.addMouseMoveListener(this);
      canvas.addMouseTrackListener(this);
      canvas.addMouseWheelListener(this::mouseScrolled);
    }
    // Palette tree (and Hop Web context dialog) place items via SWT DnD.
    installContextDialogPlacementDropTarget();

    setBackground(GuiResource.getInstance().getColorBackground());

    // Add keyboard listeners from the main GUI and this class (toolbar etc.) to the canvas. That's
    // where the focus should be
    //
    hopGui.replaceKeyboardShortcutListeners(this);
    canvas.pack();

    addListener(SWT.Resize, e -> redraw());

    // Update menu, toolbar, force redraw canvas
    //
    updateGui();
  }

  public static HopGuiPipelineGraph getInstance() {
    return HopGui.getActivePipelineGraph();
  }

  @Override
  public void dispose() {
    releaseDebugEngine();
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
      HopGuiPipelineGraphExtension ext =
          new HopGuiPipelineGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.PipelineGraphMouseDoubleClick.id, ext);
      if (ext.isPreventingDefault()) {
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError(
          "Error calling PipelineGraphMouseDoubleClick extension point", ex);
    }

    TransformMeta transformMeta = pipelineMeta.getTransform(real.x, real.y, iconSize);
    if (transformMeta != null) {
      if (event.button == 1) {
        editTransform(transformMeta);
      } else {
        editDescription(transformMeta);
      }
    } else {
      // Check if point lies on one of the many hop-lines...
      PipelineHopMeta online = findPipelineHop(real.x, real.y);
      if (online != null) {
        editHop(online);
      } else {
        NotePadMeta ni = pipelineMeta.getNote(real.x, real.y);
        if (ni != null) {
          selectedNote = null;
          editNote(ni);
        } else {
          // See if the double click was in one of the visible drawn area's...
          //
          if (areaOwner != null
              && areaOwner.getParent() instanceof TransformMeta transform
              && areaOwner
                  .getOwner()
                  .equals(PipelinePainter.STRING_PARTITIONING_CURRENT_TRANSFORM)) {

            pipelineTransformDelegate.editTransformPartitioning(pipelineMeta, transform);
          } else {
            editPipelineProperties(new HopGuiPipelineContext(pipelineMeta, this, real));
          }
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
    if (pendingShowActionDialogRunnable != null) {
      hopGui.getDisplay().timerExec(-1, pendingShowActionDialogRunnable);
      pendingShowActionDialogRunnable = null;
    }
    resize = null;

    boolean alt = (event.stateMask & SWT.ALT) != 0;
    boolean control = (event.stateMask & SWT.MOD1) != 0;
    boolean shift = (event.stateMask & SWT.SHIFT) != 0;

    Point real = screen2real(event.x, event.y);
    lastClick = new Point(real.x, real.y);
    mouseDownScreen = new Point(event.x, event.y);
    lastButton = event.button;
    dragSelection = false;
    iconDragStartScreen = null;
    outputDataPressed = false;
    debugBufferPressed = false;

    // Hide the tooltip!
    hideToolTips();

    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);

    try {
      HopGuiPipelineGraphExtension ext =
          new HopGuiPipelineGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.PipelineGraphMouseDown.id, ext);
      if (ext.isPreventingDefault()) {
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError("Error calling PipelineGraphMouseDown extension point", ex);
    }

    // A right click is inert on the canvas (user manual: canvas mouse gestures). It only abandons
    // a hop being drawn. Nothing below may run for it, or a badge acts on it like a left click.
    //
    if (event.button == 3) {
      if (startHopTransform != null) {
        cancelHopCandidate();
        redraw();
      }
      lastButton = 0;
      return;
    }

    // Layer 0: See if we're dragging around the view-port over the pipeline graph.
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
          pipelineMeta.getFilename(),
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
        case TRANSFORM_INFO_ICON:
          // Click on the transform info icon means: Edit transformation description. Claim the
          // release before the editor opens: the editor runs its own event loop, which is what
          // dispatches the release of this very click, so a flag set afterwards is set too late and
          // swallows the next click instead.
          //
          avoidContextDialog = true;
          currentTransform = null;
          iconDragStartScreen = null;
          this.editDescription((TransformMeta) areaOwner.getOwner());
          done = true;
          break;

        case HOP_INFO_ICON:
          // Click on the hop info icon means: Edit transform that use info
          //
          pipelineTransformDelegate.editTransform(
              pipelineMeta, (TransformMeta) areaOwner.getOwner());
          done = true;
          break;

        case TRANSFORM_TARGET_HOP_ICON:
          // Click on the hop target icon means: Edit transform that dispatch row
          //
          pipelineTransformDelegate.editTransform(
              pipelineMeta, (TransformMeta) areaOwner.getParent());
          done = true;
          break;

        case TRANSFORM_OUTPUT_DATA:
          // The rows open on mouse-up, and only if this press does not become a drag. The badge
          // covers the corner of the icon, so a press here also arms a move: otherwise grabbing
          // that corner cannot drag the transform, and the release still opens the rows.
          //
          outputDataPressed = true;
          if (canEditGraph() && event.button == 1 && !shift && !control) {
            armIconDrag((TransformMeta) areaOwner.getParent(), event, real);
          }
          redraw();
          done = true;
          break;

        case HOP_OUTPUT_DATA:
          // A hop badge is a button, not a drag handle. Drop any transform press so the release
          // cannot finish a move and open the rows.
          //
          outputDataPressed = true;
          currentTransform = null;
          selectedTransform = null;
          iconDragStartScreen = null;
          iconDragCommitted = false;
          dragSelection = false;
          done = true;
          break;

        case HOP_DEBUG_BUFFER:
          debugBufferPressed = true;
          currentTransform = null;
          selectedTransform = null;
          iconDragStartScreen = null;
          iconDragCommitted = false;
          dragSelection = false;
          done = true;
          break;

        case HOP_COPY_ICON:
        case ROW_DISTRIBUTION_ICON:
          clickedPipelineHop =
              areaOwner.getOwner() instanceof PipelineHopMeta
                  ? (PipelineHopMeta) areaOwner.getOwner()
                  : findPipelineHop(real.x, real.y);
          clickedHopBadge = clickedPipelineHop != null;
          done = true;
          break;

        case HOP_ERROR_ICON:
          // Click on the error icon means: Edit error handling
          //
          pipelineTransformDelegate.editTransformErrorHandling(
              pipelineMeta, (TransformMeta) areaOwner.getParent());
          done = true;
          break;

        case TRANSFORM_NAME:
          done = true;
          break;

        case TRANSFORM_ICON:
          if (shift && control) {
            openReferencedObject();
            return;
          }

          currentTransform = (TransformMeta) areaOwner.getOwner();

          if (startHopTransform != null) {
            // If we click on the start hop transform or a forbidden transform, then we don't have a
            // candidate hop, but we need to ignore this click to not start a drag operation.
            if (candidate != null) {
              // Single-stream hop completes on mouseDown and clears startHopTransform; without
              // this, the following mouseUp would look like a plain transform click and open the
              // action dialog. Claim that release up front: completing the hop can put a dialog on
              // screen - the row layout report, the copy/distribute question - and a dialog runs
              // its own event loop, which dispatches the release of this very click before we get
              // back here.
              avoidContextDialog = true;
              addCandidateAsHop(event.x, event.y);
              if (avoidContextDialog && startHopTransform != null) {
                // The hop is not done yet: it is the pop-up menu of stream options that completes
                // it, so the release is an ordinary one after all. Should the release already have
                // been handled from a dialog's event loop, the flag is cleared by now and has to
                // stay that way, or it would swallow the next click.
                avoidContextDialog = false;
              }
            }
          } else if (event.button == 1
              && alt
              && DrillDownGuiPlugin.altClickOpensExecution(
                  this,
                  currentTransform.getTransform() != null
                      && currentTransform.getTransform().supportsDrillDown())) {
            // Opening the execution is asynchronous, so claim this release. Otherwise mouseUp
            // also opens the transform context dialog.
            avoidContextDialog = true;
            openExecution(currentTransform);
            return;
          } else if (event.button == 1 && alt && currentTransform.supportsErrorHandling()) {
            // ALT-Click: edit error handling
            //
            pipelineTransformDelegate.editTransformErrorHandling(pipelineMeta, currentTransform);
            return;
          } else if (canEditGraph() && (event.button == 2 || (event.button == 1 && shift))) {
            // SHIFT CLICK: start drawing a new hop
            //
            canvas.setData("mode", "hop");
            canvas.setData(START_HOP_NODE, currentTransform.getName());
            startHopTransform = currentTransform;
          } else if (canEditGraph()) {
            // Defer entering drag mode until pointer moves past threshold (avoids drag when
            // clicking on name or making a small movement). Read-only sessions never arm drag.
            armIconDrag(currentTransform, event, real);
          }
          redraw();
          done = true;
          break;

        case TRANSFORM_COPIES_TEXT:
          copies((TransformMeta) areaOwner.getOwner());
          done = true;
          break;

        case TRANSFORM_PARTITIONING:
          // Click on the partitioning badge means: edit the partitioning. Claimed like the info
          // icon: the editor's own event loop is what dispatches the release of this click.
          //
          avoidContextDialog = true;
          currentTransform = null;
          iconDragStartScreen = null;
          pipelineTransformDelegate.editTransformPartitioning(
              pipelineMeta, (TransformMeta) areaOwner.getParent());
          done = true;
          break;

        case TRANSFORM_DATA_SERVICE:
          editProperties(pipelineMeta, hopGui, PipelineDialog.Tabs.EXTRA_TAB);
          done = true;
          break;

        default:
          break;
      }
    }

    // Layer 2: click on hop links between transforms and not drawing a hop
    if (!done && startHopTransform == null) {
      // hop links between transforms are found searching by (x,y) coordinates.
      PipelineHopMeta hop = findPipelineHop(real.x, real.y);
      if (hop != null) {
        // Delete hop with on click
        if (event.button == 1 && shift && control) {
          // Delete the hop
          pipelineHopDelegate.delHop(pipelineMeta, hop);
          updateGui();
        }
        // User held control and clicked a hop between steps - We want to flip the active state of
        // the hop.
        //
        else if (event.button == 2 || (event.button == 1 && control)) {
          setHopEnabled(hop, !hop.isEnabled());
          updateErrorMetaForHop(hop);
          updateGui();
        } else {
          // A hop: show context dialog in mouseUp()
          //
          clickedPipelineHop = hop;
        }
        done = true;
      }
    }

    // Layer 3: click on a note and not drawing a hop
    if (!done
        && startHopTransform == null
        && areaOwner != null
        && areaOwner.getAreaType() == AreaOwner.AreaType.NOTE) {
      currentNotePad = (NotePadMeta) areaOwner.getOwner();
      // MOD1 (Ctrl / Cmd on macOS) + left click: edit the note
      if (control && event.button == 1) {
        editNote(currentNotePad);
        avoidContextDialog = true;
        done = true;
      } else {
        selectedNotes = pipelineMeta.getSelectedNotes();
        selectedNote = currentNotePad;
        // Track that a note was selected
        pipelineGridDelegate.onPipelineSelectionChanged();
        Point loc = currentNotePad.getLocation();

        previousNoteLocations = pipelineMeta.getSelectedNoteLocations();

        noteOffset = new Point(real.x - loc.x, real.y - loc.y);

        if (canEditGraph()) {
          resize = this.getResize(areaOwner.getArea(), real);

          // For web environment, set canvas mode for visual feedback
          if (EnvironmentUtils.getInstance().isWeb()) {
            if (resize != null) {
              canvas.setData("mode", "resize");
              canvas.setData(CONST_RESIZE_DIRECTION, resize.name());
            } else {
              canvas.setData("mode", "drag");
              dragSelection = true;
            }
            // Force immediate sync of mode and resize direction to client
            redraw();
          }

          // Keep the original area of the resizing note
          resizeArea =
              new Rectangle(
                  currentNotePad.getLocation().x,
                  currentNotePad.getLocation().y,
                  currentNotePad.getWidth(),
                  currentNotePad.getHeight());
        }

        updateGui();
        done = true;
      }
    }

    // Layer 4: Click on the background of the graph
    if (!done) {
      // If we're drawing a candidate hop and click on the background it simply needs to
      // go away.
      //
      if (startHopTransform != null) {
        cancelHopCandidate();
        avoidContextDialog = true;
        redraw();
        return;
      }

      // Click to drag the background
      //
      if (setupDragView(event.button, control, clickScreen)) {
        return;
      }

      // Click to create a lasso
      //
      canvas.setData("mode", "select");
      if (!control && event.button == 1) {
        selectionRegion = new Rectangle(real.x, real.y, 0, 0);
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
    Pipeline,
    Transform,
    Note,
    Hop,
  }

  @Override
  public void mouseUp(MouseEvent e) {
    // A preview badge opens its rows only for the press that landed on it. Cleared before any
    // return below, including the ones that finish a drag.
    boolean previewPress = outputDataPressed && e.button == 1;
    boolean debugPress = debugBufferPressed && e.button == 1;
    outputDataPressed = false;
    debugBufferPressed = false;

    // Track if we just completed a resize operation
    boolean wasResizing = false;

    // For web environment, perform final resize if in resize mode
    if (EnvironmentUtils.getInstance().isWeb() && resize != null && selectedNote != null) {
      wasResizing = true;
      Point real = screen2real(e.x, e.y);
      resizeNote(selectedNote, real);
    }

    resize = null;
    forbiddenTransform = null;

    // Only clear mode if we're not in the middle of creating a hop
    // Otherwise shift+click won't work (mode gets cleared before we can select the target)
    if (startHopTransform == null && endHopTransform == null) {
      canvas.setData("mode", "null");
      canvas.setData(START_HOP_NODE, null);
      canvas.setData(CONST_RESIZE_DIRECTION, null);
    }

    // Don't call mouseMove after a resize - it would trigger unwanted drag logic
    if (EnvironmentUtils.getInstance().isWeb() && !wasResizing) {
      // RAP does not support certain mouse events.
      mouseMove(e);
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

    boolean control = (e.stateMask & SWT.MOD1) != 0;
    PipelineHopMeta selectedHop = findPipelineHop(e.x, e.y);
    updateErrorMetaForHop(selectedHop);
    boolean singleClick = false;
    mouseOverName = null;
    SingleClickType singleClickType = null;
    TransformMeta singleClickTransform = null;
    NotePadMeta singleClickNote = null;
    PipelineHopMeta singleClickHop = null;

    if (iconOffset == null) {
      iconOffset = new Point(0, 0);
    }
    Point real = screen2real(e.x, e.y);
    Point icon = new Point(real.x - iconOffset.x, real.y - iconOffset.y);
    AreaOwner areaOwner = getVisibleAreaOwner(real.x, real.y);

    try {
      HopGuiPipelineGraphExtension ext = new HopGuiPipelineGraphExtension(this, e, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.PipelineGraphMouseUp.id, ext);
      if (ext.isPreventingDefault()) {
        redraw();
        clearSettings();
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError("Error calling PipelineGraphMouseUp extension point", ex);
    }

    // The right click did nothing on the way down (see mouseDown), so there is nothing to finish.
    //
    if (e.button == 3) {
      lastButton = 0;
      return;
    }

    // Did we select a region on the screen? Mark transforms in region as
    // selected
    //
    if (selectionRegion != null) {
      selectionRegion.width = real.x - selectionRegion.x;
      selectionRegion.height = real.y - selectionRegion.y;
      if (selectionRegion.isEmpty()) {
        singleClick = true;
        singleClickType = SingleClickType.Pipeline;
        // End lasso immediately: otherwise mouseMove keeps resizing the rectangle after mouseup
        // until the deferred context dialog runs.
        selectionRegion = null;
        canvas.setData("mode", "null");
        setCursor(null);
        redraw();
      } else {
        pipelineMeta.unselectAll();
        selectInRect(pipelineMeta, selectionRegion);
        selectionRegion = null;
        // Track that transforms were selected via region selection
        if (!pipelineMeta.getSelectedTransforms().isEmpty()
            || !pipelineMeta.getSelectedNotes().isEmpty()) {
          pipelineGridDelegate.onPipelineSelectionChanged();
        }
        updateGui();
        return;
      }
    }

    // A hop candidate released anywhere but on a transform is abandoned. Cancel it here: nothing
    // below completes it, so without this the canvas keeps drawing a hop nobody is drawing any
    // more and the next click still works on a half-finished gesture.
    //
    if (startHopTransform != null && pipelineMeta.getTransform(real.x, real.y, iconSize) == null) {
      cancelHopCandidate();
      lastButton = 0;
      redraw();
      return;
    }

    // Special cases...
    //
    if (areaOwner != null && areaOwner.getAreaType() != null) {
      switch (areaOwner.getAreaType()) {
        case TRANSFORM_OUTPUT_DATA:
        case HOP_OUTPUT_DATA:
          // The badge sits on the corner of the icon and part way along the hop, so the release of
          // a move often lands on it. That release ends the move. A click, the pointer having
          // stayed within the drag threshold, is what opens the rows (issue #8595).
          //
          if (previewPress && opensPreviewRows(e)) {
            showPreviewRows(areaOwner);
            return;
          }
          break;
        case HOP_DEBUG_BUFFER:
          if (debugPress && opensPreviewRows(e)) {
            openDebugBuffer(areaOwner);
            return;
          }
          break;
        case TRANSFORM_ICON:
          if (startHopTransform != null) {
            // Mouse up while drawing a hop candidate
            addCandidateAsHop(e.x, e.y);
            redraw();
            return;
          }
          break;
        case TRANSFORM_NAME:
          if (startHopTransform == null
              && selectionRegion == null
              && selectedTransforms == null
              && selectedNotes == null) {
            // Single click on transform name: edit (do not treat as drag end when release is here)
            //
            TransformMeta transformMeta = (TransformMeta) areaOwner.getParent();
            lastButton = 0;
            editTransform(transformMeta);
            return;
          }
          // Release after a drag may land on another transform's name; fall through to complete
          // drag
          break;
        case TRANSFORM_INFO_ICON:
          // Description edit was handled in mouseDown; do not open the transform context menu
          avoidContextDialog = false;
          lastButton = 0;
          return;
        default:
          break;
      }
    }

    // If we mousedown on icon but never committed to drag, treat as click (promote for click
    // handling below). Do not promote when this mouseUp is already a background click: otherwise
    // stale currentTransform makes an empty-canvas release look like a transform click and
    // selection is never cleared.
    if (selectedTransform == null
        && currentTransform != null
        && singleClickType != SingleClickType.Pipeline
        && startHopTransform == null
        && selectionRegion == null
        && selectedTransforms == null
        && selectedNotes == null) {
      selectedTransform = currentTransform;
    }

    // Clicked on an icon?
    //
    if (selectedTransform != null && startHopTransform == null) {
      if (e.button == 1) {
        Point realClick = screen2real(e.x, e.y);
        // A drag that ends where it started is still a drag. Hop Web arms that flag on mouse-down,
        // so there the coordinates alone distinguish a click.
        if (lastClick.x == realClick.x && lastClick.y == realClick.y && !dragWasCommitted()) {
          // Flip selection when control is pressed!
          if (control) {
            selectedTransform.flipSelected();
            // Track the selection change: also when the transform was just de-selected, otherwise
            // the "show only selected transforms" filter keeps showing the previous selection.
            pipelineGridDelegate.onPipelineSelectionChanged();
          } else {
            singleClick = true;
            singleClickType = SingleClickType.Transform;
            singleClickTransform = selectedTransform;

            // If the clicked transform is not part of the current selection, cancel the
            // current selection
            if (!selectedTransform.isSelected()) {
              pipelineMeta.unselectAll();
              selectedTransform.setSelected(true);
            }
            // Track that a transform was selected
            pipelineGridDelegate.onPipelineSelectionChanged();
          }
        } else {
          // Find out which Transforms & Notes are selected
          selectedTransforms = pipelineMeta.getSelectedTransforms();
          selectedNotes = pipelineMeta.getSelectedNotes();
          // Track that transforms were selected
          if (!selectedTransforms.isEmpty() || !selectedNotes.isEmpty()) {
            pipelineGridDelegate.onPipelineSelectionChanged();
          }

          // Position undo was recorded at drag start via markPositionUndoPoint().
        }
      }

      // OK, we moved the transform, did we move it across a hop?
      // If so, ask to split the hop!
      if (splitHop) {
        PipelineHopMeta hop =
            findPipelineHop(icon.x + iconSize / 2, icon.y + iconSize / 2, selectedTransform);
        if (hop != null) {
          splitHop(hop);
        }
        splitHop = false;
      }

      selectedTransforms = null;
      selectedNotes = null;
      selectedTransform = null;
      selectedNote = null;
      startHopTransform = null;
      endHopLocation = null;
      dragSelection = false;
      iconDragStartScreen = null;
      iconDragCommitted = false;
      resetPositionUndoMark();
      removePlacementDragFilters();

      updateGui();
    } else {
      // Notes?
      //

      if (selectedNote != null) {
        if (e.button == 1) {
          if (lastClick.x == real.x && lastClick.y == real.y) {
            // Flip selection when control is pressed!
            if (control) {
              selectedNote.flipSelected();
              // Track the selection change in both directions (select and de-select).
              pipelineGridDelegate.onPipelineSelectionChanged();
            } else {
              // single click on a note: ask what needs to happen...
              //
              singleClick = true;
              singleClickType = SingleClickType.Note;
              singleClickNote = selectedNote;

              // If the clicked note is not part of the current selection, cancel the current
              // selection
              if (!selectedNote.isSelected()) {
                pipelineMeta.unselectAll();
                selectedNote.setSelected(true);
              }
              // Track that a note was selected
              pipelineGridDelegate.onPipelineSelectionChanged();
            }
          } else {
            // Find out which Transforms & Notes are selected
            selectedTransforms = pipelineMeta.getSelectedTransforms();
            selectedNotes = pipelineMeta.getSelectedNotes();
            // Track that notes were selected
            if (!selectedTransforms.isEmpty() || !selectedNotes.isEmpty()) {
              pipelineGridDelegate.onPipelineSelectionChanged();
            }

            // Position undo was recorded at drag start via markPositionUndoPoint().
          }
        }

        selectedNotes = null;
        selectedTransforms = null;
        selectedTransform = null;
        selectedNote = null;
        startHopTransform = null;
        endHopLocation = null;
        iconDragStartScreen = null;
        iconDragCommitted = false;
        updateGui();
      }
    }

    if (avoidContextDialog) {
      avoidContextDialog = false;
      selectionRegion = null;
      lastButton = 0;
      return;
    }

    if (clickedPipelineHop != null) {
      // Clicked on a hop
      //
      singleClick = true;
      singleClickType = SingleClickType.Hop;
      singleClickHop = clickedPipelineHop;
    }
    clickedPipelineHop = null;

    // Only do this "mouseUp()" if this is not part of a double click...
    //
    final CanvasTarget target =
        singleClick
            ? new CanvasTarget(
                singleClickType,
                singleClickTransform,
                singleClickNote,
                singleClickHop,
                clickedHopBadge)
            : null;
    clickedHopBadge = false;
    Runnable show = () -> showActionDialog(e, real, target);

    if (PropsUi.getInstance().useDoubleClick()) {
      Display display = hopGui.getDisplay();
      pendingShowActionDialogRunnable =
          () -> {
            pendingShowActionDialogRunnable = null;
            show.run();
          };
      display.timerExec(display.getDoubleClickTime(), pendingShowActionDialogRunnable);
    } else {
      show.run();
    }
    lastButton = 0;
  }

  /**
   * Arms a transform move from a press on its icon or on its output-rows badge. The drag itself
   * starts only after the pointer passes {@link #ICON_DRAG_THRESHOLD_PX}, except on Hop Web, which
   * never delivers mouse-move events while a button is held.
   */
  private void armIconDrag(TransformMeta transform, MouseEvent event, Point real) {
    currentTransform = transform;
    iconDragStartScreen = new Point(event.x, event.y);
    iconDragCommitted = false;
    previousTransformLocations = pipelineMeta.getSelectedTransformLocations();

    Point p = currentTransform.getLocation();
    iconOffset = new Point(real.x - p.x, real.y - p.y);

    // The RAP/web client does not deliver mouse-move events while a button is held, so the
    // movement threshold in mouseMove() can never fire during a press. Arm the drag right away on
    // mouse-down so the transform follows the cursor and is dropped on mouse-up; native SWT keeps
    // the threshold behaviour to distinguish a click from a drag.
    boolean shift = (event.stateMask & SWT.SHIFT) != 0;
    boolean control = (event.stateMask & SWT.MOD1) != 0;
    if (EnvironmentUtils.getInstance().isWeb() && event.button == 1 && !shift && !control) {
      iconDragCommitted = true;
      markPositionUndoPoint();
      dragSelection = true;
      canvas.setData("mode", "drag");
      selectedTransforms = pipelineMeta.getSelectedTransforms();
      selectedTransform = currentTransform;
      pipelineGridDelegate.onPipelineSelectionChanged();
      for (ITransformSelectionListener listener : currentTransformListeners) {
        listener.onUpdateSelection(currentTransform);
      }
    }
  }

  /**
   * A stationary release on the badge that was pressed. A drag, a hop or a lasso that ends on the
   * badge does not qualify: releasing the mouse after one of those ends the gesture and nothing
   * more.
   */
  private boolean opensPreviewRows(MouseEvent event) {
    if (startHopTransform != null || selectionRegion != null || movedPastDragThreshold(event)) {
      return false;
    }
    // On the desktop a committed drag is a move even when the pointer is back where it started.
    // Hop Web arms the drag on mouse-down, so there the distance above is the whole check.
    return !dragWasCommitted();
  }

  /** The press moved far enough to be a drag. Hop Web sets the flag before any movement. */
  private boolean dragWasCommitted() {
    return iconDragCommitted && !EnvironmentUtils.getInstance().isWeb();
  }

  private boolean movedPastDragThreshold(MouseEvent event) {
    if (mouseDownScreen == null) {
      return false;
    }
    int dx = event.x - mouseDownScreen.x;
    int dy = event.y - mouseDownScreen.y;
    return dx * dx + dy * dy > (long) ICON_DRAG_THRESHOLD_PX * ICON_DRAG_THRESHOLD_PX;
  }

  /**
   * Opens the rows for the badge under the pointer. The dialog runs its own event loop, so the drag
   * is dropped first: a click that loop dispatches would otherwise still be the move that just
   * ended, and would open the rows again.
   */
  private void showPreviewRows(AreaOwner areaOwner) {
    endPreviewPress();
    if (areaOwner.getAreaType() == AreaType.HOP_OUTPUT_DATA) {
      showHopOutputData(areaOwner);
    } else {
      showTransformOutputData(areaOwner);
    }
  }

  /**
   * Drops the press that opened the output rows, without changing what is selected on the graph.
   */
  private void endPreviewPress() {
    selectedTransform = null;
    currentTransform = null;
    selectedNote = null;
    selectedTransforms = null;
    selectedNotes = null;
    dragSelection = false;
    iconDragStartScreen = null;
    iconDragCommitted = false;
    iconOffset = null;
    splitHop = false;
    if (lastHopSplit != null) {
      lastHopSplit.setSplit(false);
      lastHopSplit = null;
    }
    startHopTransform = null;
    endHopTransform = null;
    endHopLocation = null;
    candidate = null;
    clickedPipelineHop = null;
    clickedHopBadge = false;
    selectionRegion = null;
    lastButton = 0;
    avoidContextDialog = false;
    canvas.setData("mode", "null");
    canvas.setData(START_HOP_NODE, null);
    canvas.setData(CONST_RESIZE_DIRECTION, null);
    resetPositionUndoMark();
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-1000-view-output",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.ViewOutput.GuiAction.Name",
      tooltip = "i18n::HopGuiPipelineGraph.ViewOutput.GuiAction.Tooltip",
      image = "ui/images/data.svg",
      category = "Preview",
      categoryOrder = "3")
  public void showTransformOutputData(HopGuiPipelineTransformContext context) {
    TransformMeta dataTransformMeta = context.getTransformMeta();
    if (outputRowsMap != null) {
      RowBuffer rowBuffer = outputRowsMap.get(dataTransformMeta.getName());
      if (rowBuffer != null) {
        showTransformOutputData(dataTransformMeta, rowBuffer);
      }
    }
  }

  public boolean showTransformOutputData(AreaOwner areaOwner) {
    TransformMeta dataTransform = (TransformMeta) areaOwner.getParent();
    RowBuffer rowBuffer = (RowBuffer) areaOwner.getOwner();
    return showTransformOutputData(dataTransform, rowBuffer);
  }

  public boolean showHopOutputData(AreaOwner areaOwner) {
    PipelineHopMeta hop = (PipelineHopMeta) areaOwner.getParent();
    RowBuffer rowBuffer = (RowBuffer) areaOwner.getOwner();
    if (hop == null || rowBuffer == null) {
      return false;
    }
    String fromName = hop.getFromTransform() != null ? hop.getFromTransform().getName() : "?";
    String toName = hop.getToTransform() != null ? hop.getToTransform().getName() : "?";
    String hopLabel = fromName + " → " + toName;
    return showOutputDataDialog(hopLabel, hopLabel, rowBuffer);
  }

  private boolean showTransformOutputData(TransformMeta dataTransformMeta, RowBuffer rowBuffer) {
    if (dataTransformMeta == null) {
      return false;
    }
    return showOutputDataDialog(
        dataTransformMeta.getName(), dataTransformMeta.getName(), rowBuffer);
  }

  private boolean showOutputDataDialog(String titleName, String messageName, RowBuffer rowBuffer) {
    if (rowBuffer == null) {
      return false;
    }
    // Already inside this buffer's dialog event loop: the click that got us here is not another
    // preview of the same rows. A preview of another transform is a new request, and does open.
    if (openOutputRowsBuffers.contains(rowBuffer)) {
      return true;
    }
    // A running pipeline appends its sampled rows to this list from its own threads, under the
    // list's lock. Copy the rows inside that lock and release it before the window opens.
    final IRowMeta rowMeta;
    final List<Object[]> rows;
    synchronized (rowBuffer.getBuffer()) {
      if (rowBuffer.isEmpty()) {
        return true;
      }
      rowMeta = rowBuffer.getRowMeta();
      rows = new ArrayList<>(rowBuffer.getBuffer());
    }

    openOutputRowsBuffers.add(rowBuffer);
    // Every window runs its own event loop, so a window opened from within the first one's loop
    // nests inside it: open() returns when the newest window closes, not when this one does.
    // Releasing the buffer from this window's own dispose event keeps the mark tied to the window
    // on screen. The flag makes the release happen once, so a late return cannot clear a window
    // that was reopened in the meantime.
    final AtomicBoolean released = new AtomicBoolean();
    final Runnable release =
        () -> {
          if (released.compareAndSet(false, true)) {
            openOutputRowsBuffers.remove(rowBuffer);
          }
        };
    try {
      String title =
          BaseMessages.getString(PKG, "PipelineGraph.ViewOutput.OutputDialog.Header", titleName);
      String message =
          BaseMessages.getString(
              PKG, "PipelineGraph.ViewOutput.OutputDialog.OutputRows.Text", messageName);
      String prefix = "";

      if (pipeline != null && pipeline.getPipelineRunConfiguration() != null) {
        PipelineRunConfiguration pipelineRunConfiguration = pipeline.getPipelineRunConfiguration();
        if (pipelineRunConfiguration.getEngineRunConfiguration()
            instanceof LocalPipelineRunConfiguration localPipelineRunConfiguration) {
          String sampleTypeInGui = localPipelineRunConfiguration.getSampleTypeInGui();
          if (StringUtils.isNotEmpty(sampleTypeInGui)) {
            try {
              SampleType sampleType = SampleType.valueOf(sampleTypeInGui);
              switch (sampleType) {
                case None:
                  break;
                case First:
                  prefix =
                      BaseMessages.getString(
                          PKG, "PipelineGraph.ViewOutput.OutputDialog.First.Text");
                  break;
                case Last:
                  prefix =
                      BaseMessages.getString(
                          PKG, "PipelineGraph.ViewOutput.OutputDialog.Last.Text");
                  break;
                case Random:
                  prefix +=
                      BaseMessages.getString(
                          PKG, "PipelineGraph.ViewOutput.OutputDialog.Random.Text");
                  break;
                default:
                  break;
              }
            } catch (Exception ex) {
              LogChannel.UI.logError("Unknown sample type: " + sampleTypeInGui);
            }
          }
        }
      }

      watchOutputRowsShell(title, release);
      new ShowRowsDialog(hopGui.getActiveShell(), variables, title, prefix + message, rowMeta, rows)
          .open();
    } catch (Exception ex) {
      new ErrorDialog(hopGui.getActiveShell(), CONST_ERROR, "Error showing output rows dialog", ex);
    } finally {
      release.run();
    }
    return true;
  }

  /**
   * Calls {@code onDisposed} when the window {@link ShowRowsDialog} is about to open is disposed,
   * and brings that window to the front.
   *
   * <p>The window creates its shell privately, and {@code open()} does not return until a nested
   * event loop ends - which, with several windows stacked, is when the newest one closes. So the
   * shell is found once it exists: the shell is built before its loop starts, and the runnable
   * posted here is the first thing that loop dispatches. It is identified by its title among the
   * shells that did not exist before.
   *
   * <p>A window opened while another one runs the event loop is not activated by the platform, and
   * both size themselves from the same saved position, so without raising it here the new window
   * appears behind the one that still has the focus.
   *
   * <p>This lookup relies on {@link ShowRowsDialog} setting the title as the shell text.
   */
  private void watchOutputRowsShell(String title, Runnable onDisposed) {
    Shell parent = hopGui.getActiveShell();
    Display display = parent == null ? null : parent.getDisplay();
    if (display == null) {
      return;
    }
    Set<Shell> shellsBefore = new HashSet<>(Arrays.asList(display.getShells()));
    display.asyncExec(
        () -> {
          for (Shell candidate : display.getShells()) {
            if (!shellsBefore.contains(candidate)
                && !candidate.isDisposed()
                && title.equals(candidate.getText())) {
              candidate.addDisposeListener(e -> onDisposed.run());
              candidate.setActive();
              candidate.forceActive();
              return;
            }
          }
        });
  }

  /**
   * What a click or a context-menu request landed on, and so which context dialog it gets: the
   * pipeline itself, a transform, a note or a hop. A hop reached through one of its badges is
   * flagged: a badge is a button, so it opens the hop dialog even when the right click is reserved
   * for context dialogs.
   */
  private record CanvasTarget(
      SingleClickType type,
      TransformMeta transform,
      NotePadMeta note,
      PipelineHopMeta hop,
      boolean hopBadge) {}

  /** A single left click: clears the selection, or opens the context dialog of {@code target}. */
  private void showActionDialog(MouseEvent e, Point real, CanvasTarget target) {

    // In any case clear the selection region...
    //
    selectionRegion = null;
    if (target == null) {
      return;
    }

    // See if there are transforms selected.
    // If we get a background single click then simply clear selection...
    //
    if (target.type == SingleClickType.Pipeline
        && (!pipelineMeta.getSelectedTransforms().isEmpty()
            || !pipelineMeta.getSelectedNotes().isEmpty())) {
      pipelineMeta.unselectAll();
      updateGui();
      pipelineGridDelegate.onPipelineSelectionChanged();

      // Show a short tooltip
      //
      toolTip.setVisible(false);
      if (isToolTipShown(CanvasToolTip.NOTICE)) {
        toolTip.setAutoHide(true);
        toolTip.setText(Const.CR + "  Selection cleared " + Const.CR);
        showToolTip(new org.eclipse.swt.graphics.Point(e.x, e.y));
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
      openContextDialog(target, real, e.x, e.y);
    }
  }

  /** Opens the context dialog of {@code target} at the canvas coordinate the user pointed at. */
  private void openContextDialog(CanvasTarget target, Point real, int canvasX, int canvasY) {
    IGuiContextHandler contextHandler = null;
    String message = null;
    switch (target.type) {
      case Pipeline:
        // Do not show context menu in negative coordinate space (transforms cannot be created
        // there)
        if (real.x >= 0 && real.y >= 0) {
          // With the palette tree shown the dialog lists no transforms (issue #8443)
          message =
              BaseMessages.getString(
                  PKG,
                  GraphPalette.isVisible()
                      ? "PipelineGraph.ContextualActionDialog.PipelineActions.Header"
                      : "PipelineGraph.ContextualActionDialog.Pipeline.Header");
          contextHandler = new HopGuiPipelineContext(pipelineMeta, this, real);
        }
        break;
      case Transform:
        message =
            BaseMessages.getString(
                PKG,
                "PipelineGraph.ContextualActionDialog.Transform.Header",
                target.transform.getName());
        contextHandler =
            new HopGuiPipelineTransformContext(pipelineMeta, target.transform, this, real);
        break;
      case Note:
        message = BaseMessages.getString(PKG, "PipelineGraph.ContextualActionDialog.Note.Header");
        contextHandler = new HopGuiPipelineNoteContext(pipelineMeta, target.note, this, real);
        break;
      case Hop:
        message = BaseMessages.getString(PKG, "PipelineGraph.ContextualActionDialog.Hop.Header");
        contextHandler = new HopGuiPipelineHopContext(pipelineMeta, target.hop, this, real);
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
    if (useContextMenu(target.type == SingleClickType.Pipeline)) {
      GuiContextMenu.show(parent, contextHandler, p.x, p.y);
      avoidContextDialog = false;
    } else {
      avoidContextDialog =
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
   * What is under the pointer. A badge counts as what it belongs to: a hop badge as the hop, a
   * transform badge as the transform.
   */
  private CanvasTarget targetUnder(AreaOwner areaOwner, Point real) {
    PipelineHopMeta hop = hopUnder(areaOwner, real);
    if (hop != null) {
      return new CanvasTarget(SingleClickType.Hop, null, null, hop, false);
    }
    NotePadMeta note = noteUnder(areaOwner, real);
    if (note != null) {
      return new CanvasTarget(SingleClickType.Note, null, note, null, false);
    }
    TransformMeta transformMeta = transformUnder(areaOwner);
    if (transformMeta != null) {
      return new CanvasTarget(SingleClickType.Transform, transformMeta, null, null, false);
    }
    return new CanvasTarget(SingleClickType.Pipeline, null, null, null, false);
  }

  /** Selects the transform or note of {@code target} the way a left click on it would. */
  private void selectAsClicked(CanvasTarget target) {
    boolean changed = false;
    if (target.transform != null && !target.transform.isSelected()) {
      pipelineMeta.unselectAll();
      target.transform.setSelected(true);
      changed = true;
    } else if (target.note != null && !target.note.isSelected()) {
      pipelineMeta.unselectAll();
      target.note.setSelected(true);
      changed = true;
    }
    if (changed) {
      pipelineGridDelegate.onPipelineSelectionChanged();
      updateGui();
    }
  }

  /** The hop under the pointer: the hop line itself or one of the badges drawn on it. */
  private PipelineHopMeta hopUnder(AreaOwner areaOwner, Point real) {
    if (areaOwner == null) {
      return findPipelineHop(real.x, real.y);
    }
    if (areaOwner.getOwner() instanceof PipelineHopMeta owner) {
      return owner;
    }
    if (areaOwner.getParent() instanceof PipelineHopMeta parent) {
      return parent;
    }
    return switch (areaOwner.getAreaType()) {
      // Stream badges know their transforms, not their hop: the hop is the line they sit on.
      case HOP_INFO_ICON, HOP_ERROR_ICON, TRANSFORM_TARGET_HOP_ICON ->
          findPipelineHop(real.x, real.y);
      default -> null;
    };
  }

  private NotePadMeta noteUnder(AreaOwner areaOwner, Point real) {
    if (areaOwner == null) {
      return null;
    }
    return switch (areaOwner.getAreaType()) {
      case NOTE -> (NotePadMeta) areaOwner.getOwner();
      case NOTE_LINK -> pipelineMeta.getNote(real.x, real.y);
      default -> null;
    };
  }

  private static TransformMeta transformUnder(AreaOwner areaOwner) {
    if (areaOwner == null) {
      return null;
    }
    if (areaOwner.getOwner() instanceof TransformMeta owner) {
      return owner;
    }
    if (areaOwner.getParent() instanceof TransformMeta parent) {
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
   * Create a transform from a context-dialog action id at the given canvas coordinates (Hop Web DnD
   * drop path for issue #3111).
   *
   * @return true if a transform was created
   */
  public boolean placeFromContextDialogActionId(String actionId, int canvasX, int canvasY) {
    return placeFromContextDialogActionId(actionId, canvasX, canvasY, false);
  }

  public boolean placeFromContextDialogActionId(
      String actionId, int canvasX, int canvasY, boolean chainHop) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromId(actionId);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.TRANSFORM) {
      return false;
    }
    if (canvas == null || canvas.isDisposed()) {
      return false;
    }
    return placeTransformFromPalette(
        resolved.pluginId(), placementLocationFromCanvas(canvasX, canvasY), chainHop);
  }

  @Override
  public String getPaletteHostId() {
    return getId();
  }

  @Override
  public GuiActionFavorites.Kind getPaletteKind() {
    return GuiActionFavorites.Kind.TRANSFORM;
  }

  @Override
  public boolean placePaletteAction(String actionId, Point graphLocation, boolean chainHop) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromId(actionId);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.TRANSFORM) {
      return false;
    }
    // Keep a null location: placeTransformFromPalette then sits the item to the right of the
    // chain source. Filling in lastClick here is what put Shift-double-click at (0,0).
    return placeTransformFromPalette(resolved.pluginId(), graphLocation, chainHop);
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
    return "HopGuiPipelineGraph-Palette-" + getId();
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

  private boolean placeTransformFromPalette(String pluginId, Point location, boolean chainHop) {
    TransformMeta chainSource = chainHop ? resolveChainSource() : null;
    if (location == null) {
      location = chainHop ? locationAfter(chainSource) : getPaletteDropLocation();
    }
    int half = Math.max(iconSize / 2, 1);
    String pluginName = pluginId;
    try {
      IPlugin plugin =
          PluginRegistry.getInstance().findPluginWithId(TransformPluginType.class, pluginId);
      if (plugin != null && plugin.getName() != null) {
        pluginName = plugin.getName();
      }
    } catch (Exception e) {
      // Keep plugin id as name fallback.
    }

    TransformMeta transformMeta =
        pipelineTransformDelegate.newTransform(
            pipelineMeta, pluginId, pluginName, pluginName, false, true, location);
    if (transformMeta == null) {
      return false;
    }

    PipelineHopMeta hop = findPipelineHop(location.x + half, location.y + half, transformMeta);
    boolean split =
        hop != null
            && pipelineMeta.findPipelineHop(transformMeta, hop.getFromTransform()) == null
            && pipelineMeta.findPipelineHop(transformMeta, hop.getToTransform()) == null
            && pipelineMeta.findPipelineHop(hop.getToTransform(), transformMeta) == null
            && pipelineMeta.findPipelineHop(hop.getFromTransform(), transformMeta) == null;
    if (split) {
      currentTransform = transformMeta;
      splitHop(hop);
    } else if (chainHop
        && chainSource != null
        && chainSource != transformMeta
        && pipelineMeta.findPipelineHop(chainSource, transformMeta) == null) {
      pipelineHopDelegate.newHop(pipelineMeta, new PipelineHopMeta(chainSource, transformMeta));
    }

    lastChained = transformMeta;
    lastClick = new Point(location.x, location.y);
    pipelineMeta.unselectAll();
    transformMeta.setSelected(true);
    avoidContextDialog = true;
    pipelineGridDelegate.onPipelineSelectionChanged();
    updateGui();
    return true;
  }

  private TransformMeta resolveChainSource() {
    if (lastChained != null && pipelineMeta.findTransform(lastChained.getName()) == null) {
      lastChained = null;
    }
    List<TransformMeta> selected = pipelineMeta.getSelectedTransforms();
    if (selected != null && selected.size() == 1) {
      return selected.get(0);
    }
    if (lastChained != null) {
      return lastChained;
    }
    int n = pipelineMeta.nrTransforms();
    return n > 0 ? pipelineMeta.getTransform(n - 1) : null;
  }

  /**
   * Place the next chained transform to the right of {@code source}. When hopping from an existing
   * transform the new icon sits {@link GraphPalette#CHAIN_OFFSET_X} further right.
   */
  private Point locationAfter(TransformMeta source) {
    if (source == null) {
      Point p = pipelineMeta.getMaximum();
      p.x -= 100;
      p.x += 200;
      return p;
    }
    Point loc = source.getLocation();
    return new Point(loc.x + GraphPalette.CHAIN_OFFSET_X, loc.y);
  }

  /**
   * Start a placement drag from the context dialog (issue #3111). The dialog has already closed. A
   * ghost transform is created when the pointer first moves over the canvas so the icon is visible
   * while dragging; it is committed on mouse-up or removed on cancel. Used by native Hop GUI (not
   * Hop Web DnD).
   *
   * @param action the selected GuiAction (must be a placeable transform create action)
   * @return true if this graph accepted the placement gesture
   */
  public boolean beginPlacementDragFromAction(GuiAction action) {
    GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromAction(action);
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.TRANSFORM) {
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
    // If the pointer is already over the canvas, show the ghost immediately.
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

  /** Create/move the ghost transform under the pointer while placing from the context dialog. */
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

    // Hop-split preview (same rules as dragging an existing transform).
    PipelineHopMeta hi =
        findPipelineHop(location.x + half, location.y + half, pendingPlacementGhost);
    if (hi != null
        && pipelineMeta.findPipelineHop(pendingPlacementGhost, hi.getFromTransform()) == null
        && pipelineMeta.findPipelineHop(pendingPlacementGhost, hi.getToTransform()) == null
        && pipelineMeta.findPipelineHop(hi.getToTransform(), pendingPlacementGhost) == null
        && pipelineMeta.findPipelineHop(hi.getFromTransform(), pendingPlacementGhost) == null) {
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
    if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.TRANSFORM) {
      return;
    }
    String pluginName = pendingPlacementAction.getName();
    TransformMeta transformMeta =
        pipelineTransformDelegate.newTransform(
            pipelineMeta, resolved.pluginId(), pluginName, pluginName, false, true, location);
    if (transformMeta == null) {
      return;
    }
    pipelineMeta.unselectAll();
    transformMeta.setSelected(true);
    pendingPlacementGhost = transformMeta;
    selectedTransform = transformMeta;
    currentTransform = transformMeta;
    selectedTransforms = pipelineMeta.getSelectedTransforms();
    canvas.setData("mode", "drag");
    pipelineGridDelegate.onPipelineSelectionChanged();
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
    TransformMeta ghost = pendingPlacementGhost;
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

    // Drop outside the canvas cancels: remove ghost if we already created one for preview.
    if (!overCanvas) {
      clearPendingPlacementHopSplitHighlight();
      if (ghost != null) {
        pipelineTransformDelegate.delTransform(pipelineMeta, ghost);
      }
      selectedTransform = null;
      currentTransform = null;
      selectedTransforms = null;
      avoidContextDialog = true;
      updateGui();
      return;
    }

    Point location = placementLocationFromCanvas(canvasPos.x, canvasPos.y);
    int half = Math.max(iconSize / 2, 1);

    TransformMeta transformMeta = ghost;
    if (transformMeta == null) {
      // Never moved over the canvas before drop — create at the drop point.
      GuiActionFavorites.KindAndPluginId resolved = GuiActionFavorites.resolveFromAction(action);
      if (resolved == null || resolved.kind() != GuiActionFavorites.Kind.TRANSFORM) {
        return;
      }
      transformMeta =
          pipelineTransformDelegate.newTransform(
              pipelineMeta,
              resolved.pluginId(),
              action.getName(),
              action.getName(),
              false,
              true,
              location);
      if (transformMeta == null) {
        return;
      }
    } else {
      PropsUi.setLocation(transformMeta, location.x, location.y);
    }

    boolean doSplit =
        pendingPlacementLastHopSplit != null && pendingPlacementLastHopSplit.isSplit();
    clearPendingPlacementHopSplitHighlight();
    if (doSplit) {
      PipelineHopMeta hop = findPipelineHop(location.x + half, location.y + half, transformMeta);
      if (hop != null) {
        currentTransform = transformMeta;
        splitHop(hop);
      }
    }

    pipelineMeta.unselectAll();
    transformMeta.setSelected(true);
    selectedTransform = null;
    currentTransform = null;
    selectedTransforms = null;
    avoidContextDialog = true;
    pipelineGridDelegate.onPipelineSelectionChanged();
    updateGui();
  }

  private void cancelPendingPlacement() {
    TransformMeta ghost = pendingPlacementGhost;
    pendingPlacementAction = null;
    pendingPlacementGhost = null;
    clearPendingPlacementHopSplitHighlight();
    removePlacementDragFilters();
    if (canvas != null && !canvas.isDisposed()) {
      canvas.setData("mode", "null");
    }
    setCursor(null);
    selectedTransform = null;
    currentTransform = null;
    selectedTransforms = null;
    if (ghost != null) {
      pipelineTransformDelegate.delTransform(pipelineMeta, ghost);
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

  private void splitHop(PipelineHopMeta hop) {
    if (pipelineMeta.isMultipleCopiesTargetSplit(hop, currentTransform, getVariables())) {
      if (hop != null) {
        hop.setSplit(false);
      }
      if (lastHopSplit == hop) {
        lastHopSplit = null;
      }
      showMultipleCopiesNotAllowedDialog();
      splitHop = false;
      return;
    }

    int id = 0;
    if (!hopGui.getProps().getAutoSplit()) {
      MessageDialogWithToggle md =
          new MessageDialogWithToggle(
              hopShell(),
              BaseMessages.getString(PKG, "PipelineGraph.Dialog.SplitHop.Title"),
              BaseMessages.getString(PKG, "PipelineGraph.Dialog.SplitHop.Message")
                  + Const.CR
                  + hop.toString(),
              SWT.ICON_QUESTION,
              new String[] {
                BaseMessages.getString(PKG, "System.Button.Yes"),
                BaseMessages.getString(PKG, "System.Button.No")
              },
              BaseMessages.getString(PKG, "PipelineGraph.Dialog.Option.SplitHop.DoNotAskAgain"),
              hopGui.getProps().getAutoSplit());
      id = md.open();
      hopGui.getProps().setAutoSplit(md.getToggleState());
    }

    if ((id & 0xFF) == 0) { // Means: "Yes" button clicked!
      pipelineTransformDelegate.insertTransform(pipelineMeta, hop, currentTransform);
      redraw();
    }
    // Discard this hop-split attempt.
    splitHop = false;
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

    currentMouseX = real.x;
    currentMouseY = real.y;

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
    Resize resizeOver = resize;

    try {
      HopGuiPipelineGraphExtension ext =
          new HopGuiPipelineGraphExtension(this, event, real, areaOwner);
      ExtensionPointHandler.callExtensionPoint(
          LogChannel.GENERAL, variables, HopExtensionPoint.PipelineGraphMouseMoved.id, ext);
      if (ext.isPreventingDefault()) {
        return;
      }
    } catch (Exception ex) {
      LogChannel.GENERAL.logError("Error calling PipelineGraphMouseMoved extension point", ex);
    }

    boolean interactionInProgress =
        startHopTransform != null || selectionRegion != null || dragSelection;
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
        && currentTransform != null
        && iconOffset != null
        && !iconDragCommitted
        && iconDragStartScreen != null
        && startHopTransform == null
        && selectionRegion == null
        && (event.stateMask & SWT.BUTTON1) != 0) {
      int dx = event.x - iconDragStartScreen.x;
      int dy = event.y - iconDragStartScreen.y;
      int thresholdSq = ICON_DRAG_THRESHOLD_PX * ICON_DRAG_THRESHOLD_PX;
      if (dx * dx + dy * dy > thresholdSq) {
        iconDragCommitted = true;
        markPositionUndoPoint();
        canvas.setData("mode", "drag");
        dragSelection = true;
        selectedTransforms = pipelineMeta.getSelectedTransforms();
        selectedTransform = currentTransform;
        pipelineGridDelegate.onPipelineSelectionChanged();
        for (ITransformSelectionListener listener : currentTransformListeners) {
          listener.onUpdateSelection(currentTransform);
        }
      }
    }

    //
    // First see if the icon we clicked on was selected.
    // If the icon was not selected, we should un-select all other
    // icons, selected and move only the one icon
    //
    if (selectedTransform != null && !selectedTransform.isSelected()) {
      pipelineMeta.unselectAll();
      selectedTransform.setSelected(true);
      selectedTransforms = new ArrayList<>();
      selectedTransforms.add(selectedTransform);
      previousTransformLocations = new Point[] {selectedTransform.getLocation()};
      // Track that a transform was selected
      pipelineGridDelegate.onPipelineSelectionChanged();
      doRedraw = true;
    } else if (selectedNote != null && !selectedNote.isSelected()) {
      pipelineMeta.unselectAll();
      selectedNote.setSelected(true);
      selectedNotes = new ArrayList<>();
      selectedNotes.add(selectedNote);
      previousNoteLocations = new Point[] {selectedNote.getLocation()};
      // Track that a note was selected
      pipelineGridDelegate.onPipelineSelectionChanged();
      doRedraw = true;
    } else if (selectionRegion != null
        && startHopTransform == null
        && (event.stateMask & SWT.BUTTON1) != 0) {
      // Did we select a region...?
      //
      selectionRegion.width = real.x - selectionRegion.x;
      selectionRegion.height = real.y - selectionRegion.y;
      doRedraw = true;
    } else if (selectedTransform != null
        && lastButton == 1
        && !shift
        && startHopTransform == null) {
      //
      // One or more icons are selected and moved around...
      //
      // new : new position of the ICON (not the mouse pointer) dx : difference with previous
      // position
      //
      int dx = icon.x - selectedTransform.getLocation().x;
      int dy = icon.y - selectedTransform.getLocation().y;

      // See if we have a hop-split candidate
      //
      PipelineHopMeta hi =
          findPipelineHop(icon.x + iconSize / 2, icon.y + iconSize / 2, selectedTransform);
      if (hi != null) {
        // OK, we want to split the hop in 2

        // Check if we can split A-->--B and insert the selected transform C if
        // C-->--A or C-->--B or A-->--C or B-->--C don't exists...
        //
        if (pipelineMeta.findPipelineHop(selectedTransform, hi.getFromTransform()) == null
            && pipelineMeta.findPipelineHop(selectedTransform, hi.getToTransform()) == null
            && pipelineMeta.findPipelineHop(hi.getToTransform(), selectedTransform) == null
            && pipelineMeta.findPipelineHop(hi.getFromTransform(), selectedTransform) == null) {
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
    } else if ((startHopTransform != null && endHopTransform == null)
        || (endHopTransform != null && startHopTransform == null)) {

      // Are we creating a new hop with the middle button or pressing SHIFT?
      //
      TransformMeta transformMeta = pipelineMeta.getTransform(real.x, real.y, iconSize);
      endHopLocation = new Point(real.x, real.y);
      if (transformMeta != null) {
        ITransformIOMeta ioMeta = transformMeta.getTransform().getTransformIOMeta();

        // Checks if mouse over another transformn
        if ((startHopTransform != null && !startHopTransform.equals(transformMeta))
            || (endHopTransform != null && !endHopTransform.equals(transformMeta))) {

          if (startHopTransform != null) {

            // Check if the transform accepts main input. Info streams are still allowed; the hop
            // dialog / stream menu handles that case. If not, we can't create a new hop...
            //
            boolean allowsInfoHop = !ioMeta.getInfoStreams().isEmpty();
            PipelineHopMeta probe = new PipelineHopMeta(startHopTransform, transformMeta);
            if (pipelineMeta.isDisallowedMainInputHop(probe) && !allowsInfoHop) {
              forbiddenTransform = transformMeta;
              toolTip.setText(
                  BaseMessages.getString(
                      PKG, "PipelineGraph.Dialog.TransformDoesNotAcceptInput.Tooltip"));
              showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
            }
            // Check if the hop already exists
            else if (pipelineMeta.findPipelineHop(startHopTransform, transformMeta, true) != null) {
              forbiddenTransform = transformMeta;
              toolTip.setText(BaseMessages.getString(PKG, "HopGui.Dialog.HopExists.Message"));
              showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
            }
            // Check if the hop candidate creates a loop
            else {
              candidate = new PipelineHopMeta(startHopTransform, transformMeta);
              pipelineMeta.addPipelineHop(candidate);
              boolean hasLoop = pipelineMeta.hasLoop(transformMeta);
              pipelineMeta.removePipelineHop(candidate);

              if (hasLoop) {
                candidate = null;
                forbiddenTransform = transformMeta;
                toolTip.setText(
                    BaseMessages.getString(PKG, PIPELINE_GRAPH_DIALOG_HOP_CAUSES_LOOP_MESSAGE));
                showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
              }
            }
          } else {
            if (ioMeta.isOutputProducer()) {
              candidate = new PipelineHopMeta(transformMeta, endHopTransform);
              endHopLocation = null;
            } else {
              forbiddenTransform = transformMeta;
              toolTip.setText(
                  "This transform doesn't pass any output to other transforms. (except perhaps for targeted output)");
              showToolTip(new org.eclipse.swt.graphics.Point(event.x, event.y));
            }
          }
        }
      } else {
        candidate = null;
        forbiddenTransform = null;
      }

      doRedraw = true;
    }

    // Move around notes and transforms
    //
    if (selectedNote != null && lastButton == 1 && !shift && resize == null) {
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
    if (this.startHopTransform == null && this.selectionRegion == null && !dragSelection) {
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
          || this.findPipelineHop(real.x, real.y) != null) {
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
    toolTip.setVisible(false);
    Point real = screen2real(event.x, event.y);

    // Show a tool tip upon mouse-over of an object on the canvas
    setToolTip(real.x, real.y, event.x, event.y);
  }

  protected void moveSelected(int dx, int dy) {
    if (!canEditGraph()) {
      return;
    }
    selectedNotes = pipelineMeta.getSelectedNotes();
    selectedTransforms = pipelineMeta.getSelectedTransforms();

    // Check minimum location of selected elements
    if (selectedTransforms != null) {
      for (TransformMeta transformMeta : selectedTransforms) {
        Point location = transformMeta.getLocation();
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

    // Adjust location of selected transforms...
    if (selectedTransforms != null) {
      for (TransformMeta transformMeta : selectedTransforms) {
        PropsUi.setLocation(
            transformMeta, transformMeta.getLocation().x + dx, transformMeta.getLocation().y + dy);
      }
    }
    // Adjust location of selected hops...
    if (selectedNotes != null) {
      for (NotePadMeta notePadMeta : selectedNotes) {
        PropsUi.setLocation(
            notePadMeta, notePadMeta.getLocation().x + dx, notePadMeta.getLocation().y + dy);
      }
    }
  }

  /** Move the selected transforms and notes with the arrow keys, as a single undo action. */
  @Override
  protected boolean nudgeSelectedElements(int dx, int dy) {
    List<TransformMeta> transforms = pipelineMeta.getSelectedTransforms();
    List<NotePadMeta> notes = pipelineMeta.getSelectedNotes();
    if (Utils.isEmpty(transforms) && Utils.isEmpty(notes)) {
      return false;
    }

    Point[] transformsBefore = captureLocations(transforms);
    Point[] notesBefore = captureNoteLocations(notes);
    byte[] beforeSnapshot = captureUndoSnapshot();

    moveSelected(dx, dy);

    Point[] transformsAfter = captureLocations(transforms);
    Point[] notesAfter = captureNoteLocations(notes);
    if (Arrays.equals(transformsBefore, transformsAfter)
        && Arrays.equals(notesBefore, notesAfter)) {
      // Nothing moved: the selection is up against the top or left side of the canvas.
      return true;
    }

    commitDialogUndo(beforeSnapshot);
    pipelineMeta.setChanged();
    updateGui();
    return true;
  }

  private void addCandidateAsHop(int mouseX, int mouseY) {

    if (candidate == null) {
      return;
    }

    boolean forward = startHopTransform != null;
    TransformMeta fromTransform = candidate.getFromTransform();
    TransformMeta toTransform = candidate.getToTransform();

    // A couple of sanity checks...
    //
    if (fromTransform == null || toTransform == null || fromTransform.equals(toTransform)) {
      return; // Don't add
    }

    // For middle-button drag, mouseUp doesn't update currentTransform (no second mouseDown).
    // Ensure it points to the transform the user released on so the stream checks below match.
    currentTransform = forward ? toTransform : fromTransform;

    // See what the options are.
    // - Does the source transform has multiple stream options?
    // - Does the target transform have multiple input stream options?
    //
    List<IStream> streams = new ArrayList<>();

    ITransformIOMeta fromIoMeta = fromTransform.getTransform().getTransformIOMeta();
    List<IStream> targetStreams = fromIoMeta.getTargetStreams();
    if (forward) {
      streams.addAll(targetStreams);
    }

    ITransformIOMeta toIoMeta = toTransform.getTransform().getTransformIOMeta();
    List<IStream> infoStreams = toIoMeta.getInfoStreams();
    if (!forward) {
      streams.addAll(infoStreams);
    }

    if (forward) {
      if (fromIoMeta.isOutputProducer() && toTransform.equals(currentTransform)) {
        streams.add(
            new Stream(
                StreamType.OUTPUT,
                fromTransform,
                BaseMessages.getString(PKG, "HopGui.Hop.MainOutputOfTransform"),
                StreamIcon.OUTPUT,
                null));
      }

      if (fromTransform.supportsErrorHandling() && toTransform.equals(currentTransform)) {
        streams.add(
            new Stream(
                StreamType.ERROR,
                fromTransform,
                BaseMessages.getString(PKG, "HopGui.Hop.ErrorHandlingOfTransform"),
                StreamIcon.ERROR,
                null));
      }
    } else {
      if (toIoMeta.isInputAcceptor() && fromTransform.equals(currentTransform)) {
        streams.add(
            new Stream(
                StreamType.INPUT,
                toTransform,
                BaseMessages.getString(PKG, "HopGui.Hop.MainInputOfTransform"),
                StreamIcon.INPUT,
                null));
      }

      if (fromTransform.supportsErrorHandling() && fromTransform.equals(currentTransform)) {
        streams.add(
            new Stream(
                StreamType.ERROR,
                fromTransform,
                BaseMessages.getString(PKG, "HopGui.Hop.ErrorHandlingOfTransform"),
                StreamIcon.ERROR,
                null));
      }
    }

    // Targets can be dynamically added to this transform...
    //
    if (forward) {
      streams.addAll(fromTransform.getTransform().getOptionalStreams());
    } else {
      streams.addAll(toTransform.getTransform().getOptionalStreams());
    }

    // Show a list of options on the canvas...
    //
    if (streams.size() > 1) {
      // Show a pop-up menu with all the possible options...
      //
      Menu menu = new Menu(canvas);
      for (final IStream stream : streams) {
        MenuItem item = new MenuItem(menu, SWT.NONE);
        item.setText(Const.NVL(stream.getDescription(), ""));
        item.setImage(getImageFor(stream));
        item.addSelectionListener(
            new SelectionAdapter() {
              @Override
              public void widgetSelected(SelectionEvent e) {
                addHop(stream);
              }
            });
      }
      menu.setLocation(canvas.toDisplay(mouseX, mouseY));
      menu.setVisible(true);

      return;
    }
    if (streams.size() == 1) {
      addHop(streams.get(0));
    } else {
      return;
    }

    selectedTransforms = null;
    startHopTransform = null;
    endHopLocation = null;
    startErrorHopTransform = false;
  }

  private Image getImageFor(IStream stream) {
    Display disp = hopDisplay();
    SwtUniversalImage swtImage =
        SwtGc.getNativeImage(BasePainter.getStreamIconImage(stream.getStreamIcon(), true));
    assert swtImage != null;
    return swtImage.getAsBitmapForSize(disp, ConstUi.SMALL_ICON_SIZE, ConstUi.SMALL_ICON_SIZE);
  }

  protected void addHop(IStream stream) {
    if (candidate == null) {
      return;
    }

    startHopTransform = null;
    endHopLocation = null;

    switch (stream.getStreamType()) {
      case ERROR:
        addErrorHop();
        candidate.setErrorHop(true);
        pipelineHopDelegate.newHop(pipelineMeta, candidate);
        break;
      case INPUT:
        pipelineHopDelegate.newHop(pipelineMeta, candidate);
        break;
      case OUTPUT:
        TransformErrorMeta transformErrorMeta =
            candidate.getFromTransform().getTransformErrorMeta();
        if (transformErrorMeta != null
            && transformErrorMeta.getTargetTransform() != null
            && transformErrorMeta.getTargetTransform().equals(candidate.getToTransform())) {
          candidate.getFromTransform().setTransformErrorMeta(null);
        }
        pipelineHopDelegate.newHop(pipelineMeta, candidate);
        break;
      case INFO:
        stream.setTransformMeta(candidate.getFromTransform());
        candidate.getToTransform().getTransform().handleStreamSelection(stream);
        pipelineHopDelegate.newHop(pipelineMeta, candidate);
        break;
      case TARGET:
        // Named targets receive rows on copy 0 only. Refuse before the target is recorded.
        if (pipelineMeta.hasMultipleCopies(candidate.getToTransform(), getVariables())) {
          showMultipleCopiesNotAllowedDialog();
          break;
        }
        // We connect a target of the source transform to an output transform...
        //
        stream.setTransformMeta(candidate.getToTransform());
        candidate.getFromTransform().getTransform().handleStreamSelection(stream);
        pipelineHopDelegate.newHop(pipelineMeta, candidate);
        break;
      default:
        break;
    }
    clearSettings();
  }

  private void addErrorHop() {
    // Automatically configure the transform error handling too!
    //
    if (candidate == null || candidate.getFromTransform() == null) {
      return;
    }
    TransformErrorMeta errorMeta = candidate.getFromTransform().getTransformErrorMeta();
    if (errorMeta == null) {
      errorMeta = new TransformErrorMeta(candidate.getFromTransform());
    }
    errorMeta.setEnabled(true);
    errorMeta.setTargetTransform(candidate.getToTransform());
    applyDefaultErrorHandlingFieldNames(errorMeta);
    candidate.getFromTransform().setTransformErrorMeta(errorMeta);
  }

  private static void applyDefaultErrorHandlingFieldNames(TransformErrorMeta errorMeta) {
    // error nr
    if (Utils.isEmpty(errorMeta.getNrErrorsValueName())) {
      errorMeta.setNrErrorsValueName(TransformErrorMeta.FIELD_ERROR_ROW);
    }

    // error code
    if (Utils.isEmpty(errorMeta.getErrorCodesValueName())) {
      errorMeta.setErrorCodesValueName(TransformErrorMeta.FIELD_ERROR_CODE);
    }

    // error description
    if (Utils.isEmpty(errorMeta.getErrorDescriptionsValueName())) {
      errorMeta.setErrorDescriptionsValueName(TransformErrorMeta.FIELD_ERROR_DESCRIPTION);
    }
  }

  @Override
  public void mouseEnter(MouseEvent arg0) {
    // Do nothing
  }

  @Override
  public void mouseExit(MouseEvent arg0) {
    // Do nothing
  }

  protected void asyncRedraw() {
    hopDisplay()
        .asyncExec(
            () -> {
              if (!HopGuiPipelineGraph.this.isDisposed()) {
                HopGuiPipelineGraph.this.redraw();
              }
            });
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_LEVEL,
      label = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.Zoom",
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.ZoomInOut.Tooltip",
      type = GuiToolbarElementType.COMBO,
      alignRight = true,
      comboValuesMethod = "getZoomLevels")
  public void zoomLevel() {
    readMagnification();
    redraw();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_IN,
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.ZoomIn.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-in.svg")
  public void zoomIn() {
    super.zoomIn();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_OUT,
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.ZoomOut.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-out.svg")
  public void zoomOut() {
    super.zoomOut();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_TO_FIT,
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.ZoomFitToScreen.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-fit.svg")
  public void zoomFitToScreen() {
    super.zoomFitToScreen();
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ZOOM_100PCT,
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.Zoom100.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/zoom-100.svg")
  public void zoom100Percent() {
    super.zoom100Percent();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_AUTO_LAYOUT,
      toolTip = "i18n::HopGuiPipelineGraph.GuiAction.AutoLayout.Tooltip",
      type = GuiToolbarElementType.BUTTON,
      image = "ui/images/auto-layout.svg")
  public void autoLayoutPipeline(Event e) {
    // Click arranges the whole graph; Shift-click arranges only the selected transforms.
    boolean selectionOnly = e != null && (e.stateMask & SWT.SHIFT) != 0;
    applyAutoLayout(selectionOnly);
  }

  @GuiKeyboardShortcut(control = true, shift = true, key = 'l')
  @GuiOsxKeyboardShortcut(command = true, shift = true, key = 'l')
  public void autoLayoutPipelineShortcut() {
    applyAutoLayout(false);
  }

  /**
   * Auto-layout the pipeline, recording all the moves as a single undo action.
   *
   * @param selectionOnly when true only the selected transforms are arranged (anchored to where the
   *     selection was); otherwise the whole pipeline is arranged.
   */
  private void applyAutoLayout(boolean selectionOnly) {
    selectionRegion = null;

    List<TransformMeta> subset = null;
    if (selectionOnly) {
      subset = pipelineMeta.getSelectedTransforms();
      if (subset == null || subset.size() < 2) {
        return; // Nothing meaningful to arrange.
      }
    } else if (pipelineMeta.nrTransforms() == 0) {
      return;
    }

    byte[] beforeSnapshot = captureUndoSnapshot();
    PipelineMetaLayout.layout(pipelineMeta, PropsUi.getInstance().getAutoLayoutOptions(), subset);
    commitDialogUndo(beforeSnapshot);

    pipelineMeta.setChanged();
    updateGui();
  }

  private static Point[] captureLocations(List<TransformMeta> transforms) {
    Point[] points = new Point[transforms.size()];
    for (int i = 0; i < transforms.size(); i++) {
      Point p = transforms.get(i).getLocation();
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

  public List<String> getZoomLevels() {
    return Arrays.asList(PipelinePainter.magnificationDescriptions);
  }

  /**
   * Lets the user pick which engine they are designing for. The selection persists across Hop
   * restarts via {@code hop-config.json} and the right-click palette filters out transforms the
   * engine marks UNSUPPORTED. "All engines" disables the filter — the canonical default for new
   * users.
   */
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DESIGN_ENGINE,
      label = "Design for:",
      toolTip =
          "Filter the right-click transform palette to the engine you are designing for. The selection persists across restarts.",
      type = GuiToolbarElementType.COMBO,
      alignRight = true,
      comboValuesMethod = "getDesignEngineLabels")
  public void designEngineChanged() {
    Combo combo = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_DESIGN_ENGINE);
    if (combo == null || combo.isDisposed()) {
      return;
    }
    String selected = combo.getText();
    String engineId = PaletteEngineFilter.getPipelineEngineIdForLabel(selected);
    PaletteEngineFilter.setPipelineDesignEngineId(engineId);
    if (paletteTree != null && !paletteTree.isDisposed()) {
      paletteTree.refresh();
    }
    // Painter plugins can draw for the engine designed for
    redraw();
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
    return PaletteEngineFilter.getPipelineEngineLabels();
  }

  /**
   * Dispose the combo ToolItem and the preceding label-separator ToolItem the toolbar framework
   * inserts for any item whose {@code @GuiToolbarElement.label} is non-empty (see {@code
   * GuiToolbarWidgets.addToolbarWidgetsToToolBar}). Without removing the leading label-separator
   * the "Design for:" CLabel hangs around with no widget next to it.
   */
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
    String engineId = PaletteEngineFilter.getPipelineDesignEngineId();
    combo.setText(PaletteEngineFilter.getPipelineEngineLabelForId(engineId));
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
      if (PaletteEngineFilter.shouldShowPipelineComboFilter()) {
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
    Combo combo = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_ZOOM_LEVEL);
    if (combo == null || combo.isDisposed()) {
      return;
    }
    String newString = Math.round(magnification * 100) + "%";
    String oldString = combo.getText();
    if (!newString.equals(oldString)) {
      combo.setText(Math.round(magnification * 100) + "%");
    }
  }

  /** Allows for magnifying to any percentage entered by the user... */
  private void readMagnification() {
    Combo zoomLabel = (Combo) toolBarWidgets.getWidgetsMap().get(TOOLBAR_ITEM_ZOOM_LEVEL);
    if (zoomLabel == null) {
      return;
    }
    String possibleText = zoomLabel.getText().replace("%", "");

    float possibleFloatMagnification;
    try {
      possibleFloatMagnification = Float.parseFloat(possibleText) / 100;
      magnification = possibleFloatMagnification;
      if (zoomLabel.getText().indexOf('%') < 0) {
        zoomLabel.setText(zoomLabel.getText().concat("%"));
      }
    } catch (Exception e) {
      modalMessageDialog(
          BaseMessages.getString(PKG, "PipelineGraph.Dialog.InvalidZoomMeasurement.Title"),
          BaseMessages.getString(
              PKG, "PipelineGraph.Dialog.InvalidZoomMeasurement.Message", zoomLabel.getText()),
          SWT.YES | SWT.ICON_ERROR);
    }

    canvas.setFocus();
    redraw();
  }

  protected void hideToolTips() {
    toolTip.setVisible(false);
  }

  /**
   * Select all the transforms and notes in a certain (screen) rectangle
   *
   * @param rect The selection area as a rectangle
   */
  public void selectInRect(PipelineMeta pipelineMeta, Rectangle rect) {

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

    for (TransformMeta transform : pipelineMeta.getTransforms()) {
      if (rect.contains(transform.getLocation())) {
        transform.setSelected(true);
      }
    }
    for (NotePadMeta note : pipelineMeta.getNotes()) {
      Point a = note.getLocation();
      Point b = new Point(a.x + note.width, a.y + note.height);
      if (rect.contains(a) && rect.contains(b)) {
        note.setSelected(true);
      }
    }
  }

  @Override
  public boolean setFocus() {
    return canvas != null && !canvas.isDisposed() && canvas.setFocus();
  }

  /**
   * Drop the hop that was being drawn. Every field the gesture touched goes back to its initial
   * value, including the transform the mouse went down on: a stale one makes the next mouse-up look
   * like a click on that transform.
   */
  private void cancelHopCandidate() {
    canvas.setData("mode", "null");
    canvas.setData(START_HOP_NODE, null);
    startHopTransform = null;
    endHopTransform = null;
    endHopLocation = null;
    candidate = null;
    candidateHopType = null;
    startErrorHopTransform = false;
    forbiddenTransform = null;
    currentTransform = null;
  }

  public void clearSettings() {
    selectedTransform = null;
    currentTransform = null;
    forbiddenTransform = null;
    selectedNote = null;
    selectedTransforms = null;
    selectionRegion = null;
    candidate = null;
    lastHopSplit = null;
    lastButton = 0;
    iconOffset = null;
    dragSelection = false;
    iconDragStartScreen = null;
    iconDragCommitted = false;
    outputDataPressed = false;
    debugBufferPressed = false;
    canvas.setData("mode", "null");
    canvas.setData(START_HOP_NODE, null);
    startHopTransform = null;
    endHopTransform = null;
    endHopLocation = null;
    pipelineMeta.unselectAll();
    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      hop.setSplit(false);
    }
  }

  /**
   * See if location (x,y) is on a line between two transforms: the hop!
   *
   * @param x coordinate
   * @param y coordinate
   * @return the pipeline hop on the specified location, otherwise: null
   */
  protected PipelineHopMeta findPipelineHop(int x, int y) {
    return findPipelineHop(x, y, null);
  }

  /**
   * See if location (x,y) is on a line between two transforms: the hop!
   *
   * @param x coordinate
   * @param y coordinate
   * @param exclude the transform to exclude from the hops (from or to location). Specify null if no
   *     transform is to be excluded.
   * @return the pipeline hop on the specified location, otherwise: null
   */
  private PipelineHopMeta findPipelineHop(int x, int y, TransformMeta exclude) {
    PipelineHopMeta online = null;
    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      TransformMeta fs = hop.getFromTransform();
      TransformMeta ts = hop.getToTransform();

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

  private int[] getLine(TransformMeta fs, TransformMeta ts) {
    Point from = fs.getLocation();
    Point to = ts.getLocation();

    int x1 = from.x + iconSize / 2;
    int y1 = from.y + iconSize / 2;

    int x2 = to.x + iconSize / 2;
    int y2 = to.y + iconSize / 2;

    return new int[] {x1, y1, x2, y2};
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-90000-transform-help",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::System.Button.Help",
      tooltip = "i18n::System.Tooltip.Help",
      image = "ui/images/help.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void openTransformHelp(HopGuiPipelineTransformContext context) {
    IPlugin plugin =
        PluginRegistry.getInstance()
            .getPlugin(TransformPluginType.class, context.getTransformMeta().getPluginId());

    HelpUtils.openHelp(getShell(), plugin);
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-11000-layout-check",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "Layout Check",
      tooltip = "Check that the row layouts of all previous transforms are identical",
      image = "ui/images/check.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "1")
  public void layoutCheck(HopGuiPipelineTransformContext context) {
    pipelineHopDelegate.checkLayoutOfTransformInput(
        context.getTransformMeta(), context.getPipelineMeta());
  }

  public boolean isLayoutIdentical(IRowMeta rm1, IRowMeta rm2) {
    if (rm1 == null || rm2 == null) {
      return rm1 == rm2;
    }
    if (rm1.size() != rm2.size()) {
      return false;
    }
    for (int i = 0; i < rm1.size(); i++) {
      IValueMeta vm1 = rm1.getValueMeta(i);
      IValueMeta vm2 = rm2.getValueMeta(i);
      if (!vm1.getName().equalsIgnoreCase(vm2.getName())) {
        return false;
      }
      if (vm1.getType() != vm2.getType()) {
        return false;
      }
    }
    return true;
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10100-transform-detach",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.DetachTransform.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.DetachTransform.Tooltip",
      image = "ui/images/hop-delete.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void detachTransform(HopGuiPipelineTransformContext context) {
    TransformMeta transformMeta = context.getTransformMeta();
    PipelineHopMeta fromHop = pipelineMeta.findPipelineHopTo(transformMeta);
    PipelineHopMeta toHop = pipelineMeta.findPipelineHopFrom(transformMeta);

    List<PipelineHopMeta> removedHops = new ArrayList<>();
    for (int i = pipelineMeta.nrPipelineHops() - 1; i >= 0; i--) {
      PipelineHopMeta hop = pipelineMeta.getPipelineHop(i);
      if (transformMeta.equals(hop.getFromTransform())
          || transformMeta.equals(hop.getToTransform())) {
        removedHops.add(hop);
        hopGui.undoDelegate.addUndoNew(pipelineMeta, new PipelineHopMeta[] {hop}, new int[] {i});
        pipelineMeta.removePipelineHop(i);
      }
    }

    // If the transform was part of a chain, re-connect it.
    //
    TransformMeta newUpstream = null;
    if (fromHop != null && toHop != null) {
      newUpstream = fromHop.getFromTransform();
      pipelineHopDelegate.newHop(
          pipelineMeta, new PipelineHopMeta(newUpstream, toHop.getToTransform()));

      // Input side: point info streams of the new downstream that were reading from the detached
      // transform to the new upstream, keeping stored source names in sync via
      // handleStreamSelection.
      TransformMeta targetTransform = toHop.getToTransform();
      if (targetTransform != null
          && targetTransform.getTransform() != null
          && newUpstream != null) {
        ITransformIOMeta toIo = targetTransform.getTransform().getTransformIOMeta();
        if (toIo != null) {
          for (IStream stream : toIo.getInfoStreams()) {
            if (stream.getTransformMeta() != null
                && stream.getTransformMeta().equals(transformMeta)) {
              stream.setTransformMeta(newUpstream);
              stream.setSubject(newUpstream.getName());
              targetTransform.getTransform().handleStreamSelection(stream);
            }
          }
        }
      }

      // Output side: point target streams of the new upstream that were pointing to the detached
      // transform to the new downstream, keeping stored target names in sync via
      // handleStreamSelection. This is the mirror of the input-side handling above and ensures
      // transforms like Switch Case update their stored case-target names correctly on detach.
      if (newUpstream != null && newUpstream.getTransform() != null) {
        ITransformIOMeta fromIo = newUpstream.getTransform().getTransformIOMeta();
        if (fromIo != null) {
          TransformMeta newDownstream = toHop.getToTransform();
          for (IStream stream : fromIo.getTargetStreams()) {
            if (stream.getTransformMeta() != null
                && stream.getTransformMeta().equals(transformMeta)
                && newDownstream != null) {
              stream.setTransformMeta(newDownstream);
              stream.setSubject(newDownstream.getName());
              newUpstream.getTransform().handleStreamSelection(stream);
            }
          }
        }
      }
    }

    // For upstream transforms that had a hop pointing TO the detached transform, clear the stale
    // target reference when it was not already redirected via handleStreamSelection above.
    // This covers the "leaf detach" case (no toHop) where no new downstream exists to reconnect to.
    for (PipelineHopMeta hop : removedHops) {
      TransformMeta from = hop.getFromTransform();
      TransformMeta to = hop.getToTransform();
      if (to != null
          && to.equals(transformMeta)
          && from != null
          && !from.equals(transformMeta)
          && from.getTransform() != null) {
        boolean handledByReconnect = fromHop != null && toHop != null && hop == fromHop;
        if (!handledByReconnect) {
          from.getTransform().cleanAfterHopFromRemove(transformMeta);
        }
      }
    }

    // After the topology change, let the downstream transforms re-resolve their info/target stream
    // names against the updated pipeline.
    for (PipelineHopMeta hop : removedHops) {
      TransformMeta toTransform = hop.getToTransform();
      if (toTransform != null
          && toTransform.getTransform() != null
          && !toTransform.equals(transformMeta)) {
        toTransform.getTransform().searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
      }
    }

    updateGui();
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10700-partitioning",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.Partitioning.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.Partitioning.Tooltip",
      image = "ui/images/partition_schema.svg",
      category = "Data routing",
      categoryOrder = "2")
  public void partitioning(HopGuiPipelineTransformContext context) {
    pipelineTransformDelegate.editTransformPartitioning(pipelineMeta, context.getTransformMeta());
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ERROR_HANDLING,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.ErrorHandling.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.ErrorHandling.Tooltip",
      image = "ui/images/error.svg",
      category = "Data routing",
      categoryOrder = "2")
  public void errorHandling(HopGuiPipelineTransformContext context) {
    pipelineTransformDelegate.editTransformErrorHandling(pipelineMeta, context.getTransformMeta());
  }

  public void newHopChoice() {
    selectedTransforms = null;
    newHop();
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10000-edit",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.EditTransform.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.EditTransform.Tooltip",
      image = "ui/images/edit.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editTransform(HopGuiPipelineTransformContext context) {
    editTransform(context.getTransformMeta());
  }

  public void editTransform() {
    selectedTransforms = null;
    editTransform(getCurrentTransform());
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10800-edit-description",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.EditDescription.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.EditDescription.Tooltip",
      image = "ui/images/edit-description.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editDescription(HopGuiPipelineTransformContext context) {
    editDescription(context.getTransformMeta());
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.AutoUpstreamChaining.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.AutoUpstreamChaining.Tooltip",
      image = "ui/images/hop-enable.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void autoUpstreamChaining(HopGuiPipelineTransformContext context) {
    setUpstreamChainingPolicy(context, InlineChainingPolicy.AUTO);
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.AllowUpstreamChaining.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.AllowUpstreamChaining.Tooltip",
      image = "ui/images/hop-enable.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void allowUpstreamChaining(HopGuiPipelineTransformContext context) {
    setUpstreamChainingPolicy(context, InlineChainingPolicy.ALWAYS);
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.BlockUpstreamChaining.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.BlockUpstreamChaining.Tooltip",
      image = "ui/images/hop-disable.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void blockUpstreamChaining(HopGuiPipelineTransformContext context) {
    setUpstreamChainingPolicy(context, InlineChainingPolicy.NEVER);
  }

  private boolean canConfigureUpstreamChaining(HopGuiPipelineTransformContext context) {
    final var transform = context.getTransformMeta();
    final var plugin = transform.getTransform();
    return plugin == null
        || (plugin.consumesMainInput()
            && (!plugin.canStartWithoutInput()
                || !context.getPipelineMeta().findPreviousMainTransforms(transform).isEmpty()));
  }

  private boolean canSetUpstreamChainingPolicy(
      final HopGuiPipelineTransformContext context, final InlineChainingPolicy policy) {
    return canConfigureUpstreamChaining(context)
        && context.getTransformMeta().getInlineChainingPolicy() != policy;
  }

  private void setUpstreamChainingPolicy(
      final HopGuiPipelineTransformContext context, final InlineChainingPolicy policy) {
    if (!canSetUpstreamChainingPolicy(context, policy)) {
      return;
    }
    final var transformMeta = context.getTransformMeta();
    final var meta = context.getPipelineMeta();
    final var before = (TransformMeta) transformMeta.clone();
    transformMeta.setInlineChainingPolicy(policy);
    meta.setChanged();
    final var undo = getUndoDelegate();
    if (undo != null) {
      undo.addUndoChange(
          meta,
          new TransformMeta[] {before},
          new TransformMeta[] {(TransformMeta) transformMeta.clone()},
          new int[] {meta.indexOfTransform(transformMeta)});
    }
    redraw();
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_DISTRIBUTE,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.DistributeRows.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.DistributeRows.Tooltip",
      image = "ui/images/distribute.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setDistributes(HopGuiPipelineTransformContext context) {
    TransformMeta transformMeta = context.getTransformMeta();
    TransformMeta before = (TransformMeta) transformMeta.clone();
    transformMeta.setDistributes(true);
    transformMeta.setRowDistribution(null);
    transformMeta.setChanged();
    TransformMeta after = (TransformMeta) transformMeta.clone();
    PipelineMeta meta =
        context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
    if (meta != null) {
      meta.setChanged();
      HopGuiUndoDelegate undo = getUndoDelegate();
      if (undo != null) {
        undo.addUndoChange(
            meta,
            new TransformMeta[] {before},
            new TransformMeta[] {after},
            new int[] {meta.indexOfTransform(transformMeta)});
      }
    }
    redraw();
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_COPY,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.CopyRows.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.CopyRows.Tooltip",
      image = "ui/images/copy-rows.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setCopies(HopGuiPipelineTransformContext context) {
    TransformMeta transformMeta = context.getTransformMeta();
    TransformMeta before = (TransformMeta) transformMeta.clone();
    transformMeta.setDistributes(false);
    transformMeta.setRowDistribution(null);
    transformMeta.setChanged();
    TransformMeta after = (TransformMeta) transformMeta.clone();
    PipelineMeta meta =
        context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
    if (meta != null) {
      meta.setChanged();
      HopGuiUndoDelegate undo = getUndoDelegate();
      if (undo != null) {
        undo.addUndoChange(
            meta,
            new TransformMeta[] {before},
            new TransformMeta[] {after},
            new int[] {meta.indexOfTransform(transformMeta)});
      }
    }
    redraw();
    updateGui();
  }

  /**
   * Implement HOP-530 before re-enabling @GuiContextAction( id =
   * "pipeline-graph-transform-10500-custom-row-distribution", parentId =
   * HopGuiPipelineTransformContext.CONTEXT_ID, type = GuiActionType.Modify, name = "Specify row
   * distribution", tooltip = "Specify how the transform should distribute rows to next transforms",
   * image = "ui/images/Edit.svg" ) public void setCustomRowDistribution(
   * HopGuiPipelineTransformContext context ) { // ask user which row distribution is needed... //
   * IRowDistribution rowDistribution = askUserForCustomDistributionMethod();
   * context.getTransformMeta().setDistributes( true );
   * context.getTransformMeta().setRowDistribution( rowDistribution ); redraw(); }
   */
  public IRowDistribution askUserForCustomDistributionMethod() {
    List<IPlugin> plugins =
        PluginRegistry.getInstance().getPlugins(RowDistributionPluginType.class);
    if (Utils.isEmpty(plugins)) {
      return null;
    }
    List<String> choices = new ArrayList<>();
    for (IPlugin plugin : plugins) {
      choices.add(plugin.getName() + " : " + plugin.getDescription());
    }
    EnterSelectionDialog dialog =
        new EnterSelectionDialog(
            hopShell(),
            choices.toArray(new String[0]),
            BaseMessages.getString(PKG, "HopGuiPipelineGraph.DistributionMethodDialog.Header"),
            BaseMessages.getString(PKG, "HopGuiPipelineGraph.DistributionMethodDialog.Text"));
    if (dialog.open() != null) {
      IPlugin plugin = plugins.get(dialog.getSelectionNr());
      try {
        return (IRowDistribution) PluginRegistry.getInstance().loadClass(plugin);
      } catch (Exception e) {
        new ErrorDialog(hopShell(), CONST_ERROR, "Error loading row distribution plugin class", e);
        return null;
      }
    } else {
      return null;
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_SPECIFY_COPIES,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.TransformAction.SpecifyCopies.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.SpecifyCopies.Tooltip",
      image = "ui/images/exponent.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void copies(HopGuiPipelineTransformContext context) {
    TransformMeta transformMeta = context.getTransformMeta();
    copies(transformMeta);
  }

  /**
   * Validates that the number of copies is either a positive integer or a variable (${VARIABLE}).
   *
   * @param value the string to validate
   * @return true if valid (number or ${...} variable pattern)
   */
  private boolean isValidCopiesString(String value) {
    if (Utils.isEmpty(value)) {
      return false;
    }
    String trimmed = value.trim();
    // Positive integer: one or more digits
    if (trimmed.matches("\\d+")) {
      return true;
    }
    // Variable pattern: '${VARIABLE}'
    return trimmed.matches("\\$\\{[^}]+}");
  }

  public void copies(TransformMeta transformMeta) {
    final boolean multipleOK = checkNumberOfCopies(pipelineMeta, transformMeta);
    selectedTransforms = null;
    EnterStringDialog nd =
        new EnterStringDialog(
            hopShell(),
            transformMeta.getCopiesString(),
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.NrOfCopiesOfTransform.Title"),
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.NrOfCopiesOfTransform.Message"),
            true,
            variables);
    String cop = nd.open();
    if (!Utils.isEmpty(cop)) {
      cop = cop.trim();
      if (!isValidCopiesString(cop)) {
        modalMessageDialog(
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.InvalidNrOfCopies.Title"),
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.InvalidNrOfCopies.Message"),
            SWT.OK | SWT.ICON_ERROR);
        return;
      }

      int copies = Const.toInt(hopGui.getVariables().resolve(cop), -1);
      if (copies > 1 && !multipleOK) {
        cop = "1";
        showMultipleCopiesNotAllowedDialog();
      }
      String cps = transformMeta.getCopiesString();
      if (cps == null || !cps.equals(cop)) {
        transformMeta.setChanged();
      }
      transformMeta.setCopiesString(cop);
      redraw();
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10900-delete",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiPipelineGraph.TransformAction.DeleteTransform.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.DeleteTransform.Tooltip",
      image = "ui/images/delete.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void delTransform(HopGuiPipelineTransformContext context) {
    delSelected(context.getTransformMeta());
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10200-fields-before",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.TransformAction.Transform.ShowInputFields.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.Transform.ShowInputFields.Tooltip",
      image = "ui/images/input.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void fieldsBefore(HopGuiPipelineTransformContext context) {
    selectedTransforms = null;
    inputOutputFields(context.getTransformMeta(), true);
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10300-fields-after",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.TransformAction.Transform.ShowOutputFields.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.Transform.ShowOutputFields.Tooltip",
      image = "ui/images/output.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void fieldsAfter(HopGuiPipelineTransformContext context) {
    selectedTransforms = null;
    inputOutputFields(context.getTransformMeta(), false);
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_ENABLE,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.EnableHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.EnableHop.Tooltip",
      image = "ui/images/hop.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void enableHop(HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (!hop.isEnabled()) {
      PipelineHopMeta before = hop.clone();
      setHopEnabled(hop, true);
      if (pipelineMeta.hasLoop(hop.getToTransform())) {
        setHopEnabled(hop, false);
        modalMessageDialog(
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.LoopAfterHopEnabled.Title"),
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.LoopAfterHopEnabled.Message"),
            SWT.OK | SWT.ICON_ERROR);
      } else {
        PipelineHopMeta after = hop.clone();
        hopGui.undoDelegate.addUndoChange(
            pipelineMeta,
            new PipelineHopMeta[] {before},
            new PipelineHopMeta[] {after},
            new int[] {pipelineMeta.indexOfPipelineHop(hop)});
        redraw();
      }
    }
    updateErrorMetaForHop(hop);
  }

  /**
   * We're filtering out the disable action for hops which are already disabled. The same for the
   * enabled hops.
   *
   * @param contextActionId The context action ID to verify
   * @param context The context to use
   * @return True if the action should be shown and false otherwise.
   */
  @GuiContextActionFilter(parentId = HopGuiPipelineHopContext.CONTEXT_ID)
  public boolean filterHopActions(String contextActionId, HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (hop == null) {
      return false;
    }
    switch (contextActionId) {
      case ACTION_ID_PIPELINE_GRAPH_HOP_ENABLE -> {
        return !hop.isEnabled();
      }
      case ACTION_ID_PIPELINE_GRAPH_HOP_DISABLE -> {
        return hop.isEnabled();
      }
      case ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_DISTRIBUTE -> {
        return hop.getFromTransform() != null && !hop.getFromTransform().isDistributes();
      }
      case ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_COPY -> {
        return hop.getFromTransform() != null && hop.getFromTransform().isDistributes();
      }
      case ACTION_ID_PIPELINE_GRAPH_HOP_SET_PARTITIONING -> {
        return hop.getToTransform() != null && !hop.getToTransform().isPartitioned();
      }
      case ACTION_ID_PIPELINE_GRAPH_HOP_REMOVE_PARTITIONING -> {
        return hop.getToTransform() != null && hop.getToTransform().isPartitioned();
      }
      default -> {
        return true;
      }
    }
  }

  /**
   * We're filtering out certain actions for transforms which don't make sense.
   *
   * @param contextActionId The context action ID to verify
   * @param context The context
   * @return True if the action should be shown and false otherwise.
   */
  @GuiContextActionFilter(parentId = HopGuiPipelineTransformContext.CONTEXT_ID)
  public boolean filterTransformActions(
      String contextActionId, HopGuiPipelineTransformContext context) {
    switch (contextActionId) {
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_DISTRIBUTE -> {
        return !context.getTransformMeta().isDistributes();
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ROWS_COPY -> {
        return context.getTransformMeta().isDistributes();
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_SPECIFY_COPIES -> {
        return context.getTransformMeta().supportsMultiCopyExecution();
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ERROR_HANDLING -> {
        return context.getTransformMeta().supportsErrorHandling();
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING -> {
        return canSetUpstreamChainingPolicy(context, InlineChainingPolicy.AUTO);
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING -> {
        return canSetUpstreamChainingPolicy(context, InlineChainingPolicy.ALWAYS);
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING -> {
        return canSetUpstreamChainingPolicy(context, InlineChainingPolicy.NEVER);
      }
      case ACTION_ID_PIPELINE_GRAPH_TRANSFORM_VIEW_EXECUTION_INFO -> {
        // See if the pipeline is running and that the transform is running in one or more copies.
        // Also disable this if the running pipeline doesn't have a location configured.
        //
        if (pipeline == null) {
          return false;
        }
        PipelineRunConfiguration runConfiguration = pipeline.getPipelineRunConfiguration();
        String runConfigName = variables.resolve(runConfiguration.getExecutionInfoLocationName());
        if (StringUtils.isEmpty(runConfigName)) {
          return false;
        }

        TransformMeta transformMeta = context.getTransformMeta();
        List<IEngineComponent> componentCopies =
            pipeline.getComponentCopies(transformMeta.getName());
        return !Utils.isEmpty(componentCopies);
      }
      default -> {
        return true;
      }
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_DISABLE,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.DisableHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.DisableHop.Tooltip",
      image = "ui/images/hop-disable.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void disableHop(HopGuiPipelineHopContext context) {
    PipelineHopMeta hopMeta = context.getHopMeta();
    if (hopMeta.isEnabled()) {
      PipelineHopMeta before = hopMeta.clone();
      setHopEnabled(hopMeta, false);

      PipelineHopMeta after = hopMeta.clone();
      hopGui.undoDelegate.addUndoChange(
          pipelineMeta,
          new PipelineHopMeta[] {before},
          new PipelineHopMeta[] {after},
          new int[] {pipelineMeta.indexOfPipelineHop(hopMeta)});
      redraw();
    }
    updateErrorMetaForHop(hopMeta);
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10020-hop-delete",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiPipelineGraph.HopAction.DeleteHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.DeleteHop.Tooltip",
      image = "ui/images/hop-delete.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void deleteHop(HopGuiPipelineHopContext context) {
    pipelineHopDelegate.delHop(pipelineMeta, context.getHopMeta());
  }

  private void updateErrorMetaForHop(PipelineHopMeta hop) {
    if (hop == null || hop.getFromTransform() == null || hop.getToTransform() == null) {
      return;
    }
    if (hop.getFromTransform().isSendingErrorRowsToTransform(hop.getToTransform())) {
      TransformErrorMeta errorMeta = hop.getFromTransform().getTransformErrorMeta();
      if (errorMeta != null) {
        errorMeta.setEnabled(hop.isEnabled());
      }
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10065-hop-enable-between-selected-transforms",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.EnableBetweenSelectedTransforms.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.EnableBetweenSelectedTransforms.Tooltip",
      image = "ui/images/hop-enable-between-selected.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "2")
  public void enableHopsBetweenSelectedTransforms(final HopGuiPipelineHopContext context) {
    enableHopsBetweenSelectedTransforms(true);
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10075-hop-disable-between-selected-transforms",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.DisableBetweenSelectedTransforms.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.DisableBetweenSelectedTransforms.Tooltip",
      image = "ui/images/hop-disable-between-selected.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "2")
  public void disableHopsBetweenSelectedTransforms(final HopGuiPipelineHopContext context) {
    enableHopsBetweenSelectedTransforms(false);
  }

  /** This method enables or disables all the hops between the selected transforms. */
  public void enableHopsBetweenSelectedTransforms(boolean enabled) {
    List<TransformMeta> list = pipelineMeta.getSelectedTransforms();

    boolean hasLoop = false;

    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      if (list.contains(hop.getFromTransform()) && list.contains(hop.getToTransform())) {

        PipelineHopMeta before = hop.clone();
        setHopEnabled(hop, enabled);
        PipelineHopMeta after = hop.clone();
        hopGui.undoDelegate.addUndoChange(
            pipelineMeta,
            new PipelineHopMeta[] {before},
            new PipelineHopMeta[] {after},
            new int[] {pipelineMeta.indexOfPipelineHop(hop)});

        if (pipelineMeta.hasLoop(hop.getToTransform())) {
          hasLoop = true;
          setHopEnabled(hop, false);
        }
      }
    }

    if (enabled && hasLoop) {
      modalMessageDialog(
          BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopCausesLoop.Title"),
          BaseMessages.getString(PKG, PIPELINE_GRAPH_DIALOG_HOP_CAUSES_LOOP_MESSAGE),
          SWT.OK | SWT.ICON_ERROR);
    }

    updateGui();
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10060-hop-enable-downstream",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.EnableDownstreamHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.EnableDownstreamHop.Tooltip",
      image = "ui/images/hop-enable-downstream.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "2")
  public void enableHopsDownstream(final HopGuiPipelineHopContext context) {
    enableDisableHopsDownstream(context.getHopMeta(), true);
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10070-hop-disable-downstream",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.DisableDownstreamHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.DisableDownstreamHop.Tooltip",
      image = "ui/images/hop-disable-downstream.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Bulk.Text",
      categoryOrder = "2")
  public void disableHopsDownstream(final HopGuiPipelineHopContext context) {
    enableDisableHopsDownstream(context.getHopMeta(), false);
  }

  public void enableDisableHopsDownstream(PipelineHopMeta hop, boolean enabled) {
    PipelineHopMeta before = hop.clone();
    setHopEnabled(hop, enabled);
    PipelineHopMeta after = hop.clone();
    hopGui.undoDelegate.addUndoChange(
        pipelineMeta,
        new PipelineHopMeta[] {before},
        new PipelineHopMeta[] {after},
        new int[] {pipelineMeta.indexOfPipelineHop(hop)});

    Set<TransformMeta> checkedTransforms =
        enableDisableNextHops(hop.getToTransform(), enabled, new HashSet<>());

    if (checkedTransforms.stream().anyMatch(entry -> pipelineMeta.hasLoop(entry))) {
      modalMessageDialog(
          BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopCausesLoop.Title"),
          BaseMessages.getString(PKG, PIPELINE_GRAPH_DIALOG_HOP_CAUSES_LOOP_MESSAGE),
          SWT.OK | SWT.ICON_ERROR);
    }

    updateGui();
  }

  private Set<TransformMeta> enableDisableNextHops(
      TransformMeta from, boolean enabled, Set<TransformMeta> checkedEntries) {
    checkedEntries.add(from);
    pipelineMeta.getPipelineHops().stream()
        .filter(hop -> from.equals(hop.getFromTransform()))
        .forEach(
            hop -> {
              if (hop.isEnabled() != enabled) {
                PipelineHopMeta before = hop.clone();
                setHopEnabled(hop, enabled);
                PipelineHopMeta after = hop.clone();
                hopGui.undoDelegate.addUndoChange(
                    pipelineMeta,
                    new PipelineHopMeta[] {before},
                    new PipelineHopMeta[] {after},
                    new int[] {pipelineMeta.indexOfPipelineHop(hop)});
              }
              if (!checkedEntries.contains(hop.getToTransform())) {
                enableDisableNextHops(hop.getToTransform(), enabled, checkedEntries);
              }
            });
    return checkedEntries;
  }

  @GuiContextAction(
      id = "pipeline-graph-hop-10080-hop-insert-transform",
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.InsetTransform.Text",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.InsetTransform.Tooltip",
      image = "ui/images/add-item.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "13")
  public void insertTransform(HopGuiPipelineHopContext context) {
    // Build actions list
    //
    List<GuiAction> guiActions = new ArrayList<>();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : registry.getPlugins(TransformPluginType.class)) {

      GuiAction guiAction =
          new GuiAction(
              "pipeline-graph-insert-transform-" + plugin.getIds()[0],
              GuiActionType.Create,
              plugin.getName(),
              plugin.getDescription(),
              plugin.getImageFile(),
              (shiftClicked, controlClicked, t) ->
                  pipelineTransformDelegate.insertTransform(
                      pipelineMeta,
                      context.getHopMeta(),
                      plugin.getIds()[0],
                      plugin.getName(),
                      context.getClick()));
      guiAction.getKeywords().addAll(Arrays.asList(plugin.getKeywords()));
      guiAction.getKeywords().add(plugin.getCategory());
      // Also search on the English name/category/keywords for non-English locales (issue #2633)
      guiAction.getKeywords().addAll(Arrays.asList(plugin.getEnglishKeywords()));
      TransformSourceGui.labelCreateAction(guiAction, plugin);
      guiAction.setCategory(plugin.getCategory());
      guiAction.setCategoryOrder(plugin.getCategory());
      try {
        guiAction.setClassLoader(registry.getClassLoader(plugin));
      } catch (HopPluginException e) {
        LogChannel.UI.logError(
            "Unable to get classloader for transform plugin " + plugin.getIds()[0], e);
      }
      guiActions.add(guiAction);
    }

    String message =
        BaseMessages.getString(
            PKG, "HopGuiPipelineGraph.ContextualActionDialog.InsertTransform.Header");

    ContextDialog contextDialog =
        new ContextDialog(
            hopShell(), message, context.getClick(), guiActions, HopGuiPipelineContext.CONTEXT_ID);

    GuiAction selectedAction = contextDialog.open();

    if (selectedAction != null) {
      IGuiActionLambda<?> actionLambda = selectedAction.getActionLambda();
      actionLambda.executeAction(contextDialog.isShiftClicked(), contextDialog.isCtrlClicked());
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_DISTRIBUTE,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.DistributeRows.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.DistributeRows.Tooltip",
      image = "ui/images/distribute.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopDistributes(HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (hop != null && hop.getFromTransform() != null) {
      TransformMeta from = hop.getFromTransform();
      TransformMeta before = (TransformMeta) from.clone();
      from.setDistributes(true);
      from.setRowDistribution(null);
      from.setChanged();
      TransformMeta after = (TransformMeta) from.clone();
      PipelineMeta meta =
          context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
      if (meta != null) {
        meta.setChanged();
        HopGuiUndoDelegate undo = getUndoDelegate();
        if (undo != null) {
          undo.addUndoChange(
              meta,
              new TransformMeta[] {before},
              new TransformMeta[] {after},
              new int[] {meta.indexOfTransform(from)});
        }
      }
      redraw();
      updateGui();
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_ROWS_COPY,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.CopyRows.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.CopyRows.Tooltip",
      image = "ui/images/copy-rows.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopCopies(HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (hop != null && hop.getFromTransform() != null) {
      TransformMeta from = hop.getFromTransform();
      TransformMeta before = (TransformMeta) from.clone();
      from.setDistributes(false);
      from.setRowDistribution(null);
      from.setChanged();
      TransformMeta after = (TransformMeta) from.clone();
      PipelineMeta meta =
          context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
      if (meta != null) {
        meta.setChanged();
        HopGuiUndoDelegate undo = getUndoDelegate();
        if (undo != null) {
          undo.addUndoChange(
              meta,
              new TransformMeta[] {before},
              new TransformMeta[] {after},
              new int[] {meta.indexOfTransform(from)});
        }
      }
      redraw();
      updateGui();
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_SET_PARTITIONING,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.SetPartitioning.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.SetPartitioning.Tooltip",
      image = "ui/images/partition_schema.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void setHopPartitioning(HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (hop != null && hop.getToTransform() != null) {
      PipelineMeta meta =
          context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
      pipelineTransformDelegate.editTransformPartitioning(meta, hop.getToTransform());
    }
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_HOP_REMOVE_PARTITIONING,
      parentId = HopGuiPipelineHopContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.HopAction.RemovePartitioning.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.RemovePartitioning.Tooltip",
      image = "ui/images/partition_schema.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Routing.Text",
      categoryOrder = "2")
  public void removeHopPartitioning(HopGuiPipelineHopContext context) {
    PipelineHopMeta hop = context.getHopMeta();
    if (hop != null && hop.getToTransform() != null) {
      TransformMeta to = hop.getToTransform();
      TransformMeta before = (TransformMeta) to.clone();
      to.setTransformPartitioningMeta(new TransformPartitioningMeta());
      to.setTargetTransformPartitioningMeta(null);
      to.setChanged();
      TransformMeta after = (TransformMeta) to.clone();
      PipelineMeta meta =
          context.getPipelineMeta() != null ? context.getPipelineMeta() : pipelineMeta;
      if (meta != null) {
        meta.setChanged();
        HopGuiUndoDelegate undo = getUndoDelegate();
        if (undo != null) {
          undo.addUndoChange(
              meta,
              new TransformMeta[] {before},
              new TransformMeta[] {after},
              new int[] {meta.indexOfTransform(to)});
        }
      }
      redraw();
      updateGui();
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-10-edit-note",
      parentId = HopGuiPipelineNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.NoteAction.EditNote.Name",
      tooltip = "i18n::HopGuiPipelineGraph.NoteAction.EditNote.Tooltip",
      image = "ui/images/edit.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editNote(HopGuiPipelineNoteContext context) {
    selectionRegion = null;
    editNote(context.getNotePadMeta());
  }

  @GuiContextAction(
      id = "pipeline-graph-20-delete-note",
      parentId = HopGuiPipelineNoteContext.CONTEXT_ID,
      type = GuiActionType.Delete,
      name = "i18n::HopGuiPipelineGraph.NoteAction.DeleteNote.Name",
      tooltip = "i18n::HopGuiPipelineGraph.NoteAction.DeleteNote.Tooltip",
      image = "ui/images/delete.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void deleteNote(HopGuiPipelineNoteContext context) {
    selectionRegion = null;
    int idx = pipelineMeta.indexOfNote(context.getNotePadMeta());
    if (idx >= 0) {
      pipelineMeta.removeNote(idx);
      hopGui.undoDelegate.addUndoDelete(
          pipelineMeta, new NotePadMeta[] {context.getNotePadMeta().clone()}, new int[] {idx});
      updateGui();
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-zzz-auto-layout",
      parentId = HopGuiPipelineContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.ContextualAction.AutoLayout.Name",
      tooltip = "i18n::HopGuiPipelineGraph.ContextualAction.AutoLayout.Tooltip",
      image = "ui/images/auto-layout.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1",
      keywords = {"auto", "layout", "arrange", "align", "tidy", "sugiyama"})
  public void autoLayout(HopGuiPipelineContext context) {
    applyAutoLayout(false);
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10100-create-note",
      parentId = HopGuiPipelineContext.CONTEXT_ID,
      type = GuiActionType.Create,
      name = "i18n::HopGuiPipelineGraph.NoteAction.CreateNote.Name",
      tooltip = "i18n::HopGuiPipelineGraph.NoteAction.CreateNote.Tooltip",
      image = "ui/images/note-add.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void newNote(HopGuiPipelineContext context) {
    selectionRegion = null;
    String title = BaseMessages.getString(PKG, "PipelineGraph.Dialog.NoteEditor.Title");
    NotePadDialog dd = new NotePadDialog(variables, hopShell(), title, pipelineMeta.getFilename());
    NotePadMeta n = dd.open();
    if (n != null) {
      NotePadMeta npi =
          new NotePadMeta(
              n.getNote(),
              context.getClick().x,
              context.getClick().y,
              ConstUi.NOTE_MIN_SIZE,
              ConstUi.NOTE_MIN_SIZE,
              n.getFontName(),
              n.getFontSize(),
              n.isFontBold(),
              n.isFontItalic(),
              n.getFontColorRed(),
              n.getFontColorGreen(),
              n.getFontColorBlue(),
              n.getBackGroundColorRed(),
              n.getBackGroundColorGreen(),
              n.getBackGroundColorBlue(),
              n.getBorderColorRed(),
              n.getBorderColorGreen(),
              n.getBorderColorBlue());
      npi.setMarkdown(n.isMarkdown());
      npi.setNoteType(n.getNoteType());
      // Apply grid snapping; default width is readable for Markdown wrapping
      PropsUi.setSize(npi, HopGuiNotePadDelegate.defaultNoteWidth(), ConstUi.NOTE_MIN_SIZE);
      pipelineMeta.addNote(npi);
      hopGui.undoDelegate.addUndoNew(
          pipelineMeta, new NotePadMeta[] {npi}, new int[] {pipelineMeta.indexOfNote(npi)});
      updateGui();
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10110-copy-notepad-to-clipboard",
      parentId = HopGuiPipelineNoteContext.CONTEXT_ID,
      type = GuiActionType.Custom,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.CopyToClipboard.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.CopyToClipboard.Tooltip",
      image = "ui/images/copy.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void copyNotePadToClipboard(HopGuiPipelineNoteContext context) {
    pipelineClipboardDelegate.copySelected(
        pipelineMeta, Collections.emptyList(), Collections.singletonList(context.getNotePadMeta()));
  }

  @GuiContextAction(
      id = "pipeline-graph-30-bring-note-to-front",
      parentId = HopGuiPipelineNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.NoteAction.BringToFront.Text",
      tooltip = "i18n::HopGuiPipelineGraph.NoteAction.BringToFront.Tooltip",
      image = "ui/images/bring-to-front.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Arrange.Text",
      categoryOrder = "2")
  public void bringNoteToFront(HopGuiPipelineNoteContext context) {
    selectionRegion = null;
    NotePadMeta note = context.getNotePadMeta();
    int idx = pipelineMeta.indexOfNote(note);
    if (idx >= 0) {
      pipelineMeta.raiseNote(idx);
      hopGui.undoDelegate.addUndoDelete(pipelineMeta, new NotePadMeta[] {note}, new int[] {idx});
    }
    redraw();
  }

  @GuiContextAction(
      id = "pipeline-graph-40-send-note-to-back",
      parentId = HopGuiPipelineNoteContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.NoteAction.SendToBack.Text",
      tooltip = "i18n::HopGuiPipelineGraph.NoteAction.SendToBack.Tooltip",
      image = "ui/images/send-to-back.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Arrange.Text",
      categoryOrder = "2")
  public void sendNoteToBack(HopGuiPipelineNoteContext context) {
    selectionRegion = null;
    NotePadMeta note = context.getNotePadMeta();
    int idx = pipelineMeta.indexOfNote(note);
    if (idx >= 0) {
      pipelineMeta.lowerNote(idx);
      hopGui.undoDelegate.addUndoDelete(pipelineMeta, new NotePadMeta[] {note}, new int[] {idx});
    }
    redraw();
  }

  @GuiContextAction(
      id = "pipeline-graph-edit-pipeline",
      parentId = HopGuiPipelineContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.EditPipeline.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.EditPipeline.Tooltip",
      image = "ui/images/pipeline.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void editPipelineProperties(HopGuiPipelineContext context) {
    editProperties(pipelineMeta, hopGui);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_EDIT_PIPELINE,
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Toolbar.EditProperties.Tooltip",
      image = "ui/images/pipeline.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 't')
  @GuiOsxKeyboardShortcut(command = true, key = 't')
  public void editPipelineProperties() {
    editProperties(pipelineMeta, hopGui);
  }

  public void newTransform(String description) {
    TransformMeta transformMeta =
        pipelineTransformDelegate.newTransform(
            pipelineMeta,
            null,
            description,
            description,
            false,
            true,
            new Point(currentMouseX, currentMouseY));
    PropsUi.setLocation(transformMeta, currentMouseX, currentMouseY);
    updateGui();
  }

  private boolean checkNumberOfCopies(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    return pipelineMeta.allowsMultipleCopies(transformMeta);
  }

  /**
   * When a transform runs in more than one copy, say how many of those copies have finished. A
   * single copy keeps the icon tooltip unchanged.
   */
  private void appendCopyCompletionTip(StringBuilder tip, TransformMeta transformMeta) {
    if (pipeline == null || transformMeta == null) {
      return;
    }
    TransformCopyCompletion.Summary summary =
        TransformCopyCompletion.of(pipeline.getComponentCopies(transformMeta.getName()));
    if (summary.total() <= 1) {
      return;
    }
    if (!tip.isEmpty()) {
      tip.append(Const.CR);
    }
    tip.append(
        BaseMessages.getString(
            PKG,
            "HopGuiPipelineGraph.TransformCopiesFinished.Tooltip",
            Integer.toString(summary.finished()),
            Integer.toString(summary.total())));
  }

  private void setToolTip(int x, int y, int screenX, int screenY) {
    AreaOwner subject = null;

    if (!hopGui.getProps().showToolTips() || openedContextDialog) {
      return;
    }

    canvas.setToolTipText(null);

    String newTip = null;
    Image tipImage = null;

    final PipelineHopMeta hi = findPipelineHop(x, y);
    // check the area owner list...
    //
    StringBuilder tip = new StringBuilder();
    AreaOwner areaOwner = getVisibleAreaOwner(x, y);
    if (isAreaToolTipShown(areaOwner)) {
      AreaType areaType = areaOwner.getAreaType();
      switch (areaType) {
        case NOTE_LINK:
          String noteLinkTip =
              HopGuiNoteLinkSupport.tooltipFor(HopGuiNoteLinkSupport.linkHitFrom(areaOwner));
          if (noteLinkTip != null) {
            tip.append(noteLinkTip);
          }
          break;
        case TRANSFORM_PARTITIONING:
          {
            TransformMeta transform = (TransformMeta) areaOwner.getParent();
            tip.append("Transform partitioning:")
                .append(Const.CR)
                .append("-----------------------")
                .append(Const.CR);
            tip.append(transform.getTransformPartitioningMeta().toString()).append(Const.CR);
            if (transform.getTargetTransformPartitioningMeta() != null) {
              tip.append(Const.CR)
                  .append(Const.CR)
                  .append("TARGET: ")
                  .append(transform.getTargetTransformPartitioningMeta().toString())
                  .append(Const.CR);
            }
          }
          break;
        case TRANSFORM_FAILURE_ICON:
          String failureLog = (String) areaOwner.getParent();
          tip.append(failureLog);
          tipImage = GuiResource.getInstance().getImageFailure();
          break;
        case HOP_COPY_ICON:
          {
            TransformMeta transform = (TransformMeta) areaOwner.getParent();
            tip.append(
                BaseMessages.getString(
                    PKG, "PipelineGraph.Hop.Tooltip.HopTypeCopy", transform.getName(), Const.CR));
            tipImage = GuiResource.getInstance().getImageCopyHop();
          }
          break;
        case ROW_DISTRIBUTION_ICON:
          {
            TransformMeta transform = (TransformMeta) areaOwner.getParent();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.Hop.Tooltip.RowDistribution",
                    transform.getName(),
                    transform.getRowDistribution() == null
                        ? ""
                        : transform.getRowDistribution().getDescription()));
            tip.append(Const.CR);
            tipImage = GuiResource.getInstance().getImageBalance();
          }
          break;
        case HOP_INFO_ICON:
          {
            TransformMeta from = (TransformMeta) areaOwner.getParent();
            TransformMeta to = (TransformMeta) areaOwner.getOwner();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.Hop.Tooltip.HopTypeInfo",
                    to.getName(),
                    from.getName(),
                    Const.CR));
            tipImage = GuiResource.getInstance().getImageInfo();
          }
          break;
        case HOP_ERROR_ICON:
          {
            TransformMeta from = (TransformMeta) areaOwner.getParent();
            TransformMeta to = (TransformMeta) areaOwner.getOwner();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.Hop.Tooltip.HopTypeError",
                    from.getName(),
                    to.getName(),
                    Const.CR));
            tipImage = GuiResource.getInstance().getImageError();
          }
          break;
        case HOP_INFO_TRANSFORM_COPIES_ERROR:
          {
            TransformMeta from = (TransformMeta) areaOwner.getParent();
            TransformMeta to = (TransformMeta) areaOwner.getOwner();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.Hop.Tooltip.InfoTransformCopies",
                    from.getName(),
                    to.getName(),
                    Const.CR));
            tipImage = GuiResource.getInstance().getImageError();
          }
          break;
        case HOP_INFO_TRANSFORMS_PARTITIONED:
          {
            TransformMeta from = (TransformMeta) areaOwner.getParent();
            TransformMeta to = (TransformMeta) areaOwner.getOwner();
            tip.append(
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.Hop.Tooltip.InfoTransformsPartitioned",
                    from.getName(),
                    to.getName(),
                    Const.CR));
            tipImage = GuiResource.getInstance().getImageError();
          }
          break;

        case TRANSFORM_TARGET_HOP_ICON:
          IStream stream = (IStream) areaOwner.getOwner();
          tip.append(stream.getDescription());

          if (stream.getStreamIcon() == StreamIcon.TRUE) {
            tipImage = GuiResource.getInstance().getImageTrue();
          } else if (stream.getStreamIcon() == StreamIcon.FALSE) {
            tipImage = GuiResource.getInstance().getImageFalse();
          } else {
            tipImage = GuiResource.getInstance().getImageTarget();
          }
          break;

        case TRANSFORM_NAME:
          // A single click on the name opens the transform dialog: say so.
          tip.append(BaseMessages.getString(PKG, "HopGuiPipelineGraph.TransformName.Tooltip"));
          break;
        case TRANSFORM_INFO_ICON, TRANSFORM_ICON:
          TransformMeta iconTransformMeta = (TransformMeta) areaOwner.getOwner();

          // If transform is deprecated, display first
          if (iconTransformMeta.isDeprecated() && isToolTipShown(CanvasToolTip.DEPRECATION)) {
            tip.append(
                    BaseMessages.getString(PKG, "PipelineGraph.DeprecatedTransform.Tooltip.Title"))
                .append(Const.CR);
            String tipNext =
                BaseMessages.getString(
                    PKG,
                    "PipelineGraph.DeprecatedTransform.Tooltip.Message1",
                    iconTransformMeta.getName());
            int length = tipNext.length() + 5;
            tip.repeat("-", Math.max(0, length));
            tip.append(Const.CR).append(tipNext).append(Const.CR);
            tip.append(
                BaseMessages.getString(PKG, "PipelineGraph.DeprecatedTransform.Tooltip.Message2"));
            if (!Utils.isEmpty(iconTransformMeta.getSuggestion())
                && !(iconTransformMeta.getSuggestion().startsWith("!")
                    && iconTransformMeta.getSuggestion().endsWith("!"))) {
              tip.append(" ");
              tip.append(
                  BaseMessages.getString(
                      PKG,
                      "PipelineGraph.DeprecatedTransform.Tooltip.Message3",
                      iconTransformMeta.getSuggestion()));
            }
            tipImage = GuiResource.getInstance().getImageDeprecated();
          } else if (isToolTipShown(CanvasToolTip.DESCRIPTION)
              && !Utils.isEmpty(iconTransformMeta.getDescription())) {
            tip.append(iconTransformMeta.getDescription());
          }
          ITransformMeta sourceMeta = iconTransformMeta.getTransform();
          if (isToolTipShown(CanvasToolTip.DESCRIPTION)
              && sourceMeta != null
              && sourceMeta.canStartWithoutInput()) {
            if (tip.length() > 0) {
              tip.append(Const.CR);
            }
            tip.append(
                BaseMessages.getString(PKG, "HopGuiPipelineGraph.PipelineSource.TooltipSuffix"));
          }
          appendCopyCompletionTip(tip, iconTransformMeta);
          break;
        case TRANSFORM_OUTPUT_DATA:
          RowBuffer rowBuffer = (RowBuffer) areaOwner.getOwner();
          if (rowBuffer != null && !rowBuffer.isEmpty()) {
            tip.append("Available output rows: ").append(rowBuffer.size());
            tipImage = GuiResource.getInstance().getImageData();
          }
          break;
        case HOP_OUTPUT_DATA:
          RowBuffer hopRowBuffer = (RowBuffer) areaOwner.getOwner();
          if (hopRowBuffer != null && !hopRowBuffer.isEmpty()) {
            PipelineHopMeta hopMeta = (PipelineHopMeta) areaOwner.getParent();
            if (hopMeta != null
                && hopMeta.getFromTransform() != null
                && hopMeta.getToTransform() != null) {
              tip.append(hopMeta.getFromTransform().getName())
                  .append(" → ")
                  .append(hopMeta.getToTransform().getName())
                  .append(Const.CR);
            }
            tip.append("Available output rows: ").append(hopRowBuffer.size());
            tipImage = GuiResource.getInstance().getImageData();
          }
          break;
        default:
          // For plugins...
          //
          try {
            HopGuiTooltipExtension tooltipExt =
                new HopGuiTooltipExtension(x, y, screenX, screenY, areaOwner, tip);
            ExtensionPointHandler.callExtensionPoint(
                hopGui.getLog(),
                variables,
                HopExtensionPoint.HopGuiPipelineGraphAreaHover.name(),
                tooltipExt);
            tipImage = tooltipExt.tooltipImage;
          } catch (Exception ex) {
            hopGui
                .getLog()
                .logError(
                    "Error calling extension point "
                        + HopExtensionPoint.HopGuiPipelineGraphAreaHover.name(),
                    ex);
          }
          break;
      }
    }

    boolean hopTipShown = hi != null && isToolTipShown(CanvasToolTip.HOP);
    if (hopTipShown && tip.isEmpty()) { // We clicked on a HOP!
      // Set the tooltip for the hop:
      tip.append(Const.CR)
          .append(BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo"))
          .append(newTip = hi.toString())
          .append(Const.CR);
    }

    if (tip.isEmpty()) {
      newTip = null;
    } else {
      newTip = tip.toString();
    }

    if (newTip == null) {
      hideHoverToolTip();
      if (hopTipShown) { // We clicked on a HOP!

        // Set the tooltip for the hop:
        newTip =
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo")
                + Const.CR
                + BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo.SourceTransform")
                + " "
                + hi.getFromTransform().getName()
                + Const.CR
                + BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo.TargetTransform")
                + " "
                + hi.getToTransform().getName()
                + Const.CR
                + BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo.Status")
                + " "
                + (hi.isEnabled()
                    ? BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo.Enable")
                    : BaseMessages.getString(PKG, "PipelineGraph.Dialog.HopInfo.Disable"));
        toolTip.setText(newTip);
        showToolTip(new org.eclipse.swt.graphics.Point(screenX, screenY));
      }

    } else if (!newTip.equalsIgnoreCase(getToolTipText())) {
      Image tooltipImage = null;
      if (tipImage != null) {
        tooltipImage = tipImage;
      } else {
        tooltipImage = GuiResource.getInstance().getImageHopUi();
      }
      showSpecialTooltip(newTip, screenX, screenY);
    }
  }

  public void showSpecialTooltip(String label, int screenX, int screenY) {
    toolTip.setText(label);
    toolTip.setVisible(false);
    showToolTip(new org.eclipse.swt.graphics.Point(screenX, screenY));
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

  public void delSelected(TransformMeta transformMeta) {
    if (!HopSecurityUi.check(Permission.FILE_EDIT)) {
      return;
    }
    List<TransformMeta> selection = pipelineMeta.getSelectedTransforms();
    if (currentTransform == null
        && transformMeta == null
        && selection.isEmpty()
        && pipelineMeta.getSelectedNotes().isEmpty()) {
      return; // nothing to do
    }
    if (transformMeta != null && selection.isEmpty()) {
      pipelineTransformDelegate.delTransform(pipelineMeta, transformMeta);
      return;
    }

    if (currentTransform != null && selection.contains(currentTransform)) {
      currentTransform = null;
      for (ITransformSelectionListener listener : currentTransformListeners) {
        listener.onUpdateSelection(currentTransform);
      }
    }

    if (!selection.isEmpty()) {
      pipelineTransformDelegate.delTransforms(pipelineMeta, selection);
    }
    if (!pipelineMeta.getSelectedNotes().isEmpty()) {
      notePadDelegate.deleteNotes(pipelineMeta, pipelineMeta.getSelectedNotes());
    }
  }

  public void editDescription(TransformMeta transformMeta) {
    String title = BaseMessages.getString(PKG, "PipelineGraph.Dialog.TransformDescription.Title");
    String message =
        BaseMessages.getString(PKG, "PipelineGraph.Dialog.TransformDescription.Message");
    EnterTextDialog dialog =
        new EnterTextDialog(hopShell(), title, message, transformMeta.getDescription());
    String description = dialog.open();
    if (description != null) {
      transformMeta.setDescription(description);
      transformMeta.setChanged();
      updateGui();
    }
  }

  /**
   * Display the input- or outputfields for a transform.
   *
   * @param transformMeta The transform (it's metadata) to query
   * @param before set to true if you want to have the fields going INTO the transform, false if you
   *     want to see all the fields that exit the transform.
   */
  @SuppressWarnings("java:S2142") // a cancelled dialog task, this thread was not interrupted
  private void inputOutputFields(TransformMeta transformMeta, boolean before) {
    redraw();

    SearchFieldsProgressDialog op =
        new SearchFieldsProgressDialog(variables, pipelineMeta, transformMeta, before);
    boolean alreadyThrownError = false;
    try {
      final ProgressMonitorDialog pmd = new ProgressMonitorDialog(hopShell());

      // Run something in the background to cancel active database queries. Force this if needed!
      //
      Runnable run =
          () -> {
            IProgressMonitor monitor = pmd.getProgressMonitor();
            while (pmd.getShell() == null
                || (!pmd.getShell().isDisposed() && !monitor.isCanceled())) {
              Uninterruptibles.sleepUninterruptibly(250, TimeUnit.MILLISECONDS);
            }

            if (monitor.isCanceled()) { // Disconnect and see what happens!

              try {
                pipelineMeta.cancelQueries();
              } catch (Exception e) {
                // Ignore
              }
            }
          };
      // Dump the cancel looker in the background!
      new Thread(run).start();

      pmd.run(true, op);
    } catch (InvocationTargetException | InterruptedException e) {
      new ErrorDialog(
          hopShell(),
          BaseMessages.getString(PKG, "PipelineGraph.Dialog.GettingFields.Title"),
          BaseMessages.getString(PKG, "PipelineGraph.Dialog.GettingFields.Message"),
          e);
      alreadyThrownError = true;
    }

    IRowMeta fields = op.getFields();

    if (fields != null && !fields.isEmpty()) {
      TransformFieldsDialog sfd =
          new TransformFieldsDialog(
              hopShell(), variables, SWT.NONE, transformMeta.getName(), fields);
      String sn = (String) sfd.open();
      if (sn != null) {
        TransformMeta esi = pipelineMeta.findTransform(sn);
        if (esi != null) {
          editTransform(esi);
        }
      }
    } else {
      if (!alreadyThrownError) {
        modalMessageDialog(
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.CouldntFindFields.Title"),
            BaseMessages.getString(PKG, "PipelineGraph.Dialog.CouldntFindFields.Message"),
            SWT.OK | SWT.ICON_INFORMATION);
      }
    }
  }

  public void paintControl(PaintEvent e) {
    Point area = getArea();
    if (area.x == 0 || area.y == 0) {
      return; // nothing to do!
    }

    if (EnvironmentUtils.getInstance().isWeb()) {
      drawPipelineImageWeb(area.x, area.y);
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

    drawPipelineImage(swtGc, area.x, area.y);

    if (needsDoubleBuffering) {
      // Draw the image onto the canvas and get rid of the resources
      //
      e.gc.drawImage(image, 0, 0);
      swtGc.dispose();
      image.dispose();
    }
  }

  private void drawPipelineImageWeb(int width, int height) {
    areaOwners.clear();
    PipelineCanvasSvgRenderer.Context context = buildPipelineSvgContext(width, height);
    CanvasSvgRenderResult result =
        CanvasSvgFacade.renderPipeline(canvas, context, magnification, offset);
    if (result != null) {
      areaOwners.addAll(result.getAreaOwners());
      viewPort = result.getViewPort();
      graphPort = result.getGraphPort();
    }
    canvas.setData("viewPort", viewPort);
    canvas.setData("graphPort", graphPort);
    CanvasFacade.setData(canvas, magnification, offset, pipelineMeta);
  }

  private PipelineCanvasSvgRenderer.Context buildPipelineSvgContext(int width, int height) {
    PropsUi propsUi = PropsUi.getInstance();
    maximum = pipelineMeta.getMaximum();
    int gridSize = propsUi.isShowCanvasGridEnabled() ? propsUi.getCanvasGridSize() : 1;

    PipelineCanvasSvgRenderer.Context context = new PipelineCanvasSvgRenderer.Context();
    context.variables = variables;
    context.pipelineMeta = pipelineMeta;
    context.canvasSize = new Point(width, height);
    context.offset = new DPoint(offset.x, offset.y);
    context.candidate = candidate;
    context.selectionRegion = selectionRegion;
    context.iconSize = propsUi.getIconSize();
    context.lineWidth = propsUi.getLineWidth();
    context.gridSize = gridSize;
    context.noteFontName = propsUi.getNoteFont().getName();
    context.noteFontHeight = propsUi.getNoteFont().getHeight();
    context.pipeline = pipeline;
    context.slowTransformIndicatorEnabled = propsUi.isIndicateSlowPipelineTransformsEnabled();
    context.zoomFactor = propsUi.getZoomFactor();
    context.outputRowsMap = outputRowsMap;
    context.outputHopRowsMap = outputHopRowsMap;
    context.drawingBorderAroundName = propsUi.isBorderDrawnAroundCanvasNames();
    context.showingDescriptions = propsUi.isShowingCanvasDescriptions();
    context.mouseOverName = mouseOverName;
    context.mouseOverNoteLink = mouseOverNoteLink;
    context.stateMap = stateMap;
    context.magnification = (float) (magnification * PropsUi.getNativeZoomFactor());
    context.screenMagnification = magnification;
    context.transformLogMap = transformLogMap;
    context.startHopTransform = startHopTransform;
    context.endHopLocation = endHopLocation;
    context.forbiddenTransform = forbiddenTransform;
    context.endHopTransform = endHopTransform;
    context.candidateHopType = candidateHopType;
    context.startErrorHopTransform = startErrorHopTransform;
    context.maximum = maximum;
    context.showingNavigationView = !propsUi.isHideViewportEnabled();
    context.showOriginBoundary = propsUi.isInfiniteCanvasMoveEnabled();
    context.showingSelectedTransformMetrics = propsUi.isShowingMetricsAboveRunningTransforms();
    context.emptyPipelineImagePath = BasePropertyHandler.getProperty("PipelineCanvas_image");
    context.emptyPipelineImageClassLoader = getClass().getClassLoader();
    context.emptyPipelineMessage =
        BaseMessages.getString(PKG, "PipelineGraph.NewPipelineBackgroundMessage");
    context.darkMode = propsUi.isDarkMode();
    context.contrastingColorStrings =
        propsUi.isDarkMode() ? propsUi.getContrastingColorStrings() : null;
    org.apache.hop.core.gui.NotePadStyle.setDarkMode(propsUi.isDarkMode());
    return context;
  }

  public void drawPipelineImage(GC swtGc, int width, int height) {
    IGc gc = new SwtGc(swtGc, width, height, iconSize);
    try {
      PropsUi propsUi = PropsUi.getInstance();
      org.apache.hop.core.gui.NotePadStyle.setDarkMode(propsUi.isDarkMode());

      // Can we determine the maximum while drawing?
      //
      maximum = pipelineMeta.getMaximum();
      int gridSize = propsUi.isShowCanvasGridEnabled() ? propsUi.getCanvasGridSize() : 1;

      PipelinePainter pipelinePainter =
          new PipelinePainter(
              gc,
              variables,
              pipelineMeta,
              new Point(width, height),
              offset,
              candidate,
              selectionRegion,
              areaOwners,
              propsUi.getIconSize(),
              propsUi.getLineWidth(),
              gridSize,
              propsUi.getNoteFont().getName(),
              propsUi.getNoteFont().getHeight(),
              pipeline,
              propsUi.isIndicateSlowPipelineTransformsEnabled(),
              propsUi.getZoomFactor(),
              outputRowsMap,
              propsUi.isBorderDrawnAroundCanvasNames(),
              mouseOverName,
              stateMap);

      pipelinePainter.setMagnification((float) (magnification * PropsUi.getNativeZoomFactor()));
      pipelinePainter.setMouseOverNoteLink(mouseOverNoteLink);
      pipelinePainter.setOutputHopRowsMap(outputHopRowsMap);
      pipelinePainter.setTransformLogMap(transformLogMap);
      pipelinePainter.setStartHopTransform(startHopTransform);
      pipelinePainter.setEndHopLocation(endHopLocation);
      pipelinePainter.setNoInputTransform(forbiddenTransform);
      pipelinePainter.setEndHopTransform(endHopTransform);
      pipelinePainter.setCandidateHopType(candidateHopType);
      pipelinePainter.setStartErrorHopTransform(startErrorHopTransform);
      pipelinePainter.setMaximum(maximum);
      pipelinePainter.setShowingNavigationView(true);
      pipelinePainter.setScreenMagnification(magnification);
      pipelinePainter.setShowingNavigationView(!PropsUi.getInstance().isHideViewportEnabled());
      pipelinePainter.setShowOriginBoundary(PropsUi.getInstance().isInfiniteCanvasMoveEnabled());
      pipelinePainter.setShowingDescriptions(PropsUi.getInstance().isShowingCanvasDescriptions());
      pipelinePainter.setShowingSelectedTransformMetrics(
          PropsUi.getInstance().isShowingMetricsAboveRunningTransforms());

      try {
        pipelinePainter.drawPipelineImage();

        // Keep the rectangles of the navigation view around
        //
        this.viewPort = pipelinePainter.getViewPort();
        this.graphPort = pipelinePainter.getGraphPort();

        if (pipelineMeta.isEmpty()) {
          SvgFile svgFile =
              new SvgFile(
                  BasePropertyHandler.getProperty("PipelineCanvas_image"),
                  getClass().getClassLoader());
          gc.setTransform(0.0f, 0.0f, (float) (magnification * PropsUi.getNativeZoomFactor()));
          int iconX = 150 + (int) Math.round(offset.x);
          int iconY = 150 + (int) Math.round(offset.y);
          gc.drawImage(svgFile, iconX, iconY, 32, 40, gc.getMagnification(), 0);
          gc.drawText(
              BaseMessages.getString(PKG, "PipelineGraph.NewPipelineBackgroundMessage"),
              155 + (int) Math.round(offset.x),
              125 + (int) Math.round(offset.y),
              true);
        }

      } catch (Exception e) {
        new ErrorDialog(hopGui.getActiveShell(), CONST_ERROR, "Error drawing pipeline image", e);
      }
    } finally {
      gc.dispose();
    }
    canvas.setData("viewPort", viewPort);
    canvas.setData("graphPort", graphPort);
    CanvasFacade.setData(canvas, magnification, offset, pipelineMeta);
  }

  private void editTransform(TransformMeta transformMeta) {
    pipelineMeta.unselectAll();
    updateGui();
    pipelineTransformDelegate.editTransform(pipelineMeta, transformMeta);
  }

  private void editNote(NotePadMeta ni) {
    NotePadMeta before = ni.clone();

    String title = BaseMessages.getString(PKG, "PipelineGraph.Dialog.EditNote.Title");
    NotePadDialog dd =
        new NotePadDialog(variables, hopShell(), title, ni, pipelineMeta.getFilename());
    NotePadMeta n = dd.open();

    if (n != null) {
      ni.setChanged();
      ni.setNote(n.getNote());
      ni.setMarkdown(n.isMarkdown());
      ni.setNoteType(n.getNoteType());
      ni.setFontName(n.getFontName());
      ni.setFontSize(n.getFontSize());
      ni.setFontBold(n.isFontBold());
      ni.setFontItalic(n.isFontItalic());
      // font color
      ni.setFontColorRed(n.getFontColorRed());
      ni.setFontColorGreen(n.getFontColorGreen());
      ni.setFontColorBlue(n.getFontColorBlue());
      // background color
      ni.setBackGroundColorRed(n.getBackGroundColorRed());
      ni.setBackGroundColorGreen(n.getBackGroundColorGreen());
      ni.setBackGroundColorBlue(n.getBackGroundColorBlue());
      // border color
      ni.setBorderColorRed(n.getBorderColorRed());
      ni.setBorderColorGreen(n.getBorderColorGreen());
      ni.setBorderColorBlue(n.getBorderColorBlue());

      NotePadMeta after = ni.clone();
      hopGui.undoDelegate.addUndoChange(
          pipelineMeta,
          new NotePadMeta[] {before},
          new NotePadMeta[] {after},
          new int[] {pipelineMeta.indexOfNote(ni)});
      updateGui();
    }
  }

  private void editHop(PipelineHopMeta pipelineHopMeta) {
    String name = pipelineHopMeta.toString();
    if (log.isDebug()) {
      log.logDebug(BaseMessages.getString(PKG, "PipelineGraph.Logging.EditingHop") + name);
    }
    pipelineHopDelegate.editHop(pipelineMeta, pipelineHopMeta);
  }

  private void newHop() {
    List<TransformMeta> selection = pipelineMeta.getSelectedTransforms();
    if (selection.size() == 2) {
      TransformMeta fr = selection.get(0);
      TransformMeta to = selection.get(1);
      pipelineHopDelegate.newHop(pipelineMeta, fr, to);
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10050-create-hop",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Create,
      name = "i18n::HopGuiPipelineGraph.HopAction.CreateHop.Name",
      tooltip = "i18n::HopGuiPipelineGraph.HopAction.CreateHop.Tooltip",
      image = "ui/images/hop.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void newHopCandidate(HopGuiPipelineTransformContext context) {
    startHopTransform = context.getTransformMeta();
    endHopTransform = null;
    canvas.setData("mode", "hop");
    canvas.setData(START_HOP_NODE, startHopTransform.getName());
    redraw();
  }

  private boolean pointOnLine(int x, int y, int[] line) {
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
  private boolean pointOnThinLine(int x, int y, int[] line) {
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

  public SnapAllignDistribute createSnapAlignDistribute() {
    List<TransformMeta> selection = pipelineMeta.getSelectedTransforms();
    int[] indices = pipelineMeta.getTransformIndexes(selection);

    return new SnapAllignDistribute(pipelineMeta, selection, indices, null, this);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_PREVIEW,
      // label = "Preview",
      toolTip = "i18n::PipelineGraph.Toolbar.Preview.Tooltip",
      image = "ui/images/preview.svg")
  @Override
  public void preview() {
    try {
      pipelineRunDelegate.executePipeline(
          hopGui.getLog(),
          pipelineMeta,
          true,
          pipelineRunDelegate.getPipelinePreviewDebugExecutionConfiguration().getLogLevel());
    } catch (Exception e) {
      new ErrorDialog(hopShell(), CONST_ERROR, CONST_ERROR_PREVIEWING_PIPELINE, e);
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = "HopGuiPipelineGraph-ToolBar-10055-Debug",
      toolTip = "i18n::PipelineGraph.Toolbar.Debug.Tooltip",
      image = "ui/images/debug.svg")
  public void debugPipeline() {
    if (isDebugSession()) {
      exitDebugMode();
    } else {
      startDebugSession();
    }
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10100-preview-output",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.Preview.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.Preview.Tooltip",
      image = "ui/images/preview.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Preview.Text",
      categoryOrder = "3")
  public void preview(HopGuiPipelineTransformContext context) {
    try {
      context.getPipelineMeta().unselectAll();
      context.getTransformMeta().setSelected(true);
      pipelineRunDelegate.executePipeline(
          hopGui.getLog(),
          pipelineMeta,
          true,
          pipelineRunDelegate.getPipelinePreviewDebugExecutionConfiguration().getLogLevel());
    } catch (Exception e) {
      new ErrorDialog(hopShell(), CONST_ERROR, CONST_ERROR_PREVIEWING_PIPELINE, e);
    }
  }

  @Override
  public void debug() {
    preview();
  }

  public void debug(HopGuiPipelineTransformContext context) {
    preview(context);
  }

  public void newProps() {
    iconSize = hopGui.getProps().getIconSize();
  }

  public IEngineMeta getMeta() {
    return pipelineMeta;
  }

  /**
   * @param pipelineMeta the pipelineMeta to set
   */
  public void setPipelineMeta(PipelineMeta pipelineMeta) {
    this.pipelineMeta = pipelineMeta;
    if (pipelineMeta != null) {
      pipelineMeta.setInternalHopVariables(variables);
    }
  }

  @Override
  public String getName() {
    return pipelineMeta.getName();
  }

  @Override
  public void setName(String name) {
    pipelineMeta.setName(name);
  }

  @Override
  public void setFilename(String filename) {
    pipelineMeta.setFilename(filename);
  }

  @Override
  public String getFilename() {
    return pipelineMeta.getFilename();
  }

  public boolean canBeClosed() {
    return !pipelineMeta.hasChanged();
  }

  public PipelineMeta getManagedObject() {
    return pipelineMeta;
  }

  /**
   * @deprecated Use method hasChanged()
   */
  @Deprecated(since = "2.10")
  public boolean hasContentChanged() {
    return pipelineMeta.hasChanged();
  }

  public void editProperties(PipelineMeta pipelineMeta, HopGui hopGui) {
    editProperties(pipelineMeta, hopGui, null);
  }

  public void editProperties(
      PipelineMeta pipelineMeta, HopGui hopGui, PipelineDialog.Tabs currentTab) {
    if (pipelineMeta == null) {
      return;
    }

    Shell shell = hopGui.getActiveShell();
    if (shell == null) {
      shell = hopGui.getShell();
    }
    PipelineDialog tid = new PipelineDialog(shell, SWT.NONE, variables, pipelineMeta, currentTab);
    if (tid.open() != null) {
      hopGui.setParametersAsVariablesInUI(pipelineMeta, variables);
      updateGui();
    }
  }

  @Override
  public boolean hasChanged() {
    return pipelineMeta.hasChanged();
  }

  @Override
  public void setChanged() {
    pipelineMeta.setChanged();
  }

  @Override
  public synchronized void save() throws HopException {
    try {
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.PipelineBeforeSave.id, pipelineMeta);

      if (StringUtils.isEmpty(pipelineMeta.getFilename())) {
        throw new HopException("No filename: please specify a filename for this pipeline");
      }

      IHopMetadataProvider saveMetadataProvider = pipelineMeta.getMetadataProvider();
      if (saveMetadataProvider == null) {
        saveMetadataProvider = hopGui.getMetadataProvider();
      }
      if (!ReferencedConnectionSaveValidator.confirmSave(
          hopShell(), pipelineMeta, variables, saveMetadataProvider)) {
        return;
      }

      // Keep track of save
      //
      AuditManager.registerEvent(
          HopNamespace.getNamespace(), "file", pipelineMeta.getFilename(), "save");

      boolean fileExist = HopVfs.fileExists(pipelineMeta.getFilename());

      // Record who saved this pipeline, when, and with which version of Hop
      //
      if (pipelineMeta.needsModificationStamp(fileExist)) {
        pipelineMeta.stampModified();
        pipelineMeta.setModifiedHopVersion(Const.NVL(Const.getHopVersion(), ""));
      }

      String xml = pipelineMeta.getXml(variables);
      OutputStream out = HopVfs.getOutputStream(pipelineMeta.getFilename(), false);
      try {
        out.write(XmlHandler.getXmlHeader(Const.UTF_8).getBytes(StandardCharsets.UTF_8));
        out.write(xml.getBytes(StandardCharsets.UTF_8));
        pipelineMeta.forgetReferencesDroppedOnLoad();
        pipelineMeta.clearChanged();
        rememberSavedSnapshot();
        updateGui();
      } finally {
        out.flush();
        out.close();

        ExtensionPointHandler.callExtensionPoint(
            log, variables, HopExtensionPoint.PipelineAfterSave.id, pipelineMeta);

        // If we create a new file, refresh the explorer perspective tree
        //  find a better way to refresh only a partial tree item
        if (!fileExist) {
          perspective.refresh();
        }
      }
    } catch (Exception e) {
      throw new HopException(
          "Error saving pipeline to file '" + pipelineMeta.getFilename() + "'", e);
    }
  }

  @Override
  public void saveAs(String filename) throws HopException {

    try {
      String oldFilename = pipelineMeta.getFilename();

      // Enforce file extension
      if (!filename.toLowerCase().endsWith(this.getFileType().getDefaultFileExtension())) {
        filename = filename + this.getFileType().getDefaultFileExtension();
      }

      // Normalize file name
      filename = HopVfs.normalize(filename);

      FileObject fileObject = HopVfs.getFileObject(filename);
      if (fileObject.exists()) {
        MessageBox box = new MessageBox(hopGui.getShell(), SWT.YES | SWT.NO | SWT.ICON_QUESTION);
        box.setText("Overwrite?");
        box.setMessage("Are you sure you want to overwrite file '" + filename + "'?");
        int answer = box.open();
        if ((answer & SWT.YES) == 0) {
          return;
        }
      }

      pipelineMeta.setFilename(filename);
      save();
      hopGui.fileRefreshDelegate.register(filename, this);

      // Allow the rest of the world to know that a file was renamed.
      ExtensionPointHandler.callExtensionPoint(
          log,
          variables,
          HopExtensionPoint.PipelineAfterSaveAs.id,
          new PipelineRenamedExtension(pipelineMeta, oldFilename));
    } catch (Exception e) {
      throw new HopException("Error validating file existence for '" + filename + "'", e);
    }
  }

  private static final String EXTRA_TAB_ID = "EXTRA_TAB_ID";

  private void addPluginTabs() {
    GuiRegistry guiRegistry = GuiRegistry.getInstance();
    List<GuiTabItem> tabsList = guiRegistry.getGuiTabsMap().get(PIPELINE_GRAPH_TABS);
    if (tabsList != null) {
      tabsList.sort(Comparator.comparing(GuiTabItem::getId));
      for (GuiTabItem tabItem : tabsList) {

        // Check if tab already exist
        if (checkTabExist(tabItem)) {
          continue;
        }

        // Create the tab
        try {
          Class<?> pluginTabClass = tabItem.getMethod().getDeclaringClass();
          Constructor<?> constructor =
              pluginTabClass.getConstructor(HopGui.class, HopGuiPipelineGraph.class);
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
      // Only show for top-level runs; sub-pipelines are managed by their parent.
      //
      if (pipeline != null
          && (pipeline.isRunning() || pipeline.isPaused())
          && pipeline.getParentPipeline() == null
          && pipeline.getParentWorkflow() == null) {
        if (isDebugSession()) {
          MessageBox messageDialog =
              new MessageBox(hopShell(), SWT.ICON_QUESTION | SWT.YES | SWT.CANCEL);
          messageDialog.setText(BaseMessages.getString(PKG, "PipelineGraph.Debug.Close.Header"));
          messageDialog.setMessage(
              BaseMessages.getString(PKG, "PipelineGraph.Debug.Close.Message", buildTabName()));
          int answer = messageDialog.open();
          if ((answer & SWT.YES) == 0) {
            return false;
          }
          releaseDebugEngine();
        } else {
          MessageBox messageDialog =
              new MessageBox(hopShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO | SWT.CANCEL);
          messageDialog.setText(
              BaseMessages.getString(PKG, "PipelineGraph.RunningFile.Dialog.Header"));
          messageDialog.setMessage(
              BaseMessages.getString(
                  PKG, "PipelineGraph.RunningFile.Dialog.Message", buildTabName()));
          int answer = messageDialog.open();
          // The NO answer means: ignore the state of the pipeline and just let it run in the
          // background
          // It can be seen in the execution information perspective if a location was set up.
          //
          if ((answer & SWT.YES) != 0) {
            // Stop the execution and close if the file hasn't been changed
            pipeline.stopAll();
          } else if ((answer & SWT.CANCEL) != 0) {
            return false;
          }
        }
      }
      if (pipelineMeta.hasChanged()) {

        MessageBox messageDialog =
            new MessageBox(hopShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO | SWT.CANCEL);
        messageDialog.setText(BaseMessages.getString(PKG, "PipelineGraph.SaveFile.Dialog.Header"));
        messageDialog.setMessage(
            BaseMessages.getString(PKG, "PipelineGraph.SaveFile.Dialog.Message", buildTabName()));
        int answer = messageDialog.open();
        if ((answer & SWT.YES) != 0) {
          if (StringUtils.isEmpty(this.getFilename())) {
            // Ask for the filename
            //
            String filename =
                BaseDialog.presentFileDialog(
                    true,
                    hopGui.getActiveShell(),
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
          return true;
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

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_START,
      toolTip = "i18n::PipelineGraph.Toolbar.Start.Tooltip",
      image = "ui/images/run.svg")
  @Override
  public void start() {
    try {
      Thread thread =
          new Thread(
              () ->
                  getDisplay()
                      .asyncExec(
                          () -> {
                            try {
                              if (isRunning() && pipeline.isPaused()) {
                                pauseResume();
                              } else {
                                pipelineRunDelegate.executePipeline(
                                    hopGui.getLog(), pipelineMeta, false, LogLevel.BASIC);
                              }
                            } catch (Throwable e) {
                              new ErrorDialog(
                                  getShell(),
                                  "Execute pipeline",
                                  "There was an error during pipeline execution",
                                  e);
                            }
                          }));
      thread.start();
    } catch (Throwable e) {
      log.logError("Severe error in pipeline execution detected", e);
    }
  }

  @Override
  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_PAUSE,
      // label = "Pause",
      toolTip = "i18n::PipelineGraph.Toolbar.Pause.Tooltip",
      image = "ui/images/pause.svg")
  public void pause() {
    pauseResume();
  }

  @Override
  public void resume() {
    pauseResume();
  }

  @GuiKeyboardShortcut(key = SWT.F10)
  @GuiOsxKeyboardShortcut(key = SWT.F6)
  public void debugProcessOne() {
    if (debugDelegate != null) {
      debugDelegate.processOne();
    }
  }

  @GuiKeyboardShortcut(key = SWT.F11)
  @GuiOsxKeyboardShortcut(key = SWT.F9)
  public void debugContinue() {
    if (debugDelegate != null) {
      debugDelegate.continueRunning();
    }
  }

  @GuiKeyboardShortcut(shift = true, key = SWT.F11)
  @GuiOsxKeyboardShortcut(shift = true, key = SWT.F9)
  public void debugPause() {
    if (debugDelegate != null) {
      debugDelegate.pauseRunning();
    }
  }

  @GuiKeyboardShortcut(control = true, key = SWT.F2)
  @GuiOsxKeyboardShortcut(command = true, key = SWT.F2)
  public void debugStop() {
    if (isDebugSession()) {
      exitDebugMode();
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CHECK,
      toolTip = "i18n:org.apache.hop.ui.hopgui:HopGui.Tooltip.VerifyPipeline",
      image = "ui/images/check.svg",
      separator = true)
  @GuiKeyboardShortcut(key = SWT.F7)
  @GuiOsxKeyboardShortcut(key = SWT.F7)
  public void checkPipeline() {

    // Show the results views
    //
    addAllTabs();

    this.pipelineCheckDelegate.checkPipeline();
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

  /** If the extra tab view at the bottom is empty, we close it. */
  public void checkEmptyExtraView() {
    if (extraViewTabFolder != null && extraViewTabFolder.getItemCount() == 0) {
      disposeExtraView();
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
        BaseMessages.getString(PKG, "HopGui.Tooltip.ShowExecutionResults"));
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
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.MaxButton.Tooltip"));
    } else {
      // Maximize
      sashForm.setMaximizedControl(extraViewTabFolder);
      minMaxItem.setImage(GuiResource.getInstance().getImageMinimizePanel());
      minMaxItem.setToolTipText(
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.MinButton.Tooltip"));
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

  private ToolItem minMaxItem;
  private ToolItem rotateItem;

  /** Add the extra view (log/metrics) docked in the main composite SashForm. */
  public void addExtraView() {
    addExtraView(sashForm);
  }

  /**
   * Build the execution-results tab folder inside the given parent. When {@code parent} is the
   * pipeline's own {@link #sashForm} the panel is docked (with min/max, rotate and detach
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
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.DockButton.Tooltip"));
      dockItem.addListener(SWT.Selection, e -> dockExtraView());
    } else {
      minMaxItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      minMaxItem.setImage(GuiResource.getInstance().getImageMaximizePanel());
      minMaxItem.setToolTipText(
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.MaxButton.Tooltip"));
      minMaxItem.addListener(SWT.Selection, e -> minMaxExtraView());

      rotateItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      rotateItem.setImage(
          PropsUi.getInstance().isGraphExtraViewVerticalOrientation()
              ? GuiResource.getInstance().getImageRotateRight()
              : GuiResource.getInstance().getImageRotateLeft());
      rotateItem.setToolTipText(
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.RotateButton.Tooltip"));
      rotateItem.addListener(SWT.Selection, e -> rotateExtraView());

      ToolItem detachItem = new ToolItem(extraViewToolBar, SWT.PUSH);
      detachItem.setImage(GuiResource.getInstance().getImageDetachPanel());
      detachItem.setToolTipText(
          BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.DetachButton.Tooltip"));
      detachItem.addListener(SWT.Selection, e -> detachExtraView());
    }

    ToolItem closeItem = new ToolItem(extraViewToolBar, SWT.PUSH);
    closeItem.setImage(GuiResource.getInstance().getImageClose());
    closeItem.setToolTipText(
        BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.CloseButton.Tooltip"));
    closeItem.addListener(SWT.Selection, e -> disposeExtraView());

    int height = extraViewToolBar.computeSize(SWT.DEFAULT, SWT.DEFAULT).y;
    extraViewTabFolder.setTabHeight(Math.max(height, extraViewTabFolder.getTabHeight()));

    if (!detached) {
      // Refresh layout of the docked sash
      sashForm.layout(true, true);
      sashForm.setWeights(60, 40);
    }
  }

  /**
   * Detach the execution-results panel into a floating window that stays bound to this pipeline.
   * The live log sniffer and metrics grid pull from the running pipeline (log channel id / engine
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
        BaseMessages.getString(PKG, "PipelineGraph.ExecutionResultsPanel.Window.Title", getName()));
    extraViewShell.setImage(GuiResource.getInstance().getImagePipeline());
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

  /** Re-dock the floating execution-results panel back into the pipeline's sash. */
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

  public synchronized void start(PipelineExecutionConfiguration executionConfiguration)
      throws HopException {
    if (isDebugSession()) {
      releaseDebugEngine();
    }
    if (stateMap != null) {
      stateMap.remove(DebugController.STATE_CURRENT_TRANSFORM);
    }

    // If filename set & not changed ?
    //
    if (handlePipelineMetaChanges(pipelineMeta)) {

      // If the pipeline is not running, start the pipeline...
      // Stopped counts as not running. Beam leaves a successful run unfinished, and a failed
      // preparation only stops the engine, so "not finished" would block the next Run.
      //
      if (!isRunning()) {
        try {
          // Set the requested logging level..
          //
          DefaultLogLevel.setLogLevel(executionConfiguration.getLogLevel());

          // Do we need to clear the log before running?
          //
          if (executionConfiguration.isClearingLog()) {
            pipelineLogDelegate.clearLog();
          }

          // Also make sure to clear the log entries in the central log store & registry
          //
          if (pipeline != null) {
            DrillDownGuiPlugin.cleanupOnRunStart(hopGui.getId());
            HopLogStore.discardLines(pipeline.getLogChannelId(), true);
          }

          // Important: even though pipelineMeta is passed to the Pipeline constructor, it is not
          // the same object as is in
          // memory. To be able to completely test this, we need to run it as we would normally do
          // in hop-run
          //
          String pipelineRunConfigurationName = executionConfiguration.getRunConfiguration();

          // The engine looks up the previous transforms of every transform through the caches in
          // PipelineMeta. Editing in the graph can leave those caches out of sync with the hops
          // (a disabled hop that is still cached leads to "Unable to find input rowset!"), so make
          // sure we always start a run with clean caches.
          //
          pipelineMeta.clearCaches();

          setDisplayedPipeline(
              PipelineEngineFactory.createPipelineEngine(
                  variables,
                  variables.resolve(pipelineRunConfigurationName),
                  hopGui.getMetadataProvider(),
                  pipelineMeta));
          DrillDownGuiPlugin.bindToHopGui(pipeline, hopGui.getId());

          // Set the variables from the execution configuration
          // These are values set by the user in the execution dialog
          //
          Map<String, String> variablesMap = executionConfiguration.getVariablesMap();
          Set<String> variableKeys = variablesMap.keySet();
          for (String key : variableKeys) {
            String value = variablesMap.get(key);
            if (StringUtils.isNotEmpty(value)) {
              pipeline.setVariable(key, value);
            }
          }

          // Set the named parameters
          //
          Map<String, String> parametersMap = executionConfiguration.getParametersMap();
          Set<String> parametersKeys = parametersMap.keySet();
          for (String key : parametersKeys) {
            pipeline.setParameterValue(key, Const.NVL(parametersMap.get(key), ""));
          }
          pipeline.activateParameters(pipeline);

          String guiLogObjectId = UUID.randomUUID().toString();
          SimpleLoggingObject guiLoggingObject =
              new SimpleLoggingObject("HOP GUI", LoggingObjectType.HOP_GUI, null);
          guiLoggingObject.setContainerObjectId(guiLogObjectId);
          guiLoggingObject.setLogLevel(executionConfiguration.getLogLevel());
          guiLoggingObject.setLogChannelId(
              LoggingRegistry.getInstance().registerLoggingSource(guiLoggingObject, true));
          final var owner = HopLifecycle.executionOwner(hopGui.getLog());
          if (owner != null) {
            HopLifecycle.bindOwner(guiLoggingObject, owner);
          }
          pipeline.setParent(guiLoggingObject);

          pipeline.setLogLevel(executionConfiguration.getLogLevel());
          log.logBasic(BaseMessages.getString(PKG, "PipelineLog.Log.PipelineOpened"));

          try {
            ExtensionPointHandler.callExtensionPoint(
                log, variables, HopExtensionPoint.HopGuiPipelineBeforeStart.id, pipeline);
          } catch (HopException e) {
            log.logError(e.getMessage(), pipelineMeta.getFilename());
          }

        } catch (HopException e) {
          setDisplayedPipeline(null);
          new ErrorDialog(
              hopShell(),
              BaseMessages.getString(PKG, "PipelineLog.Dialog.ErrorOpeningPipeline.Title"),
              BaseMessages.getString(PKG, "PipelineLog.Dialog.ErrorOpeningPipeline.Message"),
              e);
        }
        if (pipeline != null) {
          log.logBasic(
              BaseMessages.getString(PKG, "PipelineLog.Log.LaunchingPipeline")
                  + pipeline.getPipelineMeta().getName()
                  + "]...");

          // Launch the transform preparation in a different thread.
          // That way HopGui doesn't block anymore and that way we can follow the progress of the
          // initialization
          //
          final Thread parentThread = Thread.currentThread();

          getDisplay()
              .asyncExec(
                  () -> {
                    addAllTabs();
                    preparePipeline(parentThread);
                  });

          log.logBasic(
              BaseMessages.getString(
                  PKG, "PipelineLog.Log.StartedExecutionOfPipeline", pipelineMeta.getName()));

          updateGui();

          // Update the GUI at the end of the pipeline. Ignore the event when this engine is no
          // longer the one on screen (a restart overlapped its shutdown). The work stays outside
          // the session lock: it can take the graph lock or open a dialog.
          //
          final IPipelineEngine<PipelineMeta> engine = pipeline;
          engine.addExecutionFinishedListener(this::runPipelineFinished);
          engine.addExecutionStoppedListener(this::runPipelineStopped);
        }
      } else {
        modalMessageDialog(
            BaseMessages.getString(PKG, "PipelineLog.Dialog.DoNoStartPipelineTwice.Title"),
            BaseMessages.getString(PKG, "PipelineLog.Dialog.DoNoStartPipelineTwice.Message"),
            SWT.OK | SWT.ICON_WARNING);
      }
    } else {
      showSaveFileMessage();
    }
  }

  private void pipelineFinished() {
    try {
      HopGuiPipelineFinishedExtension ext = new HopGuiPipelineFinishedExtension(this, pipeline);
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopGuiExtensionPoint.HopGuiPipelineFinished.id, ext);
    } catch (HopException e) {
      new ErrorDialog(
          getShell(),
          CONST_ERROR,
          "Hop GUI encountered an error with an extension point at the end of a pipeline",
          e);
    }

    stopRedrawTimer();
    checkErrorVisuals();
    refreshDebugPanel();
    updateGui();
  }

  private void pipelineStopped() {
    log.logBasic(
        BaseMessages.getString(
            PKG, "PipelineLog.Log.ProcessingOfPipelineStopped", pipelineMeta.getName()));
    stopRedrawTimer();
    checkErrorVisuals();
    refreshDebugPanel();
    updateGui();
  }

  private void addRowsSamplerToPipeline(IPipelineEngine<PipelineMeta> pipeline) {
    try {
      outputRowsMap = new ConcurrentHashMap<>();
      outputHopRowsMap = new ConcurrentHashMap<>();
      PipelineRowSamplerHelper.addRowSamplersToPipeline(pipeline, outputRowsMap, outputHopRowsMap);
    } catch (Exception e) {
      // Ignore: run config not local or sample type not set
    }
  }

  /**
   * Attach data sniffers when we attach to a running pipeline but no central buffers exist (e.g.
   * run config had sample type None at start). Uses the shared helper with the pipeline's run
   * configuration.
   */
  private void addRowsSamplerToAttachedPipeline() {
    if (pipeline == null) {
      return;
    }
    outputRowsMap = new ConcurrentHashMap<>();
    outputHopRowsMap = new ConcurrentHashMap<>();
    PipelineRowSamplerHelper.addRowSamplersToPipeline(pipeline, outputRowsMap, outputHopRowsMap);
  }

  public void showSaveFileMessage() {
    modalMessageDialog(
        BaseMessages.getString(PKG, "PipelineLog.Dialog.SavePipelineBeforeRunning.Title"),
        BaseMessages.getString(PKG, "PipelineLog.Dialog.SavePipelineBeforeRunning.Message"),
        SWT.OK | SWT.ICON_WARNING);
  }

  public void addAllTabs() {

    pipelineLogDelegate.addPipelineLog();
    pipelineGridDelegate.addPipelineGrid();
    pipelineCheckDelegate.addPipelineCheck();
    addPluginTabs();
    if (extraViewTabFolder.getSelectionIndex() == -1) {
      extraViewTabFolder.setSelection(0);
    }

    toolBarWidgets.setToolbarItemImage(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS, "ui/images/hide-results.svg");
    toolBarWidgets.setToolbarItemToolTip(
        TOOLBAR_ITEM_SHOW_EXECUTION_RESULTS,
        BaseMessages.getString(PKG, "HopGui.Tooltip.HideExecutionResults"));
    hopGui.refreshSidebarToolbarButtonStates();
  }

  /**
   * Starts a local debug session. Transforms stay parked until the debugger grants a row. Beam,
   * Spark, and remote engines are not used: this always runs on {@link LocalPipelineEngine}.
   */
  public synchronized void startDebugSession() {
    try {
      if (!prepareDebugEngine()) {
        return;
      }
      showDebugTab();
      startThreads();
      if (debugDelegate != null) {
        debugDelegate.refresh();
      }
    } catch (Exception e) {
      showDebugPrepareFailure(e);
    }
  }

  /** Leaves debug mode and returns the canvas to the pipeline editor. */
  public void exitDebugMode() {
    discardDebugEngine(null);
  }

  /** Drops the current debug run and starts a new one at the first row. */
  public void resetDebugSession() {
    discardDebugEngine(this::startDebugSession);
  }

  private boolean isDebugSession() {
    return pipeline instanceof Pipeline local && local.getDebugController() != null;
  }

  /** Stops a debug engine, if one is on the canvas, and returns it so the caller can clean up. */
  private Pipeline stopDebugEngine() {
    Pipeline stopping = null;
    if (pipeline instanceof Pipeline local && local.getDebugController() != null) {
      stopping = local;
      try {
        local.getDebugController().cancelWaiters();
      } catch (Exception ignored) {
        // The session is being dropped.
      }
      if (!local.isFinished() && !local.isStopped()) {
        local.stopAll();
      }
    }
    if (stateMap != null) {
      stateMap.remove(DebugController.STATE_CURRENT_TRANSFORM);
    }
    return stopping;
  }

  private static void cleanupDebugEngine(Pipeline engine) {
    try {
      engine.waitUntilFinished();
    } catch (Exception ignored) {
      // The engine is already off the canvas.
    }
    try {
      engine.cleanup();
    } catch (Exception ignored) {
      // Spill files are best-effort. deleteOnExit covers a crash.
    }
  }

  /** Stops the debug engine and deletes its spill files off the UI thread. */
  private void releaseDebugEngine() {
    Pipeline stopping = stopDebugEngine();
    if (stopping == null) {
      return;
    }
    Pipeline engine = stopping;
    Thread stopper = new Thread(() -> cleanupDebugEngine(engine), "Hop debug cleanup");
    stopper.setDaemon(true);
    stopper.start();
  }

  public DebugSessionUi debugSessionUi() {
    return new DebugSessionUi() {
      @Override
      public String sessionsRoot() {
        return DebugSessionsConfigPlugin.resolveRoot(getVariables());
      }

      @Override
      public String projectName() {
        return blankToDefault(getVariables().getVariable("HOP_PROJECT_NAME"));
      }

      @Override
      public String environmentName() {
        return blankToDefault(getVariables().getVariable("HOP_ENVIRONMENT_NAME"));
      }

      @Override
      public String pipelineName() {
        return pipelineMeta == null ? "pipeline" : pipelineMeta.getName();
      }

      @Override
      public String pipelineFilename() {
        return pipelineMeta == null ? null : pipelineMeta.getFilename();
      }

      @Override
      public String pipelineHash() {
        return DebugSessionStore.pipelineHash(pipelineMeta);
      }

      @Override
      public void loadSession(DebugSession session) throws HopException {
        loadDebugSession(session);
      }
    };
  }

  private static String blankToDefault(String value) {
    if (value == null || value.isBlank()) {
      return "default";
    }
    return value;
  }

  /**
   * Takes the debug engine off the canvas immediately. Waiting for its threads and deleting spill
   * files happens off the UI thread, so Reset does not freeze Hop.
   */
  private void discardDebugEngine(Runnable onUiWhenStopped) {
    int generation = ++debugDiscardGeneration;
    Pipeline stopping = stopDebugEngine();
    stopRedrawTimer();
    setDisplayedPipeline(null);
    if (debugDelegate != null) {
      debugDelegate.refresh();
    }
    updateGui();
    redraw();
    if (stopping == null) {
      if (onUiWhenStopped != null) {
        onUiWhenStopped.run();
      }
      return;
    }
    Pipeline engine = stopping;
    Display display = hopDisplay();
    Thread stopper =
        new Thread(
            () -> {
              cleanupDebugEngine(engine);
              if (display == null || display.isDisposed() || onUiWhenStopped == null) {
                return;
              }
              display.asyncExec(
                  () -> {
                    if (!display.isDisposed() && generation == debugDiscardGeneration) {
                      onUiWhenStopped.run();
                    }
                  });
            },
            "Hop debug reset");
    stopper.setDaemon(true);
    stopper.start();
  }

  /**
   * Replaces the current debug run with the rows and cursors in {@code session}. Transforms stay
   * parked. {@code init()} runs again; open files and database transactions are not restored.
   */
  public synchronized void loadDebugSession(DebugSession session) throws HopException {
    if (!prepareDebugEngine()) {
      throw new HopException(
          debugPrepareFailure == null
              ? BaseMessages.getString(PKG, "PipelineGraph.Debug.AlreadyRunning")
              : debugPrepareFailure);
    }
    try {
      if (pipeline instanceof Pipeline local) {
        DebugSessionStore.apply(local, session);
      }
      showDebugTab();
      startThreads();
    } catch (Exception e) {
      throw new HopException(showDebugPrepareFailure(e), e);
    }
  }

  private boolean prepareDebugEngine() throws HopException {
    debugPrepareFailure = null;
    if (isRunning() && !isDebugSession()) {
      modalMessageDialog(
          BaseMessages.getString(PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING),
          BaseMessages.getString(
              PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING_MESSAGE),
          SWT.OK | SWT.ICON_WARNING);
      return false;
    }
    if (isDebugSession()) {
      releaseDebugEngine();
    }
    outputRowsMap = new HashMap<>();
    outputHopRowsMap = new HashMap<>();
    if (isRunning()) {
      modalMessageDialog(
          BaseMessages.getString(PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING),
          BaseMessages.getString(
              PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING_MESSAGE),
          SWT.OK | SWT.ICON_WARNING);
      return false;
    }
    if (pipeline != null) {
      DrillDownGuiPlugin.cleanupOnRunStart(hopGui.getId());
      HopLogStore.discardLines(pipeline.getLogChannelId(), false);
      LoggingRegistry.getInstance().removeIncludingChildren(pipeline.getLogChannelId());
    }
    pipelineMeta.clearCaches();
    LocalPipelineEngine engine =
        new LocalPipelineEngine(pipelineMeta, variables, hopGui.getLoggingObject());
    engine.setDebugController(new DebugController(engine));
    engine.setMetadataProvider(hopGui.getMetadataProvider());
    setDisplayedPipeline(engine);
    DrillDownGuiPlugin.bindToHopGui(pipeline, hopGui.getId());
    pipeline.copyParametersFromDefinitions(pipelineMeta);
    try {
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.HopGuiPipelineBeforeStart.id, pipeline);
    } catch (HopException e) {
      log.logError(e.getMessage(), pipelineMeta.getFilename());
    }
    try {
      pipeline.prepareExecution();
    } catch (HopException e) {
      debugPrepareFailure = showDebugPrepareFailure(e);
      return false;
    }
    return true;
  }

  /**
   * Shows the transform's own error and the logging tab. Does not open {@link ErrorDialog}: that
   * dialog prints the stack of the generic "failed to initialize" exception.
   */
  private String showDebugPrepareFailure(Exception error) {
    if (pipeline instanceof Pipeline local) {
      try {
        local.cleanup();
      } catch (Exception ignored) {
        // The initialization error is the one to show.
      }
      local.setDebugController(null);
    }
    String logText = null;
    if (pipeline != null) {
      StringBuffer buffer = HopLogStore.getAppender().getBuffer(pipeline.getLogChannelId(), true);
      if (buffer != null) {
        logText = buffer.toString();
      }
    }
    String details = DebugFailureText.fromLog(logText, Const.getRootCauseMessage(error));
    addAllTabs();
    if (pipelineLogDelegate.getLogBrowser() != null) {
      pipelineLogDelegate.getLogBrowser().resetLogChannels();
    }
    if (extraViewTabFolder != null
        && pipelineLogDelegate.getPipelineLogTab() != null
        && !pipelineLogDelegate.getPipelineLogTab().isDisposed()) {
      extraViewTabFolder.setSelection(pipelineLogDelegate.getPipelineLogTab());
    }
    checkErrorVisuals();
    modalMessageDialog(
        BaseMessages.getString(PKG, "PipelineLog.Dialog.DebugPrepareFailed.Title"),
        BaseMessages.getString(PKG, "PipelineLog.Dialog.DebugPrepareFailed.Message")
            + Const.CR
            + Const.CR
            + details,
        SWT.OK | SWT.ICON_ERROR);
    return details;
  }

  private void showDebugTab() {
    addAllTabs();
    selectExtraTab(HopGuiPipelineDebugDelegate.TAB_ID);
  }

  public void setDebugDelegate(HopGuiPipelineDebugDelegate debugDelegate) {
    this.debugDelegate = debugDelegate;
  }

  public void selectExtraTab(String tabId) {
    if (extraViewTabFolder == null || extraViewTabFolder.isDisposed()) {
      return;
    }
    for (CTabItem item : extraViewTabFolder.getItems()) {
      if (tabId.equals(item.getData(EXTRA_TAB_ID))) {
        extraViewTabFolder.setSelection(item);
        return;
      }
    }
  }

  private void openDebugBuffer(AreaOwner areaOwner) {
    if (!(areaOwner.getParent() instanceof PipelineHopMeta hop)
        || hop.getFromTransform() == null
        || hop.getToTransform() == null) {
      return;
    }
    if (!isExecutionResultsPaneVisible()) {
      addAllTabs();
    }
    selectExtraTab(HopGuiPipelineDebugDelegate.TAB_ID);
    if (debugDelegate != null) {
      debugDelegate.selectHop(hop.getFromTransform().getName(), hop.getToTransform().getName());
    }
    redraw();
  }

  public synchronized void debug(
      PipelineExecutionConfiguration executionConfiguration,
      final PipelineDebugMeta pipelineDebugMeta) {
    if (!isRunning()) {
      try {
        this.lastPipelineDebugMeta = pipelineDebugMeta;

        log.setLogLevel(executionConfiguration.getLogLevel());
        if (log.isDetailed()) {
          log.logDetailed(BaseMessages.getString(PKG, "PipelineLog.Log.DoPreview"));
        }

        // Do we need to clear the log before running?
        //
        if (executionConfiguration.isClearingLog()) {
          pipelineLogDelegate.clearLog();
        }

        // Do we have a previous execution to clean up in the logging registry?
        //
        if (pipeline != null) {
          DrillDownGuiPlugin.cleanupOnRunStart(hopGui.getId());
          HopLogStore.discardLines(pipeline.getLogChannelId(), false);
          LoggingRegistry.getInstance().removeIncludingChildren(pipeline.getLogChannelId());
        }

        // Create a new pipeline to execution
        //
        pipelineMeta.clearCaches();
        setDisplayedPipeline(
            new LocalPipelineEngine(pipelineMeta, variables, hopGui.getLoggingObject()));
        DrillDownGuiPlugin.bindToHopGui(pipeline, hopGui.getId());
        pipeline.setPreview(true);
        pipeline.setVariable(IPipelineEngine.PIPELINE_IN_PREVIEW_MODE, "Y");
        pipeline.setMetadataProvider(hopGui.getMetadataProvider());

        // Set the variables from the execution configuration
        // These are values set by the user in the execution dialog
        //
        Map<String, String> variablesMap = executionConfiguration.getVariablesMap();
        Set<String> variableKeys = variablesMap.keySet();
        for (String key : variableKeys) {
          String value = variablesMap.get(key);
          if (StringUtils.isNotEmpty(value)) {
            pipeline.setVariable(key, value);
          }
        }

        // Copy over the parameter definitions
        //
        pipeline.copyParametersFromDefinitions(pipelineMeta);

        // Set the named parameters
        //
        Map<String, String> parametersMap = executionConfiguration.getParametersMap();
        Set<String> parametersKeys = parametersMap.keySet();
        for (String key : parametersKeys) {
          String value = Const.NVL(parametersMap.get(key), "");
          pipeline.setParameterValue(key, value);
          pipeline.setVariable(key, value);
        }

        try {
          ExtensionPointHandler.callExtensionPoint(
              log, variables, HopExtensionPoint.HopGuiPipelineBeforeStart.id, pipeline);
        } catch (HopException e) {
          log.logError(e.getMessage(), pipelineMeta.getFilename());
        }

        pipeline.prepareExecution();

        // Add the row listeners to the allocated threads
        //
        pipelineDebugMeta.addRowListenersToPipeline(pipeline);

        // What method should we call back when a break-point is hit?

        pipelineDebugMeta.addBreakPointListers(this::showPreview);

        // Start the threads for the transforms...
        //
        startThreads();

        debug = true;

        // Show the execution results view...
        //
        hopDisplay().asyncExec(this::addAllTabs);
      } catch (Exception e) {
        new ErrorDialog(
            hopShell(),
            BaseMessages.getString(PKG, "PipelineLog.Dialog.UnexpectedErrorDuringPreview.Title"),
            BaseMessages.getString(PKG, "PipelineLog.Dialog.UnexpectedErrorDuringPreview.Message"),
            e);
      }
    } else {
      modalMessageDialog(
          BaseMessages.getString(PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING),
          BaseMessages.getString(
              PKG, CONST_PIPELINE_LOG_DIALOG_DO_NO_PREVIEW_WHILE_RUNNING_MESSAGE),
          SWT.OK | SWT.ICON_WARNING);
    }
    checkErrorVisuals();
  }

  public synchronized void showPreview(
      final PipelineDebugMeta pipelineDebugMeta,
      final TransformDebugMeta transformDebugMeta,
      final IRowMeta rowBufferMeta,
      final List<Object[]> rowBuffer) {
    hopDisplay()
        .asyncExec(
            () -> {
              if (isDisposed()) {
                return;
              }

              updateGui();
              checkErrorVisuals();

              PreviewRowsDialog previewRowsDialog =
                  new PreviewRowsDialog(
                      hopShell(),
                      variables,
                      SWT.DIALOG_TRIM | SWT.RESIZE | SWT.MAX | SWT.APPLICATION_MODAL | SWT.SHEET,
                      transformDebugMeta.getTransformMeta().getName(),
                      rowBufferMeta,
                      rowBuffer);
              boolean pipelineStillRunning = pipeline != null && !pipeline.isFinished();
              previewRowsDialog.setProposingToGetMoreRows(pipelineStillRunning);
              previewRowsDialog.setProposingToStop(true);
              previewRowsDialog.open();

              if (previewRowsDialog.isAskingForMoreRows()) {
                // clear the row buffer.
                // That way if you click resume, you get the next N rows for the transform :-)
                //
                rowBuffer.clear();

                // Resume running: find more rows...
                //
                pauseResume();
              }

              if (previewRowsDialog.isAskingToStop()) {
                // Stop running
                //
                pipelineDebugMeta.setStopClosePressed(true);
                stop();
              }
            });
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_STOP,
      // label = "Stop",
      toolTip = "i18n::PipelineGraph.Toolbar.Stop.Tooltip",
      image = "ui/images/stop.svg")
  @Override
  public void stop() {
    if (isDebugSession()) {
      exitDebugMode();
      return;
    }
    if (safeStopping) {
      modalMessageDialog(
          BaseMessages.getString(PKG, "PipelineLog.Log.SafeStopAlreadyStarted.Title"),
          BaseMessages.getString(PKG, "PipelineLog.Log.SafeStopAlreadyStarted"),
          SWT.ICON_ERROR | SWT.OK);
      return;
    }
    if ((isRunning() && !halting)) {
      halting = true;
      pipeline.stopAll();

      halted = false;
      halting = false;
    }
    updateGui();
  }

  public synchronized void pauseResume() {
    if (isRunning()) {
      // Get the pause toolbar item
      //
      if (!pipeline.isPaused()) {
        pipeline.pauseExecution();
        updateGui();
      } else {
        pipeline.resumeExecution();
        updateGui();
      }
    }
  }

  private synchronized void preparePipeline(final Thread parentThread) {
    Runnable runnable =
        () -> {
          try {
            pipeline.prepareExecution();

            // Refresh tool bar buttons and so on
            //
            updateGui();

            // When running locally in the GUI, sample rows in every transform to show in the user
            // interface...
            //
            addRowsSamplerToPipeline(pipeline);

            initialized = true;
          } catch (HopException e) {
            pipeline
                .getLogChannel()
                .logError(
                    pipeline.getPipelineMeta().getName() + ": preparing pipeline execution failed",
                    e);
            checkErrorVisuals();
          }

          halted = pipeline.hasHaltedComponents();
          if (pipeline.isReadyToStart()) {
            checkStartThreads(); // After init, launch the threads.
          } else {
            initialized = false;
            checkErrorVisuals();
          }
        };
    Thread thread = new Thread(runnable);
    thread.start();
  }

  private void checkStartThreads() {
    if (initialized && !isRunning() && pipeline != null) {
      startThreads();
    }
  }

  private synchronized void startThreads() {
    final IPipelineEngine<PipelineMeta> engine = pipeline;
    if (engine == null) {
      return;
    }
    try {
      // Add a listener to the pipeline.
      // If the pipeline is done, we want to do the end processing, etc.
      // A listener from an engine that is no longer on screen must not stop the new run's timers.
      //
      engine.addExecutionFinishedListener(this::runPipelineMetricsFinished);

      hopGui
          .getDisplay()
          .asyncExec(
              () ->
                  new Thread(
                          () -> {
                            try {
                              engine.startThreads();
                              engine.waitUntilFinished();
                            } catch (Exception e) {
                              engine
                                  .getLogChannel()
                                  .logError("Error starting transform threads", e);
                              stopPipelineTimersIfCurrent(engine);
                            }
                          })
                      .start());

      startRedrawTimer();

      updateGui();
    } catch (Exception e) {
      engine.getLogChannel().logError("Error starting transform threads", e);
      stopPipelineTimersIfCurrent(engine);
    }
  }

  /**
   * Attach to a pipeline engine (running or finished) to display its execution state. This sets up
   * all the necessary GUI components and listeners to monitor the pipeline or view its final state.
   *
   * @param runningPipeline The pipeline engine instance (running, finished, or stopped)
   */
  public void attachToRunningPipeline(IPipelineEngine<PipelineMeta> runningPipeline) {
    if (runningPipeline == null) {
      return;
    }

    // Set the pipeline instance. Adopt it before timers and listeners so a previous engine's
    // finished event cannot own the refresh anymore.
    //
    setDisplayedPipeline(runningPipeline);

    // Add all the execution result tabs (logging, metrics, etc.)
    addAllTabs();

    // Use central sniffer buffers if we attached at pipeline start (so we see data even if tab
    // wasn't open)
    Map<String, RowBuffer> existingBuffers =
        DrillDownGuiPlugin.getDataSnifferBuffersForPipeline(runningPipeline.getLogChannelId());
    Map<String, RowBuffer> existingHopBuffers =
        DrillDownGuiPlugin.getDataSnifferHopBuffersForPipeline(runningPipeline.getLogChannelId());
    if (existingBuffers != null) {
      outputRowsMap = existingBuffers;
      outputHopRowsMap = existingHopBuffers != null ? existingHopBuffers : new HashMap<>();
    } else {
      addRowsSamplerToAttachedPipeline();
    }

    // Force refresh of the log browser to use the new pipeline's log channel
    // This ensures logs are filtered correctly for this specific pipeline
    if (pipelineLogDelegate != null && pipelineLogDelegate.getLogBrowser() != null) {
      pipelineLogDelegate.getLogBrowser().resetLogChannels();
    }

    // Check if pipeline is still running or already finished
    boolean isRunning = runningPipeline.isRunning() || runningPipeline.isPreparing();
    boolean isFinished = runningPipeline.isFinished();

    if (isRunning) {
      // Add listeners for when the pipeline finishes (only if still running)
      pipeline.addExecutionFinishedListener(this::runPipelineMetricsFinished);

      pipeline.addExecutionStoppedListener(this::runPipelineStopped);

      // Start the redraw timer to continuously update the GUI
      startRedrawTimer();
    } else if (isFinished) {
      // Pipeline already finished, just show final state
      checkPipelineEnded();
      checkErrorVisuals();
    }

    // Trigger an immediate update
    updateGui();
    redraw();
  }

  private void startRedrawTimer() {
    ExecutionGuiSession.Snapshot snapshot = executionGuiSession.current();
    if (!(snapshot.engine() instanceof IPipelineEngine<?> engine)) {
      return;
    }
    executionGuiSession.scheduleWhileCurrent(
        snapshot,
        "HopGuiPipelineGraph: redraw timer",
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
                    if (!HopGuiPipelineGraph.this.canvas.isDisposed()
                        && perspective.isActive()
                        && HopGuiPipelineGraph.this.isVisible()) {
                      HopGuiPipelineGraph.this.canvas.redraw();
                      HopGuiPipelineGraph.this.updateGui();
                      if (debugDelegate != null) {
                        debugDelegate.refresh();
                      }
                    }
                  });
        });
  }

  /**
   * Publish {@code engine} as the pipeline on screen, together with the session the timers check.
   */
  @SuppressWarnings("java:S2583") // null in a graph built without its constructor, as tests do
  private void setDisplayedPipeline(IPipelineEngine<PipelineMeta> engine) {
    if (executionGuiSession != null) {
      executionGuiSession.adopt(engine, () -> this.pipeline = engine);
    } else {
      this.pipeline = engine;
    }
  }

  public ExecutionGuiSession getExecutionGuiSession() {
    return executionGuiSession;
  }

  /** Extension-point finish hook. Runs outside the session lock because it may open a dialog. */
  private void runPipelineFinished(IPipelineEngine<PipelineMeta> finished) {
    if (executionGuiSession.isCurrentEngine(finished)) {
      pipelineFinished();
    }
  }

  private void runPipelineStopped(IPipelineEngine<PipelineMeta> stopped) {
    if (executionGuiSession.isCurrentEngine(stopped)) {
      pipelineStopped();
    }
  }

  /** Metrics refresh for a pipeline that just finished. The timer stop is the only locked part. */
  private void runPipelineMetricsFinished(IPipelineEngine<PipelineMeta> finished) {
    if (!executionGuiSession.isCurrentEngine(finished)) {
      return;
    }
    checkPipelineEnded();
    checkErrorVisuals();
    refreshDebugPanel();
    executionGuiSession.stopIfCurrent(finished, this::stopRedrawTimer);
  }

  private void stopPipelineTimersIfCurrent(IPipelineEngine<PipelineMeta> engine) {
    if (!executionGuiSession.isCurrentEngine(engine)) {
      return;
    }
    checkErrorVisuals();
    executionGuiSession.stopIfCurrent(engine, this::stopRedrawTimer);
  }

  /**
   * Copies the live hop and transform counts into the debugger tables. Callers include engine
   * threads (finished/stopped listeners), so the widget work always runs on the display thread.
   */
  private void refreshDebugPanel() {
    if (debugDelegate == null || !isUiAlive()) {
      return;
    }
    hopDisplay()
        .asyncExec(
            () -> {
              if (isUiAlive() && debugDelegate != null) {
                debugDelegate.refresh();
              }
            });
  }

  protected void stopRedrawTimer() {
    ExecutorUtil.cleanup(redrawTimer);
    pipelineGridDelegate.stopRefreshMetricsTimer();
    redrawTimer = null;
  }

  private void checkPipelineEnded() {
    if (pipeline != null && (pipeline.isFinished() && (!isRunning() || halted))) {
      log.logBasic(
          BaseMessages.getString(
              PKG, "PipelineLog.Log.PipelineHasFinished", pipelineMeta.getName()));

      initialized = false;
      halted = false;
      halting = false;
      safeStopping = false;

      updateGui();

      // OK, also see if we had a debugging session going on.
      // If so and we didn't hit a breakpoint yet, display the show
      // preview dialog...
      //
      if (debug
          && lastPipelineDebugMeta != null
          && lastPipelineDebugMeta.getTotalNumberOfHits() == 0) {
        debug = false;
        showLastPreviewResults();
      }
      debug = false;
      checkErrorVisuals();
      hopDisplay().asyncExec(this::updateGui);
    }
  }

  private void checkErrorVisuals() {
    if (pipeline != null) {
      // Get the logging text and filter it out. Store it in the transformLogMap...
      // Use non-empty placeholder when log is null/empty so the transform is still marked red
      // (e.g. invalid copies transform never ran init so has no log output).
      //
      transformLogMap = new HashMap<>();
      for (IEngineComponent component : pipeline.getComponents()) {
        if (component != null && component.getErrors() > 0) {
          String logText = component.getLogText();
          transformLogMap.put(
              component.getName(),
              Utils.isEmpty(logText)
                  ? BaseMessages.getString(
                      PKG, "PipelineGraph.Dialog.TransformHadErrors.SeePipelineLog")
                  : logText);
        }
      }
      if (transformLogMap.isEmpty()) {
        transformLogMap = null;
      }
    } else {
      transformLogMap = null;
    }
    // Redraw the canvas to show the error icons etc.
    //
    hopDisplay()
        .asyncExec(
            () -> {
              if (canvas != null && !canvas.isDisposed()) {
                canvas.redraw();
              }
            });
  }

  public synchronized void showLastPreviewResults() {
    if (lastPipelineDebugMeta == null
        || lastPipelineDebugMeta.getTransformDebugMetaMap().isEmpty()) {
      return;
    }

    final List<String> transformnames = new ArrayList<>();
    final List<IRowMeta> rowMetas = new ArrayList<>();
    final List<List<Object[]>> rowBuffers = new ArrayList<>();

    // Assemble the buffers etc. in the old style...
    //
    for (TransformMeta transformMeta : lastPipelineDebugMeta.getTransformDebugMetaMap().keySet()) {
      TransformDebugMeta transformDebugMeta =
          lastPipelineDebugMeta.getTransformDebugMetaMap().get(transformMeta);

      transformnames.add(transformMeta.getName());
      rowMetas.add(transformDebugMeta.getRowBufferMeta());
      rowBuffers.add(transformDebugMeta.getRowBuffer());
    }

    hopDisplay()
        .asyncExec(
            () -> {
              EnterPreviewRowsDialog dialog =
                  new EnterPreviewRowsDialog(
                      hopShell(), SWT.NONE, transformnames, rowMetas, rowBuffers);
              dialog.open();
            });
  }

  public boolean isRunning() {
    if (pipeline == null) {
      return false;
    }
    if (pipeline.isStopped()) {
      return false;
    }
    if (pipeline.isPreparing()) {
      return true;
    }
    return pipeline.isRunning();
  }

  @Override
  public IHasLogChannel getLogChannelProvider() {
    return () -> getPipeline() != null ? getPipeline().getLogChannel() : LogChannel.GENERAL;
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-12000-sniff-output",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.SniffOutput.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.SniffOutput.Tooltip",
      image = "ui/images/preview.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Preview.Text",
      categoryOrder = "3")
  public void sniff(HopGuiPipelineTransformContext context) {
    TransformMeta transformMeta = context.getTransformMeta();

    if (pipeline == null) {
      MessageBox messageBox = new MessageBox(hopShell(), SWT.ICON_INFORMATION | SWT.OK);
      messageBox.setText(
          BaseMessages.getString(PKG, "PipelineGraph.SniffTestingAvailableWhenRunning.Title"));
      messageBox.setMessage(
          BaseMessages.getString(PKG, "PipelineGraph.SniffTestingAvailableWhenRunning.Message"));
      messageBox.open();
      return;
    }
    if (!pipeline.isFinished()) {
      try {
        pipeline.retrieveComponentOutput(
            hopGui.getVariables(),
            transformMeta.getName(),
            0,
            50,
            ((pipelineEngine, rowBuffer) ->
                hopDisplay()
                    .asyncExec(
                        () -> {
                          PreviewRowsDialog dialog =
                              new PreviewRowsDialog(
                                  hopShell(),
                                  hopGui.getVariables(),
                                  SWT.NONE,
                                  transformMeta.getName(),
                                  rowBuffer.getRowMeta(),
                                  rowBuffer.getBuffer());
                          dialog.open();
                        })));
      } catch (HopException e) {
        new ErrorDialog(hopShell(), CONST_ERROR, "Error sniffing rows", e);
      }
    }
  }

  @Override
  public ILogChannel getLogChannel() {
    return log;
  }

  /**
   * Edit the transform of the given pipeline
   *
   * @param pipelineMeta The pipeline metadata to reference
   * @param transformMeta The transform metadata to edit
   */
  public void editTransform(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    pipelineTransformDelegate.editTransform(pipelineMeta, transformMeta);
  }

  public String buildTabName() throws HopException {
    String tabName = null;
    String realFilename = variables.resolve(pipelineMeta.getFilename());
    if (StringUtils.isEmpty(realFilename)) {
      tabName = pipelineMeta.getName();
    } else {
      try {
        FileObject fileObject = HopVfs.getFileObject(pipelineMeta.getFilename());
        FileName fileName = fileObject.getName();
        tabName = fileName.getBaseName();
      } catch (Exception e) {
        throw new HopException(
            "Unable to get information from file name '" + pipelineMeta.getFilename() + "'", e);
      }
    }
    return tabName;
  }

  /**
   * Handle if pipeline filename is set and changed saved
   *
   * <p>Prompt auto save feature...
   *
   * @param pipelineMeta The pipeline to handle changes for
   * @return true if pipeline meta has name and if changed is saved
   * @throws HopException In case something goes wrong
   */
  public boolean handlePipelineMetaChanges(PipelineMeta pipelineMeta) throws HopException {
    if (pipelineMeta.hasChanged()) {
      if (StringUtils.isNotEmpty(pipelineMeta.getFilename()) && hopGui.getProps().getAutoSave()) {
        save();
      } else {
        MessageDialogWithToggle md =
            new MessageDialogWithToggle(
                hopShell(),
                BaseMessages.getString(PKG, "PipelineLog.Dialog.FileHasChanged.Title"),
                BaseMessages.getString(PKG, "PipelineLog.Dialog.FileHasChanged1.Message")
                    + Const.CR
                    + BaseMessages.getString(PKG, "PipelineLog.Dialog.FileHasChanged2.Message")
                    + Const.CR,
                SWT.ICON_QUESTION,
                new String[] {
                  BaseMessages.getString(PKG, "System.Button.Yes"),
                  BaseMessages.getString(PKG, "System.Button.No")
                },
                BaseMessages.getString(PKG, "PipelineLog.Dialog.Option.AutoSavePipeline"),
                hopGui.getProps().getAutoSave());
        int answer = md.open();
        if (answer == 0) { // Yes, save
          String filename = pipelineMeta.getFilename();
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

    return StringUtils.isNotEmpty(pipelineMeta.getFilename()) && !pipelineMeta.hasChanged();
  }

  private TransformMeta lastChained = null;

  public void addTransformToChain(IPlugin transformPlugin, boolean shift) {
    // Is the lastChained entry still valid?
    //
    if (lastChained != null && pipelineMeta.findTransform(lastChained.getName()) == null) {
      lastChained = null;
    }

    // If there is exactly one selected transform, pick that one as last chained.
    //
    List<TransformMeta> sel = pipelineMeta.getSelectedTransforms();
    if (sel.size() == 1) {
      lastChained = sel.get(0);
    }

    // Where do we add this?

    Point p = null;
    if (lastChained == null) {
      p = pipelineMeta.getMaximum();
      p.x -= 100;
    } else {
      p = new Point(lastChained.getLocation().x, lastChained.getLocation().y);
    }

    p.x += 200;

    // Which is the new transform?

    TransformMeta newTransform =
        pipelineTransformDelegate.newTransform(
            pipelineMeta,
            transformPlugin.getIds()[0],
            transformPlugin.getName(),
            transformPlugin.getName(),
            false,
            true,
            p);
    if (newTransform == null) {
      return;
    }
    PropsUi.setLocation(newTransform, p.x, p.y);

    if (lastChained != null) {
      PipelineHopMeta hop = new PipelineHopMeta(lastChained, newTransform);
      pipelineHopDelegate.newHop(pipelineMeta, hop);
    }

    lastChained = newTransform;

    if (shift) {
      editTransform(newTransform);
    }

    pipelineMeta.unselectAll();
    newTransform.setSelected(true);

    updateGui();
  }

  @Override
  public HopGui getHopGui() {
    return hopGui;
  }

  public void setHopGui(HopGui hopGui) {
    this.hopGui = hopGui;
  }

  protected HopGuiUndoDelegate undoDelegate;

  public HopGuiUndoDelegate getUndoDelegate() {
    if (undoDelegate != null) {
      return undoDelegate;
    }
    return hopGui != null ? hopGui.undoDelegate : null;
  }

  public void setUndoDelegate(HopGuiUndoDelegate undoDelegate) {
    this.undoDelegate = undoDelegate;
  }

  @Override
  public Object getSubject() {
    return pipelineMeta;
  }

  private void setHopEnabled(PipelineHopMeta hop, boolean enabled) {
    pipelineMeta.setHopEnabled(hop, enabled);
  }

  private void modalMessageDialog(String title, String message, int swtFlags) {
    MessageBox messageBox = new MessageBox(hopShell(), swtFlags);
    messageBox.setMessage(message);
    messageBox.setText(title);
    messageBox.open();
  }

  public void showMultipleCopiesNotAllowedDialog() {
    modalMessageDialog(
        BaseMessages.getString(PKG, "PipelineGraph.Dialog.MultipleCopiesAreNotAllowedHere.Title"),
        BaseMessages.getString(PKG, "PipelineGraph.Dialog.MultipleCopiesAreNotAllowedHere.Message"),
        SWT.YES | SWT.ICON_WARNING);
  }

  /**
   * Gets fileType
   *
   * @return value of fileType
   */
  @Override
  public HopPipelineFileType<PipelineMeta> getFileType() {
    return fileType;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    HopGuiPipelineGraph that = (HopGuiPipelineGraph) o;
    return Objects.equals(pipelineMeta, that.pipelineMeta) && Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(pipelineMeta, id);
  }

  @Override
  public boolean isUndoMeta(IUndo undoInterface) {
    return undoInterface == pipelineMeta;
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
    pipelineMeta.setInternalHopVariables(variables);
    clearSettings();
    snapshotUndo.resetPositionUndoMark();
    if (pipelineGridDelegate != null) {
      pipelineGridDelegate.onPipelineSelectionChanged();
    }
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
              boolean running = isRunning();
              boolean paused = running && pipeline.isPaused();
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_START, !running || paused);
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_STOP, running);
              toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_PAUSE, running && !paused);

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
              hopGui.handleFileCapabilities(fileType, pipelineMeta.hasChanged(), running, paused);

              // Enable the align/distribute menus if one or more transforms are selected.
              //
              super.enableSnapAlignDistributeMenuItems(
                  fileType, !pipelineMeta.getSelectedTransforms().isEmpty());

              try {
                ExtensionPointHandler.callExtensionPoint(
                    LogChannel.UI,
                    variables,
                    HopGuiExtensionPoint.HopGuiPipelineGraphUpdateGui.id,
                    this);
              } catch (Exception xe) {
                LogChannel.UI.logError(
                    "Error handling extension point 'HopGuiPipelineGraphUpdateGui'", xe);
              }

              perspective.updateTabItem(this);
              perspective.updateTreeItem(this);

              HopGuiPipelineGraph.super.redraw();
            });
  }

  @GuiKeyboardShortcut(control = true, key = 'a')
  @GuiOsxKeyboardShortcut(command = true, key = 'a')
  @Override
  public void selectAll() {
    pipelineMeta.selectAll();
    pipelineGridDelegate.onPipelineSelectionChanged();
    updateGui();
  }

  @GuiKeyboardShortcut(key = SWT.ESC)
  @GuiOsxKeyboardShortcut(key = SWT.ESC)
  @Override
  public void unselectAll() {
    clearSettings();
    pipelineGridDelegate.onPipelineSelectionChanged();
    updateGui();
  }

  @GuiKeyboardShortcut(control = true, key = 'c')
  @GuiOsxKeyboardShortcut(command = true, key = 'c')
  @Override
  public void copySelectedToClipboard() {
    if (pipelineLogDelegate.hasSelectedText()) {
      pipelineLogDelegate.copySelected();
    } else {
      pipelineClipboardDelegate.copySelected(
          pipelineMeta, pipelineMeta.getSelectedTransforms(), pipelineMeta.getSelectedNotes());
    }
  }

  @GuiKeyboardShortcut(control = true, key = 'x')
  @GuiOsxKeyboardShortcut(command = true, key = 'x')
  @Override
  public void cutSelectedToClipboard() {
    if (!pipelineClipboardDelegate.copySelected(
        pipelineMeta, pipelineMeta.getSelectedTransforms(), pipelineMeta.getSelectedNotes())) {
      return;
    }
    pipelineTransformDelegate.delTransforms(pipelineMeta, pipelineMeta.getSelectedTransforms());
    notePadDelegate.deleteNotes(pipelineMeta, pipelineMeta.getSelectedNotes());
  }

  @GuiKeyboardShortcut(key = SWT.DEL)
  @GuiOsxKeyboardShortcut(key = SWT.DEL)
  @Override
  public void deleteSelected() {
    // Shortcut only fires when focus is in this graph; delete if we have selection
    boolean hasPipelineSelection =
        !pipelineMeta.getSelectedTransforms().isEmpty()
            || !pipelineMeta.getSelectedNotes().isEmpty();
    if (!hasPipelineSelection) {
      return;
    }
    // delSelected re-checks FILE_EDIT (Access denied dialog when blocked)
    delSelected(null);
    updateGui();
  }

  @GuiKeyboardShortcut(control = true, key = 'v')
  @GuiOsxKeyboardShortcut(command = true, key = 'v')
  @Override
  public void pasteFromClipboard() {
    pasteFromClipboard(new Point(currentMouseX, currentMouseY));
  }

  public void pasteFromClipboard(Point location) {
    final String clipboard = pipelineClipboardDelegate.fromClipboard();
    pipelineClipboardDelegate.pasteXml(pipelineMeta, clipboard, location);
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10200-past-from-clipboard",
      parentId = HopGuiPipelineContext.CONTEXT_ID,
      type = GuiActionType.Modify,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.PasteFromClipboard.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.PasteFromClipboard.Tooltip",
      image = "ui/images/paste.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void pasteFromClipboard(HopGuiPipelineContext context) {
    pasteFromClipboard(context.getClick());
  }

  @GuiContextAction(
      id = "pipeline-graph-transform-10010-copy-transform-to-clipboard",
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Custom,
      name = "i18n::HopGuiPipelineGraph.PipelineAction.CopyToClipboard.Name",
      tooltip = "i18n::HopGuiPipelineGraph.PipelineAction.CopyToClipboard.Tooltip",
      image = "ui/images/copy.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void copyTransformToClipboard(HopGuiPipelineTransformContext context) {
    pipelineClipboardDelegate.copySelected(
        pipelineMeta,
        Collections.singletonList(context.getTransformMeta()),
        Collections.emptyList());
  }

  @GuiKeyboardShortcut(key = ' ')
  @GuiOsxKeyboardShortcut(key = ' ')
  public void showOutputFields() {
    if (lastMove != null) {

      // Hide the tooltip!
      hideToolTips();

      // Find the transform
      TransformMeta transformMeta = pipelineMeta.getTransform(lastMove.x, lastMove.y, iconSize);
      if (transformMeta != null) {
        // Show the output fields...
        //
        inputOutputFields(transformMeta, false);
      }
    }
  }

  @GuiKeyboardShortcut(key = 'z')
  @GuiOsxKeyboardShortcut(key = 'z')
  public void openReferencedObject() {
    if (lastMove != null) {

      // Hide the tooltip!
      hideToolTips();

      // Find the transform
      TransformMeta transformMeta = pipelineMeta.getTransform(lastMove.x, lastMove.y, iconSize);
      if (transformMeta != null) {

        // Open referenced object...
        //
        ITransformMeta iTransformMeta = transformMeta.getTransform();
        String[] objectDescriptions = iTransformMeta.getReferencedObjectDescriptions();
        if (objectDescriptions == null || objectDescriptions.length == 0) {
          return;
        }
        // Only one reference?: open immediately
        //
        if (objectDescriptions.length == 1) {
          HopGuiPipelineTransformContext.openReferencedObject(
              pipelineMeta, variables, iTransformMeta, objectDescriptions[0], 0);
        } else {
          // Show Selection dialog...
          //
          EnterSelectionDialog dialog =
              new EnterSelectionDialog(
                  getShell(),
                  objectDescriptions,
                  BaseMessages.getString(
                      PKG, "HopGuiPipelineGraph.OpenReferencedObject.Selection.Title"),
                  BaseMessages.getString(
                      PKG, "HopGuiPipelineGraph.OpenReferencedObject.Selection.Message"));
          String answer = dialog.open(0);
          if (answer != null) {
            int index = dialog.getSelectionNr();
            HopGuiPipelineTransformContext.openReferencedObject(
                pipelineMeta, variables, iTransformMeta, answer, index);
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
    openExecution(pipelineMeta.getTransform(lastMove.x, lastMove.y, iconSize));
  }

  private void openExecution(TransformMeta transformMeta) {
    if (transformMeta == null
        || transformMeta.getTransform() == null
        || !transformMeta.getTransform().supportsDrillDown()) {
      return;
    }
    Point click = lastMove != null ? lastMove : new Point(0, 0);
    new DrillDownGuiPlugin()
        .openTransformExecution(
            new HopGuiPipelineTransformContext(pipelineMeta, transformMeta, this, click));
  }

  @Override
  public List<IGuiContextHandler> getContextHandlers() {
    return new ArrayList<>();
  }

  @GuiContextAction(
      id = "pipeline-graph-navigate-to-execution-info",
      parentId = HopGuiPipelineContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.ContextualAction.NavigateToExecutionInfo.Text",
      tooltip = "i18n::HopGuiPipelineGraph.ContextualAction.NavigateToExecutionInfo.Tooltip",
      image = "ui/images/execution.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void navigateToExecutionInfo(HopGuiPipelineContext context) {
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
      // Is there an active IPipeline?
      //
      ExecutionPerspective ep = HopGui.getExecutionPerspective();

      if (pipeline != null) {
        IExecutionViewer viewer = ep.findViewer(pipeline.getLogChannelId(), pipelineMeta.getName());
        if (viewer != null) {
          ep.setActiveViewer(viewer);
          ep.activate();
          return;
        } else {
          // We know the location, look it up
          //
          ep.refresh();

          // Get the location
          String locationName =
              variables.resolve(
                  pipeline.getPipelineRunConfiguration().getExecutionInfoLocationName());
          if (StringUtils.isNotEmpty(locationName)) {
            ExecutionInfoLocation location = ep.lookupLocation(locationName);
            if (location != null) {
              IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();
              Execution execution = iLocation.getExecution(pipeline.getLogChannelId());
              if (execution != null) {
                ExecutionState executionState =
                    location.getExecutionInfoLocation().getExecutionState(execution.getId());
                ep.createExecutionViewer(locationName, execution, executionState);
                ep.activate();
                return;
              }
            }
          }
        }
      }

      MultiMetadataProvider metadataProvider = hopGui.getMetadataProvider();

      // As a fallback, try to open the last execution info for this pipeline
      //
      IHopMetadataSerializer<ExecutionInfoLocation> serializer =
          metadataProvider.getSerializer(ExecutionInfoLocation.class);
      List<String> locationNames = serializer.listObjectNames();
      if (locationNames.isEmpty()) {
        return;
      }
      ExecutionInfoLocation location;
      if (locationNames.size() == 1) {
        // No need to ask which location, just pick this one
        location = serializer.load(locationNames.get(0));
      } else {
        EnterSelectionDialog dialog =
            new EnterSelectionDialog(
                getShell(),
                locationNames.toArray(new String[0]),
                "Select location",
                "Select the execution information location to query");
        String locationName = dialog.open();
        if (locationName != null) {
          location = serializer.load(locationName);
        } else {
          return;
        }
      }

      ep.createLastExecutionView(
          location.getName(), ExecutionType.Pipeline, pipelineMeta.getName());
      ep.activate();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          CONST_ERROR,
          "Error navigating to the latest execution information for this pipeline",
          e);
    }
  }

  @Override
  public void reload() {
    try {
      pipelineMeta.loadXml(getFilename(), hopGui.getMetadataProvider(), hopGui.getVariables());
    } catch (HopXmlException | HopMissingPluginsException e) {
      LogChannel.GENERAL.logError("Error reloading pipeline xml file", e);
    }
    redraw();
    updateGui();
  }

  @GuiContextAction(
      id = ACTION_ID_PIPELINE_GRAPH_TRANSFORM_VIEW_EXECUTION_INFO,
      parentId = HopGuiPipelineTransformContext.CONTEXT_ID,
      type = GuiActionType.Info,
      name = "i18n::HopGuiPipelineGraph.TransformAction.ViewExecutionInfo.Name",
      tooltip = "i18n::HopGuiPipelineGraph.TransformAction.ViewExecutionInfo.Tooltip",
      image = "ui/images/execution.svg",
      category = "i18n::HopGuiPipelineGraph.ContextualAction.Category.Basic.Text",
      categoryOrder = "1")
  public void viewTransformExecutionInfo(HopGuiPipelineTransformContext context) {
    try {
      if (pipeline == null) {
        return;
      }
      PipelineRunConfiguration runConfiguration = pipeline.getPipelineRunConfiguration();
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

      TransformMeta transformMeta = context.getTransformMeta();
      List<IEngineComponent> components = pipeline.getComponentCopies(transformMeta.getName());
      if (components.isEmpty()) {
        throw new HopException("Hop couldn't find any running copies of this transform.");
      }

      // We select the first copy and execution.
      // Later we can look up all executions of this transform and allow the user to select one.
      //
      IEngineComponent component = components.get(0);
      String transformId = component.getLogChannelId();

      List<Execution> executions = iLocation.findExecutions(transformId);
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
}
