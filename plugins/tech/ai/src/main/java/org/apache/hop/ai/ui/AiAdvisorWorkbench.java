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

package org.apache.hop.ai.ui;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import org.apache.hop.ai.advisor.AiAdvisorOpenRequest;
import org.apache.hop.ai.config.HopAiConfigSingleton;
import org.apache.hop.ai.session.AiAdvisorSession;
import org.apache.hop.ai.session.AiAdvisorSessionStore;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.FormDataBuilder;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.EnterStringDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.core.gui.IToolbarContainer;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.ToolbarFacade;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph;
import org.apache.hop.ui.hopgui.file.workflow.HopGuiWorkflowGraph;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.hopgui.shared.SashFormMemory;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.SashForm;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;

/**
 * Multi-session AI advisory UI. A plain Composite so it can live in a perspective, a floating
 * dialog, or a dock tab. Sessions are stored on the Hop GUI shell so all hosts share them.
 */
@GuiPlugin(classLoaderGroup = "hop-ai")
public class AiAdvisorWorkbench extends Composite {

  public static final Class<?> PKG = AiAdvisorPerspective.class;

  public static final String GUI_PLUGIN_TOOLBAR_PARENT_ID = "AiAdvisorWorkbench-Toolbar";
  public static final String TOOLBAR_ITEM_NEW = "AiAdvisorWorkbench-Toolbar-10000-New";
  public static final String TOOLBAR_ITEM_RENAME = "AiAdvisorWorkbench-Toolbar-10010-Rename";
  public static final String TOOLBAR_ITEM_LINK = "AiAdvisorWorkbench-Toolbar-10015-Link";
  public static final String TOOLBAR_ITEM_CLOSE = "AiAdvisorWorkbench-Toolbar-10020-Close";
  public static final String TOOLBAR_ITEM_FLOAT = "AiAdvisorWorkbench-Toolbar-20000-Float";
  public static final String TOOLBAR_ITEM_DOCK = "AiAdvisorWorkbench-Toolbar-20010-Dock";

  private final IAiAdvisorWorkbenchHost host;
  private final AiAdvisorSessionStore store;
  private final Runnable storeListener = this::refreshFromStore;

  private final Tree tree;
  private final AiAdvisorSessionPane sessionPane;
  private final GuiToolbarWidgets toolBarWidgets;
  private boolean refreshing;

  /**
   * Asks whether a session with a conversation may be closed. Replaceable so tests need no native
   * message box.
   */
  Predicate<AiAdvisorSession> confirmClose = this::askToClose;

  public AiAdvisorWorkbench(Composite parent, IAiAdvisorWorkbenchHost host) {
    this(parent, host, AiAdvisorSessionStore.get(host.getHopGui()));
  }

  AiAdvisorWorkbench(Composite parent, IAiAdvisorWorkbenchHost host, AiAdvisorSessionStore store) {
    super(parent, SWT.NONE);
    this.host = host;
    this.store = store;

    PropsUi.setLook(this);
    setLayout(PropsUi.getInstance().createFormLayout());

    IToolbarContainer toolBarContainer =
        ToolbarFacade.createToolbarContainer(this, SWT.WRAP | SWT.LEFT | SWT.HORIZONTAL);
    Control toolBar = toolBarContainer.getControl();
    toolBar.setLayoutData(new FormDataBuilder().top().fullWidth().result());
    PropsUi.setLook(toolBar, Props.WIDGET_STYLE_TOOLBAR);
    toolBarWidgets = new GuiToolbarWidgets();
    toolBarWidgets.registerGuiPluginObject(this);
    toolBarWidgets.createToolbarWidgets(toolBarContainer, GUI_PLUGIN_TOOLBAR_PARENT_ID);
    toolBar.pack();

    SashForm sash = new SashForm(this, SWT.HORIZONTAL);
    sash.setLayoutData(
        new FormDataBuilder().left().right().top(toolBar, PropsUi.getMargin()).bottom().result());

    Composite treeComposite = new Composite(sash, SWT.NONE);
    treeComposite.setLayout(PropsUi.getInstance().createFormLayout());
    PropsUi.setLook(treeComposite);

    Label wlSessions = new Label(treeComposite, SWT.LEFT);
    wlSessions.setText(BaseMessages.getString(PKG, "AiAdvisor.Sessions.Label"));
    PropsUi.setLook(wlSessions);
    wlSessions.setLayoutData(new FormDataBuilder().top().fullWidth().result());

    tree = new Tree(treeComposite, SWT.SINGLE | SWT.BORDER | SWT.V_SCROLL | SWT.H_SCROLL);
    PropsUi.setLook(tree);
    tree.setLayoutData(
        new FormDataBuilder().top(wlSessions, PropsUi.getMargin()).bottom().fullWidth().result());
    tree.addListener(SWT.Selection, e -> treeSelection());

    sessionPane = new AiAdvisorSessionPane(sash, host, store);
    sash.setWeights(16, 84);
    SashFormMemory.persist(sash, "ai-advisor-workbench-sash", 16, 84);

    store.addListener(storeListener);
    addDisposeListener(e -> store.removeListener(storeListener));

    refreshFromStore();
  }

  public AiAdvisorSession openSession(AiAdvisorOpenRequest request) {
    AiAdvisorSession session = store.open(request);
    host.activate();
    return session;
  }

  /** A new session for the open pipeline or workflow, or an unlinked one when none is open. */
  public AiAdvisorSession newSession() {
    AiAdvisorOpenRequest request = requestForOpenFile(host.getHopGui());
    if (request == null) {
      request = new AiAdvisorOpenRequest();
      request.setTitle(BaseMessages.getString(PKG, "AiAdvisor.Session.Untitled"));
    }
    request.setReuseExisting(false);
    return store.open(request);
  }

  /** The pipeline or workflow open in the Explorer perspective, as a session request. */
  static AiAdvisorOpenRequest requestForOpenFile(HopGui hopGui) {
    if (hopGui == null || hopGui.getPerspectiveManager() == null) {
      return null;
    }
    ExplorerPerspective explorer =
        hopGui.getPerspectiveManager().findPerspective(ExplorerPerspective.class);
    IHopFileTypeHandler handler = explorer != null ? explorer.getActiveFileTypeHandler() : null;
    if (handler instanceof HopGuiPipelineGraph pipelineGraph) {
      return PipelineAiGuiPlugin.newRequest(pipelineGraph, null);
    }
    if (handler instanceof HopGuiWorkflowGraph workflowGraph) {
      return WorkflowAiGuiPlugin.newRequest(workflowGraph, null);
    }
    return null;
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_NEW,
      toolTip = "i18n::AiAdvisor.Toolbar.New.Tooltip",
      image = "ui/images/add.svg")
  public void toolbarNew() {
    newSession();
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_RENAME,
      toolTip = "i18n::AiAdvisor.Toolbar.Rename.Tooltip",
      image = "ui/images/rename.svg")
  public void toolbarRename() {
    AiAdvisorSession session = store.getActiveSession();
    if (session == null) {
      return;
    }
    EnterStringDialog dialog =
        new EnterStringDialog(
            host.getShell(),
            session.displayTitle(),
            BaseMessages.getString(PKG, "AiAdvisor.Rename.Title"),
            BaseMessages.getString(PKG, "AiAdvisor.Rename.Message"));
    String title = dialog.open();
    if (!Utils.isEmpty(title)) {
      session.setTitle(title);
      store.fireChanged();
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_LINK,
      toolTip = "i18n::AiAdvisor.Toolbar.Link.Tooltip",
      image = "ui/images/link.svg")
  public void toolbarLink() {
    AiAdvisorSession session = store.getActiveSession();
    if (session == null || session.getArtifact() != null) {
      return;
    }
    AiAdvisorOpenRequest request = requestForOpenFile(host.getHopGui());
    if (request == null) {
      MessageBox box = new MessageBox(host.getShell(), SWT.ICON_INFORMATION | SWT.OK);
      box.setText(BaseMessages.getString(PKG, "AiAdvisor.Link.NoFile.Title"));
      box.setMessage(BaseMessages.getString(PKG, "AiAdvisor.Link.NoFile.Message"));
      box.open();
      return;
    }
    if (!confirmLinkToOtherFile.test(session, request)) {
      return;
    }
    store.link(session, request);
  }

  /**
   * Asks whether a session started on one file may be linked to another. Replaceable so tests need
   * no native message box.
   */
  BiPredicate<AiAdvisorSession, AiAdvisorOpenRequest> confirmLinkToOtherFile =
      this::askToLinkOtherFile;

  private boolean askToLinkOtherFile(AiAdvisorSession session, AiAdvisorOpenRequest request) {
    String started = session.getArtifactFilename();
    String open = AiAdvisorSessionStore.filenameOf(request.getArtifact());
    if (!isOtherFile(started, open)) {
      return true;
    }
    MessageBox box = new MessageBox(host.getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
    box.setText(BaseMessages.getString(PKG, "AiAdvisor.Link.OtherFile.Title"));
    box.setMessage(
        BaseMessages.getString(
            PKG,
            "AiAdvisor.Link.OtherFile.Message",
            started,
            Utils.isEmpty(open) ? Const.NVL(request.getArtifactName(), "") : open));
    return box.open() == SWT.YES;
  }

  /** Whether linking would attach a session started on one saved file to a different one. */
  static boolean isOtherFile(String startedOn, String openFile) {
    return !Utils.isEmpty(startedOn) && !startedOn.equals(openFile);
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CLOSE,
      toolTip = "i18n::AiAdvisor.Toolbar.Close.Tooltip",
      image = "ui/images/close.svg")
  public void toolbarClose() {
    AiAdvisorSession session = store.getActiveSession();
    if (session == null) {
      return;
    }
    if (!session.isEmpty() && !confirmClose.test(session)) {
      return;
    }
    store.remove(session.getId());
  }

  private boolean askToClose(AiAdvisorSession session) {
    MessageBox box = new MessageBox(host.getShell(), SWT.ICON_QUESTION | SWT.YES | SWT.NO);
    box.setText(BaseMessages.getString(PKG, "AiAdvisor.Close.Title"));
    box.setMessage(
        BaseMessages.getString(
            PKG, "AiAdvisor.Close.Message", session.displayTitle(), session.getTurns().size()));
    return box.open() == SWT.YES;
  }

  GuiToolbarWidgets getToolBarWidgets() {
    return toolBarWidgets;
  }

  AiAdvisorSessionPane getSessionPane() {
    return sessionPane;
  }

  Tree getTree() {
    return tree;
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_FLOAT,
      toolTip = "i18n::AiAdvisor.Toolbar.Float.Tooltip",
      image = "ui/images/detach-panel.svg",
      separator = true)
  public void toolbarFloat() {
    HopGui hopGui = host.getHopGui();
    boolean fromDock = host.getViewKind() == IAiAdvisorWorkbenchHost.ViewKind.DOCK;
    AiAdvisorViews.rememberView(IAiAdvisorWorkbenchHost.ViewKind.FLOATING);
    AiAdvisorViews.openDialog(hopGui);
    // Move rather than copy: the same session in two places looks like two conversations.
    if (fromDock) {
      // Later, not from inside the handler of a toolbar that is about to be disposed.
      getDisplay()
          .asyncExec(() -> AiAdvisorViews.closeAfterMove(() -> AiAdvisorViews.closeDock(hopGui)));
    }
  }

  @GuiToolbarElement(
      root = GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_DOCK,
      toolTip = "i18n::AiAdvisor.Toolbar.Dock.Tooltip",
      image = "ui/images/dock-panel.svg")
  public void toolbarDock() {
    HopGui hopGui = host.getHopGui();
    boolean fromFloating = host.getViewKind() == IAiAdvisorWorkbenchHost.ViewKind.FLOATING;
    AiAdvisorViews.rememberView(IAiAdvisorWorkbenchHost.ViewKind.DOCK);
    AiAdvisorViews.openDock(hopGui);
    if (fromFloating) {
      getDisplay()
          .asyncExec(() -> AiAdvisorViews.closeAfterMove(() -> AiAdvisorDialog.close(hopGui)));
    }
  }

  private void treeSelection() {
    if (refreshing) {
      return;
    }
    TreeItem[] selection = tree.getSelection();
    if (selection.length == 0) {
      return;
    }
    Object data = selection[0].getData();
    if (data instanceof String sessionId && !sessionId.equals(store.getActiveSessionId())) {
      store.setActiveSessionId(sessionId);
    }
  }

  private void refreshFromStore() {
    if (isDisposed() || refreshing) {
      return;
    }
    refreshing = true;
    tree.setRedraw(false);
    try {
      tree.removeAll();
      Map<String, TreeItem> groups = new LinkedHashMap<>();
      for (AiAdvisorSession session : store.getSessions()) {
        String area = session.areaLabel();
        TreeItem group = groups.get(area);
        if (group == null) {
          group = new TreeItem(tree, SWT.NONE);
          group.setText(area);
          groups.put(area, group);
        }
        TreeItem item = new TreeItem(group, SWT.NONE);
        item.setText(treeLabel(session));
        if (session.getArtifact() == null) {
          // Nothing can be asked until it is linked again.
          // Not a system color: on GTK the dark shadow color is black, like any other text.
          item.setForeground(GuiResource.getInstance().getColorDarkGray());
        }
        item.setData(session.getId());
        group.setExpanded(true);
        if (session.getId().equals(store.getActiveSessionId())) {
          tree.setSelection(item);
        }
      }
      sessionPane.showSession(store.getActiveSession());
      updateToolbar();
    } finally {
      tree.setRedraw(true);
      refreshing = false;
    }
  }

  /**
   * The title, marked when the session's pipeline or workflow is closed, or there never was one.
   */
  static String treeLabel(AiAdvisorSession session) {
    if (session.getArtifact() != null) {
      return session.displayTitle();
    }
    boolean hadFile =
        !Utils.isEmpty(session.getArtifactFilename()) || !Utils.isEmpty(session.getArtifactKind());
    return BaseMessages.getString(
        PKG,
        hadFile ? "AiAdvisor.Sessions.Closed" : "AiAdvisor.Sessions.NotLinked",
        session.displayTitle());
  }

  private void updateToolbar() {
    AiAdvisorSession active = store.getActiveSession();
    boolean hasSession = active != null;
    boolean enabled = HopAiConfigSingleton.getConfig().isAiEnabled();
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_NEW, enabled);
    toolBarWidgets.enableToolbarItem(
        TOOLBAR_ITEM_LINK, enabled && hasSession && active.getArtifact() == null);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_RENAME, hasSession);
    toolBarWidgets.enableToolbarItem(
        TOOLBAR_ITEM_FLOAT, host.getViewKind() != IAiAdvisorWorkbenchHost.ViewKind.FLOATING);
    toolBarWidgets.enableToolbarItem(
        TOOLBAR_ITEM_DOCK, host.getViewKind() != IAiAdvisorWorkbenchHost.ViewKind.DOCK);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_CLOSE, hasSession);
  }
}
