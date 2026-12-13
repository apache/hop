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
 *
 */

package org.apache.hop.git;

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import lombok.Getter;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.callback.GuiCallback;
import org.apache.hop.core.gui.plugin.key.GuiKeyboardShortcut;
import org.apache.hop.core.gui.plugin.key.GuiOsxKeyboardShortcut;
import org.apache.hop.core.gui.plugin.menu.GuiMenuElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElement;
import org.apache.hop.core.gui.plugin.toolbar.GuiToolbarElementType;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.git.config.GitConfig;
import org.apache.hop.git.config.GitConfigSingleton;
import org.apache.hop.git.info.GitInfoExplorerFileType;
import org.apache.hop.git.info.GitInfoExplorerFileTypeHandler;
import org.apache.hop.git.model.UIFile;
import org.apache.hop.git.model.UIGit;
import org.apache.hop.git.model.VCS;
import org.apache.hop.git.util.FileTypeUtils;
import org.apache.hop.git.util.GitCommitter;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.ui.core.dialog.EnterSelectionDialog;
import org.apache.hop.ui.core.dialog.EnterStringDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.BaseGuiWidgets;
import org.apache.hop.ui.core.gui.GuiMenuWidgets;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.gui.GuiToolbarWidgets;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.HopGuiKeyHandler;
import org.apache.hop.ui.hopgui.IKeyboardShortcutScope;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerFile;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerPerspective;
import org.apache.hop.ui.hopgui.perspective.explorer.IExplorerFilePaintListener;
import org.apache.hop.ui.hopgui.perspective.explorer.IExplorerRefreshListener;
import org.apache.hop.ui.hopgui.perspective.explorer.IExplorerRootChangedListener;
import org.apache.hop.ui.hopgui.perspective.explorer.IExplorerSelectionListener;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.workflow.WorkflowMeta;
import org.eclipse.jgit.diff.DiffEntry.ChangeType;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.merge.MergeStrategy;
import org.eclipse.swt.SWT;
import org.eclipse.swt.graphics.Color;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Menu;
import org.eclipse.swt.widgets.MenuItem;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;
import org.eclipse.swt.widgets.Widget;

@GuiPlugin
public class GitGuiPlugin
    implements IExplorerRootChangedListener,
        IExplorerFilePaintListener,
        IExplorerRefreshListener,
        IExplorerSelectionListener,
        IKeyboardShortcutScope {

  public static final Class<?> PKG = GitGuiPlugin.class;

  public static final String ID_TOOLBAR_ITEM_GIT = "toolbar-item-30000-git";
  public static final String ID_CONTEXT_MENU_GIT = "context-menu-git";

  public static final String CONTEXT_MENU_GIT_CREATE_BRANCH = "context-menu-git-20010-CreateBranch";
  public static final String CONTEXT_MENU_GIT_MERGE_BRANCH = "context-menu-git-20020-MergeBranch";
  public static final String CONTEXT_MENU_GIT_RENAME_BRANCH = "context-menu-git-20020-RenameBranch";
  public static final String CONTEXT_MENU_GIT_DELETE_BRANCH = "context-menu-git-20030-DeleteBranch";
  public static final String CONTEXT_MENU_GIT_PUSH = "context-menu-git-30000-Push";
  public static final String CONTEXT_MENU_GIT_PULL = "context-menu-git-30010-Pull";
  public static final String CONTEXT_MENU_GIT_FETCH = "context-menu-git-30020-Fetch";

  public static final String TOOLBAR_ITEM_GIT_INFO = "ExplorerPerspective-Toolbar-20100-GitInfo";
  public static final String TOOLBAR_ITEM_ADD = "ExplorerPerspective-Toolbar-20200-Add";
  public static final String TOOLBAR_ITEM_UNSTAGE = "ExplorerPerspective-Toolbar-20250-Unstage";
  public static final String TOOLBAR_ITEM_REVERT = "ExplorerPerspective-Toolbar-20300-Revert";
  public static final String TOOLBAR_ITEM_CLEAN = "ExplorerPerspective-Toolbar-20400-Clean";
  public static final String TOOLBAR_ITEM_COMMIT = "ExplorerPerspective-Toolbar-21000-Commit";

  public static final String CONTEXT_MENU_GIT_INFO =
      "ExplorerPerspective-ContextMenu-20000-GitInfo";
  public static final String CONTEXT_MENU_GIT_ADD = "ExplorerPerspective-ContextMenu-20100-GitAdd";
  public static final String CONTEXT_MENU_GIT_UNSTAGE =
      "ExplorerPerspective-ContextMenu-20150-GitUnstage";
  public static final String CONTEXT_MENU_GIT_REVERT =
      "ExplorerPerspective-ContextMenu-20200-GitRevert";
  public static final String CONTEXT_MENU_GIT_CLEAN =
      "ExplorerPerspective-ContextMenu-20300-GitClean";
  public static final String CONTEXT_MENU_GIT_IGNORE =
      "ExplorerPerspective-ContextMenu-20400-GitIgnore";
  public static final String CONTEXT_MENU_GIT_TEXT_DIFF =
      "ExplorerPerspective-ContextMenu-20500-GitTextDiff";
  public static final String CONTEXT_MENU_GIT_GRAPH_DIFF =
      "ExplorerPerspective-ContextMenu-20510-GitGraphDiff";
  public static final String CONTEXT_MENU_GIT_COMMIT =
      "ExplorerPerspective-ContextMenu-21000-GitCommit";

  public static final String CONST_GIT = "git: ";
  public static final String CONST_S_S_S = "%s (%s -> %s)";

  private UIGit git;

  @Getter private Map<String, UIFile> changedFiles;

  @Getter private Map<String, String> ignoredFiles;

  /**
   * The absolute names of the files with staged changes. {@link #changedFiles} keeps one state per
   * file, unstaged when a file has changes on top of staged ones, so it can't tell whether there is
   * anything to unstage.
   */
  private Set<String> stagedFiles = new HashSet<>();

  /**
   * File systems store modification times in whole seconds, FAT even in two: a file saved just
   * after a status can carry a time from before it.
   */
  private static final long MODIFICATION_TIME_MARGIN_MS = 2000L;

  /** When the last status of the whole repository started. */
  private long lastStatusTime;

  /** {@link UIGit#getStateStamp()} when the last status of the whole repository started. */
  private String lastStatusStamp;

  /** When the status of a single file was last read, by absolute filename. */
  private final Map<String, Long> fileStatusTimes = new HashMap<>();

  /** Set while the UI event that opened the repository is still running, see below. */
  private boolean statusCurrentForThisEvent;

  /**
   * The project folder relative to the work tree when the repository was found in a parent folder,
   * null when the project is the whole repository. The explorer only shows the project folder, so
   * its status is limited to it.
   */
  private String statusPath;

  private static GitGuiPlugin fallback;

  public static GitGuiPlugin getInstance() {
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null) {
      return hopGui.getSessionSingleton(GitGuiPlugin.class, GitGuiPlugin::new);
    }
    synchronized (GitGuiPlugin.class) {
      if (fallback == null) {
        fallback = new GitGuiPlugin();
      }
      return fallback;
    }
  }

  public GitGuiPlugin() {
    refreshChangedFiles();
  }

  /**
   * We want to change the "git project" whenever the root folder changes in the file perspective
   */
  @GuiCallback(callbackId = ExplorerPerspective.GUI_TOOLBAR_CREATED_CALLBACK_ID)
  public void addRootChangedListener() {
    git = null;
    ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
    if (explorerPerspective == null) {
      return;
    }

    // Listener to what's going on in the explorer perspective...
    //
    explorerPerspective.getRootChangedListeners().add(this);
    explorerPerspective.getFilePaintListeners().add(this);
    explorerPerspective.getRefreshListeners().add(this);
    explorerPerspective.getSelectionListeners().add(this);

    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null && hopGui.getShell() != null && !hopGui.getShell().isDisposed()) {
      hopGui
          .getShell()
          .addListener(
              SWT.Dispose,
              e -> {
                if (git != null) {
                  try {
                    git.closeRepo();
                  } catch (Exception ignored) {
                  }
                  git = null;
                }
              });
    }

    // Toolbar and menu items are dispatched to a separate instance: hand the registry this one,
    // which holds the repository.
    //
    registerAsGuiPluginObjects();

    // The keyboard shortcuts of the explorer's git actions. They only apply while the explorer
    // tree has the focus: see isKeyboardShortcutInScope()
    //
    HopGuiKeyHandler.getInstance().addParentObjectToHandle(this);

    enableButtons();
  }

  /**
   * The git shortcuts of the explorer act on the files selected in its tree, so they only apply
   * while that tree has the focus: the git perspectives use the same keys, and a key pressed in an
   * editor tab of the explorer is meant for that editor. Only the instance which holds the
   * repository handles them; the toolbars and menus can create others.
   */
  @Override
  public boolean isKeyboardShortcutInScope(Widget widget) {
    if (this != getInstance() || widget == null) {
      return false;
    }
    ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
    return explorerPerspective != null
        && explorerPerspective.isActive()
        && explorerPerspective.getTree() != null
        && widget == explorerPerspective.getTree();
  }

  /**
   * Register this instance for the toolbars and menus which dispatch git actions. A
   * {@code @GuiToolbarElement} or {@code @GuiMenuElement} method goes to whatever {@link
   * BaseGuiWidgets} finds in the {@link GuiRegistry}, or to a fresh instance with no repository
   * when it finds none. Rebuilt widgets get a new instance id, so this is repeated whenever the
   * repository changes.
   */
  private void registerAsGuiPluginObjects() {
    ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
    if (explorerPerspective != null) {
      registerAsGuiPluginObject(explorerPerspective.getToolBarWidgets());
      registerAsGuiPluginObject(explorerPerspective.getMenuWidgets());
    }
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null) {
      registerAsGuiPluginObject(hopGui.getStatusToolbarWidgets());
    }
  }

  private void registerAsGuiPluginObject(BaseGuiWidgets widgets) {
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui == null || widgets == null || widgets.getInstanceId() == null) {
      return;
    }
    registerAsGuiPluginObject(hopGui.getId(), widgets.getInstanceId());
  }

  /* package */ void registerAsGuiPluginObject(String hopGuiId, String instanceId) {
    GuiRegistry.getInstance()
        .registerGuiPluginObject(hopGuiId, GitGuiPlugin.class.getName(), instanceId, this);
  }

  /* package */ void refreshGitPerspective(boolean refreshAll) {
    GitPerspective gitPerspective = GitPerspective.getInstance();
    if (gitPerspective != null && gitPerspective.isInitialized()) {
      gitPerspective.refresh(refreshAll);
    } else if (refreshAll) {
      ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
      if (explorerPerspective != null) {
        explorerPerspective.refresh();
      }
    }
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_COMMIT,
      label = "i18n::GitGuiPlugin.Menu.Commit.Text",
      image = "git-commit.svg")
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_COMMIT,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Commit.Tooltip",
      image = "git-commit.svg")
  public void gitCommit() {
    if (git == null) {
      return;
    }

    // TODO: To remove when git perspective work on web
    if (EnvironmentUtils.getInstance().isWeb()) {
      gitCommitOnWeb();
    } else {
      GitCommitPerspective perspective = GitCommitPerspective.getInstance();
      if (perspective != null && perspective.isInitialized()) {
        perspective.activate();
      } else {
        gitCommitOnWeb();
      }
    }
  }

  public void gitCommitOnWeb() {

    try {
      // Ask the user to select the list of changed files in the commit...
      //
      List<String> paths = getSelectedPaths();
      if (paths.isEmpty()) {
        return;
      }
      List<String> changedFilesToCommit = filesBelow(paths, git::getRevertPathFiles);
      List<String> committedFiles = new ArrayList<>();
      if (changedFilesToCommit.isEmpty()) {
        MessageBox box =
            new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
        box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToCommit.Header"));
        box.setMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToCommit.Message"));
        box.open();
      } else {
        String[] files = changedFilesToCommit.toArray(new String[0]);
        int[] selectedIndexes = new int[files.length];
        for (int i = 0; i < files.length; i++) {
          selectedIndexes[i] = i;
        }
        EnterSelectionDialog selectionDialog =
            new EnterSelectionDialog(
                HopGui.getInstance().getShell(),
                files,
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.StageFiles.Header"),
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.StageFiles.Message"));
        selectionDialog.setMulti(true);
        // Select all files by default
        //
        selectionDialog.setSelectedNrs(selectedIndexes);
        String selection = selectionDialog.open();
        if (selection != null) {

          EnterStringDialog enterStringDialog =
              new EnterStringDialog(
                  HopGui.getInstance().getShell(),
                  "",
                  BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.SelectFilesToCommit.Header"),
                  BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.SelectFilesToCommit.Message"));
          String message = enterStringDialog.open();
          if (message != null) {

            List<String> selectedFiles = new ArrayList<>();
            for (int selectedNr : selectionDialog.getSelectionIndeces()) {
              selectedFiles.add(files[selectedNr]);
            }

            // Commit the selected files and nothing else, the way the git commit perspective
            // does: other staged files are unstaged instead of committed, a merge in progress is
            // committed as a whole, and a refusal by a pre-commit listener stages nothing.
            //
            GitCommitter.Result result =
                GitCommitter.commit(
                    git,
                    HopGui.getInstance().getLog(),
                    HopGui.getInstance().getVariables(),
                    selectedFiles,
                    git.getAuthorName(VCS.WORKINGTREE),
                    message,
                    false);
            switch (result.outcome()) {
              case COMMITTED -> committedFiles.addAll(selectedFiles);
              case REFUSED -> showCommitRefused(result.detail());
              case PARTIAL_COMMIT_DURING_OPERATION -> showPartialCommitRefused(result.detail());
            }
          }
        }
      }

      // Refresh the tree, change colors and re-reveal committed files...
      //
      ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
      if (explorerPerspective != null) {
        explorerPerspective.refresh();
        if (git != null && !committedFiles.isEmpty()) {
          try {
            FileObject rootObj = HopVfs.getFileObject(git.getDirectory());
            for (String file : committedFiles) {
              FileObject fileObj = rootObj.resolveFile(file);
              if (fileObj.exists()) {
                explorerPerspective.selectInTree(HopVfs.getFilename(fileObj), false);
              }
            }
          } catch (Exception e) {
            HopGui.getInstance()
                .getLog()
                .logDebug("Unable to reselect committed files in explorer tree: " + e.getMessage());
          }
        }
      }
      enableButtons();
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CommitError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CommitError.Message"),
          e);
    }
  }

  /** Tell the user a pre-commit listener refused the commit, and why. */
  private void showCommitRefused(String reason) {
    MessageBox box = new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_WARNING);
    box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CommitRefused.Header"));
    box.setMessage(
        BaseMessages.getString(
            PKG,
            "GitGuiPlugin.Dialog.CommitRefused.Message",
            Const.NVL(reason, BaseMessages.getString(PKG, "GitGuiPlugin.CommitRefused.NoReason"))));
    box.open();
  }

  /** Tell the user a merge, cherry-pick or revert in progress has to be committed as a whole. */
  private void showPartialCommitRefused(String operation) {
    MessageBox box = new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_WARNING);
    box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PartialCommit.Header"));
    box.setMessage(
        BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PartialCommit.Message", operation));
    box.open();
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_PUSH,
      label = "i18n::GitGuiPlugin.Menu.Branch.Push.Text",
      image = "push.svg",
      separator = true)
  public void gitPush() {
    try {
      git.push();
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PushError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PushError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_PULL,
      label = "i18n::GitGuiPlugin.Menu.Branch.Pull.Text",
      image = "pull.svg")
  public void gitPull() {
    if (git == null) {
      return;
    }
    try {
      boolean merged = git.pull();

      // Refresh the explorer file, refs and commit history. A pull fetches the remote refs even
      // when there was nothing to merge into the current branch.
      //
      refreshGitPerspective(true);

      if (merged) {
        MessageBox pullSuccessful =
            new MessageBox(HopGui.getInstance().getShell(), SWT.ICON_INFORMATION);
        pullSuccessful.setText(
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullSuccessful.Header"));
        pullSuccessful.setMessage(
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullSuccessful.Message"));
        pullSuccessful.open();
      }
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.PullError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_FETCH,
      label = "i18n::GitPerspective.Menu.Fetch.Text",
      image = "fetch.svg")
  public void gitFetch() {
    if (git == null) {
      return;
    }
    try {
      // False when the user cancelled the credentials dialog
      //
      if (git.fetch()) {
        refreshGitPerspective(false);
        showStatusMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Status.Fetched"));
      }
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FetchError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FetchError.Message"),
          e);
    }
  }

  @GuiToolbarElement(
      root = HopGui.ID_STATUS_TOOLBAR,
      id = ID_TOOLBAR_ITEM_GIT,
      type = GuiToolbarElementType.BUTTON,
      image = "branch.svg",
      toolTip = "i18n::GitGuiPlugin.Toolbar.Branch.Tooltip",
      separator = true)
  public void showGitContextMenu() {
    GuiToolbarWidgets statusWidgets = HopGui.getInstance().getStatusToolbarWidgets();
    if (statusWidgets == null) {
      return;
    }
    statusWidgets.showMenuAbove(ID_TOOLBAR_ITEM_GIT, createGitContextMenu());
  }

  private Menu createGitContextMenu() {
    Shell shell = HopGui.getInstance().getActiveShell();
    Menu menu = new Menu(shell, SWT.POP_UP);

    if (git == null) {
      return menu;
    }

    try {
      // Create context menu...
      //
      GuiMenuWidgets menuWidgets = new GuiMenuWidgets();
      menuWidgets.registerGuiPluginObject(this);
      menuWidgets.createMenuWidgets(ID_CONTEXT_MENU_GIT, shell, menu);

      new MenuItem(menu, SWT.SEPARATOR);

      // Add all known branches to the list
      String currentBranch = git.getBranch();
      for (String name : git.getBranches()) {
        MenuItem item = new MenuItem(menu, SWT.NONE);
        item.setText(name);
        // If the item is the active branch, mark it as checked
        if (currentBranch.equals(name)) {
          item.setImage(GuiResource.getInstance().getImageCheck());
        }
        // Change Branch when selecting one of the branch options
        item.addListener(SWT.Selection, e -> gitCheckoutBranch(name));
      }
    } catch (Exception e) {
      new ErrorDialog(
          shell,
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.Message"),
          e);
    }

    return menu;
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_ADD,
      label = "i18n::GitGuiPlugin.Menu.Add.Text",
      image = "git-add.svg")
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_ADD,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Add.Tooltip",
      image = "git-add.svg")
  @GuiKeyboardShortcut(control = true, alt = true, key = 'a')
  @GuiOsxKeyboardShortcut(control = true, alt = true, key = 'a')
  public void gitAdd() {
    try {
      List<String> paths = getSelectedPaths();
      if (paths.isEmpty()) {
        return;
      }
      for (String path : paths) {
        git.add(path);
      }

      // Refresh the tree, change colors...
      //
      refreshGitPerspective(true);
      enableButtons();
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.AddError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.AddError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_UNSTAGE,
      label = "i18n::GitGuiPlugin.Menu.Unstage.Text",
      image = "git-unstage.svg")
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_UNSTAGE,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Unstage.Tooltip",
      image = "git-unstage.svg")
  @GuiKeyboardShortcut(control = true, alt = true, key = 'u')
  @GuiOsxKeyboardShortcut(control = true, alt = true, key = 'u')
  public void gitUnstage() {
    try {
      List<String> stagedPaths = getSelectedStagedPaths();
      if (stagedPaths.isEmpty()) {
        return;
      }
      // Take the files out of the next commit, the changes stay in the working tree
      //
      for (String path : stagedPaths) {
        git.resetPath(path);
      }

      refreshGitPerspective(true);
      enableButtons();
      showStatusMessage(
          BaseMessages.getString(
              PKG, "GitGuiPlugin.Status.Unstaged", String.join(", ", stagedPaths)));
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.UnstageError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.UnstageError.Message"),
          e);
    }
  }

  /**
   * The files with staged changes among the selected files and below the selected folders, as paths
   * relative to the root of the repository.
   */
  /* package */ List<String> getSelectedStagedPaths() {
    List<String> stagedPaths = new ArrayList<>();
    List<String> paths = getSelectedPaths();
    if (paths.isEmpty()) {
      return stagedPaths;
    }
    for (UIFile file : git.getStagedFiles()) {
      if (paths.stream().anyMatch(path -> isBelow(file.getName(), path))) {
        stagedPaths.add(file.getName());
      }
    }
    return stagedPaths;
  }

  /** Whether a file is the given path or lies below it, the root of the repository included. */
  /* package */ static boolean isBelow(String file, String path) {
    if (path.isEmpty() || ".".equals(path)) {
      return true;
    }
    return file.equals(path) || file.startsWith(path + "/");
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_REVERT,
      label = "i18n::GitGuiPlugin.Menu.Revert.Text",
      image = "git-revert.svg")
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_REVERT,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Revert.Tooltip",
      image = "git-revert.svg")
  @GuiKeyboardShortcut(control = true, alt = true, key = 'z')
  @GuiOsxKeyboardShortcut(control = true, alt = true, key = 'z')
  public void gitRevert() {
    try {
      List<String> paths = getSelectedPaths();
      if (paths.isEmpty()) {
        return;
      }
      List<String> revertPathFiles = filesBelow(paths, git::getRevertPathFiles);
      if (revertPathFiles.isEmpty()) {
        MessageBox box =
            new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
        box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToRevert.Header"));
        box.setMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToRevert.Message"));
        box.open();
      } else {
        String[] files = revertPathFiles.toArray(new String[0]);
        int[] selectedIndexes = new int[files.length];
        for (int i = 0; i < files.length; i++) {
          selectedIndexes[i] = i;
        }
        EnterSelectionDialog selectionDialog =
            new EnterSelectionDialog(
                HopGui.getInstance().getShell(),
                files,
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertFiles.Header"),
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertFiles.Message"));
        selectionDialog.setMulti(true);
        // Select all files by default
        //
        selectionDialog.setSelectedNrs(selectedIndexes);
        String selection = selectionDialog.open();
        if (selection != null) {
          int[] selectedNrs = selectionDialog.getSelectionIndeces();
          List<String> selectedPaths = new ArrayList<>();
          for (int selectedNr : selectedNrs) {
            selectedPaths.add(files[selectedNr]);
          }

          // New files (untracked or added) are only unstaged by the revert, they stay on disk.
          // Removing those is what "Git Clean" is for.
          //
          for (String filePath : selectedPaths) {
            git.revertPath(filePath);
          }

          // Close the tabs of the files which are no longer on disk, reload the others
          //
          List<String> filenamesToClose = new ArrayList<>();
          List<String> filenamesToReload = new ArrayList<>();
          for (String filePath : selectedPaths) {
            String fullFilename = getOpenFilename(filePath);
            if (new File(git.getDirectory(), filePath).exists()) {
              filenamesToReload.add(fullFilename);
            } else {
              filenamesToClose.add(fullFilename);
            }
          }
          ExplorerPerspective.getInstance().closeTabsForFilenames(filenamesToClose);
          ExplorerPerspective.getInstance().reloadTabsForFilenames(filenamesToReload);

          // Show confirmation message once after all files have been reverted
          MessageBox box =
              new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
          box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FilesReverted.Header"));
          box.setMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FilesReverted.Message"));
          box.open();
        }
      }
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.RevertError.Message"),
          e);
    }

    // Refresh the git history, file explorer tree, change colors...
    //
    refreshGitPerspective(true);
    enableButtons();
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_CLEAN,
      label = "i18n::GitGuiPlugin.Menu.Clean.Text",
      image = "git-delete.svg")
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_CLEAN,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Clean.Tooltip",
      image = "git-delete.svg")
  public void gitClean() {
    try {
      List<String> paths = getSelectedPaths();
      if (paths.isEmpty()) {
        return;
      }
      List<String> untrackedFiles = filesBelow(paths, git::getUntrackedPathFiles);
      if (untrackedFiles.isEmpty()) {
        MessageBox box =
            new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
        box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToClean.Header"));
        box.setMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.NoFilesToClean.Message"));
        box.open();
      } else {
        String[] files = untrackedFiles.toArray(new String[0]);
        int[] selectedIndexes = new int[files.length];
        for (int i = 0; i < files.length; i++) {
          selectedIndexes[i] = i;
        }
        EnterSelectionDialog selectionDialog =
            new EnterSelectionDialog(
                HopGui.getInstance().getShell(),
                files,
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CleanFiles.Header"),
                BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CleanFiles.Message"));
        selectionDialog.setMulti(true);
        // Select all files by default
        //
        selectionDialog.setSelectedNrs(selectedIndexes);
        String selection = selectionDialog.open();
        if (selection != null) {
          List<String> pathsToClean = new ArrayList<>();
          for (int selectedNr : selectionDialog.getSelectionIndeces()) {
            pathsToClean.add(files[selectedNr]);
          }

          // Look up the filenames of the open tabs before the files are gone
          //
          Map<String, String> filenames = new HashMap<>();
          for (String filePath : pathsToClean) {
            filenames.put(filePath, getOpenFilename(filePath));
          }

          // The selection above is the confirmation. Only warn again when pipelines, workflows
          // or metadata still refer to a file, the way deleting a file in the explorer does.
          //
          ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
          if (explorerPerspective != null
              && !pathsToClean.isEmpty()
              && !explorerPerspective.confirmDeleteWithReferenceCheck(
                  new ArrayList<>(filenames.values()),
                  String.join(Const.CR, pathsToClean),
                  () -> true)) {
            return;
          }

          git.cleanPaths(pathsToClean);

          // Close the tabs of the files which were deleted
          //
          List<String> filenamesToClose = new ArrayList<>();
          FileObject rootObj = HopVfs.getFileObject(git.getDirectory());
          for (String filePath : pathsToClean) {
            if (!rootObj.resolveFile(filePath).exists()) {
              filenamesToClose.add(filenames.get(filePath));
            }
          }
          if (explorerPerspective != null) {
            explorerPerspective.closeTabsForFilenames(filenamesToClose);
          }

          // Show confirmation message once after all files have been deleted
          MessageBox box =
              new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
          box.setText(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FilesCleaned.Header"));
          box.setMessage(BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.FilesCleaned.Message"));
          box.open();
        }
      }
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CleanError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.CleanError.Message"),
          e);
    }

    // Refresh the git history, file explorer tree, change colors...
    //
    refreshGitPerspective(true);
    enableButtons();
  }

  /**
   * Calculate the filename an open editor tab uses for a file in the repository.
   *
   * @param relativePath The path of the file, relative to the repository root
   * @return The filename to match open tabs with
   */
  private String getOpenFilename(String relativePath) {
    if (git == null) {
      return relativePath;
    }
    try {
      FileObject root = HopVfs.getFileObject(git.getDirectory());
      FileObject fileObject = root.resolveFile(relativePath);
      return HopVfs.getFilename(fileObject);
    } catch (Exception ignored) {
      // Fall back to the absolute filename below
    }
    return git.getDirectory() + "/" + relativePath;
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_IGNORE,
      label = "i18n::GitCommitPerspective.Menu.AddToGitIgnore.Text",
      image = "ignore.svg")
  public void gitIgnore() {
    List<String> paths = getIgnorablePaths();
    if (paths.isEmpty()) {
      return;
    }
    for (String path : paths) {
      git.addPathToIgnore(path);
    }
    refreshGitPerspective(true);
    enableButtons();
    showStatusMessage(
        BaseMessages.getString(PKG, "GitGuiPlugin.Status.Ignored", String.join(", ", paths)));
  }

  /** The selected paths a .gitignore rule can be written for: anything but the repository root. */
  /* package */ List<String> getIgnorablePaths() {
    return getSelectedPaths().stream()
        .filter(path -> !path.isEmpty() && !".".equals(path))
        .toList();
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_TEXT_DIFF,
      label = "i18n::GitCommitPerspective.Menu.ShowTextDiff.Text",
      image = "diff-text.svg",
      separator = true)
  @GuiKeyboardShortcut(control = true, key = 'd')
  @GuiOsxKeyboardShortcut(control = true, key = 'd')
  public void gitShowTextDiff() {
    UIFile file = getFirstSelectedChangedFile();
    if (file == null) {
      return;
    }
    try {
      showTextFileDiff(file.getName(), VCS.WORKINGTREE, Constants.HEAD);
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.ShowDiffError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.ShowDiffError.Message"),
          e);
    }
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_GRAPH_DIFF,
      label = "i18n::GitCommitPerspective.Menu.ShowGraphDiff.Text",
      image = "diff-graph.svg")
  public void gitShowGraphDiff() {
    UIFile file = getFirstSelectedChangedFile();
    if (file == null) {
      return;
    }
    try {
      showGraphFileDiff(file.getName(), VCS.WORKINGTREE, Constants.HEAD);
    } catch (Exception e) {
      new ErrorDialog(
          HopGui.getInstance().getShell(),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.ShowDiffError.Header"),
          BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.ShowDiffError.Message"),
          e);
    }
  }

  /**
   * The first selected file git sees a change in. A diff shows one file, and a folder has no diff
   * of its own.
   */
  /* package */ UIFile getFirstSelectedChangedFile() {
    for (ExplorerFile explorerFile : getSelectedFiles()) {
      UIFile file = getChangedFile(explorerFile.getFilename());
      if (file != null) {
        return file;
      }
    }
    return null;
  }

  /** Tell the user in the status bar what an action did. */
  /* package */ void showStatusMessage(String message) {
    HopGui hopGui = HopGui.peekInstance();
    if (hopGui != null) {
      hopGui.showStatusMessage(GuiResource.getInstance().getImageSuccess(), message);
    }
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_CREATE_BRANCH,
      label = "i18n::GitGuiPlugin.Menu.Branch.Create.Text",
      image = "branch-add.svg")
  public void gitCreateBranch() {
    if (git == null) {
      return;
    }
    EnterStringDialog enterStringDialog =
        new EnterStringDialog(
            HopGui.getInstance().getShell(),
            "",
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.CreateBranch.Message"));
    String message = enterStringDialog.open();
    if (message != null) {
      boolean branchCreated = git.createBranch(message);
      if (branchCreated) {
        MessageBox pullSuccessful =
            new MessageBox(HopGui.getInstance().getShell(), SWT.ICON_INFORMATION);
        pullSuccessful.setText(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.Branch.CreateBranchSuccessFul.Header"));
        pullSuccessful.setMessage(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.Branch.CreateBranchSuccessFul.Message"));
        pullSuccessful.open();
      }

      // Refresh the git history, file explorer tree, change colors...
      //
      refreshGitPerspective(true);
    }
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_RENAME_BRANCH,
      label = "i18n::GitGuiPlugin.Menu.Branch.Rename.Text",
      image = "ui/images/rename.svg")
  public void gitRenameBranch() {
    if (git == null) {
      return;
    }
    String oldName =
        HopGui.getInstance().getStatusToolbarWidgets().getToolbarItemText(ID_TOOLBAR_ITEM_GIT);
    EnterStringDialog enterStringDialog =
        new EnterStringDialog(
            HopGui.getInstance().getShell(),
            oldName,
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.RenameBranch.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.RenameBranch.Message"));
    String newName = enterStringDialog.open();
    if (!Utils.isEmpty(newName) && !newName.equals(oldName)) {
      boolean renamed = git.renameBranch(oldName, newName);
      if (renamed) {
        this.setBranchLabel(newName);
        refreshGitPerspective(false);
      }
    }
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_MERGE_BRANCH,
      label = "i18n::GitGuiPlugin.Menu.Branch.Merge.Text",
      image = "git-merge.svg")
  public void gitMergeBranch() {
    if (git == null) {
      return;
    }
    List<String> branches = git.getBranches();
    EnterSelectionDialog selectionDialog =
        new EnterSelectionDialog(
            HopGui.getInstance().getShell(),
            branches.toArray(new String[0]),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.MergeBranch.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.MergeBranch.Message"));
    String branchToMerge = selectionDialog.open();
    if (branchToMerge != null) {
      try {
        boolean branchMerged = git.mergeBranch(branchToMerge, MergeStrategy.RECURSIVE);
        if (branchMerged) {
          MessageBox mergeSuccessful =
              new MessageBox(HopGui.getInstance().getShell(), SWT.ICON_INFORMATION);
          mergeSuccessful.setText(
              BaseMessages.getString(
                  PKG, "GitGuiPlugin.Dialog.Branch.MergeBranchSuccessFul.Header"));
          mergeSuccessful.setMessage(
              BaseMessages.getString(
                  PKG, "GitGuiPlugin.Dialog.Branch.MergeBranchSuccessFul.Message"));
          mergeSuccessful.open();
        }
      } catch (Exception ex) {
        new ErrorDialog(
            HopGui.getInstance().getShell(),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.MergeBranchError.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.MergeBranchError.Message"),
            ex);
      }

      // Refresh the git history, file explorer tree, change colors...
      //
      refreshGitPerspective(true);
    }
  }

  private void gitCheckoutBranch(String name) {
    if (git == null) {
      return;
    }
    git.checkout(name);

    // Refresh the git history, file explorer tree, change colors...
    //
    refreshGitPerspective(true);
  }

  @GuiMenuElement(
      root = ID_CONTEXT_MENU_GIT,
      parentId = ID_CONTEXT_MENU_GIT,
      id = CONTEXT_MENU_GIT_DELETE_BRANCH,
      label = "i18n::GitGuiPlugin.Menu.Branch.Delete.Text",
      image = "ui/images/delete.svg")
  public void gitDeleteBranch() {
    if (git == null) {
      return;
    }
    // Only local branches other than the current one can be deleted
    List<String> branches = git.getLocalBranches();
    if (branches == null) {
      return;
    }
    String currentBranch = git.getBranch();
    branches = branches.stream().filter(b -> !b.equals(currentBranch)).toList();
    EnterSelectionDialog selectionDialog =
        new EnterSelectionDialog(
            HopGui.getInstance().getShell(),
            branches.toArray(new String[0]),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranch.Header"),
            BaseMessages.getString(PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranch.Message"));
    String branchToDelete = selectionDialog.open();
    if (branchToDelete != null) {
      boolean branchDeleted =
          GitBranchActions.deleteLocalBranch(HopGui.getInstance().getShell(), git, branchToDelete);
      if (branchDeleted) {
        MessageBox pullSuccessful =
            new MessageBox(HopGui.getInstance().getShell(), SWT.ICON_INFORMATION);
        pullSuccessful.setText(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchSuccessFul.Header"));
        pullSuccessful.setMessage(
            BaseMessages.getString(
                PKG, "GitGuiPlugin.Dialog.Branch.DeleteBranchSuccessFul.Message"));
        pullSuccessful.open();

        // Refresh the git history, file explorer tree, change colors...
        //
        refreshGitPerspective(true);
      }
    }
  }

  private String calculateRelativePath(String directory, ExplorerFile explorerFile) {
    try {
      FileObject file = HopVfs.getFileObject(explorerFile.getFilename());
      FileObject root = HopVfs.getFileObject(directory);
      return root.getName().getRelativeName(file.getName());
    } catch (Exception e) {
      LogChannel.UI.logError(
          "Error calculating relative path for filename '"
              + explorerFile.getFilename()
              + "' against '"
              + directory
              + "'",
          e);
      return null;
    }
  }

  /** The files and folders selected in the explorer tree, empty when there are none. */
  /* package */ List<ExplorerFile> getSelectedFiles() {
    ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
    if (explorerPerspective == null) {
      return List.of();
    }
    List<ExplorerFile> files = explorerPerspective.getSelectedFiles();
    return files == null ? List.of() : files;
  }

  /**
   * The selected files and folders as paths relative to the root of the repository. Git actions act
   * on all of them: the explorer tree lets the user select several.
   */
  /* package */ List<String> getSelectedPaths() {
    List<String> paths = new ArrayList<>();
    if (git == null) {
      return paths;
    }
    for (ExplorerFile explorerFile : getSelectedFiles()) {
      String relativePath = calculateRelativePath(git.getDirectory(), explorerFile);
      if (relativePath != null && !paths.contains(relativePath)) {
        paths.add(relativePath);
      }
    }
    return paths;
  }

  /** The files below one path that a git action offers, for example the changed ones. */
  @FunctionalInterface
  /* package */ interface PathFiles {
    List<String> filesBelow(String path) throws HopException;
  }

  /**
   * The files a git action offers for the whole selection: those below every selected path, each
   * file once even when a folder and a file in it are both selected.
   */
  /* package */ static List<String> filesBelow(List<String> paths, PathFiles pathFiles)
      throws HopException {
    Set<String> files = new LinkedHashSet<>();
    for (String path : paths) {
      files.addAll(pathFiles.filesBelow(path));
    }
    return new ArrayList<>(files);
  }

  @Override
  public void rootChanged(String rootFolder, String rootName) {
    // OK, let's see if we can determine the current git instance...
    //
    GitConfig config = GitConfigSingleton.getConfig();

    // Close the previous repository so pack/index handles are released (Windows + native git).
    if (git != null) {
      try {
        git.closeRepo();
      } catch (Exception e) {
        LogChannel.UI.logError("Error closing previous git repository", e);
      }
      git = null;
    }
    statusPath = null;
    setBranchLabel(null);

    if (config.isEnabled()) {
      try (FileObject folder = findGitConfig(rootFolder, config.isSearchingParentFolders())) {
        if (folder != null) {
          git = new UIGit();
          git.openRepo(HopVfs.getFilename(folder));
          String projectPath =
              relativeToRepository(HopVfs.getFilename(HopVfs.getFileObject(rootFolder)));
          if (!Utils.isEmpty(projectPath) && git.isIgnored(projectPath)) {
            // A project in the build output of another repository, for example: every file in it
            // is ignored, and each status of that repository costs seconds.
            LogChannel.UI.logBasic(
                "Git repository " + git.getDirectory() + " ignores " + rootFolder + ", not used");
            git.closeRepo();
            git = null;
          } else {
            // A project in a sub folder of the repository, like the integration test projects of
            // Apache Hop: a status of that folder takes milliseconds, of the repository seconds.
            statusPath = Utils.isEmpty(projectPath) ? null : projectPath;
            setBranchLabel(git.getBranch());
          }
        }
      } catch (Exception e) {
        // This is not a git project...
        git = null;
        LogChannel.UI.logBasic("No git project found in " + rootFolder);
      }
    }
    readChangedFiles();
    keepStatusForThisEvent();
    registerAsGuiPluginObjects();
    enableButtons();

    // Refresh the Git perspectives that are showing. The others refresh when they are activated:
    // they need a status of the whole repository, which a project in a sub folder doesn't.
    GitPerspective gitPerspective = GitPerspective.getInstance();
    if (gitPerspective != null && gitPerspective.isActive()) {
      gitPerspective.refresh(false);
    }
    GitCommitPerspective gitCommitPerspective = GitCommitPerspective.getInstance();
    if (gitCommitPerspective != null && gitCommitPerspective.isInitialized()) {
      gitCommitPerspective.retrieveState();
      if (gitCommitPerspective.isActive()) {
        gitCommitPerspective.refresh();
      }
    }
  }

  private FileObject findGitConfig(String rootFolderName, boolean searchParentFolders)
      throws HopFileException, FileSystemException {
    FileObject folder = HopVfs.getFileObject(rootFolderName);
    FileObject fileObject = folder.resolveFile(".git/config");
    while (searchParentFolders && !fileObject.exists() && folder.getParent() != null) {
      folder = folder.getParent();
      fileObject = folder.resolveFile(".git/config");
    }
    if (fileObject.exists()) {
      return folder;
    } else {
      return null;
    }
  }

  /**
   * Normalize a path for map keys used by {@link #filePainted}. Pure string normalization — must
   * not open VFS objects (called once per explorer tree item).
   *
   * @param path the path to normalize
   * @return normalized path (forward slashes, no trailing slash except root)
   */
  private String getAbsoluteFilename(String path) {
    if (path == null) {
      return null;
    }
    String normalized = path.replace('\\', '/');
    // Strip file: URI prefix when present so keys match explorer OS paths after conversion
    if (normalized.startsWith("file://")) {
      normalized = normalized.substring("file://".length());
      // file:///C:/... → /C:/... on some platforms; leave as-is and rely on slash unify
    }
    while (normalized.contains("//")) {
      normalized = normalized.replace("//", "/");
    }
    if (normalized.length() > 1 && normalized.endsWith("/")) {
      normalized = normalized.substring(0, normalized.length() - 1);
    }
    return normalized;
  }

  /**
   * Normalize absolute filename from a git-relative path without VFS.
   *
   * @param root The root path
   * @param relativePath The relative path
   * @return The absolute filename
   */
  private String getAbsoluteFilename(String root, String relativePath) {
    if (relativePath == null || relativePath.isEmpty()) {
      return getAbsoluteFilename(root);
    }
    String rel = relativePath.replace('\\', '/');
    while (rel.startsWith("./")) {
      rel = rel.substring(2);
    }
    String base = root == null ? "" : root.replace('\\', '/');
    if (base.endsWith("/")) {
      return getAbsoluteFilename(base + rel);
    }
    return getAbsoluteFilename(base + "/" + rel);
  }

  /* package*/ void refreshChangedFiles() {
    if (statusCurrentForThisEvent) {
      return;
    }
    readChangedFiles();
  }

  /**
   * Read the staged, unstaged and ignored files of the project folder with one git status. That is
   * the whole repository unless the repository was found in a parent folder.
   */
  private void readChangedFiles() {
    long startTime = System.currentTimeMillis();
    String stamp = git != null ? git.getStateStamp() : null;
    Map<String, UIFile> newChangedFiles = new HashMap<>();
    Map<String, String> newIgnoredFiles = new HashMap<>();
    Set<String> newStagedFiles = new HashSet<>();

    if (git != null) {
      UIGit.FileStatus status = git.getFileStatus(statusPath);
      addFileStatus(status, newChangedFiles, newIgnoredFiles, newStagedFiles);
      setBranchLabel(git.getBranch());
    }
    changedFiles = newChangedFiles;
    ignoredFiles = newIgnoredFiles;
    stagedFiles = newStagedFiles;
    lastStatusTime = startTime;
    lastStatusStamp = stamp;
    fileStatusTimes.clear();
  }

  /**
   * The staged and unstaged files of the whole repository, which is what a commit works with. When
   * the repository was found in a parent folder {@code getChangedFiles()} only holds the files of
   * the project folder, and this costs a status of the whole repository.
   */
  public Map<String, UIFile> getRepositoryChangedFiles() {
    refreshChangedFiles();
    if (git == null || statusPath == null) {
      return changedFiles;
    }
    Map<String, UIFile> files = new HashMap<>();
    addFileStatus(git.getFileStatus(null), files, new HashMap<>(), new HashSet<>());
    return files;
  }

  /**
   * The change git sees for a file. The files are kept under a path with forward slashes, which is
   * not how the explorer names a file on Windows, so look a file up here rather than in {@code
   * getChangedFiles()}.
   *
   * @param filename the absolute name of the file, written with either kind of slash
   * @return the changed file, or null when the file is unchanged or the status is not known
   */
  public UIFile getChangedFile(String filename) {
    if (changedFiles == null || filename == null) {
      return null;
    }
    return changedFiles.get(getAbsoluteFilename(filename));
  }

  /**
   * Whether git ignores a file.
   *
   * @param filename the absolute name of the file, written with either kind of slash
   */
  public boolean isIgnoredFile(String filename) {
    if (ignoredFiles == null || filename == null) {
      return false;
    }
    return ignoredFiles.containsKey(getAbsoluteFilename(filename));
  }

  private void addFileStatus(
      UIGit.FileStatus status,
      Map<String, UIFile> changed,
      Map<String, String> ignored,
      Set<String> staged) {
    for (UIFile file : status.staged()) {
      staged.add(getAbsoluteFilename(git.getDirectory(), file.getName()));
    }
    // Staged first: a file with unstaged changes on top of staged ones shows as unstaged
    List<UIFile> files = new ArrayList<>(status.staged());
    files.addAll(status.unstaged());
    for (UIFile file : files) {
      changed.put(getAbsoluteFilename(git.getDirectory(), file.getName()), file);
    }
    for (String file : status.ignored()) {
      ignored.put(getAbsoluteFilename(git.getDirectory(), file), file);
    }
  }

  /**
   * Let the rest of the UI event that opened a repository reuse the status just read. A project
   * switch asks for it three times in a row: in {@link #rootChanged}, in the commit perspective and
   * when the explorer tree is rebuilt. On a large repository each status costs about a second.
   */
  private void keepStatusForThisEvent() {
    Display display = Display.getCurrent();
    if (display == null) {
      return;
    }
    statusCurrentForThisEvent = true;
    display.asyncExec(() -> statusCurrentForThisEvent = false);
  }

  /** The path of a file relative to the work tree, null when it is outside the repository. */
  private String relativeToRepository(String filename) {
    String base = getAbsoluteFilename(git.getDirectory());
    String path = getAbsoluteFilename(filename);
    if (base == null || path == null) {
      return null;
    }
    if (path.equals(base)) {
      return "";
    }
    return path.startsWith(base + "/") ? path.substring(base.length() + 1) : null;
  }

  @Override
  public void beforeRefresh() {
    refreshChangedFiles();
    // The git state of the files determines which operations are available
    enableButtons();
  }

  /**
   * Update the git state of the one file whose tree item is repainted. An editor asks for this on
   * every click, so the file is only looked at again when it changed after the last status, and
   * then with a status of that file alone.
   */
  @Override
  public void beforeFileRefresh(String filename) {
    if (refreshFileStatus(filename)) {
      enableButtons();
    }
  }

  /**
   * Read the git state of one file again when it changed after it was last read, or of the whole
   * repository when git changed its index or HEAD since the last status.
   *
   * @return true when the status of the file was read
   */
  /* package */ boolean refreshFileStatus(String filename) {
    if (git == null || changedFiles == null) {
      return false;
    }
    String path = getAbsoluteFilename(filename);
    String relativePath = relativeToRepository(path);
    if (relativePath == null || relativePath.isEmpty()) {
      return false;
    }
    if (!Objects.equals(lastStatusStamp, git.getStateStamp())) {
      // A git add, commit or checkout outside Hop GUI, in its terminal for example: the index or
      // HEAD changed, which can change the state of any file
      readChangedFiles();
      return true;
    }
    long checked = fileStatusTimes.getOrDefault(path, lastStatusTime);
    long lastModified = lastModified(filename);
    if (lastModified > 0 && lastModified + MODIFICATION_TIME_MARGIN_MS < checked) {
      return false;
    }
    long startTime = System.currentTimeMillis();
    UIGit.FileStatus status = git.getFileStatus(relativePath);
    changedFiles.remove(path);
    ignoredFiles.remove(path);
    stagedFiles.remove(path);
    addFileStatus(status, changedFiles, ignoredFiles, stagedFiles);
    fileStatusTimes.put(path, startTime);
    return true;
  }

  @VisibleForTesting
  void setGit(UIGit git) {
    this.git = git;
  }

  /** The repository of a project in the root folder, which can be a sub folder of it. */
  @VisibleForTesting
  void setGit(UIGit git, String rootFolder) {
    this.git = git;
    String projectPath = relativeToRepository(rootFolder);
    statusPath = Utils.isEmpty(projectPath) ? null : projectPath;
  }

  /** The modification time of a file, 0 when it can't be read, for example a deleted file. */
  private static long lastModified(String filename) {
    try (FileObject fileObject = HopVfs.getFileObject(filename)) {
      return fileObject.exists() ? fileObject.getContent().getLastModifiedTime() : 0L;
    } catch (Exception e) {
      return 0L;
    }
  }

  @Override
  public void fileSelected() {
    enableButtons();
  }

  /* package */ void enableButtons() {

    boolean isGit = git != null;
    boolean isSelected = isGit && !getSelectedFiles().isEmpty();

    // Only offer the git operations which make sense for what is selected:
    //
    // - Add stages what isn't staged yet
    // - Commit needs any change at all, staged or not
    // - Revert restores files from HEAD and unstages new files, so it needs something which isn't
    //   simply untracked
    // - Clean deletes untracked files, so it needs the opposite of revert
    //
    boolean canAdd = isSelected && selectionContains(file -> !file.isStaged());
    boolean canCommit = isSelected && selectionContains(file -> true);
    boolean canRevert = isSelected && selectionContains(file -> !isUntracked(file));
    boolean canClean = isSelected && selectionContains(GitGuiPlugin::isUntracked);
    boolean canUnstage = isSelected && selectionContainsStagedFile();
    boolean canIgnore = isSelected && !getIgnorablePaths().isEmpty();
    UIFile diffFile = isSelected ? getFirstSelectedChangedFile() : null;
    boolean canTextDiff = diffFile != null;
    boolean canGraphDiff = diffFile != null && FileTypeUtils.isHopFileType(diffFile.getName());

    GuiToolbarWidgets toolBarWidgets = ExplorerPerspective.getInstance().getToolBarWidgets();
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_GIT_INFO, isGit);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_ADD, canAdd);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_UNSTAGE, canUnstage);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_REVERT, canRevert);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_CLEAN, canClean);
    toolBarWidgets.enableToolbarItem(TOOLBAR_ITEM_COMMIT, canCommit);

    GuiMenuWidgets menuWidgets = ExplorerPerspective.getInstance().getMenuWidgets();
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_INFO, isGit);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_ADD, canAdd);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_COMMIT, canCommit);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_REVERT, canRevert);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_CLEAN, canClean);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_UNSTAGE, canUnstage);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_IGNORE, canIgnore);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_TEXT_DIFF, canTextDiff);
    menuWidgets.enableMenuItem(CONTEXT_MENU_GIT_GRAPH_DIFF, canGraphDiff);

    HopGui.getInstance().getStatusToolbarWidgets().enableToolbarItem(ID_TOOLBAR_ITEM_GIT, isGit);
  }

  /** An untracked file: git doesn't know about it, so only a clean can remove it. */
  private static boolean isUntracked(UIFile file) {
    return file.getChangeType() == ChangeType.ADD && !file.isStaged();
  }

  /** Whether a selected file, or a file below a selected folder, has staged changes. */
  /* package */ boolean selectionContainsStagedFile() {
    for (ExplorerFile explorerFile : getSelectedFiles()) {
      String selectedPath = getAbsoluteFilename(explorerFile.getFilename());
      for (String path : stagedFiles) {
        if (path.equals(selectedPath) || path.startsWith(selectedPath + "/")) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Check the changed files of the selected files and folders against a condition. For a folder all
   * the changed files below it are taken into account.
   *
   * @param condition The condition to check
   * @return true if at least one changed file in the selection matches the condition
   */
  /* package */ boolean selectionContains(Predicate<UIFile> condition) {
    if (changedFiles == null) {
      return false;
    }
    for (ExplorerFile explorerFile : getSelectedFiles()) {
      String selectedPath = getAbsoluteFilename(explorerFile.getFilename());
      for (Map.Entry<String, UIFile> entry : changedFiles.entrySet()) {
        String path = entry.getKey();
        if ((path.equals(selectedPath) || path.startsWith(selectedPath + "/"))
            && condition.test(entry.getValue())) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * If we have a git project we can take a look and see if a file is changed.
   *
   * @param tree The tree to use
   * @param treeItem The tree item to paint
   * @param path The file path
   * @param name The name of the file
   */
  @Override
  public void filePainted(Tree tree, TreeItem treeItem, String path, String name) {
    // Normalize path
    String absolutePath = getAbsoluteFilename(path);

    // Use gray variants when the explorer has already grayed this item (non-openable file)
    Color systemDarkGray = tree.getDisplay().getSystemColor(SWT.COLOR_DARK_GRAY);
    Color currentFg = treeItem.getForeground();
    boolean useGrayVariants = currentFg != null && currentFg.equals(systemDarkGray);

    GitResource resource = GitResource.getInstance();

    // Changed git file colored blue
    UIFile file = changedFiles.get(absolutePath);
    if (file != null) {
      switch (file.getChangeType()) {
        case ADD:
        case COPY:
        case RENAME:
          treeItem.setForeground(
              file.isStaged()
                  ? (useGrayVariants
                      ? resource.getStagedAddGrayColor()
                      : resource.getStagedAddColor())
                  : (useGrayVariants
                      ? resource.getUnstagedGrayColor()
                      : resource.getUnstagedColor()));
          break;
        case MODIFY:
          treeItem.setForeground(
              file.isStaged()
                  ? (useGrayVariants
                      ? resource.getStagedModifyGrayColor()
                      : resource.getStagedModifyColor())
                  : (useGrayVariants
                      ? resource.getUnstagedGrayColor()
                      : resource.getUnstagedColor()));
          break;
        case DELETE:
          treeItem.setForeground(
              useGrayVariants
                  ? resource.getStagedUnchangedGrayColor()
                  : resource.getStagedUnchangedColor());
      }
    }

    if (ignoredFiles.containsKey(absolutePath)) {
      treeItem.setForeground(
          useGrayVariants ? resource.getIgnoredGrayColor() : resource.getIgnoredColor());
    }
  }

  @GuiMenuElement(
      root = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      parentId = ExplorerPerspective.GUI_PLUGIN_CONTEXT_MENU_PARENT_ID,
      id = CONTEXT_MENU_GIT_INFO,
      label = "i18n::GitGuiPlugin.Menu.Info.Text",
      image = "git-info.svg",
      separator = true)
  @GuiToolbarElement(
      root = ExplorerPerspective.GUI_PLUGIN_TOOLBAR_PARENT_ID,
      id = TOOLBAR_ITEM_GIT_INFO,
      toolTip = "i18n::GitGuiPlugin.Toolbar.Info.Tooltip",
      image = "git-info.svg",
      separator = true)
  public void showGitInfo() {

    if (git == null) {
      return;
    }

    // Open a new tab showing information about the selected file...
    //
    ExplorerPerspective explorerPerspective = ExplorerPerspective.getInstance();
    if (explorerPerspective == null) {
      return;
    }
    ExplorerFile activeFile = explorerPerspective.getSelectedFile();
    if (activeFile == null) {
      activeFile = new ExplorerFile();
      activeFile.setName(BaseMessages.getString(PKG, "GitGuiPlugin.Project.Label"));
      activeFile.setFilename(git.getDirectory());
    }
    activeFile.setName(
        BaseMessages.getString(PKG, "GitGuiPlugin.Info.Label", activeFile.getName()));
    GitInfoExplorerFileType fileType = new GitInfoExplorerFileType();
    activeFile.setFileType(fileType);
    GitInfoExplorerFileTypeHandler fileTypeHandler =
        fileType.createFileTypeHandler(HopGui.getInstance(), explorerPerspective, activeFile);

    explorerPerspective.addFile(fileTypeHandler);
  }

  public UIGit getGit() {
    return git;
  }

  /* package */ void setBranchLabel(String branch) {
    // Set the branch name using the new method that handles both SWT and RWT (and flow toolbar)
    HopGui.getInstance()
        .getStatusToolbarWidgets()
        .setToolbarItemText(ID_TOOLBAR_ITEM_GIT, Const.NVL(branch, ""));
  }

  public void showTextFileDiff(String filename, String newCommitId, String oldCommitId)
      throws HopException {
    // The side-by-side compare dialog is built on SWT StyledText/Path, which RWT/Web does
    // not support
    if (EnvironmentUtils.getInstance().isWeb()) {
      MessageBox box =
          new MessageBox(HopGui.getInstance().getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText(BaseMessages.getString(PKG, "TextDiffDialog.Name", filename));
      box.setMessage(
          "The side-by-side file compare is only available in the desktop client. "
              + "Use the inline diff in the Git perspective instead.");
      box.open();
      return;
    }
    try {
      String oldContent = readCommitFileContent(filename, oldCommitId);
      String newContent = readCommitFileContent(filename, newCommitId);

      TextDiffDialog dialog =
          new TextDiffDialog(HopGui.getInstance().getActiveShell(), oldContent, newContent);
      dialog.setTitle(BaseMessages.getString(PKG, "TextDiffDialog.Name", filename));
      dialog.setLeftTitle(git.getShortenedName(oldCommitId));
      dialog.setLeftEditable(false);
      dialog.setRightTitle(git.getShortenedName(newCommitId));
      boolean workingTree = VCS.WORKINGTREE.equals(newCommitId);
      dialog.setRightEditable(workingTree);
      if (dialog.open() && workingTree) {
        String result = dialog.getRightContent();

        // Save the file in case of changes. Only the working tree can be edited: the right side
        // of any other compare is the content of a commit, which must never reach the file.
        String path = this.getAbsoluteFilename(git.getDirectory(), filename);
        try (OutputStream outputStream = HopVfs.getOutputStream(path, false)) {
          outputStream.write(result.getBytes(StandardCharsets.UTF_8));
        }
      }
    } catch (IOException e) {
      throw new HopRuntimeException(e);
    }
  }

  /**
   * Reads the content of a file from a specific git commit.
   *
   * @param filename the path to the file
   * @param commitId the commit ID to read from
   * @return the file content as a string or null if the file does not exist in the specified commit
   */
  private String readCommitFileContent(String filename, String commitId) {
    try (InputStream stream = git.open(filename, commitId)) {
      return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    } catch (Exception e) {
      return null;
    }
  }

  /**
   * Show the visual diff of a pipeline or workflow: the two versions side by side in their editor.
   *
   * @param filename the file, relative to the root of the repository
   * @param commitIdNew the newer version, {@link VCS#WORKINGTREE} for the file on disk
   * @param commitIdOld the older version
   * @return false if the file is neither a pipeline nor a workflow
   */
  public boolean showGraphFileDiff(String filename, String commitIdNew, String commitIdOld)
      throws HopException {
    ExplorerPerspective perspective = HopGui.getExplorerPerspective();
    if (perspective == null) {
      return false;
    }
    if (perspective.getPipelineFileType() != null
        && perspective.getPipelineFileType().isHandledBy(filename, false)) {
      showPipelineFileDiff(filename, commitIdNew, commitIdOld);
      return true;
    }
    if (perspective.getWorkflowFileType() != null
        && perspective.getWorkflowFileType().isHandledBy(filename, false)) {
      showWorkflowFileDiff(filename, commitIdNew, commitIdOld);
      return true;
    }
    return false;
  }

  public void showPipelineFileDiff(String filename, String commitIdNew, String commitIdOld)
      throws HopException {
    HopGui hopGui = HopGui.getInstance();

    try (InputStream xmlStreamOld = git.open(filename, commitIdOld);
        InputStream xmlStreamNew = git.open(filename, commitIdNew)) {

      PipelineMeta pipelineMetaOld =
          xmlStreamOld == null
              ? new PipelineMeta()
              : new PipelineMeta(xmlStreamOld, hopGui.getMetadataProvider(), hopGui.getVariables());
      PipelineMeta pipelineMetaNew =
          xmlStreamNew == null
              ? new PipelineMeta()
              : new PipelineMeta(xmlStreamNew, hopGui.getMetadataProvider(), hopGui.getVariables());

      boolean ignorePosition = GitConfigSingleton.getConfig().isIgnoringPositionInDiff();
      Map<String, String> renamed =
          HopDiff.detectTransformRenames(pipelineMetaOld, pipelineMetaNew);
      Map<String, String> renamedBack =
          HopDiff.detectTransformRenames(pipelineMetaNew, pipelineMetaOld);

      pipelineMetaOld =
          HopDiff.compareTransforms(
              pipelineMetaOld, pipelineMetaNew, true, ignorePosition, renamed);
      pipelineMetaOld =
          HopDiff.comparePipelineHops(pipelineMetaOld, pipelineMetaNew, true, renamed);
      pipelineMetaNew =
          HopDiff.compareTransforms(
              pipelineMetaNew, pipelineMetaOld, false, ignorePosition, renamedBack);
      pipelineMetaNew =
          HopDiff.comparePipelineHops(pipelineMetaNew, pipelineMetaOld, false, renamedBack);

      pipelineMetaOld.setPipelineVersion(CONST_GIT + commitIdOld);
      pipelineMetaNew.setPipelineVersion(CONST_GIT + commitIdNew);

      // Change the name to indicate the git revisions of the file
      //
      pipelineMetaOld.setName(
          String.format(
              CONST_S_S_S,
              FileTypeUtils.getDiffName(filename, pipelineMetaOld.getName()),
              git.getShortenedName(commitIdOld),
              git.getShortenedName(commitIdNew)));
      pipelineMetaOld.setNameSynchronizedWithFilename(false);

      pipelineMetaNew.setName(
          String.format(
              CONST_S_S_S,
              FileTypeUtils.getDiffName(filename, pipelineMetaNew.getName()),
              git.getShortenedName(commitIdNew),
              git.getShortenedName(commitIdOld)));
      pipelineMetaNew.setNameSynchronizedWithFilename(false);

      // Load both in the explorer perspective...
      //
      ExplorerPerspective perspective = HopGui.getExplorerPerspective();
      perspective.addPipeline(pipelineMetaOld);
      perspective.addPipeline(pipelineMetaNew);
      perspective.activate();
    } catch (IOException e) {
      // only reachable from the implicit close() calls above
      LogChannel.UI.logError("Error closing XML file after reading", e);
    }
  }

  public void showWorkflowFileDiff(String filename, String commitIdNew, String commitIdOld)
      throws HopException {
    HopGui hopGui = HopGui.getInstance();

    try (InputStream xmlStreamOld = git.open(filename, commitIdOld);
        InputStream xmlStreamNew = git.open(filename, commitIdNew)) {

      WorkflowMeta workflowMetaOld =
          xmlStreamOld == null
              ? new WorkflowMeta()
              : new WorkflowMeta(xmlStreamOld, hopGui.getMetadataProvider(), hopGui.getVariables());
      WorkflowMeta workflowMetaNew =
          xmlStreamNew == null
              ? new WorkflowMeta()
              : new WorkflowMeta(xmlStreamNew, hopGui.getMetadataProvider(), hopGui.getVariables());

      boolean ignorePosition = GitConfigSingleton.getConfig().isIgnoringPositionInDiff();
      Map<String, String> renamed = HopDiff.detectActionRenames(workflowMetaOld, workflowMetaNew);
      Map<String, String> renamedBack =
          HopDiff.detectActionRenames(workflowMetaNew, workflowMetaOld);

      workflowMetaOld =
          HopDiff.compareActions(workflowMetaOld, workflowMetaNew, true, ignorePosition, renamed);
      workflowMetaOld =
          HopDiff.compareWorkflowHops(workflowMetaOld, workflowMetaNew, true, renamed);
      workflowMetaNew =
          HopDiff.compareActions(
              workflowMetaNew, workflowMetaOld, false, ignorePosition, renamedBack);
      workflowMetaNew =
          HopDiff.compareWorkflowHops(workflowMetaNew, workflowMetaOld, false, renamedBack);

      workflowMetaOld.setWorkflowVersion(CONST_GIT + commitIdOld);
      workflowMetaNew.setWorkflowVersion(CONST_GIT + commitIdNew);

      // Change the name to indicate the git revisions of the file
      //
      workflowMetaOld.setName(
          String.format(
              CONST_S_S_S,
              FileTypeUtils.getDiffName(filename, workflowMetaOld.getName()),
              git.getShortenedName(commitIdOld),
              git.getShortenedName(commitIdNew)));
      workflowMetaOld.setNameSynchronizedWithFilename(false);

      workflowMetaNew.setName(
          String.format(
              CONST_S_S_S,
              FileTypeUtils.getDiffName(filename, workflowMetaNew.getName()),
              git.getShortenedName(commitIdNew),
              git.getShortenedName(commitIdOld)));
      workflowMetaNew.setNameSynchronizedWithFilename(false);

      // Load both in the explorer perspective...
      //
      ExplorerPerspective perspective = HopGui.getExplorerPerspective();
      perspective.addWorkflow(workflowMetaOld);
      perspective.addWorkflow(workflowMetaNew);
      perspective.activate();
    } catch (IOException e) {
      // only reachable from the implicit close() calls above
      LogChannel.UI.logError("Error closing XML file after reading", e);
    }
  }
}
