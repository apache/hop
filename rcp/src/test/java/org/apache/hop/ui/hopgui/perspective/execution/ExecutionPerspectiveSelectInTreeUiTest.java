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

package org.apache.hop.ui.hopgui.perspective.execution;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.List;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The execution tree highlights the execution shown in the active viewer tab (issue #2277): when a
 * tab is opened, selected or closed, and after a refresh when nothing was selected. A refresh keeps
 * the selected rows, and a delete does not move the selection to the next open execution.
 */
@Tag("uitest")
class ExecutionPerspectiveSelectInTreeUiTest extends SwtBotTestBase {

  private Shell shell;
  private Tree tree;
  private CTabFolder folder;
  private ExecutionPerspective perspective;
  private ExecutionPerspective previousInstance;

  @BeforeEach
  void openPerspective() throws Exception {
    previousInstance = currentInstance();
    perspective = new ExecutionPerspective();
    shell = new Shell(display);
    tree = new Tree(shell, SWT.MULTI);
    setField(perspective, "tree", tree);
    perspective.createTabFolder(shell);
    folder = perspective.getTabFolder();
    buildTree();
  }

  @AfterEach
  void closePerspective() throws Exception {
    if (shell != null && !shell.isDisposed()) {
      shell.dispose();
    }
    setInstance(previousInstance);
  }

  @Test
  void openingAViewerSelectsItsExecution() {
    perspective.addViewer(new StubViewer("local", "run-2"));

    assertSelected("local", "run-2");
  }

  @Test
  void selectingATabSelectsItsExecution() {
    StubViewer first = new StubViewer("local", "run-1");
    StubViewer second = new StubViewer("local", "run-2");
    perspective.addViewer(first);
    perspective.addViewer(second);
    tree.deselectAll();

    // A click on a tab: the folder selects it and sends a selection event
    folder.setSelection(0);
    Event event = new Event();
    event.item = folder.getItem(0);
    folder.notifyListeners(SWT.Selection, event);

    assertSelected("local", "run-1");
  }

  @Test
  void sameIdIsMatchedInTheViewersLocation() {
    perspective.addViewer(new StubViewer("remote", "run-1"));

    assertSelected("remote", "run-1");
  }

  @Test
  void collapsedLocationIsExpanded() {
    TreeItem remote = tree.getItem(1);
    remote.setExpanded(false);

    perspective.addViewer(new StubViewer("remote", "run-3"));

    assertTrue(remote.getExpanded());
    assertSelected("remote", "run-3");
  }

  @Test
  void executionMissingFromTheTreeKeepsTheSelection() {
    TreeItem selected = tree.getItem(0).getItem(0);
    tree.setSelection(selected);

    assertFalse(perspective.selectInTree(new StubViewer("local", "filtered-out")));

    assertArrayEquals(new TreeItem[] {selected}, tree.getSelection());
  }

  @Test
  void selectToolbarActionSelectsTheActiveViewer() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    tree.deselectAll();

    perspective.selectInTree();

    assertSelected("local", "run-1");
  }

  @Test
  void refreshKeepsTheSelectedExecutions() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    tree.setSelection(new TreeItem[] {tree.getItem(0).getItem(1), tree.getItem(1).getItem(0)});

    ExecutionPerspective.TreeSelection rows = perspective.selectedTreeRows();
    buildTree();
    perspective.restoreSelection(rows);

    TreeItem[] selection = tree.getSelection();
    assertEquals(2, selection.length);
    assertSame(tree.getItem(0).getItem(1), selection[0]);
    assertSame(tree.getItem(1).getItem(0), selection[1]);
  }

  @Test
  void refreshWithoutSelectionSelectsTheActiveViewer() {
    perspective.addViewer(new StubViewer("remote", "run-3"));
    tree.deselectAll();

    ExecutionPerspective.TreeSelection rows = perspective.selectedTreeRows();
    buildTree();
    perspective.restoreSelection(rows);

    assertSelected("remote", "run-3");
  }

  @Test
  void refreshKeepsASelectedLocation() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    tree.setSelection(tree.getItem(1));

    ExecutionPerspective.TreeSelection rows = perspective.selectedTreeRows();
    buildTree();
    perspective.restoreSelection(rows);

    assertArrayEquals(new TreeItem[] {tree.getItem(1)}, tree.getSelection());
  }

  @Test
  void refreshWithAnErrorRowSelectedDoesNotSelectTheActiveViewer() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    TreeItem errorItem = new TreeItem(tree.getItem(1), SWT.NONE);
    errorItem.setText("Not reachable");
    tree.setSelection(errorItem);

    ExecutionPerspective.TreeSelection rows = perspective.selectedTreeRows();
    buildTree();
    perspective.restoreSelection(rows);

    assertEquals(0, tree.getSelectionCount());
  }

  /** Delete closes the tab of the deleted execution while another tab stays open. */
  @Test
  void deletingTheViewedExecutionSelectsNothing() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    perspective.addViewer(new StubViewer("local", "run-2"));
    TreeItem deleted = tree.getItem(0).getItem(1);
    assertSelected("local", "run-2");

    ExecutionPerspective.TreeSelection rows = perspective.selectedTreeRows();
    perspective.closeDeletedViewers(
        List.of(
            new ExecutionDeleteSelection.Target(
                (ExecutionInfoLocation) tree.getItem(0).getData(), (Execution) deleted.getData())));

    // The tab of run-1 is active now, but the tree did not follow it
    assertEquals(1, folder.getItemCount());
    assertEquals("run-1", perspective.getActiveViewer().getLogChannelId());
    assertArrayEquals(new TreeItem[] {deleted}, tree.getSelection());

    // The refresh after the delete: run-2 is gone
    tree.removeAll();
    addLocation("local", "run-1");
    addLocation("remote", "run-1", "run-3");
    perspective.restoreSelection(rows);

    assertEquals(0, tree.getSelectionCount());
  }

  @Test
  void closingTheActiveTabSelectsTheNextTabsExecution() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    perspective.addViewer(new StubViewer("local", "run-2"));

    perspective.closeTab(null, folder.getSelection());

    assertSelected("local", "run-1");
  }

  @Test
  void closingABackgroundTabKeepsTheTreeSelection() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    perspective.addViewer(new StubViewer("remote", "run-3"));
    TreeItem[] picked = {tree.getItem(0).getItem(1), tree.getItem(1).getItem(0)};
    tree.setSelection(picked);

    perspective.closeTab(null, folder.getItem(0));

    assertEquals("run-3", perspective.getActiveViewer().getLogChannelId());
    assertArrayEquals(picked, tree.getSelection());
  }

  /** Two locations, both with an execution "run-1", as {@code refresh()} builds them. */
  private void buildTree() {
    tree.removeAll();
    addLocation("local", "run-1", "run-2");
    addLocation("remote", "run-1", "run-3");
  }

  private void addLocation(String name, String... ids) {
    ExecutionInfoLocation location = new ExecutionInfoLocation();
    location.setName(name);
    TreeItem locationItem = new TreeItem(tree, SWT.NONE);
    locationItem.setText(name);
    locationItem.setData(location);
    for (String id : ids) {
      Execution execution = new Execution();
      execution.setId(id);
      execution.setName(id);
      TreeItem executionItem = new TreeItem(locationItem, SWT.NONE);
      executionItem.setText(id);
      executionItem.setData(execution);
    }
    locationItem.setExpanded(true);
  }

  private void assertSelected(String locationName, String executionId) {
    TreeItem[] selection = tree.getSelection();
    assertEquals(1, selection.length);
    TreeItem item = selection[0];
    assertEquals(executionId, ((Execution) item.getData()).getId());
    assertEquals(locationName, ((ExecutionInfoLocation) item.getParentItem().getData()).getName());
  }

  private static ExecutionPerspective currentInstance() throws Exception {
    Field field = ExecutionPerspective.class.getDeclaredField("instance");
    field.setAccessible(true);
    return (ExecutionPerspective) field.get(null);
  }

  private static void setInstance(ExecutionPerspective instance) throws Exception {
    Field field = ExecutionPerspective.class.getDeclaredField("instance");
    field.setAccessible(true);
    field.set(null, instance);
  }

  private static void setField(Object target, String name, Object value) throws Exception {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  /** Viewer stand-in for an execution read from the given location. */
  private static final class StubViewer implements IExecutionViewer {
    private final String locationName;
    private final String id;

    private StubViewer(String locationName, String id) {
      this.locationName = locationName;
      this.id = id;
    }

    @Override
    public String getName() {
      return id;
    }

    @Override
    public String getLogChannelId() {
      return id;
    }

    @Override
    public String getLocationName() {
      return locationName;
    }

    @Override
    public Image getTitleImage() {
      return null;
    }

    @Override
    public String getTitleToolTip() {
      return null;
    }

    @Override
    public boolean setFocus() {
      return true;
    }

    @Override
    public Control getControl() {
      return null;
    }

    @Override
    public void refresh() {
      // Not used by this test
    }
  }
}
