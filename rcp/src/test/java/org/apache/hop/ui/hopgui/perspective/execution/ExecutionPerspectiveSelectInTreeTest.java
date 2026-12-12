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
 * tab is opened or selected, and again after the tree is rebuilt by a refresh.
 */
@Tag("uitest")
class ExecutionPerspectiveSelectInTreeTest extends SwtBotTestBase {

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

    List<String[]> keys = perspective.selectedExecutionKeys();
    buildTree();
    perspective.restoreSelectedExecutions(keys);

    TreeItem[] selection = tree.getSelection();
    assertEquals(2, selection.length);
    assertSame(tree.getItem(0).getItem(1), selection[0]);
    assertSame(tree.getItem(1).getItem(0), selection[1]);
  }

  @Test
  void refreshWithoutSelectionSelectsTheActiveViewer() {
    perspective.addViewer(new StubViewer("remote", "run-3"));
    tree.deselectAll();

    List<String[]> keys = perspective.selectedExecutionKeys();
    buildTree();
    perspective.restoreSelectedExecutions(keys);

    assertSelected("remote", "run-3");
  }

  @Test
  void refreshAfterDeleteDoesNotSelectTheActiveViewer() {
    perspective.addViewer(new StubViewer("local", "run-1"));
    tree.setSelection(tree.getItem(0).getItem(1));

    List<String[]> keys = perspective.selectedExecutionKeys();
    // run-2 was deleted
    tree.removeAll();
    addLocation("local", "run-1");
    addLocation("remote", "run-1", "run-3");
    perspective.restoreSelectedExecutions(keys);

    assertEquals(0, tree.getSelectionCount());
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
