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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.ListedExecution;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Tree;
import org.eclipse.swt.widgets.TreeItem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** A location with more executions than listed ends with a row that loads more (issue #10126). */
@Tag("uitest")
class ExecutionPerspectiveLoadMoreUiTest extends SwtBotTestBase {

  private static final int STORED = 230;

  private Shell shell;
  private Tree tree;
  private ExecutionPerspective perspective;
  private Object previousInstance;

  @BeforeEach
  void openPerspective() throws Exception {
    previousInstance = field("instance").get(null);
    perspective = new ExecutionPerspective();
    shell = new Shell(display);
    tree = new Tree(shell, SWT.MULTI);

    IExecutionInfoLocation stored = mock(IExecutionInfoLocation.class);
    when(stored.listNewestExecutions(any()))
        .thenAnswer(call -> newest(call.<IExecutionSelector>getArgument(0).limit()));
    ExecutionInfoLocation location = new ExecutionInfoLocation();
    location.setName("local");
    location.setExecutionInfoLocation(stored);

    @SuppressWarnings("unchecked")
    IHopMetadataSerializer<ExecutionInfoLocation> serializer = mock(IHopMetadataSerializer.class);
    when(serializer.loadAll()).thenAnswer(call -> new ArrayList<>(List.of(location)));
    MultiMetadataProvider provider = mock(MultiMetadataProvider.class);
    when(provider.getSerializer(ExecutionInfoLocation.class)).thenReturn(serializer);
    HopGui hopGui = mock(HopGui.class);
    when(hopGui.getMetadataProvider()).thenReturn(provider);
    when(hopGui.getVariables()).thenReturn(new Variables());
    when(hopGui.getLog()).thenReturn(new LogChannel("test"));
    when(hopGui.getShell()).thenReturn(shell);
    when(hopGui.getDisplay()).thenReturn(display);
    when(hopGui.isActivePerspective(any())).thenReturn(true);

    field("tree").set(perspective, tree);
    field("hopGui").set(perspective, hopGui);
    field("locationMap").set(perspective, new HashMap<>());
  }

  @AfterEach
  void closePerspective() throws Exception {
    if (shell != null && !shell.isDisposed()) {
      shell.dispose();
    }
    field("instance").set(null, previousInstance);
  }

  @Test
  void loadMoreAddsAPageUntilEverythingIsListed() {
    perspective.refresh();
    assertEquals(101, location().getItemCount());

    loadMore();
    assertEquals(201, location().getItemCount());
    // It continues at the first execution that was added
    assertEquals(1, tree.getSelectionCount());
    assertSame(location().getItem(100), tree.getSelection()[0]);

    // A refresh keeps the executions that were loaded
    perspective.refresh();
    assertEquals(201, location().getItemCount());

    loadMore();
    assertEquals(STORED, location().getItemCount());
    assertTrue(location().getItem(STORED - 1).getData() instanceof Execution);
  }

  private TreeItem location() {
    return tree.getItem(0);
  }

  private void loadMore() {
    TreeItem last = location().getItem(location().getItemCount() - 1);
    assertEquals(true, last.getData(ExecutionPerspective.LOAD_MORE));
    tree.setSelection(last);
    // What a double click on a row does
    perspective.onNewViewer();
  }

  private static ExecutionListing newest(int limit) {
    List<ListedExecution> listed =
        IntStream.range(0, Math.min(limit, STORED))
            .mapToObj(ExecutionPerspectiveLoadMoreUiTest::listed)
            .toList();
    return new ExecutionListing(listed, limit < STORED);
  }

  private static ListedExecution listed(int number) {
    Execution execution = new Execution();
    execution.setId("run-" + number);
    execution.setName("run-" + number);
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setExecutionStartDate(new Date());
    ExecutionState state = new ExecutionState();
    state.setId(execution.getId());
    state.setStatusDescription("Finished");
    state.setExecutionEndDate(new Date());
    return new ListedExecution(execution, state);
  }

  private static Field field(String name) throws Exception {
    Field field = ExecutionPerspective.class.getDeclaredField(name);
    field.setAccessible(true);
    return field;
  }
}
