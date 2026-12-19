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

package org.apache.hop.ai.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.awt.GraphicsEnvironment;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.IUndo;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.delegates.HopGuiUndoDelegate;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.shared.HopGuiGraphSnapshotUndo;
import org.apache.hop.ui.hopgui.file.shared.ISnapshotUndoSupport;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * A batch the editors apply is undone in one step by Hop GUI's snapshot undo, through the listener
 * the Advisor gives them and Hop GUI's undo delegate. Snapshot undo reads its size from PropsUi,
 * which needs a display.
 */
@Tag("uitest")
class AiProposalUndoUiTest {

  @BeforeAll
  static void initHop() throws Exception {
    assumeFalse(GraphicsEnvironment.isHeadless(), "No display available; skipping SWT test.");
    HopEnvironment.init();
  }

  /** Hop GUI with a graph of this pipeline or workflow open, using snapshot undo. */
  private static HopGui hopGui(HopGuiGraphSnapshotUndo<?>[] undo, Object meta) {
    HopGui hopGui = mock(HopGui.class);
    when(hopGui.getMetadataProvider())
        .thenReturn(new MultiMetadataProvider(new Variables(), new MemoryMetadataProvider()));
    hopGui.undoDelegate = new HopGuiUndoDelegate(hopGui);
    IHopFileTypeHandler graph =
        mock(IHopFileTypeHandler.class, withSettings().extraInterfaces(ISnapshotUndoSupport.class));
    ISnapshotUndoSupport support = (ISnapshotUndoSupport) graph;
    when(support.isUndoMeta(any(IUndo.class))).thenAnswer(call -> call.getArgument(0) == meta);
    doAnswer(
            call -> {
              undo[0].recordAfterChange(call.getArgument(0));
              return null;
            })
        .when(support)
        .recordAfterChange(anyBoolean());
    when(graph.getSubject()).thenReturn(meta);
    when(hopGui.getActiveFileTypeHandler()).thenReturn(graph);
    return hopGui;
  }

  private static PipelineMeta pipeline() {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta input = new TransformMeta("Dummy", "Input", new DummyMeta());
    input.setLocation(100, 100);
    pipelineMeta.addTransform(input);
    TransformMeta output = new TransformMeta("Dummy", "Output", new DummyMeta());
    output.setLocation(400, 100);
    pipelineMeta.addTransform(output);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(input, output));
    return pipelineMeta;
  }

  private static HopGuiGraphSnapshotUndo<PipelineMeta> snapshotUndo(
      HopGui hopGui, PipelineMeta pipelineMeta, HopGuiGraphSnapshotUndo<?>[] holder) {
    HopGuiGraphSnapshotUndo<PipelineMeta> undo =
        new HopGuiGraphSnapshotUndo<>(
            hopGui,
            PipelineMeta.class,
            PipelineMeta.XML_TAG,
            (target, node, provider, filename) ->
                target.restoreContentFromXml(node, filename, provider),
            () -> pipelineMeta,
            () -> null,
            null);
    undo.initialize();
    holder[0] = undo;
    return undo;
  }

  @Test
  void oneUndoTakesAPipelineBatchBack() throws Exception {
    PipelineMeta pipelineMeta = pipeline();
    HopGuiGraphSnapshotUndo<?>[] holder = new HopGuiGraphSnapshotUndo<?>[1];
    HopGui hopGui = hopGui(holder, pipelineMeta);
    HopGuiGraphSnapshotUndo<PipelineMeta> undo = snapshotUndo(hopGui, pipelineMeta, holder);

    PipelineEditor.apply(
        pipelineMeta,
        List.of(
            new PipelineEdit.AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
            new PipelineEdit.AddHop("Check", "Output", true),
            new PipelineEdit.RenameTransform("Input", "Read")),
        null,
        AiProposalUndo.listener(hopGui, pipelineMeta));
    assertEquals(3, pipelineMeta.nrTransforms());
    assertEquals(2, pipelineMeta.nrPipelineHops());

    undo.undo();

    assertEquals(2, pipelineMeta.nrTransforms());
    assertNull(pipelineMeta.findTransform("Check"));
    assertNotNull(pipelineMeta.findTransform("Input"));
    assertEquals(1, pipelineMeta.nrPipelineHops());
    assertFalse(undo.canUndo(), "the whole batch is one undo step");

    undo.redo();

    assertNotNull(pipelineMeta.findTransform("Check"));
    assertNotNull(pipelineMeta.findTransform("Read"));
    assertEquals(2, pipelineMeta.nrPipelineHops());
  }

  @Test
  void aFailedPipelineBatchLeavesNoUndoStep() throws Exception {
    PipelineMeta pipelineMeta = pipeline();
    HopGuiGraphSnapshotUndo<?>[] holder = new HopGuiGraphSnapshotUndo<?>[1];
    HopGui hopGui = hopGui(holder, pipelineMeta);
    HopGuiGraphSnapshotUndo<PipelineMeta> undo = snapshotUndo(hopGui, pipelineMeta, holder);

    assertThrows(
        HopException.class,
        () ->
            PipelineEditor.apply(
                pipelineMeta,
                List.of(
                    new PipelineEdit.AddTransform("Check", "Dummy", 250, 100, null, Map.of()),
                    new PipelineEdit.AddHop("Check", "Missing", true)),
                null,
                AiProposalUndo.listener(hopGui, pipelineMeta)));

    assertNull(pipelineMeta.findTransform("Check"));
    assertFalse(undo.canUndo());

    // The next change is undone back to the pipeline as it was before the failed batch.
    PipelineEditor.apply(
        pipelineMeta,
        List.of(new PipelineEdit.AddTransform("Later", "Dummy", 250, 200, null, Map.of())),
        null,
        AiProposalUndo.listener(hopGui, pipelineMeta));
    undo.undo();
    assertEquals(2, pipelineMeta.nrTransforms());
    assertFalse(undo.canUndo());
  }

  @Test
  void oneUndoTakesAWorkflowBatchBack() throws Exception {
    WorkflowMeta workflowMeta = new WorkflowMeta();
    WorkflowEditor.apply(
        workflowMeta,
        List.of(new WorkflowEdit.AddAction("Begin", "DUMMY", 100, 100, Map.of())),
        null,
        null);
    HopGuiGraphSnapshotUndo<?>[] holder = new HopGuiGraphSnapshotUndo<?>[1];
    HopGui hopGui = hopGui(holder, workflowMeta);
    HopGuiGraphSnapshotUndo<WorkflowMeta> undo =
        new HopGuiGraphSnapshotUndo<>(
            hopGui,
            WorkflowMeta.class,
            WorkflowMeta.XML_TAG,
            (target, node, provider, filename) ->
                target.restoreContentFromXml(node, filename, provider),
            () -> workflowMeta,
            () -> null,
            null);
    undo.initialize();
    holder[0] = undo;

    WorkflowEditor.apply(
        workflowMeta,
        List.of(
            new WorkflowEdit.AddAction("Check", "DUMMY", 250, 100, Map.of()),
            new WorkflowEdit.AddHop("Begin", "Check", true, false, true)),
        null,
        null,
        AiProposalUndo.listener(hopGui, workflowMeta));
    assertEquals(2, workflowMeta.nrActions());
    assertEquals(1, workflowMeta.nrWorkflowHops());

    undo.undo();

    assertEquals(1, workflowMeta.nrActions());
    assertNull(workflowMeta.findAction("Check"));
    assertEquals(0, workflowMeta.nrWorkflowHops());
    assertFalse(undo.canUndo(), "the whole batch is one undo step");
    assertTrue(undo.canRedo());
  }
}
