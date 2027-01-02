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

import static org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph.ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING;
import static org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph.ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING;
import static org.apache.hop.ui.hopgui.file.pipeline.HopGuiPipelineGraph.ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.hop.core.gui.Point;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.InlineChainingPolicy;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.hopgui.delegates.HopGuiUndoDelegate;
import org.apache.hop.ui.hopgui.file.pipeline.context.HopGuiPipelineTransformContext;
import org.junit.jupiter.api.Test;

class HopGuiPipelineTransformChainingTest {

  @Test
  void sourceActionsAreHiddenUnlessItConsumesAnUpstreamHop() {
    final var graph = mock(HopGuiPipelineGraph.class, CALLS_REAL_METHODS);
    final var pipeline = mock(PipelineMeta.class);
    final var plugin = mock(ITransformMeta.class);
    when(plugin.canStartWithoutInput()).thenReturn(true);
    when(plugin.consumesMainInput()).thenReturn(true);
    final var transform = new TransformMeta("id", "Source", plugin);
    final var context =
        new HopGuiPipelineTransformContext(pipeline, transform, graph, new Point(0, 0));

    transform.setInlineChainingPolicy(InlineChainingPolicy.NEVER);
    assertFalse(
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING, context));
    assertFalse(
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING, context));
    transform.setInlineChainingPolicy(InlineChainingPolicy.ALWAYS);
    assertFalse(
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING, context));

    when(pipeline.findPreviousMainTransforms(transform)).thenReturn(List.of(new TransformMeta()));
    assertAvailablePolicies(graph, context, InlineChainingPolicy.ALWAYS);
  }

  @Test
  void changesIncomingChainingPoliciesAndRecordsUndo() {
    final var graph = mock(HopGuiPipelineGraph.class, CALLS_REAL_METHODS);
    final var undo = mock(HopGuiUndoDelegate.class);
    graph.setUndoDelegate(undo);
    doNothing().when(graph).redraw();
    doNothing().when(graph).updateGui();
    final var pipeline = mock(PipelineMeta.class);
    final var transform = new TransformMeta("Transform", null);
    transform.setChanged(false);
    when(pipeline.indexOfTransform(transform)).thenReturn(2);
    final var context =
        new HopGuiPipelineTransformContext(pipeline, transform, graph, new Point(0, 0));

    assertAvailablePolicies(graph, context, InlineChainingPolicy.AUTO);

    graph.allowUpstreamChaining(context);
    assertTrue(transform.hasChanged());
    verify(pipeline).setChanged();
    assertAvailablePolicies(graph, context, InlineChainingPolicy.ALWAYS);
    verifyUndo(undo, pipeline, InlineChainingPolicy.AUTO, InlineChainingPolicy.ALWAYS);

    graph.blockUpstreamChaining(context);
    assertAvailablePolicies(graph, context, InlineChainingPolicy.NEVER);
    verifyUndo(undo, pipeline, InlineChainingPolicy.ALWAYS, InlineChainingPolicy.NEVER);

    graph.autoUpstreamChaining(context);
    assertAvailablePolicies(graph, context, InlineChainingPolicy.AUTO);
    verifyUndo(undo, pipeline, InlineChainingPolicy.NEVER, InlineChainingPolicy.AUTO);
  }

  private static void assertAvailablePolicies(
      final HopGuiPipelineGraph graph,
      final HopGuiPipelineTransformContext context,
      final InlineChainingPolicy current) {
    assertEquals(current, context.getTransformMeta().getInlineChainingPolicy());
    assertEquals(
        current != InlineChainingPolicy.AUTO,
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_AUTO_UPSTREAM_CHAINING, context));
    assertEquals(
        current != InlineChainingPolicy.ALWAYS,
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_ALLOW_UPSTREAM_CHAINING, context));
    assertEquals(
        current != InlineChainingPolicy.NEVER,
        graph.filterTransformActions(
            ACTION_ID_PIPELINE_GRAPH_TRANSFORM_BLOCK_UPSTREAM_CHAINING, context));
  }

  private static void verifyUndo(
      final HopGuiUndoDelegate undo,
      final PipelineMeta pipeline,
      final InlineChainingPolicy previous,
      final InlineChainingPolicy current) {
    verify(undo)
        .addUndoChange(
            eq(pipeline),
            argThat(before -> ((TransformMeta) before[0]).getInlineChainingPolicy() == previous),
            argThat(after -> ((TransformMeta) after[0]).getInlineChainingPolicy() == current),
            eq(new int[] {2}));
  }
}
