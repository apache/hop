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

package org.apache.hop.diagram.exporter;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.diagram.DiagramExportOptions;
import org.apache.hop.core.diagram.DiagramLayoutAlgorithm;
import org.apache.hop.core.diagram.DiagramLayoutPolicy;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.gui.SvgExportCanvas;
import org.apache.hop.core.gui.SvgGc;
import org.apache.hop.core.svg.HopSvgGraphics2D;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.PipelineSvgPainter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.WorkflowSvgPainter;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.actions.dummy.ActionDummy;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class DiagramExportDescriptionsTest {

  private static final String DESCRIPTION =
      "Matches incoming applications with the existing tickets of the previous week";

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void pipelineSvgShowsDescriptionsOnlyWhenAsked() throws Exception {
    PipelineMeta pipeline = pipeline();
    PipelineSvgDiagramExporter exporter = new PipelineSvgDiagramExporter();

    String without = exporter.export(pipeline, options(false), null).getContent();
    String with = exporter.export(pipeline, options(true), null).getContent();

    assertFalse(without.contains("Matches incoming"), without);
    assertTrue(with.contains("Matches incoming"), with);
    // The canvas grows to hold the text below the lowest transform
    assertTrue(height(with) > height(without), height(with) + " <= " + height(without));
  }

  @Test
  void workflowSvgShowsDescriptionsOnlyWhenAsked() throws Exception {
    WorkflowMeta workflow = workflow();
    WorkflowSvgDiagramExporter exporter = new WorkflowSvgDiagramExporter();

    String without = exporter.export(workflow, options(false), null).getContent();
    String with = exporter.export(workflow, options(true), null).getContent();

    assertFalse(without.contains("Matches incoming"), without);
    assertTrue(with.contains("Matches incoming"), with);
    assertTrue(height(with) > height(without), height(with) + " <= " + height(without));
  }

  @Test
  void layoutLeavesRoomForDescriptions() throws Exception {
    for (DiagramLayoutAlgorithm algorithm : DiagramLayoutAlgorithm.values()) {
      DiagramExportOptions options = options(true);
      options.setLayoutPolicy(DiagramLayoutPolicy.ALWAYS);
      options.setLayoutAlgorithm(algorithm);

      PipelineMeta pipeline = DiagramExportPreparation.prepare(pipeline(), options);
      WorkflowMeta workflow = DiagramExportPreparation.prepare(workflow(), options);

      HopSvgGraphics2D graphics = HopSvgGraphics2D.newDocument();
      try {
        SvgGc gc = new SvgGc(graphics, new Point(1, 1), SvgExportCanvas.ICON_SIZE, 0, 0);
        List<SvgExportCanvas.Bounds> transforms = new ArrayList<>();
        for (TransformMeta transform : pipeline.getTransforms()) {
          SvgExportCanvas.Bounds bounds = new SvgExportCanvas.Bounds();
          PipelineSvgPainter.includeTransformBounds(bounds, gc, transform, true);
          transforms.add(bounds);
        }
        assertNoOverlap(algorithm, transforms);

        List<SvgExportCanvas.Bounds> actions = new ArrayList<>();
        for (ActionMeta action : workflow.getActions()) {
          SvgExportCanvas.Bounds bounds = new SvgExportCanvas.Bounds();
          WorkflowSvgPainter.includeActionBounds(bounds, gc, action, true);
          actions.add(bounds);
        }
        assertNoOverlap(algorithm, actions);
      } finally {
        graphics.dispose();
      }
    }
  }

  /** Short names with long descriptions: the description is the widest part of each node. */
  private static PipelineMeta pipeline() {
    PipelineMeta pipeline = new PipelineMeta();
    pipeline.setName("descriptions");
    TransformMeta previous = null;
    for (int i = 0; i < 3; i++) {
      TransformMeta transform = new TransformMeta("Dummy", "T" + i, new DummyMeta());
      transform.setDescription(DESCRIPTION);
      transform.setLocation(100 + i * 64, 100);
      pipeline.addTransform(transform);
      if (previous != null) {
        pipeline.addPipelineHop(new PipelineHopMeta(previous, transform));
      }
      previous = transform;
    }
    return pipeline;
  }

  private static WorkflowMeta workflow() {
    WorkflowMeta workflow = new WorkflowMeta();
    workflow.setName("descriptions");
    ActionMeta previous = null;
    for (int i = 0; i < 3; i++) {
      ActionMeta action = new ActionMeta(new ActionDummy());
      action.setName("A" + i);
      action.setDescription(DESCRIPTION);
      action.setLocation(100 + i * 64, 100);
      workflow.addAction(action);
      if (previous != null) {
        workflow.addWorkflowHop(new WorkflowHopMeta(previous, action));
      }
      previous = action;
    }
    return workflow;
  }

  private static DiagramExportOptions options(boolean includeDescriptions) {
    DiagramExportOptions options = new DiagramExportOptions();
    options.setIncludeDescriptions(includeDescriptions);
    return options;
  }

  private static int height(String svg) {
    Matcher matcher = Pattern.compile("<svg[^>]*\\sheight=\"(\\d+)").matcher(svg);
    assertTrue(matcher.find(), svg);
    return Integer.parseInt(matcher.group(1));
  }

  private static void assertNoOverlap(
      DiagramLayoutAlgorithm algorithm, List<SvgExportCanvas.Bounds> bounds) {
    for (int i = 0; i < bounds.size(); i++) {
      for (int j = i + 1; j < bounds.size(); j++) {
        SvgExportCanvas.Bounds a = bounds.get(i);
        SvgExportCanvas.Bounds b = bounds.get(j);
        boolean overlap =
            a.getMinX() < b.getMaxX()
                && b.getMinX() < a.getMaxX()
                && a.getMinY() < b.getMaxY()
                && b.getMinY() < a.getMaxY();
        assertFalse(overlap, algorithm + ": nodes " + i + " and " + j + " overlap");
      }
    }
  }
}
