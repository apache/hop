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

package org.apache.hop.workflow;

import java.awt.Dimension;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.NotePadMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.DPoint;
import org.apache.hop.core.gui.IGc;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.gui.SvgExportCanvas;
import org.apache.hop.core.gui.SvgGc;
import org.apache.hop.core.svg.HopSvgGraphics2D;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.workflow.action.ActionMeta;

public class WorkflowSvgPainter {

  public static String generateWorkflowSvg(
      WorkflowMeta workflowMeta, float magnification, IVariables variables) throws HopException {
    return generateWorkflowSvg(workflowMeta, magnification, variables, false);
  }

  /**
   * @param showingDescriptions draw the description of each action below its name, as the canvas
   *     does when descriptions are shown
   */
  public static String generateWorkflowSvg(
      WorkflowMeta workflowMeta,
      float magnification,
      IVariables variables,
      boolean showingDescriptions)
      throws HopException {
    try {
      float mag = magnification > 0f ? magnification : 1f;
      int margin = SvgExportCanvas.MARGIN;

      HopSvgGraphics2D graphics2D = HopSvgGraphics2D.newDocument();
      Point area = new Point(1, 1);
      SvgGc gc = new SvgGc(graphics2D, area, SvgExportCanvas.ICON_SIZE, 0, 0);
      WorkflowPainter workflowPainter = createPainter(workflowMeta, gc, area, variables);
      workflowPainter.setMagnification(mag);
      workflowPainter.setShowingDescriptions(showingDescriptions);

      SvgExportCanvas.Bounds bounds = new SvgExportCanvas.Bounds();
      for (ActionMeta action : workflowMeta.getActions()) {
        includeActionBounds(bounds, gc, action, showingDescriptions);
      }
      for (NotePadMeta note : workflowMeta.getNotes()) {
        SvgExportCanvas.includeNote(
            bounds, note.getLocation(), workflowPainter.getNoteDrawnSize(note));
      }

      Point canvas = SvgExportCanvas.canvasSize(bounds, mag, margin);
      area.x = canvas.x;
      area.y = canvas.y;
      graphics2D.setSVGCanvasSize(new Dimension(canvas.x, canvas.y));
      workflowPainter.setOffset(SvgExportCanvas.offsetFor(bounds, mag, margin));
      workflowPainter.drawWorkflow();

      return graphics2D.toXml();
    } catch (Exception e) {
      throw new HopException("Unable to generate SVG for workflow " + workflowMeta.getName(), e);
    }
  }

  /** Includes the painted action footprint, with its description when that is drawn. */
  public static void includeActionBounds(
      final SvgExportCanvas.Bounds bounds,
      final IGc gc,
      final ActionMeta action,
      final boolean showingDescriptions) {
    SvgExportCanvas.includeNode(
        bounds,
        gc,
        action.getLocation(),
        action.getName(),
        action.getDescription(),
        showingDescriptions,
        SvgExportCanvas.ICON_SIZE);
  }

  /** Measures notes with the same fonts, wrapping, and image context used by SVG rendering. */
  public static List<Point> getNoteDrawnSizes(
      final WorkflowMeta workflowMeta, final SvgGc gc, final IVariables variables) {
    final var painter = createPainter(workflowMeta, gc, new Point(1, 1), variables);
    return workflowMeta.getNotes().stream().map(painter::getNoteDrawnSize).toList();
  }

  private static WorkflowPainter createPainter(
      final WorkflowMeta workflowMeta,
      final SvgGc gc,
      final Point area,
      final IVariables variables) {
    return new WorkflowPainter(
        gc,
        variables,
        workflowMeta,
        area,
        new DPoint(0, 0),
        null,
        null,
        new ArrayList<>(),
        SvgExportCanvas.ICON_SIZE,
        1,
        0,
        "Arial",
        10,
        1.0d,
        false,
        null) {
      @Override
      protected void drawNote(final NotePadMeta note) {
        // GUI painting caches resize measurements on notes; export must be read-only.
        super.drawNote(note.clone());
      }
    };
  }
}
