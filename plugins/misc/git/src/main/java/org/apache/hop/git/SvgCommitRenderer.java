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

import java.awt.Dimension;
import java.util.Locale;
import lombok.Getter;
import lombok.Setter;
import org.apache.batik.anim.dom.SVGDOMImplementation;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.widget.svg.SvgImageFacade;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.revplot.AbstractPlotRenderer;
import org.eclipse.jgit.revplot.PlotCommit;
import org.eclipse.swt.SWT;
import org.eclipse.swt.graphics.Color;
import org.eclipse.swt.graphics.Font;
import org.eclipse.swt.graphics.FontData;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.graphics.Point;
import org.eclipse.swt.graphics.RGB;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

/**
 * Draws a row of the commit graph as an SVG image. Hop Web needs this because RAP tables do not
 * send {@code SWT.PaintItem}, so {@link SwtCommitRenderer} never gets a chance to paint there. The
 * shapes and offsets follow {@link SwtCommitRenderer} one for one, so the two look alike.
 */
public class SvgCommitRenderer extends AbstractPlotRenderer<SwtCommitList.Lane, Color> {
  private static final int MAX_LABEL_LENGTH = 18;
  private static final String ELLIPSIS = "…";
  private static final String SVG_NS = SVGDOMImplementation.SVG_NAMESPACE_URI;

  /** Measures label text; created on the table, so it carries the fonts the table uses. */
  private final GC measureGc;

  private final Font font;
  private final Font boldFont;
  private final Color backgroundColor;
  @Getter @Setter private String currentBranch;
  @Getter @Setter private boolean filtered;

  private Document document;
  private Element root;
  private Color currentColor;
  private boolean isHead;

  /**
   * @param measureGc a GC on the history table, used only to measure label text
   * @param font the table font
   * @param backgroundColor the table background, used to hollow out the HEAD dot
   */
  public SvgCommitRenderer(GC measureGc, Font font, Color backgroundColor) {
    this.measureGc = measureGc;
    this.font = font;
    this.boldFont = GuiResource.getInstance().getFontBold();
    this.backgroundColor = backgroundColor;
  }

  /**
   * @return the graph cell of one commit, or null when this platform cannot serve vector images
   */
  Image createCommitImage(PlotCommit<SwtCommitList.Lane> commit, int width, int height) {
    startDocument(width, height);
    isHead = false;
    for (int i = 0; i < commit.getRefCount(); i++) {
      if (commit.getRef(i).getName().equals(Constants.HEAD)) {
        isHead = true;
        break;
      }
    }
    currentColor = null;
    paintCommit(commit, height);
    return finishDocument(width, height);
  }

  /**
   * @return the graph cell of the uncommitted changes row, or null when this platform cannot serve
   *     vector images
   */
  Image createWorkingDirectoryImage(int width, int height) {
    startDocument(width, height);
    int size = 16;
    currentColor = GuiResource.getInstance().getColorGray();
    drawBoundaryDot(0, (height - size) / 2 + 1, size, size);
    return finishDocument(width, height);
  }

  private void startDocument(int width, int height) {
    document = SVGDOMImplementation.getDOMImplementation().createDocument(SVG_NS, "svg", null);
    root = document.getDocumentElement();
    root.setAttribute("width", String.valueOf(width));
    root.setAttribute("height", String.valueOf(height));
    root.setAttribute("viewBox", "0 0 " + width + " " + height);
  }

  private Image finishDocument(int width, int height) {
    Image image =
        SvgImageFacade.createImage(
            measureGc.getDevice(), document, new Dimension(width, height), width, height);
    document = null;
    root = null;
    return image;
  }

  @Override
  protected void drawLine(Color color, int x1, int y1, int x2, int y2, int width) {
    currentColor = color;
    Element line = element("line");
    line.setAttribute("x1", String.valueOf(x1));
    line.setAttribute("y1", String.valueOf(y1));
    line.setAttribute("x2", String.valueOf(x2));
    line.setAttribute("y2", String.valueOf(y2));
    line.setAttribute("stroke", css(color));
    line.setAttribute("stroke-width", String.valueOf(width));
    if (filtered) {
      line.setAttribute("stroke-dasharray", "6 3");
    }
  }

  @Override
  protected void drawCommitDot(int x, int y, int w, int h) {
    // Like the GC version, the dot takes the colour of the last line drawn: the commit's own lane.
    Color color = currentColor != null ? currentColor : GuiResource.getInstance().getColorGray();
    if (isHead) {
      ellipse(x - 2, y - 3, w + 6, h + 6, color);
      ellipse(x + 1, y, w, h, backgroundColor);
    } else {
      ellipse(x + 1, y, w, h, color);
    }
  }

  @Override
  protected void drawBoundaryDot(int x, int y, int w, int h) {
    Color color = currentColor != null ? currentColor : GuiResource.getInstance().getColorGray();
    Element ring = ellipse(x + 1, y + 1, w, h, null);
    ring.setAttribute("fill", "none");
    ring.setAttribute("stroke", css(color));
    ring.setAttribute("stroke-width", "2");
    ring.setAttribute("stroke-dasharray", "2 2");
    ellipse(x + 4, y + 4, 10, 10, color);
  }

  @Override
  protected int drawLabel(int x, int y, Ref ref) {
    // Ignore symbolic label like HEAD
    if (ref.isSymbolic()) {
      return 0;
    }

    String name = ref.getName();
    boolean isTag = false;

    if (name.startsWith(Constants.R_HEADS)) {
      name = name.substring(Constants.R_HEADS.length());
    } else if (name.startsWith(Constants.R_REMOTES)) {
      name = name.substring(Constants.R_REMOTES.length());
    } else if (name.startsWith(Constants.R_TAGS)) {
      isTag = true;
      name = name.substring(Constants.R_TAGS.length());
    } else if (name.startsWith(Constants.R_REFS)) {
      name = name.substring(Constants.R_REFS.length());
    }

    if (name.length() > MAX_LABEL_LENGTH) {
      name = name.substring(0, MAX_LABEL_LENGTH) + ELLIPSIS;
    }

    Font labelFont = name.equals(currentBranch) ? boldFont : font;
    measureGc.setFont(labelFont);
    Point textExtent = measureGc.textExtent(name);
    int w = textExtent.x + 3;

    Color color = currentColor != null ? currentColor : GuiResource.getInstance().getColorGray();
    Element box = element("rect");
    box.setAttribute("x", String.valueOf(x));
    box.setAttribute("y", "2");
    box.setAttribute("width", String.valueOf(w));
    box.setAttribute("height", String.valueOf(textExtent.y - 2));
    box.setAttribute("rx", "3");
    box.setAttribute("ry", "3");
    if (isTag) {
      box.setAttribute("fill", css(color));
    } else {
      box.setAttribute("fill", "none");
      box.setAttribute("stroke", css(color));
      box.setAttribute("stroke-width", "1");
    }

    Element text = element("text");
    text.setAttribute("x", String.valueOf(x + 2));
    text.setAttribute("y", "0");
    text.setAttribute("dominant-baseline", "text-before-edge");
    text.setAttribute("fill", css(isTag ? GuiResource.getInstance().getColorWhite() : color));
    applyFont(text, labelFont);
    text.setTextContent(name);

    return w + 4;
  }

  @Override
  protected Color laneColor(SwtCommitList.Lane lane) {
    return lane.getColor();
  }

  @Override
  protected void drawText(String text, int x, int y) {
    // The message has its own column.
  }

  private Element element(String name) {
    Element element = document.createElementNS(SVG_NS, name);
    root.appendChild(element);
    return element;
  }

  private Element ellipse(int x, int y, int w, int h, Color fill) {
    Element ellipse = element("ellipse");
    ellipse.setAttribute("cx", plain(x + w / 2.0));
    ellipse.setAttribute("cy", plain(y + h / 2.0));
    ellipse.setAttribute("rx", plain(w / 2.0));
    ellipse.setAttribute("ry", plain(h / 2.0));
    if (fill != null) {
      ellipse.setAttribute("fill", css(fill));
    }
    return ellipse;
  }

  private static void applyFont(Element text, Font font) {
    FontData[] fontData = font.getFontData();
    if (fontData.length == 0) {
      return;
    }
    FontData data = fontData[0];
    text.setAttribute("font-family", data.getName());
    text.setAttribute("font-size", data.getHeight() + "px");
    if ((data.getStyle() & SWT.BOLD) != 0) {
      text.setAttribute("font-weight", "bold");
    }
    if ((data.getStyle() & SWT.ITALIC) != 0) {
      text.setAttribute("font-style", "italic");
    }
  }

  private static String css(Color color) {
    RGB rgb = color.getRGB();
    return String.format(Locale.ROOT, "#%02x%02x%02x", rgb.red, rgb.green, rgb.blue);
  }

  private static String plain(double value) {
    return value == Math.rint(value)
        ? String.valueOf((long) value)
        : String.format(Locale.ROOT, "%.1f", value);
  }
}
