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

package org.apache.hop.core.gui;

import java.awt.AlphaComposite;
import java.awt.BasicStroke;
import java.awt.Color;
import java.awt.Dimension;
import java.awt.Font;
import java.awt.FontMetrics;
import java.awt.GraphicsEnvironment;
import java.awt.Polygon;
import java.awt.RenderingHints;
import java.awt.Stroke;
import java.awt.geom.AffineTransform;
import java.awt.geom.CubicCurve2D;
import java.awt.geom.Rectangle2D;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.svg.HopSvgGraphics2D;
import org.apache.hop.core.svg.SvgCache;
import org.apache.hop.core.svg.SvgCacheEntry;
import org.apache.hop.core.svg.SvgDarkModeContrast;
import org.apache.hop.core.svg.SvgFile;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.w3c.dom.svg.SVGDocument;

public class SvgGc implements IGc {
  /**
   * The family the canvas text is measured with: the first of {@link
   * HopSvgGraphics2D#SANS_SERIF_FAMILIES} this JVM has, so that the browser, which is asked for the
   * same families in the same order, lays the text out the way it was measured. Falls back to the
   * logical SansSerif font, which Batik writes as the generic "sans-serif".
   */
  private static volatile String graphFontFamily;

  private static SvgFile imageLocked;
  private static SvgFile imageFailure;
  private static SvgFile imageSuccess;
  private static SvgFile imageEdit;
  private static SvgFile imageContextMenu;
  private static SvgFile imageTrue;
  private static SvgFile imageTrueDisabled;
  private static SvgFile imageFalse;
  private static SvgFile imageFalseDisabled;
  private static SvgFile imageError;
  private static SvgFile imageErrorDisabled;
  private static SvgFile imageInfo;
  private static SvgFile imageInfoDisabled;
  private static SvgFile imageTarget;
  private static SvgFile imageTargetDisabled;
  private static SvgFile imageInput;
  private static SvgFile imageOutput;
  private static SvgFile imageArrow;
  private static SvgFile imageCopyRows;
  private static SvgFile imageCopyRowsDisabled;
  private static SvgFile imageLoadBalance;
  private static SvgFile imageCheckpoint;
  private static SvgFile imageDatabase;
  private static SvgFile imageParallel;
  private static SvgFile imageParallelDisabled;
  private static SvgFile imageUnconditional;
  private static SvgFile imageUnconditionalDisabled;
  private static SvgFile imageBusy;
  private static SvgFile imageWaiting;
  private static SvgFile imageWarning;
  private static SvgFile imageMissing;
  private static SvgFile imageDeprecated;
  private static SvgFile imageInject;
  private static SvgFile imageData;
  private static SvgFile imageArrowDefault;
  private static SvgFile imageArrowTrue;
  private static SvgFile imageArrowFalse;
  private static SvgFile imageArrowError;
  private static SvgFile imageArrowDisabled;

  protected Color background;
  protected Color black;
  protected Color red;
  protected Color yellow;
  protected Color green;
  protected Color blue;
  protected Color magenta;
  protected Color purpule;
  protected Color indigo;
  protected Color gray;
  protected Color lightGray;
  protected Color darkGray;
  protected Color lightBlue;
  protected Color crystal;
  protected Color hopDefault;
  protected Color hopTrue;
  protected Color hopFalse;
  protected Color deprecated;
  protected Color white;

  private final HopSvgGraphics2D gc;

  private final int iconSize;
  private final int miniIconSize;

  private final Map<String, SvgFile> transformImages;
  private final Map<String, SvgFile> actionImages;

  private final Point area;

  private int alpha;

  private Font fontGraph;

  private Font fontGraphBold;

  private Font fontNote;

  private Font fontSmall;

  private Font fontTiny;

  private int lineWidth;
  private ELineStyle lineStyle;

  private final int yOffset;

  private final int xOffset;

  private final AffineTransform originalTransform;

  private final boolean darkMode;

  private final Map<String, String> contrastingColorStrings;

  private final Map<String, SVGDocument> darkModeSvgCache = new HashMap<>();

  public SvgGc(HopSvgGraphics2D gc, Point area, int iconSize, int xOffset, int yOffset)
      throws HopException {
    this(gc, area, iconSize, xOffset, yOffset, false, null);
  }

  public SvgGc(
      HopSvgGraphics2D gc, Point area, int iconSize, int xOffset, int yOffset, boolean darkMode)
      throws HopException {
    this(gc, area, iconSize, xOffset, yOffset, darkMode, null);
  }

  public SvgGc(
      HopSvgGraphics2D gc,
      Point area,
      int iconSize,
      int xOffset,
      int yOffset,
      boolean darkMode,
      Map<String, String> contrastingColorStrings)
      throws HopException {
    this.gc = gc;
    this.transformImages = getTransformImageFilenames();
    this.actionImages = getActionImageFilenames();
    this.iconSize = iconSize;
    this.miniIconSize = iconSize / 2;
    this.area = area;
    this.xOffset = xOffset;
    this.yOffset = yOffset;
    this.darkMode = darkMode;
    this.contrastingColorStrings = contrastingColorStrings;
    this.originalTransform = this.gc.getTransform();

    gc.setSVGCanvasSize(new Dimension(area.x, area.y));

    init(darkMode);
  }

  private Map<String, SvgFile> getTransformImageFilenames() throws HopPluginException {
    Map<String, SvgFile> map = new HashMap<>();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : registry.getPlugins(TransformPluginType.class)) {
      for (String id : plugin.getIds()) {
        map.put(id, new SvgFile(plugin.getImageFile(), registry.getClassLoader(plugin)));
      }
    }
    return map;
  }

  private Map<String, SvgFile> getActionImageFilenames() throws HopPluginException {
    Map<String, SvgFile> map = new HashMap<>();
    PluginRegistry registry = PluginRegistry.getInstance();

    for (IPlugin plugin : registry.getPlugins(ActionPluginType.class)) {
      for (String id : plugin.getIds()) {
        map.put(id, new SvgFile(plugin.getImageFile(), registry.getClassLoader(plugin)));
      }
    }
    return map;
  }

  private void init(boolean darkMode) {
    this.lineStyle = ELineStyle.SOLID;
    this.lineWidth = 1;
    this.alpha = 255;

    CanvasColorPalette palette = CanvasColorPalette.forDarkMode(darkMode);
    this.background = palette.getBackground();
    this.black = palette.getBlack();
    this.white = palette.getWhite();
    this.red = palette.getRed();
    this.yellow = palette.getYellow();
    this.green = palette.getGreen();
    this.blue = palette.getBlue();
    this.magenta = palette.getMagenta();
    this.purpule = palette.getPurple();
    this.indigo = palette.getIndigo();
    this.gray = palette.getGray();
    this.lightGray = palette.getLightGray();
    this.darkGray = palette.getDarkGray();
    this.lightBlue = palette.getLightBlue();
    this.crystal = palette.getCrystal();
    this.hopDefault = palette.getHopDefault();
    this.hopTrue = palette.getHopTrue();
    this.hopFalse = palette.getHopFalse();
    this.deprecated = palette.getDeprecated();

    imageLocked = new SvgFile("ui/images/lock.svg", this.getClass().getClassLoader());
    imageFailure = new SvgFile("ui/images/failure.svg", this.getClass().getClassLoader());
    imageSuccess = new SvgFile("ui/images/success.svg", this.getClass().getClassLoader());
    imageEdit = new SvgFile("ui/images/edit.svg", this.getClass().getClassLoader());
    imageContextMenu =
        new SvgFile("ui/images/settings.svg", this.getClass().getClassLoader()); // Used ?
    imageTrue = new SvgFile("ui/images/true.svg", this.getClass().getClassLoader());
    imageTrueDisabled =
        new SvgFile("ui/images/true-disabled.svg", this.getClass().getClassLoader());
    imageFalse = new SvgFile("ui/images/false.svg", this.getClass().getClassLoader());
    imageFalseDisabled =
        new SvgFile("ui/images/false-disabled.svg", this.getClass().getClassLoader());
    imageError = new SvgFile("ui/images/error.svg", this.getClass().getClassLoader());
    imageErrorDisabled =
        new SvgFile("ui/images/error-disabled.svg", this.getClass().getClassLoader());
    imageInfo = new SvgFile("ui/images/info.svg", this.getClass().getClassLoader());
    imageInfoDisabled =
        new SvgFile("ui/images/info-disabled.svg", this.getClass().getClassLoader());
    imageTarget = new SvgFile("ui/images/target.svg", this.getClass().getClassLoader());
    imageTargetDisabled =
        new SvgFile("ui/images/target-disabled.svg", this.getClass().getClassLoader());
    imageInput = new SvgFile("ui/images/input.svg", this.getClass().getClassLoader());
    imageOutput = new SvgFile("ui/images/output.svg", this.getClass().getClassLoader());
    imageArrow = new SvgFile("ui/images/arrow.svg", this.getClass().getClassLoader());
    imageCopyRows = new SvgFile("ui/images/copy-rows.svg", this.getClass().getClassLoader());
    imageCopyRowsDisabled =
        new SvgFile("ui/images/copy-rows-disabled.svg", this.getClass().getClassLoader());
    imageLoadBalance = new SvgFile("ui/images/scales.svg", this.getClass().getClassLoader());
    imageCheckpoint = new SvgFile("ui/images/checkpoint.svg", this.getClass().getClassLoader());
    imageDatabase = new SvgFile("ui/images/database.svg", this.getClass().getClassLoader());
    imageParallel = new SvgFile("ui/images/parallel-hop.svg", this.getClass().getClassLoader());
    imageParallelDisabled =
        new SvgFile("ui/images/parallel-hop-disabled.svg", this.getClass().getClassLoader());
    imageUnconditional =
        new SvgFile("ui/images/unconditional.svg", this.getClass().getClassLoader());
    imageUnconditionalDisabled =
        new SvgFile("ui/images/unconditional-disabled.svg", this.getClass().getClassLoader());
    imageBusy = new SvgFile("ui/images/busy.svg", this.getClass().getClassLoader());
    imageWaiting = new SvgFile("ui/images/waiting.svg", this.getClass().getClassLoader());
    imageWarning = new SvgFile("ui/images/warning.svg", this.getClass().getClassLoader());
    imageInject = new SvgFile("ui/images/inject.svg", this.getClass().getClassLoader());
    imageMissing = new SvgFile("ui/images/missing.svg", this.getClass().getClassLoader());
    imageDeprecated = new SvgFile("ui/images/deprecated.svg", this.getClass().getClassLoader());
    imageData = new SvgFile("ui/images/data.svg", this.getClass().getClassLoader());

    // Hop arrow
    //
    imageArrowDefault =
        new SvgFile("ui/images/hop-arrow-default.svg", this.getClass().getClassLoader());
    imageArrowFalse =
        new SvgFile("ui/images/hop-arrow-false.svg", this.getClass().getClassLoader());
    imageArrowTrue = new SvgFile("ui/images/hop-arrow-true.svg", this.getClass().getClassLoader());
    imageArrowError =
        new SvgFile("ui/images/hop-arrow-error.svg", this.getClass().getClassLoader());
    imageArrowDisabled =
        new SvgFile("ui/images/hop-arrow-disabled.svg", this.getClass().getClassLoader());

    String family = getGraphFontFamily();
    fontGraph = new Font(family, Font.PLAIN, 10);
    fontGraphBold = new Font(family, Font.BOLD, 10);
    fontNote = new Font(family, Font.PLAIN, 10);
    fontSmall = new Font(family, Font.PLAIN, 8);
    fontTiny = new Font(family, Font.PLAIN, 6);

    gc.setFont(fontGraph);

    gc.setColor(background);
    gc.fillRect(0, 0, area.x, area.y);
  }

  private static String getGraphFontFamily() {
    String family = graphFontFamily;
    if (family == null) {
      family = Font.SANS_SERIF;
      try {
        Set<String> available =
            new HashSet<>(
                Arrays.asList(
                    GraphicsEnvironment.getLocalGraphicsEnvironment()
                        .getAvailableFontFamilyNames()));
        for (String candidate : HopSvgGraphics2D.SANS_SERIF_FAMILIES) {
          if (available.contains(candidate)) {
            family = candidate;
            break;
          }
        }
      } catch (Throwable e) {
        // No font configuration on this system: the logical font will have to do.
      }
      graphFontFamily = family;
    }
    return family;
  }

  @Override
  public void dispose() {
    // Do nothing
  }

  @Override
  public void drawLine(int x, int y, int x2, int y2) {
    gc.drawLine(x + xOffset, y + yOffset, x2 + xOffset, y2 + yOffset);
  }

  @Override
  public void drawCubicCurve(
      double x1, double y1, double cx1, double cy1, double cx2, double cy2, double x2, double y2) {
    gc.draw(
        new CubicCurve2D.Double(
            x1 + xOffset,
            y1 + yOffset,
            cx1 + xOffset,
            cy1 + yOffset,
            cx2 + xOffset,
            cy2 + yOffset,
            x2 + xOffset,
            y2 + yOffset));
  }

  @Override
  public void drawPoint(int x, int y) {
    gc.drawLine(x + xOffset, y + yOffset, x + xOffset, y + yOffset);
  }

  @Override
  public void drawPolygon(int[] polygon) {
    gc.drawPolygon(getSwingPolygon(polygon));
  }

  private Polygon getSwingPolygon(int[] polygon) {
    int nPoints = polygon.length / 2;
    int[] xPoints = new int[polygon.length / 2];
    int[] yPoints = new int[polygon.length / 2];
    for (int i = 0; i < nPoints; i++) {
      xPoints[i] = polygon[2 * i] + xOffset;
      yPoints[i] = polygon[2 * i + 1] + yOffset;
    }

    return new Polygon(xPoints, yPoints, nPoints);
  }

  @Override
  public void drawPolyline(int[] polyline) {
    int nPoints = polyline.length / 2;
    int[] xPoints = new int[polyline.length / 2];
    int[] yPoints = new int[polyline.length / 2];
    for (int i = 0; i < nPoints; i++) {
      xPoints[i] = polyline[2 * i] + xOffset;
      yPoints[i] = polyline[2 * i + 1] + yOffset;
    }
    gc.drawPolyline(xPoints, yPoints, nPoints);
  }

  @Override
  public void drawRectangle(int x, int y, int width, int height) {
    gc.drawRect(x + xOffset, y + yOffset, width, height);
  }

  @Override
  public void drawRoundRectangle(
      int x, int y, int width, int height, int circleWidth, int circleHeight) {
    gc.drawRoundRect(x + xOffset, y + yOffset, width, height, circleWidth, circleHeight);
  }

  @Override
  public void drawText(String text, int x, int y) {

    int height = gc.getFontMetrics().getHeight();
    int descent = gc.getFontMetrics().getDescent();

    String[] lines = text.split("\n");
    for (String line : lines) {
      gc.drawString(line, x + xOffset, y + height + yOffset - descent);
      y += height;
    }
  }

  @Override
  public void drawText(String text, int x, int y, boolean transparent) {
    drawText(text, x, y);
  }

  @Override
  public void fillPolygon(int[] polygon) {
    switchForegroundBackgroundColors();
    gc.fillPolygon(getSwingPolygon(polygon));
    switchForegroundBackgroundColors();
  }

  @Override
  public void fillRectangle(int x, int y, int width, int height) {
    switchForegroundBackgroundColors();
    gc.fillRect(x + xOffset, y + yOffset, width, height);
    switchForegroundBackgroundColors();
  }

  /** Gradients are not supported: this fills with the background color. */
  @Override
  public void fillGradientRectangle(int x, int y, int width, int height, boolean vertical) {
    fillRectangle(x, y, width, height);
  }

  @Override
  public void fillRoundRectangle(
      int x, int y, int width, int height, int circleWidth, int circleHeight) {
    switchForegroundBackgroundColors();
    gc.fillRoundRect(x + xOffset, y + yOffset, width, height, circleWidth, circleHeight);
    switchForegroundBackgroundColors();
  }

  @Override
  public Point getDeviceBounds() {
    return area;
  }

  @Override
  public void setAlpha(int alpha) {
    this.alpha = alpha;
    AlphaComposite alphaComposite =
        AlphaComposite.getInstance(AlphaComposite.SRC_OVER, (float) alpha / 255);
    gc.setComposite(alphaComposite);
  }

  @Override
  public int getAlpha() {
    return alpha;
  }

  @Override
  public void setBackground(EColor color) {
    gc.setBackground(getColor(color));
  }

  private Color getColor(EColor color) {
    return switch (color) {
      case BACKGROUND -> background;
      case BLACK -> black;
      case WHITE -> white;
      case RED -> red;
      case YELLOW -> yellow;
      case GREEN -> green;
      case BLUE -> blue;
      case MAGENTA -> magenta;
      case PURPULE -> purpule;
      case INDIGO -> indigo;
      case GRAY -> gray;
      case LIGHTGRAY -> lightGray;
      case DARKGRAY -> darkGray;
      case LIGHTBLUE -> lightBlue;
      case CRYSTAL -> crystal;
      case HOP_DEFAULT -> hopDefault;
      case HOP_TRUE -> hopTrue;
      case HOP_FALSE -> hopFalse;
      case DEPRECATED -> deprecated;
      default -> null;
    };
  }

  @Override
  public void setFont(EFont font) {
    switch (font) {
      case GRAPH:
        gc.setFont(fontGraph);
        break;
      case GRAPH_BOLD:
        gc.setFont(fontGraphBold);
        break;
      case NOTE:
        gc.setFont(fontNote);
        break;
      case SMALL:
        gc.setFont(fontSmall);
        break;
      case TINY:
        gc.setFont(fontTiny);
        break;
      default:
        break;
    }
  }

  @Override
  public int getFontHeight() {
    Font current = gc.getFont();
    return current != null ? current.getSize() : -1;
  }

  @Override
  public void setForeground(EColor color) {
    gc.setColor(getColor(color));
  }

  @Override
  public void setLineStyle(ELineStyle lineStyle) {
    this.lineStyle = lineStyle;
    gc.setStroke(createStroke());
  }

  private Stroke createStroke() {
    float[] dash =
        switch (lineStyle) {
          case SOLID -> null;
          case DOT ->
              new float[] {
                5,
              };
          case DASHDOT ->
              new float[] {
                10, 5, 5, 5,
              };
          case PARALLEL ->
              new float[] {
                10, 5, 10, 5,
              };
          case DASH ->
              new float[] {
                6, 2,
              };
          default -> throw new HopRuntimeException("Unhandled line style!");
        };
    return new BasicStroke(lineWidth, BasicStroke.CAP_BUTT, BasicStroke.JOIN_MITER, 2, dash, 0);
  }

  @Override
  public void setLineWidth(int width) {
    this.lineWidth = width;
    gc.setStroke(createStroke());
  }

  @Override
  public void setTransform(float translationX, float translationY, float magnification) {
    // Match SwtGc: offset is applied via BasePainter#real2screen, not the graphics transform.
    AffineTransform transform = (AffineTransform) originalTransform.clone();
    transform.scale(magnification, magnification);
    gc.setTransform(transform);
  }

  @Override
  public float getMagnification() {
    return (float) gc.getTransform().getScaleX();
  }

  public AffineTransform getTransform() {
    return gc.getTransform();
  }

  @Override
  public Point textExtent(String text) {

    String[] lines = text.split(Const.CR);
    int maxWidth = 0;
    for (String line : lines) {
      // The canvas font has no glyphs for CJK text; measure such lines with a font that does.
      Font measuringFont = HopSvgGraphics2D.measuringFont(gc.getFont(), line);
      FontMetrics metrics =
          measuringFont == null ? gc.getFontMetrics() : gc.getFontMetrics(measuringFont);
      Rectangle2D bounds = metrics.getStringBounds(line, gc);
      if (bounds.getWidth() > maxWidth) {
        maxWidth = (int) bounds.getWidth();
      }
    }
    int height = gc.getFontMetrics().getHeight() * lines.length;

    return new Point(maxWidth, height);
  }

  @Override
  public void setAntialias(boolean antiAlias) {
    if (antiAlias) {
      RenderingHints hints =
          new RenderingHints(
              RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON);
      hints.add(
          new RenderingHints(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY));
      hints.add(
          new RenderingHints(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON));
      gc.setRenderingHints(hints);
    }
  }

  @Override
  public void setBackground(int r, int g, int b) {
    Color color = getColor(r, g, b);
    gc.setBackground(color);
  }

  @Override
  public void setForeground(int r, int g, int b) {
    Color color = getColor(r, g, b);
    gc.setColor(color);
  }

  private Color getColor(int r, int g, int b) {
    return new Color(r, g, b);
  }

  @Override
  public void setFont(String fontName, int fontSize, boolean fontBold, boolean fontItalic) {
    int style = Font.PLAIN;
    if (fontBold) {
      style = Font.BOLD;
    }
    if (fontItalic) {
      style = style | Font.ITALIC;
    }

    Font font = new Font(fontName, style, fontSize);
    gc.setFont(font);
  }

  public Object getImage() {
    return null;
  }

  @Override
  public void switchForegroundBackgroundColors() {
    Color fg = gc.getColor();
    Color bg = gc.getBackground();

    gc.setColor(bg);
    gc.setBackground(fg);
  }

  @Override
  public Point getArea() {
    return area;
  }

  public SvgFile getNativeImage(EImage image) {
    return switch (image) {
      case LOCK -> imageLocked;
      case FAILURE -> imageFailure;
      case SUCCESS -> imageSuccess;
      case EDIT -> imageEdit;
      case TRUE -> imageTrue;
      case TRUE_DISABLED -> imageTrueDisabled;
      case FALSE -> imageFalse;
      case FALSE_DISABLED -> imageFalseDisabled;
      case ERROR -> imageError;
      case ERROR_DISABLED -> imageErrorDisabled;
      case INFO -> imageInfo;
      case INFO_DISABLED -> imageInfoDisabled;
      case TARGET -> imageTarget;
      case TARGET_DISABLED -> imageTargetDisabled;
      case INPUT -> imageInput;
      case OUTPUT -> imageOutput;
      case COPY_ROWS -> imageCopyRows;
      case COPY_ROWS_DISABLED -> imageCopyRowsDisabled;
      case LOAD_BALANCE -> imageLoadBalance;
      case CHECKPOINT -> imageCheckpoint;
      case DB -> imageDatabase;
      case PARALLEL -> imageParallel;
      case PARALLEL_DISABLED -> imageParallelDisabled;
      case UNCONDITIONAL -> imageUnconditional;
      case UNCONDITIONAL_DISABLED -> imageUnconditionalDisabled;
      case BUSY -> imageBusy;
      case WAITING -> imageWaiting;
      case WARNING -> imageWarning;
      case INJECT -> imageInject;
      case ARROW_DEFAULT -> imageArrowDefault;
      case ARROW_TRUE -> imageArrowTrue;
      case ARROW_FALSE -> imageArrowFalse;
      case ARROW_ERROR -> imageArrowError;
      case ARROW_DISABLED -> imageArrowDisabled;
      case DATA -> imageData;
      default -> null;
    };
  }

  @Override
  public void drawImage(EImage image, int x, int y, float magnification) throws HopException {
    SvgFile svgFile = getNativeImage(image);
    if (svgFile == null) {
      return;
    }
    drawImage(svgFile, x + xOffset, y + yOffset, miniIconSize, miniIconSize, magnification, 0);
  }

  @Override
  public void drawImage(EImage image, int x, int y, float magnification, double angle)
      throws HopException {
    SvgFile svgFile = getNativeImage(image);
    if (svgFile == null) {
      return;
    }
    drawImage(
        svgFile,
        x + xOffset - miniIconSize / 2,
        y + yOffset - miniIconSize / 2,
        miniIconSize,
        miniIconSize,
        magnification,
        angle);
  }

  @Override
  public void drawTransformIcon(int x, int y, TransformMeta transformMeta, float magnification)
      throws HopException {

    SvgFile svgFile;
    if (transformMeta.isMissing()) {
      svgFile = imageMissing;
    } else if (transformMeta.isDeprecated()) {
      svgFile = imageDeprecated;
    } else {
      String transformType = transformMeta.getTransformPluginId();
      svgFile = transformImages.get(transformType);
    }

    if (svgFile != null) { // Draw the icon!
      drawImage(svgFile, x + xOffset, y + yOffset, iconSize, iconSize, magnification, 0);
    }
  }

  @Override
  public void drawActionIcon(int x, int y, ActionMeta actionMeta, float magnification)
      throws HopException {

    SvgFile svgFile;
    if (actionMeta.isMissing()) {
      svgFile = imageMissing;
    } else if (actionMeta.isDeprecated()) {
      svgFile = imageDeprecated;
    } else {
      String actionType = actionMeta.getAction().getPluginId();
      svgFile = actionImages.get(actionType);
    }

    if (svgFile != null) { // Draw the icon!
      drawImage(svgFile, x + xOffset, y + yOffset, iconSize, iconSize, magnification, 0);
    }
  }

  @Override
  public boolean drawFileImage(String path, int x, int y, int width, int height) {
    if (path == null || path.isEmpty() || width <= 0 || height <= 0) {
      return false;
    }
    try {
      String lower = path.toLowerCase(java.util.Locale.ROOT);
      if (lower.endsWith(".svg") || lower.contains(".svg?")) {
        drawImage(new SvgFile(path, getClass().getClassLoader()), x, y, width, height, 1.0f, 0);
        return true;
      }
      try (java.io.InputStream in = org.apache.hop.core.vfs.HopVfs.getInputStream(path)) {
        java.awt.image.BufferedImage image = javax.imageio.ImageIO.read(in);
        if (image == null) {
          return false;
        }
        gc.drawImage(image, x, y, width, height, null);
        return true;
      }
    } catch (Exception e) {
      return false;
    }
  }

  @Override
  public void drawImage(
      SvgFile svgFile,
      int x,
      int y,
      int desiredWidth,
      int desiredHeight,
      float magnification,
      double angle)
      throws HopException {

    if (svgFile == null) {
      return;
    }

    // Load the SVG XML document
    // Simply embed the SVG into the parent document (HopSvgGraphics2D)
    // This doesn't actually render anything, it delays that until the rendering of the whole
    // document is done.
    //
    try {
      // Let's not hammer the file system all the time, keep the SVGDocument in memory
      //
      SvgCacheEntry cacheEntry = SvgCache.loadSvg(svgFile);
      SVGDocument svgDocument = resolveSvgDocument(svgFile, cacheEntry);

      // Scale to the desired logical size in the current graphics transform.
      // Magnification is already applied via setTransform() (same as SwtGc, which renders at
      // desiredWidth x desiredHeight in transform space after pre-scaling the bitmap for quality).
      //
      float xScaleFactor = desiredWidth / cacheEntry.getWidth();
      float yScaleFactor = desiredHeight / cacheEntry.getHeight();

      // We want to scale evenly so what's the lowest magnification?
      //
      xScaleFactor = Math.min(xScaleFactor, yScaleFactor);
      yScaleFactor = Math.min(xScaleFactor, yScaleFactor);

      gc.embedSvg(
          svgDocument.getRootElement(),
          svgFile.getFilename(),
          x - cacheEntry.getX(),
          y - cacheEntry.getY(),
          cacheEntry.getWidth(),
          cacheEntry.getHeight(),
          xScaleFactor,
          yScaleFactor,
          Math.toDegrees(angle));
    } catch (Exception e) {
      throw new HopException("Unable to load SVG file '" + svgFile.getFilename() + "'", e);
    }
  }

  private SVGDocument resolveSvgDocument(SvgFile svgFile, SvgCacheEntry cacheEntry) {
    if (!darkMode || contrastingColorStrings == null || contrastingColorStrings.isEmpty()) {
      return cacheEntry.getSvgDocument();
    }
    String cacheKey = svgFile.getFilename();
    SVGDocument cached = darkModeSvgCache.get(cacheKey);
    if (cached != null) {
      return cached;
    }
    SVGDocument contrasted =
        SvgDarkModeContrast.cloneWithContrast(cacheEntry.getSvgDocument(), contrastingColorStrings);
    darkModeSvgCache.put(cacheKey, contrasted);
    return contrasted;
  }

  private void copyChildren(Document domFactory, Node target, Node svgImage) {

    NodeList childNodes = svgImage.getChildNodes();
    for (int c = 0; c < childNodes.getLength(); c++) {
      Node childNode = childNodes.item(c);

      switch (childNode.getNodeName()) {
        case "metadata" -> {
          continue; // skip some junk
        }
        case "defs" -> {
          continue; // skip some junk
        }
        case "sodipodi:namedview" -> {
          continue; // skip some junk
        }
      }

      // Copy this node over to the svgSvg element
      //
      Node childNodeCopy = domFactory.importNode(childNode, true);
      target.appendChild(childNodeCopy);
    }
  }
}
