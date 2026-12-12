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

package org.apache.hop.ui.hopgui.shared;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hop.core.SwtUniversalImage;
import org.apache.hop.core.SwtUniversalImageSvg;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.IGc;
import org.apache.hop.core.gui.Point;
import org.apache.hop.core.svg.SvgCache;
import org.apache.hop.core.svg.SvgCacheEntry;
import org.apache.hop.core.svg.SvgFile;
import org.apache.hop.core.svg.SvgImage;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.util.EnvironmentUtils;
import org.apache.hop.workflow.action.ActionMeta;
import org.eclipse.swt.SWT;
import org.eclipse.swt.graphics.Color;
import org.eclipse.swt.graphics.Device;
import org.eclipse.swt.graphics.Font;
import org.eclipse.swt.graphics.GC;
import org.eclipse.swt.graphics.Image;
import org.eclipse.swt.graphics.LineAttributes;
import org.eclipse.swt.graphics.Path;
import org.eclipse.swt.graphics.RGB;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.graphics.Transform;
import org.eclipse.swt.widgets.Display;

public class SwtGc implements IGc {

  /**
   * Cached {@link SwtUniversalImageSvg} instances used by {@link #drawImage(SvgFile, int, int, int,
   * int, float, double)}. Without this cache, every canvas paint creates a new universal image (and
   * its SWT {@link Image} bitmaps) that is never disposed — a severe handle leak on large graphs
   * (e.g. Data Vault models with many table icons redrawn while dragging).
   *
   * <p>Keyed by Device (one Display per Hop Web session), then SVG filename and dark-mode flag. A
   * process-wide cache would share (and dispose) session-unique SWT images.
   */
  private static final Map<Device, Map<String, SwtUniversalImage>> SVG_IMAGE_CACHE_BY_DEVICE =
      new ConcurrentHashMap<>();

  private static final java.util.Set<Device> SVG_CACHE_DISPOSE_HOOKS =
      ConcurrentHashMap.newKeySet();

  protected Color background;

  protected Color black;
  protected Color white;
  protected Color red;
  protected Color yellow;
  protected Color hopFalse;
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
  protected Color deprecated;

  private final GC gc;

  private final int iconSize;

  private final int miniIconSize;

  private float currentMagnification = 1.0f;

  private final List<Color> colors;
  private final List<Font> fonts;

  private final Point area;
  private Transform transform;

  public SwtGc(GC gc, int width, int height, int iconSize) {
    this.gc = gc;
    this.iconSize = iconSize;
    this.miniIconSize = iconSize / 2;
    this.area = new Point(width, height);

    this.colors = new ArrayList<>();
    this.fonts = new ArrayList<>();

    this.background = GuiResource.getInstance().getColorGraph();
    this.black = GuiResource.getInstance().getColorBlack();
    this.white = GuiResource.getInstance().getColorWhite();
    this.red = GuiResource.getInstance().getColorRed();
    this.yellow = GuiResource.getInstance().getColorYellow();
    this.hopFalse = GuiResource.getInstance().getColorOrange();
    this.green = GuiResource.getInstance().getColorGreen();
    this.blue = GuiResource.getInstance().getColorBlue();
    this.magenta = GuiResource.getInstance().getColorMagenta();
    this.purpule = GuiResource.getInstance().getColorPurple();
    this.indigo = GuiResource.getInstance().getColorIndigo();
    this.gray = GuiResource.getInstance().getColorGray();
    this.lightGray = GuiResource.getInstance().getColorLightGray();
    this.darkGray = GuiResource.getInstance().getColorDarkGray();
    this.lightBlue = GuiResource.getInstance().getColorLightBlue();
    this.crystal = GuiResource.getInstance().getColorCrystalText();
    this.hopDefault = GuiResource.getInstance().getColorHopDefault();
    this.hopTrue = GuiResource.getInstance().getColorHopTrue();
    this.deprecated = GuiResource.getInstance().getColorDeprecated();
  }

  /**
   * Underlying SWT graphics context. Callers must not dispose it; ownership stays with the canvas
   * paint event (or the double-buffer image GC). Useful for painting shared/cached {@link Image}
   * bitmaps without going through {@link #drawImage(SvgFile, int, int, int, int, float, double)}.
   */
  public GC getNativeGc() {
    return gc;
  }

  @Override
  public void dispose() {
    // Do not dispose the GC.  It's handed to us so we don't dispose it
    // However, the resources below are possibly used and allocated here so they need to be cleaned
    // up
    //
    if (transform != null && transform.isDisposed() == false) {
      transform.dispose();
    }
    for (Color color : colors) {
      color.dispose();
    }
    for (Font font : fonts) {
      font.dispose();
    }
  }

  @Override
  public void drawLine(int x, int y, int x2, int y2) {
    gc.drawLine(x, y, x2, y2);
  }

  @Override
  public void drawImage(EImage image, int x, int y, float magnification) {
    Image img =
        getNativeImage(image)
            .getAsBitmapForSize(
                gc.getDevice(),
                Math.round(miniIconSize * magnification),
                Math.round(miniIconSize * magnification));
    if (img != null) {
      Rectangle bounds = img.getBounds();
      gc.drawImage(img, 0, 0, bounds.width, bounds.height, x, y, miniIconSize, miniIconSize);
    }
  }

  public void drawImage(EImage image, int x, int y, int width, int height, float magnification) {
    Image img =
        getNativeImage(image)
            .getAsBitmapForSize(
                gc.getDevice(),
                Math.round(width * magnification),
                Math.round(height * magnification));
    if (img != null) {
      Rectangle bounds = img.getBounds();
      gc.drawImage(img, 0, 0, bounds.width, bounds.height, x, y, width, height);
    }
  }

  @Override
  public void drawImage(EImage image, int x, int y, float magnification, double angle) {
    Image img =
        getNativeImage(image)
            .getAsBitmapForSize(
                gc.getDevice(),
                Math.round(miniIconSize * magnification),
                Math.round(miniIconSize * magnification),
                angle);
    if (img != null) {
      Rectangle bounds = img.getBounds();
      int hx = Math.round(bounds.width / magnification);
      int hy = Math.round(bounds.height / magnification);
      gc.drawImage(img, 0, 0, bounds.width, bounds.height, x - hx / 2, y - hy / 2, hx, hy);
    }
  }

  public static SwtUniversalImage getNativeImage(EImage image) {
    return switch (image) {
      case LOCK -> GuiResource.getInstance().getSwtImageLocked();
      case FAILURE -> GuiResource.getInstance().getSwtImageFailure();
      case EDIT -> GuiResource.getInstance().getSwtImageEdit();
      case TRUE -> GuiResource.getInstance().getSwtImageTrue();
      case TRUE_DISABLED -> GuiResource.getInstance().getSwtImageTrueDisabled();
      case FALSE -> GuiResource.getInstance().getSwtImageFalse();
      case FALSE_DISABLED -> GuiResource.getInstance().getSwtImageFalseDisabled();
      case ERROR -> GuiResource.getInstance().getSwtImageError();
      case ERROR_DISABLED -> GuiResource.getInstance().getSwtImageErrorDisabled();
      case SUCCESS -> GuiResource.getInstance().getSwtImageSuccess();
      case INFO -> GuiResource.getInstance().getSwtImageInfo();
      case INFO_DISABLED -> GuiResource.getInstance().getSwtImageInfoDisabled();
      case TARGET -> GuiResource.getInstance().getSwtImageTarget();
      case TARGET_DISABLED -> GuiResource.getInstance().getSwtImageTargetDisabled();
      case INPUT -> GuiResource.getInstance().getSwtImageInput();
      case OUTPUT -> GuiResource.getInstance().getSwtImageOutput();
      case COPY_ROWS -> GuiResource.getInstance().getSwtImageCopyRows();
      case COPY_ROWS_DISABLED -> GuiResource.getInstance().getSwtImageCopyRowsDisabled();
      case LOAD_BALANCE -> GuiResource.getInstance().getSwtImageBalance();
      case CHECKPOINT -> GuiResource.getInstance().getSwtImageCheckpoint();
      case DB -> GuiResource.getInstance().getSwtImageDatabase();
      case PARALLEL -> GuiResource.getInstance().getSwtImageParallel();
      case PARALLEL_DISABLED -> GuiResource.getInstance().getSwtImageParallelDisabled();
      case UNCONDITIONAL -> GuiResource.getInstance().getSwtImageUnconditional();
      case UNCONDITIONAL_DISABLED -> GuiResource.getInstance().getSwtImageUnconditionalDisabled();
      case BUSY -> GuiResource.getInstance().getSwtImageBusy();
      case WAITING -> GuiResource.getInstance().getSwtImageWaiting();
      case WARNING -> GuiResource.getInstance().getSwtImageWarning();
      case INJECT -> GuiResource.getInstance().getSwtImageInject();
      case ARROW_DEFAULT -> GuiResource.getInstance().getSwtImageArrowDefault();
      case ARROW_TRUE -> GuiResource.getInstance().getSwtImageArrowTrue();
      case ARROW_FALSE -> GuiResource.getInstance().getSwtImageArrowFalse();
      case ARROW_ERROR -> GuiResource.getInstance().getSwtImageArrowError();
      case ARROW_DISABLED -> GuiResource.getInstance().getSwtImageArrowDisabled();
      case ARROW_CANDIDATE -> GuiResource.getInstance().getSwtImageArrowCandidate();
      case DATA -> GuiResource.getInstance().getSwtImageData();
      default -> null;
    };
  }

  @Override
  public void drawPoint(int x, int y) {
    gc.drawPoint(x, y);
  }

  @Override
  public void drawPolygon(int[] polygon) {
    gc.drawPolygon(polygon);
  }

  @Override
  public void drawPolyline(int[] polyline) {
    gc.drawPolyline(polyline);
  }

  @Override
  public void drawCubicCurve(
      double x1, double y1, double cx1, double cy1, double cx2, double cy2, double x2, double y2) {
    Path path = new Path(gc.getDevice());
    try {
      path.moveTo((float) x1, (float) y1);
      path.cubicTo((float) cx1, (float) cy1, (float) cx2, (float) cy2, (float) x2, (float) y2);
      gc.drawPath(path);
    } finally {
      path.dispose();
    }
  }

  @Override
  public void drawRectangle(int x, int y, int width, int height) {
    gc.drawRectangle(x, y, width, height);
  }

  @Override
  public void drawRoundRectangle(
      int x, int y, int width, int height, int circleWidth, int circleHeight) {
    gc.drawRoundRectangle(x, y, width, height, circleWidth, circleHeight);
  }

  @Override
  public void drawText(String text, int x, int y) {
    gc.drawText(text, x, y);
  }

  @Override
  public void drawText(String text, int x, int y, boolean transparent) {
    gc.drawText(text, x, y, SWT.DRAW_DELIMITER | SWT.DRAW_TAB | SWT.DRAW_TRANSPARENT);
  }

  @Override
  public void fillPolygon(int[] polygon) {
    gc.fillPolygon(polygon);
  }

  @Override
  public void fillRectangle(int x, int y, int width, int height) {
    gc.fillRectangle(x, y, width, height);
  }

  @Override
  public void fillGradientRectangle(int x, int y, int width, int height, boolean vertical) {
    gc.fillGradientRectangle(x, y, width, height, vertical);
  }

  @Override
  public void fillRoundRectangle(
      int x, int y, int width, int height, int circleWidth, int circleHeight) {
    gc.fillRoundRectangle(x, y, width, height, circleWidth, circleHeight);
  }

  @Override
  public Point getDeviceBounds() {
    org.eclipse.swt.graphics.Rectangle p = gc.getDevice().getBounds();
    return new Point(p.width, p.height);
  }

  @Override
  public void setAlpha(int alpha) {
    gc.setAlpha(alpha);
  }

  @Override
  public int getAlpha() {
    return gc.getAlpha();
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
        gc.setFont(GuiResource.getInstance().getFontGraph());
        break;
      case GRAPH_BOLD:
        {
          // Bold variant of the canvas graph font (same point size as transform/action names)
          org.eclipse.swt.graphics.Font graph = GuiResource.getInstance().getFontGraph();
          org.eclipse.swt.graphics.FontData fd = graph.getFontData()[0];
          org.eclipse.swt.graphics.Font bold =
              new org.eclipse.swt.graphics.Font(
                  gc.getDevice(), fd.getName(), fd.getHeight(), fd.getStyle() | SWT.BOLD);
          int index = fonts.indexOf(bold);
          if (index < 0) {
            fonts.add(bold);
          } else {
            bold.dispose();
            bold = fonts.get(index);
          }
          gc.setFont(bold);
        }
        break;
      case NOTE:
        gc.setFont(GuiResource.getInstance().getFontNote());
        break;
      case SMALL:
        gc.setFont(GuiResource.getInstance().getFontSmall());
        break;
      case TINY:
        gc.setFont(GuiResource.getInstance().getFontTiny());
        break;
      default:
        break;
    }
  }

  @Override
  public int getFontHeight() {
    org.eclipse.swt.graphics.Font current = gc.getFont();
    if (current == null || current.isDisposed()) {
      return -1;
    }
    org.eclipse.swt.graphics.FontData[] data = current.getFontData();
    if (data == null || data.length == 0) {
      return -1;
    }
    return data[0].getHeight();
  }

  @Override
  public void setForeground(EColor color) {
    gc.setForeground(getColor(color));
  }

  @Override
  public void setLineStyle(ELineStyle lineStyle) {
    // RAP does not implement LineStyle and LineAttributes
    if (!EnvironmentUtils.getInstance().isWeb()) {
      switch (lineStyle) {
        case DASHDOT:
          gc.setLineStyle(SWT.LINE_DASHDOT);
          break;
        case SOLID:
          gc.setLineStyle(SWT.LINE_SOLID);
          break;
        case DOT:
          gc.setLineStyle(SWT.LINE_DOT);
          break;
        case DASH:
          gc.setLineStyle(SWT.LINE_DASH);
          break;
        case PARALLEL:
          gc.setLineAttributes(
              new LineAttributes(
                  gc.getLineWidth(),
                  SWT.CAP_FLAT,
                  SWT.JOIN_MITER,
                  SWT.LINE_CUSTOM,
                  new float[] {
                    5, 3,
                  },
                  0,
                  10));
          break;
        default:
          break;
      }
    }
  }

  @Override
  public void setLineWidth(int width) {
    gc.setLineWidth(width);
  }

  @Override
  public void setTransform(float translationX, float translationY, float magnification) {
    if (transform != null) { // dispose of previous to prevent leaking of handles
      transform.dispose();
    }
    transform = new Transform(gc.getDevice());
    transform.scale(magnification, magnification);
    gc.setTransform(transform);
    currentMagnification = magnification;
  }

  @Override
  public float getMagnification() {
    return currentMagnification;
  }

  @Override
  public Point textExtent(String text) {
    org.eclipse.swt.graphics.Point p = gc.textExtent(text);
    return new Point(p.x, p.y);
  }

  @Override
  public void drawTransformIcon(int x, int y, TransformMeta transformMeta, float magnification) {
    SwtUniversalImage swtImage = null;

    if (transformMeta.isMissing()) {
      swtImage = GuiResource.getInstance().getSwtImageMissing();
    } else if (transformMeta.isDeprecated()) {
      swtImage = GuiResource.getInstance().getSwtImageDeprecated();
    } else {
      String pluginId = transformMeta.getPluginId();
      if (pluginId != null) {
        swtImage = GuiResource.getInstance().getSwtImageTransform(pluginId);
      }
    }

    if (swtImage == null) {
      return;
    }

    int w = Math.round(iconSize * magnification);
    int h = Math.round(iconSize * magnification);
    Image image = swtImage.getAsBitmapForSize(gc.getDevice(), w, h);

    org.eclipse.swt.graphics.Rectangle bounds = image.getBounds();
    gc.drawImage(image, 0, 0, bounds.width, bounds.height, x, y, iconSize, iconSize);
  }

  @Override
  public void drawActionIcon(int x, int y, ActionMeta actionMeta, float magnification) {
    if (actionMeta == null) {
      return; // Don't draw anything
    }

    SwtUniversalImage swtImage = null;

    int w = Math.round(iconSize * magnification);
    int h = Math.round(iconSize * magnification);

    if (actionMeta.isMissing()) {
      swtImage = GuiResource.getInstance().getSwtImageMissing();
    } else if (actionMeta.isDeprecated()) {
      swtImage = GuiResource.getInstance().getSwtImageDeprecated();
    } else {
      @SuppressWarnings("javabugs:S2259") // an action on the canvas always wraps an IAction
      String pluginId = actionMeta.getAction().getPluginId();
      if (pluginId != null) {
        swtImage = GuiResource.getInstance().getSwtImageAction(pluginId);
      }
    }

    if (swtImage == null) {
      return;
    }

    Image image = swtImage.getAsBitmapForSize(gc.getDevice(), w, h);

    org.eclipse.swt.graphics.Rectangle bounds = image.getBounds();
    gc.drawImage(image, 0, 0, bounds.width, bounds.height, x, y, iconSize, iconSize);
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
    SwtUniversalImage imageSvg = getCachedSvgImage(svgFile);

    int magnifiedWidth = Math.round(desiredWidth * magnification);
    int magnifiedHeight = Math.round(desiredHeight * magnification);
    if (angle != 0) {
      // A rotated image is blown up to twice its size to allow it to be rendered completely in the
      // center
      //
      Image img =
          imageSvg.getAsBitmapForSize(gc.getDevice(), magnifiedWidth, magnifiedHeight, angle);
      Rectangle bounds = img.getBounds();
      int hx = Math.round(bounds.width / magnification);
      int hy = Math.round(bounds.height / magnification);
      gc.drawImage(img, 0, 0, bounds.width, bounds.height, x - hx / 2, y - hy / 2, hx, hy);
    } else {
      // Without rotation we simply draw the image with the desired width
      //
      Image img = imageSvg.getAsBitmapForSize(gc.getDevice(), magnifiedWidth, magnifiedHeight);
      Rectangle bounds = img.getBounds();
      gc.drawImage(img, 0, 0, bounds.width, bounds.height, x, y, desiredWidth, desiredHeight);
    }
  }

  /**
   * Returns a process-wide cached {@link SwtUniversalImage} for the given SVG file. Callers must
   * not dispose the returned instance.
   */
  private SwtUniversalImage getCachedSvgImage(SvgFile svgFile) throws HopException {
    SvgCacheEntry cacheEntry = SvgCache.loadSvg(svgFile);
    boolean darkMode = PropsUi.getInstance().isDarkMode();
    String cacheKey = svgFile.getFilename() + (darkMode ? "|dark" : "|light");
    Device device = gc.getDevice();
    ensureSvgImageCacheDisposeHook(device);
    return SVG_IMAGE_CACHE_BY_DEVICE
        .computeIfAbsent(device, d -> new ConcurrentHashMap<>())
        .computeIfAbsent(
            cacheKey,
            key -> new SwtUniversalImageSvg(new SvgImage(cacheEntry.getSvgDocument()), false));
  }

  private static void ensureSvgImageCacheDisposeHook(Device device) {
    if (!(device instanceof Display display) || !SVG_CACHE_DISPOSE_HOOKS.add(device)) {
      return;
    }
    display.addListener(
        SWT.Dispose,
        event -> {
          SVG_CACHE_DISPOSE_HOOKS.remove(device);
          Map<String, SwtUniversalImage> cache = SVG_IMAGE_CACHE_BY_DEVICE.remove(device);
          if (cache == null) {
            return;
          }
          for (SwtUniversalImage image : cache.values()) {
            try {
              image.dispose();
            } catch (Exception ignored) {
              // best-effort cleanup at display shutdown
            }
          }
        });
  }

  /** Visible for tests: number of cached SVG images for a Device. */
  static int cachedSvgCount(Device device) {
    Map<String, SwtUniversalImage> cache = SVG_IMAGE_CACHE_BY_DEVICE.get(device);
    return cache == null ? 0 : cache.size();
  }

  @Override
  public boolean drawFileImage(String path, int x, int y, int width, int height) {
    if (path == null || path.isEmpty() || width <= 0 || height <= 0) {
      return false;
    }
    try {
      if (org.apache.hop.core.gui.markdown.NoteImageSupport.isSvgPath(path)) {
        drawImage(new SvgFile(path, getClass().getClassLoader()), x, y, width, height, 1.0f, 0);
        return true;
      }
      try (java.io.InputStream in = org.apache.hop.core.vfs.HopVfs.getInputStream(path)) {
        org.eclipse.swt.graphics.ImageData data = new org.eclipse.swt.graphics.ImageData(in);
        // Scale the decoded raster to the logical size; the DPI provider only applies monitor zoom.
        int w = Math.max(1, width);
        int h = Math.max(1, height);
        org.eclipse.swt.graphics.ImageData scaled =
            (data.width == w && data.height == h) ? data : data.scaledTo(w, h);
        Image img =
            SwtUniversalImage.createDpiAwareImage(
                gc.getDevice(),
                zoom -> {
                  if (zoom == 100) {
                    return scaled;
                  }
                  int zw = Math.max(1, Math.round(scaled.width * (zoom / 100f)));
                  int zh = Math.max(1, Math.round(scaled.height * (zoom / 100f)));

                  return scaled.scaledTo(zw, zh);
                });
        try {
          gc.drawImage(img, 0, 0, scaled.width, scaled.height, x, y, w, h);
        } finally {
          img.dispose();
        }
        return true;
      }
    } catch (Exception e) {
      return false;
    }
  }

  @Override
  public void setAntialias(boolean antiAlias) {
    if (antiAlias) {
      gc.setAntialias(SWT.ON);
    } else {
      gc.setAntialias(SWT.OFF);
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
    gc.setForeground(color);
  }

  private Color getColor(int r, int g, int b) {
    Color color = new Color(PropsUi.getDisplay(), new RGB(r, g, b));
    int index = colors.indexOf(color);
    if (index < 0) {
      colors.add(color);
    } else {
      color.dispose();
      color = colors.get(index);
    }
    return color;
  }

  @Override
  public void setFont(String fontName, int fontSize, boolean fontBold, boolean fontItalic) {
    int swt = SWT.NORMAL;
    if (fontBold) {
      swt = SWT.BOLD;
    }
    if (fontItalic) {
      swt = swt | SWT.ITALIC;
    }

    Font font = new Font(PropsUi.getDisplay(), fontName, fontSize, swt);
    int index = fonts.indexOf(font);
    if (index < 0) {
      fonts.add(font);
    } else {
      font.dispose();
      font = fonts.get(index);
    }
    gc.setFont(font);
  }

  @Override
  public void switchForegroundBackgroundColors() {
    Color fg = gc.getForeground();
    Color bg = gc.getBackground();

    gc.setForeground(bg);
    gc.setBackground(fg);
  }

  @Override
  public Point getArea() {
    return area;
  }
}
