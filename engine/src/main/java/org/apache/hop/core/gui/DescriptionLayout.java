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

import java.util.ArrayList;
import java.util.List;
import java.util.function.ToIntFunction;
import org.apache.hop.core.util.Utils;

/**
 * Wraps the description of a transform or action into a few lines of limited width, for display
 * below its name on the canvas. Text that does not fit ends with an ellipsis.
 */
public final class DescriptionLayout {

  public static final String ELLIPSIS = "…";

  /** A description is cut off after this many lines. */
  public static final int MAX_LINES = 3;

  /** A description line is at most this many icons wide. */
  public static final int WIDTH_IN_ICONS = 5;

  /** Space between the text and the edge of its background. */
  public static final int PADDING = 3;

  /** Space between the bottom of the name and the first line of the description. */
  private static final int GAP_BELOW_NAME = 10;

  /** Gap between an icon and the name below it, as drawn by the painters. */
  private static final int NAME_GAP = 5;

  /**
   * The lines of a description and the rectangle of its background.
   *
   * @param lines the lines of text, at least one
   * @param x left of the background
   * @param y top of the background
   * @param width width of the background
   * @param height height of the background
   * @param lineHeight height of one line of text
   */
  public record Box(List<String> lines, int x, int y, int width, int height, int lineHeight) {}

  private DescriptionLayout() {}

  /**
   * Lays out a description centered below the name of a transform or action. The canvas painters
   * draw it there and the SVG export makes room for it, so both use this method.
   *
   * @param gc measures text; its font is left at {@link IGc.EFont#SMALL}
   * @param description the description
   * @param icon the top-left corner of the icon, in drawing coordinates
   * @param name the name drawn below the icon
   * @param iconSize the size of the icon
   * @return the layout, or null when there is nothing to draw
   */
  public static Box layout(IGc gc, String description, Point icon, String name, int iconSize) {
    gc.setFont(IGc.EFont.GRAPH);
    int nameHeight = gc.textExtent(name == null ? "" : name).y;

    gc.setFont(IGc.EFont.SMALL);
    List<String> lines =
        wrap(description, WIDTH_IN_ICONS * iconSize, MAX_LINES, text -> gc.textExtent(text).x);
    if (lines.isEmpty()) {
      return null;
    }
    int width = 0;
    int lineHeight = 0;
    for (String line : lines) {
      Point extent = gc.textExtent(line);
      width = Math.max(width, extent.x);
      lineHeight = Math.max(lineHeight, extent.y);
    }
    int centerX = icon.x + iconSize / 2;
    // Below the name, and below the border drawn around the name in single-click mode
    int top = icon.y + iconSize + NAME_GAP + nameHeight + GAP_BELOW_NAME - PADDING;
    return new Box(
        lines,
        centerX - width / 2 - PADDING,
        top,
        width + 2 * PADDING,
        lines.size() * lineHeight + 2 * PADDING,
        lineHeight);
  }

  /**
   * @param text the description
   * @param maxWidth the maximum width of a line, in the unit {@code widthOf} returns
   * @param maxLines the maximum number of lines
   * @param widthOf measures the width of a piece of text
   * @return the lines to draw, empty when there is nothing to draw
   */
  public static List<String> wrap(
      String text, int maxWidth, int maxLines, ToIntFunction<String> widthOf) {
    List<String> lines = new ArrayList<>();
    if (Utils.isEmpty(text) || maxLines <= 0 || maxWidth <= 0) {
      return lines;
    }
    String[] words = text.trim().split("\\s+");
    StringBuilder line = new StringBuilder();
    int index = 0;
    while (index < words.length && lines.size() < maxLines) {
      String word = words[index];
      String candidate = line.isEmpty() ? word : line + " " + word;
      if (widthOf.applyAsInt(candidate) <= maxWidth) {
        line.setLength(0);
        line.append(candidate);
        index++;
      } else if (line.isEmpty()) {
        // A single word wider than a line: break it where it no longer fits.
        int fit = fittingLength(word, maxWidth, widthOf);
        lines.add(word.substring(0, fit));
        words[index] = word.substring(fit);
      } else {
        lines.add(line.toString());
        line.setLength(0);
      }
    }
    if (!line.isEmpty() && lines.size() < maxLines) {
      lines.add(line.toString());
    }
    if (index < words.length && !lines.isEmpty()) {
      int last = lines.size() - 1;
      lines.set(last, withEllipsis(lines.get(last), maxWidth, widthOf));
    }
    return lines;
  }

  /** The number of leading characters of {@code word} that fit in the width, at least one. */
  private static int fittingLength(String word, int maxWidth, ToIntFunction<String> widthOf) {
    int length = 1;
    while (length < word.length()
        && widthOf.applyAsInt(word.substring(0, length + 1)) <= maxWidth) {
      length++;
    }
    return length;
  }

  private static String withEllipsis(String line, int maxWidth, ToIntFunction<String> widthOf) {
    String shortened = line;
    while (!shortened.isEmpty() && widthOf.applyAsInt(shortened + ELLIPSIS) > maxWidth) {
      shortened = shortened.substring(0, shortened.length() - 1);
    }
    return shortened.stripTrailing() + ELLIPSIS;
  }
}
