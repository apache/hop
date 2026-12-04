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

package org.apache.hop.git.diff;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.eclipse.jgit.diff.Edit;
import org.eclipse.jgit.diff.HistogramDiff;
import org.eclipse.jgit.diff.Sequence;
import org.eclipse.jgit.diff.SequenceComparator;

/**
 * Compares two texts line by line. The lines are matched by the histogram diff of JGit, the
 * algorithm git itself offers as {@code --histogram}; this class splits the texts into lines and
 * turns the result into {@link Diff}s with the character positions the dialog needs.
 */
public final class TextDiff {

  @Getter @Setter private boolean ignoreWhiteSpaces = false;

  public TextDiff() {
    // Nothing to initialize: the defaults are the field initializers
  }

  public List<Diff> diff(String leftText, String rightText) {
    List<Line> leftLines = splitLines(leftText);
    List<Line> rightLines = splitLines(rightText);

    List<Diff> diffs = new ArrayList<>();
    for (Edit edit :
        new HistogramDiff()
            .diff(LineComparator.INSTANCE, new Lines(leftLines), new Lines(rightLines))) {
      addDiff(
          diffs,
          leftLines,
          edit.getBeginA(),
          edit.getEndA(),
          rightLines,
          edit.getBeginB(),
          edit.getEndB());
    }
    return diffs;
  }

  private void addDiff(
      List<Diff> diffs,
      List<Line> leftLines,
      int leftLineStart,
      int leftLineEnd,
      List<Line> rightLines,
      int rightLineStart,
      int rightLineEnd) {

    if (leftLineStart < leftLineEnd && rightLineStart < rightLineEnd) {
      Line leftStart = leftLines.get(leftLineStart);
      Line leftEnd = leftLines.get(leftLineEnd - 1);
      Line rightStart = rightLines.get(rightLineStart);
      Line rightEnd = rightLines.get(rightLineEnd - 1);

      Diff diff =
          new Diff(
              Diff.Type.CHANGE,
              leftLineStart,
              leftLineEnd - leftLineStart,
              leftStart.start,
              leftEnd.end - leftStart.start,
              rightLineStart,
              rightLineEnd - rightLineStart,
              rightStart.start,
              rightEnd.end - rightStart.start);
      diffs.add(diff);
      return;
    }

    if (leftLineStart < leftLineEnd) {
      Line leftStart = leftLines.get(leftLineStart);
      Line leftEnd = leftLines.get(leftLineEnd - 1);
      Diff diff =
          new Diff(
              Diff.Type.DELETE,
              leftLineStart,
              leftLineEnd - leftLineStart,
              leftStart.start,
              leftEnd.end - leftStart.start,
              rightLineStart,
              0,
              -1,
              -1);
      diffs.add(diff);
      return;
    }

    if (rightLineStart < rightLineEnd) {
      Line rightStart = rightLines.get(rightLineStart);
      Line rightEnd = rightLines.get(rightLineEnd - 1);
      Diff diff =
          new Diff(
              Diff.Type.INSERT,
              leftLineStart,
              0,
              -1,
              -1,
              rightLineStart,
              rightLineEnd - rightLineStart,
              rightStart.start,
              rightEnd.end - rightStart.start);
      diffs.add(diff);
    }
  }

  /**
   * Splits text into lines, whatever their line break. Each line keeps its position in the text and
   * the key it is compared by.
   */
  private List<Line> splitLines(String text) {
    if (text == null || text.isEmpty()) {
      return List.of();
    }

    List<Line> lines = new ArrayList<>();

    int length = text.length();
    int start = 0;

    for (int i = 0; i < length; i++) {
      char c = text.charAt(i);
      if (c == '\n' || c == '\r') {
        lines.add(new Line(toKey(text.substring(start, i)), start, i));
        // Handle \r\n as single line break
        if (c == '\r' && i + 1 < length && text.charAt(i + 1) == '\n') {
          i++; // Skip the \n
        }
        start = i + 1;
      }
    }

    // The last line, which is empty when the text ends with a line break
    lines.add(new Line(toKey(text.substring(start)), start, length));

    return lines;
  }

  /** What a line is compared by: its text, without the white space that is to be ignored. */
  private String toKey(String str) {
    return ignoreWhiteSpaces ? StringUtils.normalizeSpace(str) : str;
  }

  /**
   * A line of a text.
   *
   * @param key what the line is compared by
   * @param start the position of its first character in the text
   * @param end the position after its last character, line break excluded
   */
  private record Line(String key, int start, int end) {}

  /** The lines of a text, the way JGit wants to be handed them. */
  private static final class Lines extends Sequence {
    private final List<Line> lines;

    private Lines(List<Line> lines) {
      this.lines = lines;
    }

    @Override
    public int size() {
      return lines.size();
    }

    private String key(int index) {
      return lines.get(index).key;
    }
  }

  /**
   * Two lines are equal when their keys are: the hash only tells JGit where to look, so two
   * different lines with the same hash are still told apart.
   */
  private static final class LineComparator extends SequenceComparator<Lines> {
    private static final LineComparator INSTANCE = new LineComparator();

    @Override
    public boolean equals(Lines left, int leftIndex, Lines right, int rightIndex) {
      return left.key(leftIndex).equals(right.key(rightIndex));
    }

    @Override
    public int hash(Lines lines, int index) {
      return lines.key(index).hashCode();
    }
  }
}
