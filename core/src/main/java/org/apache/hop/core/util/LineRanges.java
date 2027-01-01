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

package org.apache.hop.core.util;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;

/**
 * The lines of a range such as {@code 1..10,15,20..30}, as the Sample rows transform reads it: a
 * part that is neither a number nor a range of two numbers is left out. For the engines that pick
 * the lines themselves.
 */
public final class LineRanges implements Serializable {
  @Serial private static final long serialVersionUID = 1L;

  private final ArrayList<long[]> ranges;

  private LineRanges(ArrayList<long[]> ranges) {
    this.ranges = ranges;
  }

  /**
   * @param range the range, null for no lines
   * @throws NumberFormatException when a line number is too large
   */
  public static LineRanges parse(String range) {
    ArrayList<long[]> ranges = new ArrayList<>();
    if (range != null) {
      for (String part : range.split(",")) {
        if (part.matches("\\d+")) {
          long line = Long.parseLong(part);
          ranges.add(new long[] {line, line});
        } else if (part.matches("\\d+\\.\\.\\d+")) {
          String[] bounds = part.split("\\.\\.");
          ranges.add(new long[] {Long.parseLong(bounds[0]), Long.parseLong(bounds[1])});
        }
      }
    }
    return new LineRanges(ranges);
  }

  /** Whether a line, 1 for the first, is in the range. */
  public boolean contains(long line) {
    for (long[] range : ranges) {
      if (line >= range[0] && line <= range[1]) {
        return true;
      }
    }
    return false;
  }

  /** The last line of the range: no line after it is in it. 0 when the range has no lines. */
  public long last() {
    long last = 0;
    for (long[] range : ranges) {
      last = Math.max(last, range[1]);
    }
    return last;
  }
}
