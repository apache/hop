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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class DescriptionLayoutTest {

  /** One unit per character keeps the expected lines readable. */
  private static List<String> wrap(String text, int maxWidth, int maxLines) {
    return DescriptionLayout.wrap(text, maxWidth, maxLines, String::length);
  }

  @Test
  void emptyDescriptionHasNoLines() {
    assertTrue(wrap(null, 10, 3).isEmpty());
    assertTrue(wrap("", 10, 3).isEmpty());
    assertTrue(wrap("   ", 10, 3).isEmpty());
  }

  @Test
  void shortDescriptionStaysOnOneLine() {
    assertEquals(List.of("Load the jobs"), wrap("Load the jobs", 20, 3));
  }

  @Test
  void wrapsOnWordsAndJoinsLineBreaks() {
    assertEquals(
        List.of("Match incoming", "applications with", "Jira tickets"),
        wrap("Match incoming\napplications   with Jira tickets", 17, 3));
  }

  @Test
  void endsWithEllipsisWhenTextDoesNotFit() {
    assertEquals(List.of("one two", "three…"), wrap("one two three four five", 7, 2));
  }

  @Test
  void ellipsisStaysWithinTheWidth() {
    List<String> lines = wrap("aaaa bbbbbbb cccc", 7, 2);
    assertEquals(List.of("aaaa", "bbbbbb…"), lines);
    lines.forEach(line -> assertTrue(line.length() <= 7, line));
  }

  @Test
  void breaksWordsWiderThanALine() {
    assertEquals(List.of("https://exa", "mple.com/a"), wrap("https://example.com/a", 11, 3));
  }

  @Test
  void breaksWordsWiderThanTheLastLineWithEllipsis() {
    assertEquals(List.of("abcde", "fghi…"), wrap("abcdefghijklmnop", 5, 2));
  }
}
