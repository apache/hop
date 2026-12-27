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

package org.apache.hop.pipeline.transform;

/** A structural estimate for Java regex matching, not a validator or a bound on runtime. */
public final class InlineRegexCost {
  private InlineRegexCost() {}

  public static InlineChainingCost estimate(final String regex) {
    if (regex == null) {
      return InlineChainingCost.LIGHT;
    }

    int branching = 0;
    boolean inGroup = false;
    boolean complexGroup = false;
    boolean afterComplexGroup = false;
    for (int i = 0; i < regex.length(); i++) {
      final char token = regex.charAt(i);
      if (token == '*' || token == '+' || token == '?' || isCountedRepetition(regex, i)) {
        if (afterComplexGroup || ++branching > 8) {
          return InlineChainingCost.HEAVY;
        }
        complexGroup |= inGroup;
        // A reluctant or possessive suffix is part of the same quantifier.
        if (token == '{') {
          final int end = regex.indexOf('}', i + 1);
          if (end != -1) {
            i = end;
          }
        }
        if (i + 1 < regex.length() && (regex.charAt(i + 1) == '?' || regex.charAt(i + 1) == '+')) {
          i++;
        }
        continue;
      }

      afterComplexGroup = false;
      switch (token) {
        case '\\' -> {
          if (i + 1 < regex.length()) {
            final char escaped = regex.charAt(i + 1);
            if ((escaped >= '1' && escaped <= '9') || escaped == 'k') {
              return InlineChainingCost.HEAVY;
            }
            i = skipEscape(regex, i + 1);
          }
        }
        case '[' -> i = skipClass(regex, i);
        case '(' -> {
          if (i + 1 < regex.length() && regex.charAt(i + 1) == '?') {
            int end = i + 2;
            while (end < regex.length() && "idmsuxU-".indexOf(regex.charAt(end)) != -1) {
              end++;
            }
            if (end < regex.length() && regex.charAt(end) == ')') {
              // Flag-only group, e.g. (?i).
              i = end;
              continue;
            }
            if (end >= regex.length() || regex.charAt(end) != ':') {
              // Lookarounds, named or atomic groups, and other special group syntax.
              return InlineChainingCost.HEAVY;
            }
            i = end;
          }
          if (inGroup) {
            return InlineChainingCost.HEAVY;
          }
          inGroup = true;
          complexGroup = false;
        }
        case ')' -> {
          afterComplexGroup = inGroup && complexGroup;
          inGroup = false;
        }
        case '|' -> {
          complexGroup |= inGroup;
          if (++branching > 8) {
            return InlineChainingCost.HEAVY;
          }
        }
        default -> {
          // Ordinary literals, anchors, and dots need no extra weight.
        }
      }
    }
    return branching > 3 ? InlineChainingCost.MODERATE : InlineChainingCost.LIGHT;
  }

  private static boolean isCountedRepetition(final String regex, final int index) {
    return regex.charAt(index) == '{'
        && index + 1 < regex.length()
        && regex.charAt(index + 1) >= '0'
        && regex.charAt(index + 1) <= '9';
  }

  // Returns the last character of the escape, including a quoted literal if present.
  private static int skipEscape(final String regex, final int escapedIndex) {
    return switch (regex.charAt(escapedIndex)) {
      case 'Q' -> {
        final int end = regex.indexOf("\\E", escapedIndex + 1);
        yield end == -1 ? regex.length() - 1 : end + 1;
      }
      case 'p', 'P', 'x', 'N' -> {
        if (escapedIndex + 1 < regex.length() && regex.charAt(escapedIndex + 1) == '{') {
          final int end = regex.indexOf('}', escapedIndex + 2);
          if (end != -1) {
            yield end;
          }
        }
        yield escapedIndex;
      }
      case 'c' -> Math.min(escapedIndex + 1, regex.length() - 1);
      default -> escapedIndex;
    };
  }

  private static int skipClass(final String regex, final int opening) {
    int depth = 1;
    int firstMember = firstClassMember(regex, opening);
    for (int i = opening + 1; i < regex.length(); i++) {
      switch (regex.charAt(i)) {
        case '\\' -> {
          if (i + 1 < regex.length()) {
            i = skipEscape(regex, i + 1);
          }
        }
        case '[' -> {
          depth++;
          firstMember = firstClassMember(regex, i);
        }
        case ']' -> {
          // An initial ] (also after ^) is a literal class member.
          if (i != firstMember && --depth == 0) {
            return i;
          }
        }
        default -> {
          // Class contents are not regex operators.
        }
      }
    }
    return regex.length() - 1;
  }

  private static int firstClassMember(final String regex, final int opening) {
    final int next = opening + 1;
    return next < regex.length() && regex.charAt(next) == '^' ? next + 1 : next;
  }
}
