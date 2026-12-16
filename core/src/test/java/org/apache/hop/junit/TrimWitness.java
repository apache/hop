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

package org.apache.hop.junit;

import org.apache.hop.core.Const;
import org.apache.hop.core.row.IValueMeta;

/**
 * A value to check how a transform trims: every character Hop trims on both sides of a core that
 * starts and ends with a character Hop keeps.
 *
 * <p>The core holds characters that other trims treat differently, so a transform that trims with
 * {@link String#trim()}, {@link String#strip()}, the regular expression {@code \s} or {@code
 * StringUtils.strip} instead of {@link Const#trim(String)} gives a different result: {@code
 * String.trim()} removes NUL and ESC, the others keep the no-break spaces or the information
 * separators.
 *
 * @param spaces the characters Hop trims, as they appear around the core
 * @param core the value that is left after trimming both sides
 */
public record TrimWitness(String spaces, String core) {

  /**
   * Every character {@link Const#isSpace(char)} accepts: tab, line feed, line tabulation, form
   * feed, carriage return, the information separators U+001C to U+001F, space, and the Unicode
   * space separators (no-break spaces included).
   */
  public static final String HOP_SPACES =
      "\t\n\u000B\f\r\u001C\u001D\u001E\u001F \u00A0\u1680"
          + "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200A"
          + "\u2028\u2029\u202F\u205F\u3000";

  /**
   * The characters of {@link #HOP_SPACES} that an XML 1.0 document can carry as text. XML forbids
   * most C0 control characters and turns a carriage return into a line feed.
   */
  public static final String HOP_SPACES_XML =
      "\t\n \u00A0\u1680"
          + "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200A"
          + "\u2028\u2029\u202F\u205F\u3000";

  /** All characters Hop trims, around NUL and ESC, which String.trim() would remove too. */
  public static final TrimWitness ALL =
      new TrimWitness(HOP_SPACES, "\u0000" + HOP_SPACES + "x y" + HOP_SPACES + "\u001B");

  /** For XML: no control characters, a zero width space (not trimmed) at both ends of the core. */
  public static final TrimWitness XML =
      new TrimWitness(
          HOP_SPACES_XML, "\u200B" + HOP_SPACES_XML + "x y" + HOP_SPACES_XML + "\u200B");

  /** The value to read or process. */
  public String value() {
    return spaces + core + spaces;
  }

  /**
   * The value as Hop trims it today.
   *
   * @param trimType one of {@link IValueMeta#TRIM_TYPE_NONE}, LEFT, RIGHT or BOTH
   */
  public String trimmed(int trimType) {
    return switch (trimType) {
      case IValueMeta.TRIM_TYPE_LEFT -> core + spaces;
      case IValueMeta.TRIM_TYPE_RIGHT -> spaces + core;
      case IValueMeta.TRIM_TYPE_BOTH -> core;
      default -> value();
    };
  }
}
