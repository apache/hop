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

package org.apache.hop.hop;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import picocli.CommandLine;

/**
 * Reads the KEY=VALUE pairs of the command line tools: the parameters of {@code hop-run} and the
 * system properties of {@code hop}, {@code hop-run} and {@code hop-server}.
 *
 * <p>Picocli can split an option as well, but only on a fixed separator, and it leaves the quotes
 * around a value. That is why the options don't set {@code split} and the pairs are read here.
 */
public final class KeyValueOptions {

  public static final String DEFAULT_SEPARATOR = ",";

  private static final char QUOTE = '"';

  private KeyValueOptions() {}

  /**
   * Split on the separator, except between double quotes. The quotes stay in the parts, and the
   * parts are not trimmed.
   *
   * @param text the text to split, for example {@code key1="value1,value2",key2=value2}
   * @param separator the separator, one or more characters
   * @return the parts, for example {@code key1="value1,value2"} and {@code key2=value2}
   */
  public static List<String> split(String text, String separator) {
    List<String> parts = new ArrayList<>();
    if (text == null) {
      return parts;
    }
    if (StringUtils.isEmpty(separator)) {
      parts.add(text);
      return parts;
    }
    boolean inQuotes = false;
    int start = 0;
    int i = 0;
    while (i < text.length()) {
      if (text.charAt(i) == QUOTE) {
        inQuotes = !inQuotes;
        i++;
      } else if (!inQuotes && text.startsWith(separator, i)) {
        parts.add(text.substring(start, i));
        i += separator.length();
        start = i;
      } else {
        i++;
      }
    }
    parts.add(text.substring(start));
    return parts;
  }

  /**
   * Remove one pair of double quotes around a value. {@code ""text""} keeps a pair: that is how a
   * value with quotes around it is passed.
   */
  public static String unquote(String value) {
    if (value != null
        && value.length() > 1
        && value.charAt(0) == QUOTE
        && value.charAt(value.length() - 1) == QUOTE) {
      return value.substring(1, value.length() - 1);
    }
    return value;
  }

  /**
   * Set the system properties given on the command line. A pair without a value is ignored, {@code
   * KEY=""} sets an empty value.
   *
   * @param options the values of the option, one for every time it was given. Can be null.
   * @param separator the separator between the pairs, null for a comma
   */
  public static void applySystemProperties(String[] options, String separator) {
    if (options == null) {
      return;
    }
    String pairSeparator = separator == null ? DEFAULT_SEPARATOR : separator;
    for (String option : options) {
      for (String pair : splitSystemProperties(option, pairSeparator)) {
        String key = StringUtils.substringBefore(pair, "=").trim();
        String value = StringUtils.substringAfter(pair, "=");
        if (!key.isEmpty() && !value.isEmpty()) {
          System.setProperty(key, unquote(value));
        }
      }
    }
  }

  /**
   * A quote that is never closed, as in {@code SIZE=5",COLOR=red}, is part of the value. It doesn't
   * hide the separators after it, as was the case when picocli split this option.
   */
  private static List<String> splitSystemProperties(String option, String separator) {
    if (StringUtils.countMatches(option, QUOTE) % 2 != 0 && !separator.isEmpty()) {
      return List.of(StringUtils.splitByWholeSeparatorPreserveAllTokens(option, separator));
    }
    return split(option, separator);
  }

  /**
   * Read the options of the tool itself before Hop is initialized. The options of the plugins are
   * not known yet: with the help option added, picocli doesn't fail on those.
   *
   * @param cmd a command line that is only used for this
   * @param args the arguments of the tool
   */
  public static void parseBeforeStartup(CommandLine cmd, String[] args) {
    if (args.length == 0) {
      return;
    }
    for (String arg : args) {
      if (arg.startsWith("-h") || arg.startsWith("--help")) {
        return;
      }
    }

    String[] helpArgs = new String[args.length + 1];
    System.arraycopy(args, 0, helpArgs, 0, args.length);
    helpArgs[args.length] = "-h";

    cmd.parseArgs(helpArgs);
  }
}
