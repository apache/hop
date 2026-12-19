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

package org.apache.hop.mcp.serve;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.encryption.ITwoWayPasswordEncoder;
import org.apache.hop.mcp.store.HarvestNode;

/**
 * Keeps secrets out of what {@code hop mcp serve} returns. A harvest stores no values, so this is a
 * second line of defence:
 *
 * <ul>
 *   <li>A node whose name matches a redact pattern, such as a variable {@code DB_PASSWORD}, keeps
 *       its id, label and name; its description and property values are redacted.
 *   <li>A property whose name or value matches a pattern, and a description that matches one, is
 *       redacted.
 *   <li>A password encoded by Hop, such as {@code Encrypted 2be98afc86aa7f2e4cb79ce10df90acde}, is
 *       redacted wherever it appears.
 *   <li>In the XML of a pipeline or workflow, the text of an element whose name matches a pattern,
 *       such as {@code <password>}, is redacted.
 * </ul>
 *
 * <p>A pattern matches a whole name or value, ignoring case: {@code *} matches any text and {@code
 * ?} one character. {@code *PASSWORD*} matches every name or value that contains "password".
 */
public final class McpRedactor {
  public static final String REDACTED = "[redacted]";

  /** What a diff shows for a redacted value that the change replaces by another one. */
  public static final String REDACTED_CHANGED = "[redacted, changed]";

  /** An element with text and no child elements, on one line: name, attributes, text. */
  private static final Pattern ELEMENT =
      Pattern.compile("<([A-Za-z_][\\w.:-]*)(\\s[^>]*)?>([^<\\r\\n]+)</\\1>");

  private final List<Pattern> patterns;
  private final Pattern encodedPassword;

  /**
   * @param redactPatterns comma-separated patterns, such as {@code *PASSWORD*,*TOKEN*}; may be
   *     empty
   */
  public McpRedactor(String redactPatterns) {
    patterns = new ArrayList<>();
    for (String pattern : StringUtils.split(StringUtils.defaultString(redactPatterns), ',')) {
      if (StringUtils.isNotBlank(pattern)) {
        patterns.add(glob(pattern.trim()));
      }
    }
    encodedPassword = encodedPasswordPattern();
  }

  /** Whether a name or value matches one of the redact patterns. */
  public boolean matches(String text) {
    if (text == null) {
      return false;
    }
    for (Pattern pattern : patterns) {
      if (pattern.matcher(text).matches()) {
        return true;
      }
    }
    return false;
  }

  /** A text as it may be served: redacted when it matches a pattern, without encoded passwords. */
  public String redact(String text) {
    if (text == null) {
      return null;
    }
    if (matches(text)) {
      return REDACTED;
    }
    return encodedPassword.matcher(text).replaceAll(REDACTED);
  }

  /**
   * The XML of a pipeline or workflow, or a diff of one, as it may be served: the text of each
   * element whose name matches a pattern is redacted, and encoded passwords are.
   */
  public String redactXml(String xml) {
    if (xml == null) {
      return null;
    }
    Matcher matcher = ELEMENT.matcher(xml);
    StringBuilder redacted = new StringBuilder();
    while (matcher.find()) {
      String replacement =
          matches(matcher.group(1))
              ? matcher.group().substring(0, matcher.start(3) - matcher.start())
                  + REDACTED
                  + "</"
                  + matcher.group(1)
                  + ">"
              : matcher.group();
      matcher.appendReplacement(redacted, Matcher.quoteReplacement(replacement));
    }
    matcher.appendTail(redacted);
    return encodedPassword.matcher(redacted).replaceAll(REDACTED);
  }

  /**
   * A unified diff of a pipeline or workflow as it may be served, redacted as {@link
   * #redactXml(String)} does. An added line that only differs from a removed line of the same
   * change in redacted text shows {@link #REDACTED_CHANGED}, so that a changed secret doesn't look
   * unchanged.
   */
  public String redactDiff(String diff) {
    if (diff == null) {
      return null;
    }
    List<String> lines = diff.lines().toList();
    List<String> served = new ArrayList<>(lines.size());
    boolean inHunk = false;
    int i = 0;
    while (i < lines.size()) {
      String line = lines.get(i);
      if (line.startsWith("@@")) {
        inHunk = true;
      }
      if (!inHunk || !(line.startsWith("-") || line.startsWith("+"))) {
        served.add(redactXml(line));
        i++;
        continue;
      }
      // A change: the removed and added lines between two context lines
      List<String> removed = new ArrayList<>();
      int end = i;
      while (end < lines.size()
          && (lines.get(end).startsWith("-") || lines.get(end).startsWith("+"))) {
        if (lines.get(end).startsWith("-")) {
          removed.add(lines.get(end).substring(1));
        }
        end++;
      }
      Set<String> removedRedacted = new LinkedHashSet<>();
      for (String text : removed) {
        removedRedacted.add(redactXml(text));
      }
      for (int j = i; j < end; j++) {
        String text = lines.get(j).substring(1);
        String redacted = redactXml(text);
        if (lines.get(j).startsWith("+")
            && redacted.contains(REDACTED)
            && !removed.contains(text)
            && removedRedacted.contains(redacted)) {
          redacted = redacted.replace(REDACTED, REDACTED_CHANGED);
        }
        served.add(lines.get(j).charAt(0) + redacted);
      }
      i = end;
    }
    return String.join("\n", served) + (diff.endsWith("\n") ? "\n" : "");
  }

  /** How often a text holds {@link #REDACTED}. */
  public static int placeholders(String text) {
    return StringUtils.countMatches(text, REDACTED);
  }

  /** A node as it may be served. */
  public HarvestNode redact(HarvestNode node) {
    boolean secretName = matches(node.name());
    Map<String, String> properties = new LinkedHashMap<>();
    for (Map.Entry<String, String> property : node.properties().entrySet()) {
      String value = property.getValue();
      if (value != null && (secretName || matches(property.getKey()))) {
        value = REDACTED;
      }
      properties.put(property.getKey(), redact(value));
    }
    String textContent = node.textContent();
    if (textContent != null) {
      textContent = secretName ? REDACTED : redact(textContent);
    }
    return new HarvestNode(
        node.id(),
        node.project(),
        node.label(),
        node.name(),
        node.sourceId(),
        properties,
        textContent);
  }

  /** A glob as a regular expression that matches a whole text, ignoring case. */
  static Pattern glob(String glob) {
    StringBuilder regex = new StringBuilder();
    StringBuilder literal = new StringBuilder();
    for (char c : glob.toCharArray()) {
      if (c == '*' || c == '?') {
        if (!literal.isEmpty()) {
          regex.append(Pattern.quote(literal.toString()));
          literal.setLength(0);
        }
        regex.append(c == '*' ? ".*" : ".");
      } else {
        literal.append(c);
      }
    }
    if (!literal.isEmpty()) {
      regex.append(Pattern.quote(literal.toString()));
    }
    return Pattern.compile(
        regex.toString(), Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.DOTALL);
  }

  /**
   * Hop's own prefix, {@code Encrypted }, and the prefixes of the password encoder in use, each
   * followed by the encoded text.
   */
  private static Pattern encodedPasswordPattern() {
    Set<String> prefixes = new LinkedHashSet<>();
    prefixes.add(Encr.PASSWORD_ENCRYPTED_PREFIX);
    ITwoWayPasswordEncoder encoder = Encr.getEncoder();
    if (encoder != null && encoder.getPrefixes() != null) {
      for (String prefix : encoder.getPrefixes()) {
        if (StringUtils.isNotBlank(prefix)) {
          prefixes.add(prefix);
        }
      }
    }
    List<String> alternatives = new ArrayList<>();
    for (String prefix : prefixes) {
      alternatives.add(Pattern.quote(prefix));
    }
    return Pattern.compile("(?:" + String.join("|", alternatives) + ")[0-9A-Za-z+/=]+");
  }
}
