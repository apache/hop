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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.encryption.ITwoWayPasswordEncoder;
import org.apache.hop.core.util.CredentialRedactor;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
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
 *   <li>In the JSON of a metadata object, the text value of a key that matches a pattern is
 *       redacted, unless it only refers to variables, such as {@code ${DB_PASSWORD}}: a variable
 *       name is no secret, and the person who reviews a proposal needs to see it.
 * </ul>
 *
 * <p>A pattern matches a whole name or value, ignoring case: {@code *} matches any text and {@code
 * ?} one character. {@code *PASSWORD*} matches every name or value that contains "password".
 */
public final class McpRedactor {
  public static final String REDACTED = "[redacted]";

  /** What a diff shows for a redacted value that the change replaces by another one. */
  public static final String REDACTED_CHANGED = "[redacted, changed]";

  /** How every text this server shows in place of a value starts. */
  public static final String PLACEHOLDER_START = "[redacted";

  /** What this server shows in place of a secret, for a message that refuses it. */
  static final String PLACEHOLDERS =
      REDACTED + ", " + REDACTED_CHANGED + " or " + CredentialRedactor.MASK;

  /**
   * What a log or a script shows in place of a secret, and not the asterisks of a comment: more of
   * them, or with the slash it starts or ends with.
   */
  private static final Pattern MASK =
      Pattern.compile("(?<!\\*|^/|[\\s>]/)\\*{8}(?!\\*|/[\\s<]|/$)");

  /** Encodes the same password to the same text, so that two encoded passwords can be compared. */
  private static final HopTwoWayPasswordEncoder COMPARABLE_ENCODER = new HopTwoWayPasswordEncoder();

  /** An element with text and no child elements: name, attributes, text. */
  private static final Pattern ELEMENT =
      Pattern.compile("<([A-Za-z_][\\w.:-]*)(\\s[^<>]*)?>([^<]++)</\\1>");

  /** A key with a text value, on one line of pretty-printed JSON: key, value. */
  private static final Pattern JSON_TEXT =
      Pattern.compile("\"((?:[^\"\\\\]++|\\\\.)*+)\"(\\s*+:\\s*+)\"((?:[^\"\\\\]++|\\\\.)*+)\"");

  /**
   * A text that only refers to variables: {@code ${NAME}}, {@code %%NAME%%} or a variable resolver
   * such as {@code #{vault:path:key}}, one or more of them and nothing else.
   */
  private static final Pattern ONLY_VARIABLES =
      Pattern.compile("(?:\\$\\{[^{}]+}|%%[^%]+%%|#\\{(?:[^{}]|\\$\\{[^{}]+})+})+");

  private final McpNamedSecrets namedSecrets =
      new McpNamedSecrets(name -> matches(name) || CredentialRedactor.isSensitiveName(name));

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
          matches(matcher.group(1)) && !matcher.group(3).isBlank()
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
    return redactDiff(diff, this::redactXml);
  }

  /**
   * A unified diff of the JSON of a metadata object as it may be served, redacted as {@link
   * #redactJson(String)} does.
   */
  public String redactJsonDiff(String diff) {
    return redactDiff(diff, this::redactJson);
  }

  private String redactDiff(String diff, UnaryOperator<String> redactLine) {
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
        served.add(redactLine.apply(line));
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
        removedRedacted.add(redactLine.apply(text));
      }
      for (int j = i; j < end; j++) {
        String text = lines.get(j).substring(1);
        String redacted = redactLine.apply(text);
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

  /**
   * The JSON of a metadata object as it may be served: the text value of each key that matches a
   * pattern is redacted unless it only refers to variables, and encoded passwords are.
   */
  public String redactJson(String json) {
    if (json == null) {
      return null;
    }
    Matcher matcher = JSON_TEXT.matcher(json);
    StringBuilder redacted = new StringBuilder();
    while (matcher.find()) {
      String replacement =
          matches(matcher.group(1)) && !isOnlyVariables(matcher.group(3))
              ? "\"" + matcher.group(1) + "\"" + matcher.group(2) + "\"" + REDACTED + "\""
              : matcher.group();
      matcher.appendReplacement(redacted, Matcher.quoteReplacement(replacement));
    }
    matcher.appendTail(redacted);
    return encodedPassword.matcher(redacted).replaceAll(REDACTED);
  }

  /**
   * Whether a text only refers to variables, such as {@code ${DB_PASSWORD}} or {@code
   * #{vault:db:password}}, and holds no value of its own.
   */
  public static boolean isOnlyVariables(String text) {
    return text != null && ONLY_VARIABLES.matcher(text).matches();
  }

  /**
   * Whether a text holds what this server shows in place of a value: {@link #REDACTED}, {@link
   * #REDACTED_CHANGED}, in any case, or the asterisks of a log or a script.
   */
  public static boolean holdsPlaceholder(String text) {
    return StringUtils.containsIgnoreCase(text, PLACEHOLDER_START)
        || (text != null && MASK.matcher(text).find());
  }

  /**
   * How often the XML of a pipeline or workflow holds what this server shows in place of a value,
   * in any case, encoded passwords included: Hop encodes a password property when it writes it, so
   * a placeholder written into one only shows once it is decoded.
   */
  public int placeholders(String xml) {
    String decoded =
        encodedPassword
            .matcher(xml)
            .replaceAll(
                m ->
                    Matcher.quoteReplacement(
                        StringUtils.defaultIfEmpty(decode(m.group()), m.group())));
    return StringUtils.countMatches(decoded.toLowerCase(Locale.ROOT), PLACEHOLDER_START)
        + (int) MASK.matcher(decoded).results().count();
  }

  /**
   * The XML with each encoded password encoded again by Hop's own encoder, which encodes the same
   * password to the same text. An encoder such as AES2 encodes a password differently on each save:
   * compared this way, only a password that changed differs. Not to be served unredacted.
   */
  public String comparable(String xml) {
    return encodedPassword
        .matcher(xml)
        .replaceAll(
            m -> {
              String decoded = decode(m.group());
              return Matcher.quoteReplacement(
                  decoded == null
                      ? m.group()
                      : Encr.PASSWORD_ENCRYPTED_PREFIX + COMPARABLE_ENCODER.encode(decoded, false));
            });
  }

  /**
   * An encoded password decoded by the encoder in use; {@code null} when it is other text that
   * starts the same way, such as "Encrypted data" in a description, which Hop's encoder decodes to
   * an empty text.
   */
  private static String decode(String encoded) {
    try {
      String decoded = Encr.decryptPasswordOptionallyEncrypted(encoded);
      return StringUtils.isEmpty(decoded) || decoded.equals(encoded) ? null : decoded;
    } catch (RuntimeException e) {
      // Not something the encoder in use wrote
      return null;
    }
  }

  /**
   * A copy of the variables for the checks whose findings this server serves, such as the reference
   * checks, which quote a connection name after resolving it. The copy leaves out the variables
   * whose names match a redact pattern, and leaves variable resolvers such as {@code
   * #{vault:db:password}} as they are written. A name such as {@code ${DB_PASSWORD}} then stays as
   * it is written, and the checks skip it, as they skip every name they can't resolve.
   *
   * @param variables the variables of the project
   */
  public IVariables checkVariables(IVariables variables) {
    IVariables copy = new CheckVariables();
    if (variables != null) {
      for (String name : variables.getVariableNames()) {
        if (!matches(name)) {
          copy.setVariable(name, variables.getVariable(name));
        }
      }
    }
    return copy;
  }

  /** Variables that resolve {@code ${NAME}}, {@code %%NAME%%} and hex, not variable resolvers. */
  private static final class CheckVariables extends Variables {
    @Override
    public synchronized String resolve(String text) {
      if (Utils.isEmpty(text)) {
        return text;
      }
      Map<String, String> values = new HashMap<>();
      for (String name : getVariableNames()) {
        values.put(name, getVariable(name));
      }
      return StringUtil.environmentSubstitute(text, values);
    }
  }

  /**
   * The result of a tool of another plugin as it may be served, whatever its shape: maps and lists
   * of texts, numbers and booleans, as JSON reads them. A text under a key that matches a pattern
   * is redacted unless it only refers to variables, every other text as {@link #redactXml} redacts
   * it.
   */
  public Object redactValue(Object value) {
    if (value instanceof String text) {
      return redactXml(text);
    }
    if (value instanceof Map<?, ?> map) {
      Map<Object, Object> redacted = new LinkedHashMap<>();
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        Object element = entry.getValue();
        if (element instanceof String text
            && entry.getKey() instanceof String key
            && matches(key)
            && !isOnlyVariables(text)) {
          redacted.put(key, REDACTED);
        } else {
          redacted.put(entry.getKey(), redactValue(element));
        }
      }
      return redacted;
    }
    if (value instanceof List<?> list) {
      List<Object> redacted = new ArrayList<>(list.size());
      for (Object element : list) {
        redacted.add(redactValue(element));
      }
      return redacted;
    }
    return value;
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

  /**
   * The values that no log or message may show: those of the variables whose names say they are
   * credentials, and of the others whose names match a redact pattern, except for flags such as
   * {@code true}.
   */
  Set<String> secretValues(IVariables variables) {
    Set<String> secrets = CredentialRedactor.secretValuesOf(variables);
    for (String name : variables.getVariableNames()) {
      String value = variables.getVariable(name);
      if (value != null
          && matches(name)
          && !CredentialRedactor.isSensitiveName(name)
          && BooleanUtils.toBooleanObject(value) == null) {
        secrets.add(value);
      }
    }
    return secrets;
  }

  /**
   * A log, a script or a setting without credentials.
   *
   * @param secrets values it may not show, see {@link #secretValues}
   */
  String redactLog(String text, Set<String> secrets) {
    return redactXml(namedSecrets.redact(CredentialRedactor.redact(text, secrets)));
  }
}
