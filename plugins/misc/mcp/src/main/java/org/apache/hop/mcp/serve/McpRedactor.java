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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.io.JsonStringEncoder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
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
 *   <li>In the JSON of a metadata object, the text value of a key that matches a pattern, or that
 *       its type marks as a secret, is redacted, unless it only refers to variables, such as {@code
 *       ${DB_PASSWORD}}: a variable name is no secret, and the person who reviews a proposal needs
 *       to see it. So is a value in a list of names and values, such as that of a variable {@code
 *       DB_PASSWORD}. Credentials in its other texts are redacted too, such as {@code password=...}
 *       in a JDBC URL.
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

  /** Encodes the same password to the same text, so that two encoded passwords can be compared. */
  private static final HopTwoWayPasswordEncoder COMPARABLE_ENCODER = new HopTwoWayPasswordEncoder();

  /** An element with text and no child elements, on one line: name, attributes, text. */
  private static final Pattern ELEMENT =
      Pattern.compile("<([A-Za-z_][\\w.:-]*)(\\s[^<>]*)?>([^<\\r\\n]+)</\\1>");

  /**
   * A text in JSON, on one line: a key, what is between it and its value, and the value when that
   * is a text; or only a text, which is an element of a list.
   */
  private static final Pattern JSON_TEXT =
      Pattern.compile(
          "\"((?:[^\"\\\\]++|\\\\.)*+)\"(?:(\\s*+:\\s*+)(?:\"((?:[^\"\\\\]++|\\\\.)*+)\")?+)?+");

  /** A brace or bracket in JSON, or a text as {@link #JSON_TEXT} has it. */
  private static final Pattern JSON_TOKEN = Pattern.compile("[{}\\[\\]]|" + JSON_TEXT.pattern());

  /** The keys of a name in a list of names and values, such as variables or Spark settings. */
  private static final List<String> NAME_KEYS = List.of("name", "key", "parameter", "property");

  /** The key of the value that goes with it. */
  static final String VALUE_KEY = "value";

  /**
   * A text that only refers to variables: {@code ${NAME}}, {@code %%NAME%%} or a variable resolver
   * such as {@code #{vault:path:key}}, one or more of them and nothing else.
   */
  private static final Pattern ONLY_VARIABLES =
      Pattern.compile("(?:\\$\\{[^{}]+}|%%[^%]+%%|#\\{(?:[^{}]|\\$\\{[^{}]+})+})+");

  /** The user info of a URL, up to the last {@code @} of its authority: a user, a password. */
  private static final Pattern USER_INFO =
      Pattern.compile("(?<=://)([^/?#:\\r\\n]*)(:[^/?#\\r\\n]*)?@");

  /**
   * User info with a {@code /}, {@code ?} or {@code #} in the password, which should have been
   * encoded: what follows the first colon is no port.
   */
  private static final Pattern RAW_USER_INFO =
      Pattern.compile(
          "(?<=://)([^/?#:\\r\\n]*)"
              + "(:(?!(?:\\d+|\\$\\{[^{}]+}|%%[^%]+%%)(?:[/?#;]|$))[^\\r\\n]*)@");

  /** What only looks like user info: a host with options, {@code //host:1433;user=me@corp}. */
  private static final Pattern HOST_WITH_OPTIONS =
      Pattern.compile("[\\w.\\\\-]*(?::\\d+)?;[^=]*=.*");

  /** The user and password in a JDBC URL of Oracle: {@code jdbc:oracle:thin:scott/tiger@host}. */
  private static final Pattern ORACLE_USER_INFO =
      Pattern.compile("(?i)(?<=jdbc:oracle:(?:thin|oci8?|kprb):)([^/@\\r\\n]*)(/[^\\r\\n]*)@");

  /**
   * The name of a value, as in the query of a URL or the options of a JDBC URL, but not in SQL such
   * as {@code WHERE key='17'}.
   */
  private static final Pattern VALUE_NAME =
      Pattern.compile("(?<![\\w.%\\[\\]-])(?!(?i:key)=[\"'])([\\w.%\\[\\]-]++)=");

  /** The value that goes with it, which can have spaces, or a {@code ;} in quotes or braces. */
  private static final Pattern VALUE =
      Pattern.compile("\"[^\"\\r\\n]*\"?|'[^'\\r\\n]*'?|\\{[^{}]*}|[^&;\"'\\r\\n]*");

  /**
   * What an authorization header sends: {@code Bearer} and a token, or {@code Basic} and Base64
   * text, which an ordinary word after "basic" is not.
   */
  private static final Pattern AUTHORIZATION =
      Pattern.compile(
          "((?i:\\bBearer)\\s+|(?i:\\bBasic)\\s+(?=[a-zA-Z]+[A-Z0-9+/=]))[\\w.~+/=-]{8,}");

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final List<Pattern> patterns;
  private final Pattern encodedPassword;

  /** The prefixes of an encoded password, without spaces: what an empty one is stored as. */
  private final Set<String> encodedPrefixes;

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
    Set<String> prefixes = encodedPasswordPrefixes();
    encodedPassword = encodedPasswordPattern(prefixes);
    encodedPrefixes = prefixes.stream().map(String::trim).collect(Collectors.toSet());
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
    return redactDiff(diff, (line, text) -> redactXml(text));
  }

  /** A unified diff of the JSON of a metadata object, redacted as {@link #redactJson(String)}. */
  public String redactJsonDiff(String diff) {
    return redactJsonDiff(diff, key -> false);
  }

  /**
   * A unified diff of the JSON of a metadata object as it may be served, redacted as {@link
   * #redactJson(String, Predicate)} does.
   */
  public String redactJsonDiff(String diff, Predicate<String> secretKey) {
    if (diff == null) {
      return null;
    }
    Set<Position> secrets = namedSecrets(diff.lines().toList());
    return redactDiff(diff, (line, text) -> redactJson(line, text, secretKey, secrets));
  }

  /** Redacts the text of a line of a diff, given its number. */
  @FunctionalInterface
  private interface ILineRedactor {
    String redact(int line, String text);
  }

  private String redactDiff(String diff, ILineRedactor redactLine) {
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
        served.add(redactLine.redact(i, line));
        i++;
        continue;
      }
      // A change: the removed and added lines between two context lines
      List<String> removed = new ArrayList<>();
      Set<String> removedRedacted = new LinkedHashSet<>();
      int end = i;
      while (end < lines.size()
          && (lines.get(end).startsWith("-") || lines.get(end).startsWith("+"))) {
        if (lines.get(end).startsWith("-")) {
          removed.add(lines.get(end).substring(1));
          removedRedacted.add(redactLine.redact(end, lines.get(end).substring(1)));
        }
        end++;
      }
      for (int j = i; j < end; j++) {
        String text = lines.get(j).substring(1);
        String redacted = redactLine.redact(j, text);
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

  /** The JSON of a metadata object as it may be served, when no more is known about its keys. */
  public String redactJson(String json) {
    return redactJson(json, key -> false);
  }

  /**
   * The JSON of a metadata object as it may be served: the text value of each key that holds a
   * secret is redacted unless it is empty or only refers to variables, as is a value whose name
   * next to it is that of a secret, encoded passwords are, and the credentials in other texts are,
   * such as in a URL. A text that holds JSON itself, as a list of SSH jump hosts is stored, is
   * redacted the same way.
   *
   * @param secretKey the keys that hold a secret on top of those that match a pattern, such as the
   *     passwords of the metadata type
   */
  public String redactJson(String json, Predicate<String> secretKey) {
    if (json == null) {
      return null;
    }
    NamedSecrets secrets = new NamedSecrets();
    secrets.read(0, json);
    secrets.next("");
    return redactJson(0, json, secretKey, secrets.found);
  }

  /**
   * JSON, or a line of a diff of it, as it may be served.
   *
   * @param line the number of the line, 0 for JSON as a whole
   * @param namedSecrets where the values are that the name next to them says are a secret
   */
  private String redactJson(
      int line, String json, Predicate<String> secretKey, Set<Position> namedSecrets) {
    String redacted =
        changeTexts(
            json,
            (key, text, start) -> {
              if (key != null
                  && (matches(key)
                      || secretKey.test(key)
                      || namedSecrets.contains(new Position(line, start)))) {
                return isEmptyPassword(text) ? "" : isOnlyVariables(text) ? text : REDACTED;
              }
              return redactCredentials(holdsJson(text) ? redactJson(text, secretKey) : text);
            });
    return encodedPassword.matcher(redacted).replaceAll(REDACTED);
  }

  /** Where the text of a value starts: the number of its line, and the place in that line. */
  private record Position(int line, int start) {}

  /** The named secrets in a diff of JSON, on each side of it. */
  private Set<Position> namedSecrets(List<String> diff) {
    NamedSecrets before = new NamedSecrets();
    NamedSecrets after = new NamedSecrets();
    boolean inHunk = false;
    for (int i = 0; i < diff.size(); i++) {
      String line = diff.get(i);
      if (line.startsWith("@@")) {
        before.next("");
        after.next("");
        inHunk = true;
      } else if (inHunk && line.startsWith("-")) {
        before.read(i, line.substring(1));
      } else if (inHunk && line.startsWith("+")) {
        after.read(i, line.substring(1));
      } else if (inHunk) {
        before.read(i, line);
        after.read(i, line);
      }
    }
    before.next("");
    after.next("");
    before.found.addAll(after.found);
    return before.found;
  }

  /**
   * Finds the secrets that aren't under a key of their own but have their name next to them, as in
   * {@code {"name": "DB_PASSWORD", "value": "..."}}. It reads JSON as a whole, or the lines of one
   * side of a diff.
   *
   * <p>A name and its value are between the same two braces. When there is no name there, and they
   * are not those of one object, the value counts as a secret: a hunk can leave its name out.
   */
  private final class NamedSecrets {
    private final Set<Position> found = new HashSet<>();

    // What is read since the last brace or bracket
    private final List<Position> values = new ArrayList<>();
    private boolean startsObject;
    private boolean named;
    private boolean secret;

    void read(int line, String json) {
      Matcher token = JSON_TOKEN.matcher(json);
      while (token.find()) {
        if (token.group(1) == null) {
          next(token.group());
        } else if (token.group(3) != null) {
          String key = unescape(token.group(1));
          if (VALUE_KEY.equals(key)) {
            values.add(new Position(line, token.start(3)));
          } else if (NAME_KEYS.contains(key)) {
            named = true;
            secret |= isSecretName(unescape(token.group(3)));
          }
        }
      }
    }

    /**
     * @param brace the brace or bracket that is read, or an empty text where the lines end
     */
    void next(String brace) {
      boolean isObject = startsObject && brace.equals("}");
      if (secret || (!named && !isObject)) {
        found.addAll(values);
      }
      values.clear();
      startsObject = brace.equals("{");
      named = false;
      secret = false;
    }
  }

  /** Whether a name, such as that of a variable, says that its value is a secret. */
  private boolean isSecretName(String name) {
    return matches(name) || CredentialRedactor.isSensitiveName(name);
  }

  /**
   * The name of the value in an object that has both, as in {@code {"name": "DB_PASSWORD", "value":
   * "..."}}; null for any other JSON.
   */
  static String valueName(JsonNode json) {
    if (json.path(VALUE_KEY).isTextual()) {
      for (String key : NAME_KEYS) {
        if (json.path(key).isTextual()) {
          return json.path(key).asText();
        }
      }
    }
    return null;
  }

  /** Gives what a text in JSON becomes. */
  @FunctionalInterface
  private interface ITextChange {
    /**
     * @param key its key, null for an element of a list
     * @param start where the text of a key starts
     */
    String apply(String key, String text, int start);
  }

  /** Changes the texts in JSON, or in a line of it, and leaves everything else as it is written. */
  private static String changeTexts(String json, ITextChange change) {
    Matcher matcher = JSON_TEXT.matcher(json);
    StringBuilder changed = new StringBuilder();
    while (matcher.find()) {
      String key = matcher.group(2) == null ? null : matcher.group(1);
      String value = key == null ? matcher.group(1) : matcher.group(3);
      if (value == null) {
        // The key of a number, an object or a list
        continue;
      }
      String text = unescape(value);
      String becomes = change.apply(key == null ? null : unescape(key), text, matcher.start(3));
      if (!becomes.equals(text)) {
        String start = key == null ? "" : "\"" + key + "\"" + matcher.group(2);
        matcher.appendReplacement(
            changed, Matcher.quoteReplacement(start + "\"" + escape(becomes) + "\""));
      }
    }
    matcher.appendTail(changed);
    return changed.toString();
  }

  /** Whether a text holds a JSON list or object, as Hop stores the SSH jump hosts. */
  static boolean holdsJson(String text) {
    return StringUtils.startsWithAny(text.stripLeading(), "[", "{");
  }

  /** Whether the text of a password property holds no password: Hop encodes an empty one too. */
  boolean isEmptyPassword(String text) {
    return text.isEmpty() || encodedPrefixes.contains(text.trim());
  }

  /**
   * A text without the credentials that sit in it, such as the password of a user in a URL or
   * {@code password=...} in the options of a JDBC URL. One that only refers to variables stays: it
   * is no secret, and says which variable holds it.
   */
  private String redactCredentials(String text) {
    String redacted = redactUserInfo(USER_INFO, text);
    redacted = redactUserInfo(RAW_USER_INFO, redacted);
    redacted = redactUserInfo(ORACLE_USER_INFO, redacted);
    redacted = redactNamedValues(redacted);
    return AUTHORIZATION.matcher(redacted).replaceAll("$1" + Matcher.quoteReplacement(REDACTED));
  }

  /** A user without a password is redacted too: it can be a token. */
  private static String redactUserInfo(Pattern pattern, String text) {
    return pattern
        .matcher(text)
        .replaceAll(
            m -> {
              String userInfo = StringUtils.chop(m.group());
              String secret = m.group(2) == null ? m.group(1) : m.group(2).substring(1);
              boolean keep =
                  secret.isEmpty()
                      || isOnlyVariables(secret)
                      || HOST_WITH_OPTIONS.matcher(userInfo).matches();
              return Matcher.quoteReplacement(keep ? m.group() : REDACTED + "@");
            });
  }

  /** The values whose name says they are a secret, up to where the next value starts. */
  private String redactNamedValues(String text) {
    Matcher name = VALUE_NAME.matcher(text);
    Matcher value = VALUE.matcher(text);
    StringBuilder redacted = new StringBuilder();
    int done = 0;
    while (name.find()) {
      if (name.start() < done || !isSecretName(name.group(1))) {
        continue;
      }
      value.region(name.end(), text.length());
      String secret = value.lookingAt() ? StringUtils.strip(value.group(), "\"'") : "";
      if (!secret.isEmpty() && !isOnlyVariables(secret)) {
        redacted.append(text, done, name.end()).append(REDACTED);
        done = value.end();
      }
    }
    return redacted.append(text, done, text.length()).toString();
  }

  /** The text of a JSON string, from between its quotes. */
  private static String unescape(String json) {
    try {
      return MAPPER.readValue("\"" + json + "\"", String.class);
    } catch (JsonProcessingException e) {
      // Not JSON after all, such as a line of another text
      return json;
    }
  }

  /** A text as it goes between the quotes of a JSON string. */
  private static String escape(String text) {
    return new String(JsonStringEncoder.getInstance().quoteAsString(text));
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
   * #REDACTED_CHANGED}, in any case.
   */
  public static boolean holdsPlaceholder(String text) {
    return StringUtils.containsIgnoreCase(text, PLACEHOLDER_START);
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
    return StringUtils.countMatches(decoded.toLowerCase(Locale.ROOT), PLACEHOLDER_START);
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

  /** The JSON of a metadata object with its encoded passwords as {@link #comparable} has them. */
  public String comparableJson(String json) {
    return changeTexts(
        json, (key, text, start) -> holdsJson(text) ? comparableJson(text) : comparable(text));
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

  /** Hop's own prefix, {@code Encrypted }, and the prefixes of the password encoder in use. */
  private static Set<String> encodedPasswordPrefixes() {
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
    return prefixes;
  }

  /** An encoded password: one of the prefixes, followed by the encoded text. */
  private static Pattern encodedPasswordPattern(Set<String> prefixes) {
    List<String> alternatives = new ArrayList<>();
    for (String prefix : prefixes) {
      alternatives.add(Pattern.quote(prefix));
    }
    return Pattern.compile("(?:" + String.join("|", alternatives) + ")[0-9A-Za-z+/=]+");
  }
}
