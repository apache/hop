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

package org.apache.hop.mcp.serve;

import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.util.CredentialRedactor;

/**
 * Masks the secrets in a script, a log or a setting that come after their name, and that {@link
 * CredentialRedactor} leaves: it takes a quote for the end of a value.
 *
 * <ul>
 *   <li>a text in quotes with only punctuation in between, such as {@code password = "..."}, {@code
 *       "password": "..."} and {@code getenv("PASSWORD", "...")};
 *   <li>the word right after {@code =} or after an option, such as {@code --token ...}.
 * </ul>
 *
 * <p>A private key is masked wherever it is. Every line stays where it is.
 */
final class McpNamedSecrets {
  /** A name that something follows: punctuation or, for an option such as --token, a word. */
  private static final Pattern NAME =
      Pattern.compile(
          "(?<![\\p{L}\\p{N}_.%-])(?:[\\p{L}\\p{N}_.%-]++(?=[ \\t]*[^\\p{L}\\p{N}\\s])"
              + "|-[\\p{L}\\p{N}_.-]++(?=[ \\t]))");

  /**
   * What is between a name and a text in quotes: a comma only after a name in quotes. The name can
   * have a type, as in {@code password: str = "..."}, and the text a letter, as in {@code N'...'}.
   */
  private static final Pattern BEFORE_QUOTES =
      Pattern.compile(
          "(?:[\"'`][^\\p{L}\\p{N}\"'`\\r\\n]{1,10}"
              + "|(?:\\s*:\\s*\\w+)?[^\\p{L}\\p{N}\"'`\\r\\n,]{1,10})"
              + "\\p{L}{0,2}(\"\"\"|'''|[\"'`])");

  private static final Pattern AFTER_EQUALS = Pattern.compile("=([^&#;\\s\"',)]+)");
  private static final Pattern AFTER_OPTION =
      Pattern.compile("[ \\t]+([^\\s\"'`;|&<>()$-][^\\s\"'`;|&<>()]*)");

  private static final Pattern PRIVATE_KEY =
      Pattern.compile(
          "(?s)-----BEGIN ([A-Z ]*)PRIVATE KEY-----.*?(?:-----END \\1PRIVATE KEY-----|\\z)");

  private final Predicate<String> isSecretName;

  /**
   * @param isSecretName whether a name says that its value is a secret
   */
  McpNamedSecrets(Predicate<String> isSecretName) {
    this.isSecretName = isSecretName;
  }

  /** Where a value is in a text, and what is shown in its place. */
  private record Value(int start, int end, String shown) {}

  /**
   * @param text what {@link CredentialRedactor} made of it
   */
  String redact(String text) {
    StringBuilder redacted = new StringBuilder(text.length());
    Matcher name = NAME.matcher(text);
    int done = 0;
    while (name.find()) {
      if (name.start() < done || !isSecretName.test(name.group())) {
        continue;
      }
      Value value = valueAfter(name, text);
      if (value != null) {
        redacted.append(text, done, value.start()).append(value.shown());
        done = value.end();
      }
    }
    redacted.append(text, done, text.length());
    return PRIVATE_KEY
        .matcher(redacted)
        .replaceAll(key -> Matcher.quoteReplacement(mask(key.group())));
  }

  private static Value valueAfter(Matcher name, String text) {
    Matcher quotes = BEFORE_QUOTES.matcher(text).region(name.end(), text.length());
    if (quotes.lookingAt()) {
      int start = quotes.start(1);
      int end = endOfQuotes(text, quotes.end(), quotes.group(1));
      if (end < 0) {
        return null;
      }
      String secret = text.substring(quotes.end(), end);
      String shown = quotes.group(1) + masked(secret) + quotes.group(1);
      int mask = start - CredentialRedactor.MASK.length();
      // NAME=********"...", as CredentialRedactor found nothing before the quote
      return text.startsWith(CredentialRedactor.MASK, mask)
          ? new Value(mask, end + quotes.group(1).length(), shown)
          : new Value(start, end + quotes.group(1).length(), shown);
    }
    boolean option = name.group().startsWith("-") && text.charAt(name.end()) != '=';
    Matcher word =
        (option ? AFTER_OPTION : AFTER_EQUALS).matcher(text).region(name.end(), text.length());
    return word.lookingAt() ? new Value(word.start(1), word.end(1), masked(word.group(1))) : null;
  }

  /** Where a text in quotes ends, or -1. A backslash keeps a quote in it, and so do two of them. */
  private static int endOfQuotes(String text, int start, String quotes) {
    boolean oneLine = "\"".equals(quotes) || "'".equals(quotes);
    for (int i = start; i < text.length(); i++) {
      char c = text.charAt(i);
      if (oneLine && (c == '\n' || c == '\r')) {
        return -1;
      }
      if (c == '\\' || (oneLine && text.startsWith(quotes + quotes, i))) {
        i++;
      } else if (text.startsWith(quotes, i)) {
        return i;
      }
    }
    return -1;
  }

  private static String masked(String secret) {
    return McpRedactor.isOnlyVariables(secret) ? secret : mask(secret);
  }

  /** The same number of lines. */
  private static String mask(String secret) {
    return secret.replaceAll("[^\\r\\n]+", Matcher.quoteReplacement(CredentialRedactor.MASK));
  }
}
