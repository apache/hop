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
package org.apache.hop.pipeline.transforms.languagemodelchat.internals;

import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ui.i18nUtil.i18n;

import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;

/**
 * A prompt text with <code>{{field:name}}</code> placeholders, resolved against the fields of the
 * current row. Only used when the transform's "Resolve placeholders in prompt" option is enabled;
 * chat JSON input is never templated.
 *
 * <p>Semantics:
 *
 * <ul>
 *   <li><code>{{field:name}}</code> inserts the value of field <code>name</code>: null becomes an
 *       empty string, non-String values use their ValueMeta string conversion. Whitespace around
 *       the keyword and the name is ignored.
 *   <li>Resolution is a single pass: inserted values are never re-scanned, so a field value
 *       containing <code>{{field:...}}</code> stays literal.
 *   <li><code>\{{</code> escapes a literal <code>{{</code>; <code>\\{{</code> is a literal
 *       backslash followed by a placeholder.
 *   <li>Every other <code>{{...}}</code> shape stays literal text, so prompts written before
 *       templating existed keep passing through unchanged.
 *   <li>An unknown field name, or a placeholder with an empty field name, throws an HopException.
 * </ul>
 */
public class PromptTemplate {

  private final List<Segment> segments;

  private PromptTemplate(List<Segment> segments) {
    this.segments = segments;
  }

  private sealed interface Segment permits Literal, Placeholder {}

  private record Literal(String text) implements Segment {}

  private record Placeholder(String reference) implements Segment {}

  public static PromptTemplate parse(String template) throws HopException {
    List<Segment> segments = new ArrayList<>();
    StringBuilder literal = new StringBuilder();
    int i = 0;
    int n = template.length();
    while (i < n) {
      char c = template.charAt(i);
      if (c == '\\') {
        if (i + 3 < n
            && template.charAt(i + 1) == '\\'
            && template.charAt(i + 2) == '{'
            && template.charAt(i + 3) == '{') {
          // \\{{ is a literal backslash followed by a placeholder.
          literal.append('\\');
          i += 2;
          continue;
        }
        if (i + 2 < n && template.charAt(i + 1) == '{' && template.charAt(i + 2) == '{') {
          // \{{ escapes a literal {{.
          literal.append("{{");
          i += 3;
          continue;
        }
        literal.append(c);
        i++;
        continue;
      }
      if (c == '{' && i + 1 < n && template.charAt(i + 1) == '{') {
        int close = placeholderClose(template, i);
        if (close < 0) {
          // Not a {{field:...}} placeholder. Advance a single character so an overlapping
          // {{{field:...}}} still matches at the next brace, and so a placeholder without a
          // closing }} stays literal text.
          literal.append(c);
          i++;
          continue;
        }
        String reference = template.substring(placeholderReferenceStart(template, i), close).trim();
        if (reference.isEmpty()) {
          throw new HopException(
              i18n(
                  "LanguageModelChat.PromptTemplate.MalformedPlaceholder",
                  template.substring(i, close + 2)));
        }
        if (literal.length() > 0) {
          segments.add(new Literal(literal.toString()));
          literal.setLength(0);
        }
        segments.add(new Placeholder(reference));
        i = close + 2;
        continue;
      }
      literal.append(c);
      i++;
    }
    if (literal.length() > 0) {
      segments.add(new Literal(literal.toString()));
    }
    return new PromptTemplate(segments);
  }

  /**
   * Returns the index of the closing }} of the {{field:...}} placeholder starting at {@code start},
   * or -1 when the text at {@code start} is not such a placeholder. Only the keyword {@code field}
   * opens a placeholder; every other {{...}} shape is literal text.
   */
  private static int placeholderClose(String template, int start) {
    int n = template.length();
    int j = start + 2;
    j = skipWhitespace(template, j);
    int kindStart = j;
    while (j < n && isKindChar(template.charAt(j))) {
      j++;
    }
    if (!"field".equals(template.substring(kindStart, j))) {
      return -1;
    }
    j = skipWhitespace(template, j);
    if (j >= n || template.charAt(j) != ':') {
      return -1;
    }
    j = skipWhitespace(template, j + 1);
    return template.indexOf("}}", j);
  }

  /** The index where the field name of the placeholder at {@code start} begins. */
  private static int placeholderReferenceStart(String template, int start) {
    int j = start + 2;
    j = skipWhitespace(template, j);
    while (j < template.length() && isKindChar(template.charAt(j))) {
      j++;
    }
    j = skipWhitespace(template, j);
    // Skip the colon.
    return skipWhitespace(template, j + 1);
  }

  private static int skipWhitespace(String template, int j) {
    while (j < template.length() && Character.isWhitespace(template.charAt(j))) {
      j++;
    }
    return j;
  }

  private static boolean isKindChar(char c) {
    return !Character.isWhitespace(c) && c != ':' && c != '{' && c != '}';
  }

  /**
   * Resolves the template against the given row. Literal segments pass through unchanged, field
   * placeholders get the row value. Inserted values are never re-scanned.
   */
  public String resolve(IRowMeta rowMeta, Object[] row) throws HopException {
    return resolve(rowMeta, row, UnaryOperator.identity());
  }

  /**
   * Resolves like {@link #resolve(IRowMeta, Object[])}, but applies {@code literalResolver} to
   * every literal segment first — the hook for resolving variables in author-written template text.
   * A variable value lands in a literal segment and is never re-scanned for placeholders, so
   * resolution stays a single pass.
   */
  public String resolve(IRowMeta rowMeta, Object[] row, UnaryOperator<String> literalResolver)
      throws HopException {
    StringBuilder out = new StringBuilder();
    for (Segment segment : segments) {
      if (segment instanceof Literal literal) {
        out.append(literalResolver.apply(literal.text()));
      } else if (segment instanceof Placeholder placeholder) {
        out.append(resolvePlaceholder(placeholder.reference(), rowMeta, row));
      }
    }
    return out.toString();
  }

  /** The field names referenced by the {{field:...}} placeholders, in template order. */
  public List<String> fieldReferences() {
    List<String> references = new ArrayList<>();
    for (Segment segment : segments) {
      if (segment instanceof Placeholder placeholder) {
        references.add(placeholder.reference());
      }
    }
    return references;
  }

  private String resolvePlaceholder(String reference, IRowMeta rowMeta, Object[] row)
      throws HopException {
    int index = rowMeta.indexOfValue(reference);
    if (index < 0) {
      throw new HopException(i18n("LanguageModelChat.PromptTemplate.UnknownField", reference));
    }
    Object value = row[index];
    if (value == null) {
      return "";
    }
    try {
      String string = rowMeta.getValueMeta(index).getString(value);
      return string == null ? "" : string;
    } catch (HopValueException e) {
      throw new HopException(i18n("LanguageModelChat.PromptTemplate.ConvertError", reference), e);
    }
  }
}
