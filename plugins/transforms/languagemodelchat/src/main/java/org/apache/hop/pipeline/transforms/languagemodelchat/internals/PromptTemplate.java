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
 * A prompt text with <code>{{field:name}}</code>, <code>{{file:ref}}</code> and <code>{{image:ref}}
 * </code> placeholders, resolved against the fields of the current row.
 *
 * <p>Semantics:
 *
 * <ul>
 *   <li><code>{{field:name}}</code> inserts the value of field <code>name</code>: null becomes an
 *       empty string, non-String values use their ValueMeta string conversion. Whitespace around
 *       the keyword and the name is ignored.
 *   <li><code>{{file:ref}}</code> and <code>{{image:ref}}</code> attach a file read through Hop
 *       VFS: <code>ref</code> is a row field name holding a VFS path, or a literal VFS path. File
 *       references resolve only in the author-written dialog prompt template, through {@link
 *       #resolveParts}; in row data they pass through literally, so row data can never trigger a
 *       file read.
 *   <li>Resolution is a single pass: inserted values are never re-scanned, so a field value
 *       containing <code>{{field:...}}</code> stays literal.
 *   <li><code>\{{</code> escapes a literal <code>{{</code>; <code>\\{{</code> is a literal
 *       backslash followed by a placeholder.
 *   <li>Every other <code>{{...}}</code> shape stays literal text, so prompts written before
 *       templating existed keep passing through unchanged.
 *   <li>An unknown field name, or a placeholder with an empty reference, throws an HopException.
 * </ul>
 */
public class PromptTemplate {

  /** The placeholder kinds. */
  public enum Kind {
    FIELD,
    FILE,
    IMAGE
  }

  /** A resolved part of the prompt: text, or a file to attach. */
  public sealed interface Part permits TextPart, FilePart {}

  /** Text of the prompt: a literal segment or a resolved field value. */
  public record TextPart(String text) implements Part {}

  /**
   * A file to attach: {@code kind} is {@link Kind#FILE} or {@link Kind#IMAGE}, {@code path} the VFS
   * path, or null when the reference named a row field that held no value, so nothing is attached.
   */
  public record FilePart(Kind kind, String path) implements Part {}

  private final List<Segment> segments;

  private PromptTemplate(List<Segment> segments) {
    this.segments = segments;
  }

  private sealed interface Segment permits Literal, Placeholder {}

  private record Literal(String text) implements Segment {}

  private record Placeholder(Kind kind, String reference, String source) implements Segment {}

  private record Match(Kind kind, String reference, int close) {}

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
        Match match = matchPlaceholder(template, i);
        if (match == null) {
          // Not a placeholder. Advance a single character so an overlapping {{{kind:...}}}
          // still matches at the next brace, and so a placeholder without a closing }} stays
          // literal text.
          literal.append(c);
          i++;
          continue;
        }
        if (match.reference().isEmpty()) {
          throw new HopException(
              i18n(
                  "LanguageModelChat.PromptTemplate.MalformedPlaceholder",
                  template.substring(i, match.close() + 2)));
        }
        if (literal.length() > 0) {
          segments.add(new Literal(literal.toString()));
          literal.setLength(0);
        }
        segments.add(
            new Placeholder(
                match.kind(), match.reference(), template.substring(i, match.close() + 2)));
        i = match.close() + 2;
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
   * Matches the placeholder opening at {@code start}: its kind, reference and closing index, or
   * null when the text at {@code start} is not a {{kind:ref}} placeholder. Only the keywords {@code
   * field}, {@code file} and {@code image} open a placeholder; every other {{...}} shape is literal
   * text.
   */
  private static Match matchPlaceholder(String template, int start) {
    int n = template.length();
    int j = start + 2;
    j = skipWhitespace(template, j);
    int kindStart = j;
    while (j < n && isKindChar(template.charAt(j))) {
      j++;
    }
    Kind kind =
        switch (template.substring(kindStart, j)) {
          case "field" -> Kind.FIELD;
          case "file" -> Kind.FILE;
          case "image" -> Kind.IMAGE;
          default -> null;
        };
    if (kind == null) {
      return null;
    }
    j = skipWhitespace(template, j);
    if (j >= n || template.charAt(j) != ':') {
      return null;
    }
    j = skipWhitespace(template, j + 1);
    int close = findPlaceholderClose(template, j);
    if (close < 0) {
      return null;
    }
    return new Match(kind, template.substring(j, close).trim(), close);
  }

  /**
   * Finds the closing }} of the placeholder whose reference starts at {@code from}, or -1 when
   * there is none. A ${VAR} variable inside the reference is skipped over, so its closing brace is
   * not mistaken for the placeholder close: {{file:${DOC_FILE}}} parses with the whole variable as
   * the reference.
   */
  private static int findPlaceholderClose(String template, int from) {
    int i = from;
    while (i < template.length() - 1) {
      if (template.charAt(i) == '$' && template.charAt(i + 1) == '{') {
        int variableEnd = template.indexOf('}', i + 2);
        if (variableEnd < 0) {
          return -1;
        }
        i = variableEnd + 1;
        continue;
      }
      if (template.charAt(i) == '}' && template.charAt(i + 1) == '}') {
        return i;
      }
      i++;
    }
    return -1;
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
   * Resolves the template against the given row to a single prompt string. Literal segments pass
   * through unchanged, field placeholders get the row value. File references pass through as their
   * literal source text: they only resolve through {@link #resolveParts}, in the author-written
   * dialog template. Inserted values are never re-scanned.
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
        out.append(
            placeholder.kind() == Kind.FIELD
                ? resolveFieldPlaceholder(placeholder.reference(), rowMeta, row)
                : placeholder.source());
      }
    }
    return out.toString();
  }

  /**
   * Resolves the template to prompt parts: literal segments and field placeholders become {@link
   * TextPart}s, file and image references become {@link FilePart}s. Only used for the
   * author-written dialog prompt template; row data never resolves file references.
   *
   * <p>A file reference naming a row field takes the field's value as the VFS path, unresolved: row
   * data is not evaluated for variables. A null or blank field value yields a null path, so nothing
   * is attached. Any other reference is a literal VFS path resolved through {@code
   * literalResolver}; a literal path that resolves to blank is an error.
   */
  public List<Part> resolveParts(
      IRowMeta rowMeta, Object[] row, UnaryOperator<String> literalResolver) throws HopException {
    List<Part> parts = new ArrayList<>();
    for (Segment segment : segments) {
      if (segment instanceof Literal literal) {
        parts.add(new TextPart(literalResolver.apply(literal.text())));
      } else if (segment instanceof Placeholder placeholder) {
        switch (placeholder.kind()) {
          case FIELD ->
              parts.add(
                  new TextPart(resolveFieldPlaceholder(placeholder.reference(), rowMeta, row)));
          case FILE, IMAGE ->
              parts.add(
                  new FilePart(
                      placeholder.kind(),
                      resolveFilePath(placeholder.reference(), rowMeta, row, literalResolver)));
        }
      }
    }
    return parts;
  }

  /** Whether the template contains {{file:...}} or {{image:...}} references. */
  public boolean hasFileReferences() {
    for (Segment segment : segments) {
      if (segment instanceof Placeholder placeholder && placeholder.kind() != Kind.FIELD) {
        return true;
      }
    }
    return false;
  }

  /** Whether the template contains {{image:...}} references. */
  public boolean hasImageReferences() {
    for (Segment segment : segments) {
      if (segment instanceof Placeholder placeholder && placeholder.kind() == Kind.IMAGE) {
        return true;
      }
    }
    return false;
  }

  /** The field names referenced by the {{field:...}} placeholders, in template order. */
  public List<String> fieldReferences() {
    List<String> references = new ArrayList<>();
    for (Segment segment : segments) {
      if (segment instanceof Placeholder placeholder && placeholder.kind() == Kind.FIELD) {
        references.add(placeholder.reference());
      }
    }
    return references;
  }

  private String resolveFieldPlaceholder(String reference, IRowMeta rowMeta, Object[] row)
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

  private String resolveFilePath(
      String reference, IRowMeta rowMeta, Object[] row, UnaryOperator<String> literalResolver)
      throws HopException {
    int index = rowMeta.indexOfValue(reference);
    if (index >= 0) {
      Object value = row[index];
      if (value == null) {
        return null;
      }
      try {
        String string = rowMeta.getValueMeta(index).getString(value);
        return string == null || string.isBlank() ? null : string;
      } catch (HopValueException e) {
        throw new HopException(i18n("LanguageModelChat.PromptTemplate.ConvertError", reference), e);
      }
    }
    String path = literalResolver.apply(reference);
    if (path == null || path.isBlank()) {
      throw new HopException(
          i18n("LanguageModelChat.PromptTemplate.BlankFileReference", reference));
    }
    return path;
  }
}
