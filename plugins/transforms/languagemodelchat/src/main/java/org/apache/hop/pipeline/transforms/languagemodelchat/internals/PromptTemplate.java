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

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;

/**
 * A prompt text with <code>{{field:name}}</code> placeholders, resolved against the fields of the
 * current row.
 *
 * <p>Semantics:
 *
 * <ul>
 *   <li><code>{{field:name}}</code> inserts the value of field <code>name</code>: null becomes an
 *       empty string, non-String values use their ValueMeta string conversion.
 *   <li>Resolution is a single pass: inserted values are never re-scanned, so a field value
 *       containing <code>{{field:...}}</code> or <code>${VAR}</code> stays literal.
 *   <li><code>${VAR}</code> variables resolve in the template text itself, not in inserted values.
 *   <li><code>\{{</code> escapes a literal <code>{{</code>.
 *   <li>A <code>{{...}}</code> without a colon, or without a closing <code>}}</code>, stays literal
 *       text.
 *   <li>A well-formed placeholder with an unknown field name throws an HopException. Other
 *       placeholder kinds stay literal text for backwards compatibility.
 * </ul>
 */
public class PromptTemplate {

  private final List<Segment> segments;

  private PromptTemplate(List<Segment> segments) {
    this.segments = segments;
  }

  private sealed interface Segment permits Literal, Placeholder {}

  private record Literal(String text) implements Segment {}

  private record Placeholder(String kind, String reference) implements Segment {}

  public static PromptTemplate parse(String template) throws HopException {
    List<Segment> segments = new ArrayList<>();
    StringBuilder literal = new StringBuilder();
    int i = 0;
    int n = template.length();
    while (i < n) {
      char c = template.charAt(i);
      if (c == '\\'
          && i + 2 < n
          && template.charAt(i + 1) == '{'
          && template.charAt(i + 2) == '{') {
        // \{{ escapes a literal {{
        literal.append("{{");
        i += 3;
        continue;
      }
      if (c == '{' && i + 1 < n && template.charAt(i + 1) == '{') {
        int close = template.indexOf("}}", i + 2);
        if (close < 0) {
          // Unclosed {{ : the rest of the text is literal.
          literal.append(template, i, n);
          break;
        }
        String content = template.substring(i + 2, close);
        int colon = content.indexOf(':');
        if (colon < 0) {
          // No colon: not a placeholder, keep the braces as literal text.
          literal.append(template, i, close + 2);
        } else {
          String kind = content.substring(0, colon);
          String reference = content.substring(colon + 1);
          if (kind.isEmpty() || reference.isEmpty()) {
            throw new HopException(
                "Malformed placeholder {{" + content + "}} in the prompt template");
          }
          if (literal.length() > 0) {
            segments.add(new Literal(literal.toString()));
            literal.setLength(0);
          }
          segments.add(new Placeholder(kind, reference));
        }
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
   * Resolves the template against the given row. Literal segments get variable resolution, field
   * placeholders get the row value. Inserted values are never re-scanned.
   */
  public String resolve(IRowMeta rowMeta, Object[] row, IVariables variables) throws HopException {
    StringBuilder out = new StringBuilder();
    for (Segment segment : segments) {
      if (segment instanceof Literal literal) {
        out.append(variables == null ? literal.text() : variables.resolve(literal.text()));
      } else if (segment instanceof Placeholder placeholder) {
        out.append(resolvePlaceholder(placeholder, rowMeta, row));
      }
    }
    return out.toString();
  }

  private String resolvePlaceholder(Placeholder placeholder, IRowMeta rowMeta, Object[] row)
      throws HopException {
    String kind = placeholder.kind();
    String reference = placeholder.reference();
    if (!"field".equals(kind)) {
      // Unknown kinds stay literal text: only {{field:...}} is meaningful so far, and prompts
      // written before templating existed may contain {{word:word}} shapes that must keep
      // passing through unchanged.
      return "{{" + kind + ":" + reference + "}}";
    }
    int index = rowMeta.indexOfValue(reference);
    if (index < 0) {
      throw new HopException(
          "Unknown field '" + reference + "' in prompt placeholder {{field:" + reference + "}}");
    }
    Object value = row[index];
    if (value == null) {
      return "";
    }
    try {
      String string = rowMeta.getValueMeta(index).getString(value);
      return string == null ? "" : string;
    } catch (HopValueException e) {
      throw new HopException(
          "Could not convert the value of field '" + reference + "' to a string", e);
    }
  }
}
