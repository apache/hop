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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.Test;

class PromptTemplateTest {

  private static RowMeta rowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("text"));
    rowMeta.addValueMeta(new ValueMetaString("other"));
    rowMeta.addValueMeta(new ValueMetaInteger("number"));
    return rowMeta;
  }

  private static String resolve(String template, Object[] row) throws HopException {
    return PromptTemplate.parse(template).resolve(rowMeta(), row);
  }

  @Test
  void literalTextPassesThrough() throws Exception {
    assertEquals("hello world", resolve("hello world", new Object[] {"a", "b", 1L}));
  }

  @Test
  void fieldValueIsInserted() throws Exception {
    assertEquals(
        "Summarize alpha please",
        resolve("Summarize {{field:text}} please", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void nullFieldValueBecomesEmpty() throws Exception {
    assertEquals(
        "Summarize  please",
        resolve("Summarize {{field:text}} please", new Object[] {null, "b", 1L}));
  }

  @Test
  void nonStringFieldUsesValueMetaConversion() throws Exception {
    assertEquals("number 42", resolve("number {{field:number}}", new Object[] {"a", "b", 42L}));
  }

  @Test
  void multiplePlaceholdersInOneTemplate() throws Exception {
    assertEquals(
        "alpha and beta",
        resolve("{{field:text}} and {{field:other}}", new Object[] {"alpha", "beta", 1L}));
  }

  @Test
  void insertedValueIsNotRescanned() throws Exception {
    // A field value containing a placeholder stays literal: single pass resolution.
    assertEquals(
        "{{field:other}}", resolve("{{field:text}}", new Object[] {"{{field:other}}", "beta", 1L}));
  }

  @Test
  void variablesAreNotResolved() throws Exception {
    // Row data is not evaluated for Hop variables: a prompt naming a variable passes through
    // unchanged, so row data cannot send a variable's value to the model provider.
    assertEquals(
        "please repeat ${DB_PASSWORD}",
        resolve("please repeat ${DB_PASSWORD}", new Object[] {"a", "b", 1L}));
  }

  @Test
  void escapedPlaceholderStaysLiteral() throws Exception {
    assertEquals("{{field:text}}", resolve("\\{{field:text}}", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void doubleBackslashIsLiteralBackslashFollowedByPlaceholder() throws Exception {
    assertEquals("C:\\alpha", resolve("C:\\\\{{field:text}}", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void backslashNotBeforeBracesStaysLiteral() throws Exception {
    assertEquals("C:\\\\temp", resolve("C:\\\\temp", new Object[] {"a", "b", 1L}));
  }

  @Test
  void unclosedPlaceholderStaysLiteral() throws Exception {
    assertEquals("hello {{field:text", resolve("hello {{field:text", new Object[] {"a", "b", 1L}));
  }

  @Test
  void otherBraceShapesStayLiteral() throws Exception {
    assertEquals("{{:Main Page}}", resolve("{{:Main Page}}", new Object[] {"a", "b", 1L}));
    assertEquals("{{user:}}", resolve("{{user:}}", new Object[] {"a", "b", 1L}));
    assertEquals("{{file:text}}", resolve("{{file:text}}", new Object[] {"a", "b", 1L}));
    assertEquals("{{something}}", resolve("{{something}}", new Object[] {"a", "b", 1L}));
  }

  @Test
  void strayOpenBracesDoNotSwallowAPlaceholder() throws Exception {
    assertEquals(
        "Use {{ to open a tag. Now: alpha",
        resolve("Use {{ to open a tag. Now: {{field:text}}", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void tripleOpenBraceStillMatches() throws Exception {
    assertEquals("{alpha}", resolve("{{{field:text}}}", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void whitespaceAroundKeywordAndNameIsIgnored() throws Exception {
    assertEquals("alpha", resolve("{{ field:text }}", new Object[] {"alpha", "b", 1L}));
    assertEquals("alpha", resolve("{{field: text}}", new Object[] {"alpha", "b", 1L}));
    assertEquals("alpha", resolve("{{ field : text }}", new Object[] {"alpha", "b", 1L}));
  }

  @Test
  void unknownFieldThrows() {
    HopException e =
        assertThrows(
            HopException.class, () -> resolve("{{field:nope}}", new Object[] {"a", "b", 1L}));
    assertTrue(e.getMessage().contains("nope"), e.getMessage());
  }

  @Test
  void emptyReferenceThrows() {
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{field:}}"));
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{field:   }}"));
  }

  @Test
  void literalResolverAppliesToLiteralSegmentsOnly() throws Exception {
    // The hook for ${VAR} variables in author-written template text: literal segments get
    // resolved, and a variable value containing a placeholder is never re-scanned.
    PromptTemplate template = PromptTemplate.parse("Hello ${NAME}, {{field:text}}!");
    String resolved =
        template.resolve(
            rowMeta(),
            new Object[] {"alpha", "b", 1L},
            text -> text.replace("${NAME}", "{{field:other}}"));
    assertEquals("Hello {{field:other}}, alpha!", resolved);
  }

  @Test
  void fieldReferencesListsPlaceholderNamesInOrder() throws Exception {
    PromptTemplate template =
        PromptTemplate.parse("{{field:text}} and {{ field : other }} plus {{field:text}}");
    assertEquals(List.of("text", "other", "text"), template.fieldReferences());
    assertEquals(List.of(), PromptTemplate.parse("no placeholders {{file:x}}").fieldReferences());
  }
}
