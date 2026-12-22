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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.function.UnaryOperator;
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

  @Test
  void fileReferencesPassThroughLiterallyInStringResolution() throws Exception {
    // Row data never resolves file references: the string path keeps them byte for byte, so
    // existing prompts and opted-in row text can never trigger a file read.
    assertEquals(
        "Summarize {{file:text}} please",
        resolve("Summarize {{file:text}} please", new Object[] {"a", "b", 1L}));
    assertEquals(
        "Look {{ image : text }} here",
        resolve("Look {{ image : text }} here", new Object[] {"a", "b", 1L}));
  }

  @Test
  void hasFileReferencesDetectsFileAndImageKinds() throws Exception {
    assertFalse(PromptTemplate.parse("{{field:text}} only").hasFileReferences());
    assertFalse(PromptTemplate.parse("no placeholders").hasFileReferences());
    assertTrue(PromptTemplate.parse("{{file:text}}").hasFileReferences());
    assertTrue(PromptTemplate.parse("{{image:text}}").hasFileReferences());
  }

  @Test
  void fieldReferencesExcludesFileReferences() throws Exception {
    PromptTemplate template = PromptTemplate.parse("{{field:text}} {{file:other}} {{image:text}}");
    assertEquals(List.of("text"), template.fieldReferences());
  }

  @Test
  void resolvePartsMapsSegmentsToTextAndFileParts() throws Exception {
    PromptTemplate template =
        PromptTemplate.parse("Summarize {{field:text}} and {{file:other}} plus {{image:lit.png}}");
    List<PromptTemplate.Part> parts =
        template.resolveParts(
            rowMeta(), new Object[] {"alpha", "/tmp/b.txt", 1L}, UnaryOperator.identity());
    assertEquals(
        List.of(
            new PromptTemplate.TextPart("Summarize "),
            new PromptTemplate.TextPart("alpha"),
            new PromptTemplate.TextPart(" and "),
            new PromptTemplate.FilePart(PromptTemplate.Kind.FILE, "/tmp/b.txt"),
            new PromptTemplate.TextPart(" plus "),
            new PromptTemplate.FilePart(PromptTemplate.Kind.IMAGE, "lit.png")),
        parts);
  }

  @Test
  void resolvePartsNullFieldValueYieldsNullPath() throws Exception {
    List<PromptTemplate.Part> parts =
        PromptTemplate.parse("Look {{file:text}}")
            .resolveParts(rowMeta(), new Object[] {null, "b", 1L}, UnaryOperator.identity());
    assertEquals(
        List.of(
            new PromptTemplate.TextPart("Look "),
            new PromptTemplate.FilePart(PromptTemplate.Kind.FILE, null)),
        parts);
  }

  @Test
  void resolvePartsLiteralPathResolvesVariables() throws Exception {
    List<PromptTemplate.Part> parts =
        PromptTemplate.parse("{{file:${DIR}/a.txt}}")
            .resolveParts(
                rowMeta(), new Object[] {"a", "b", 1L}, text -> text.replace("${DIR}", "/data"));
    assertEquals(
        List.of(new PromptTemplate.FilePart(PromptTemplate.Kind.FILE, "/data/a.txt")), parts);
  }

  @Test
  void resolvePartsBlankLiteralPathThrows() throws Exception {
    // A literal reference that resolves to blank is an authoring error, not a skipped row.
    PromptTemplate template = PromptTemplate.parse("{{file:somepath}}");
    assertThrows(
        HopException.class,
        () -> template.resolveParts(rowMeta(), new Object[] {"a", "b", 1L}, text -> ""));
  }

  @Test
  void resolvePartsFieldValueIsNotEvaluated() throws Exception {
    // A field value holding a variable is not resolved: row data is never evaluated, so it
    // cannot read a file beyond what the row itself names.
    List<PromptTemplate.Part> parts =
        PromptTemplate.parse("{{file:text}}")
            .resolveParts(
                rowMeta(),
                new Object[] {"${SECRET}/a.txt", "b", 1L},
                text -> text.replace("${SECRET}", "/data"));
    assertEquals(
        List.of(new PromptTemplate.FilePart(PromptTemplate.Kind.FILE, "${SECRET}/a.txt")), parts);
  }

  @Test
  void emptyFileReferenceThrows() {
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{file:}}"));
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{image:   }}"));
  }

  @Test
  void variableAtTheEndOfAReferenceParsesWhole() throws Exception {
    // The closing brace of a ${VAR} variable is not mistaken for the placeholder close, so the
    // natural way to write a file reference with a variable parses with the whole variable.
    PromptTemplate template = PromptTemplate.parse("{{file:${DOC_FILE}}}");
    List<PromptTemplate.Part> parts =
        template.resolveParts(
            rowMeta(),
            new Object[] {"a", "b", 1L},
            text -> text.replace("${DOC_FILE}", "/data/doc.txt"));
    assertEquals(
        List.of(new PromptTemplate.FilePart(PromptTemplate.Kind.FILE, "/data/doc.txt")), parts);
  }
}
