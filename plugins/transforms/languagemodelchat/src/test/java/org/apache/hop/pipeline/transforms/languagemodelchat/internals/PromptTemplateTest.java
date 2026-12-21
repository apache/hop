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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;

class PromptTemplateTest {

  private static RowMeta rowMeta() {
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("text"));
    rowMeta.addValueMeta(new ValueMetaString("other"));
    rowMeta.addValueMeta(new ValueMetaInteger("number"));
    return rowMeta;
  }

  private static String resolve(String template, Object[] row, IVariables variables)
      throws HopException {
    return PromptTemplate.parse(template).resolve(rowMeta(), row, variables);
  }

  @Test
  void literalTextPassesThrough() throws Exception {
    assertEquals("hello world", resolve("hello world", new Object[] {"a", "b", 1L}, null));
  }

  @Test
  void fieldValueIsInserted() throws Exception {
    assertEquals(
        "Summarize alpha please",
        resolve("Summarize {{field:text}} please", new Object[] {"alpha", "b", 1L}, null));
  }

  @Test
  void nullFieldValueBecomesEmpty() throws Exception {
    assertEquals(
        "Summarize  please",
        resolve("Summarize {{field:text}} please", new Object[] {null, "b", 1L}, null));
  }

  @Test
  void nonStringFieldUsesValueMetaConversion() throws Exception {
    assertEquals(
        "number 42", resolve("number {{field:number}}", new Object[] {"a", "b", 42L}, null));
  }

  @Test
  void multiplePlaceholdersInOneTemplate() throws Exception {
    assertEquals(
        "alpha and beta",
        resolve("{{field:text}} and {{field:other}}", new Object[] {"alpha", "beta", 1L}, null));
  }

  @Test
  void insertedValueIsNotRescanned() throws Exception {
    // A field value containing a placeholder stays literal: single pass resolution.
    assertEquals(
        "{{field:other}}",
        resolve("{{field:text}}", new Object[] {"{{field:other}}", "beta", 1L}, null));
  }

  @Test
  void variableInInsertedValueStaysLiteral() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("PROMPT_TEMPLATE_TEST_VAR", "world");
    assertEquals(
        "${PROMPT_TEMPLATE_TEST_VAR}",
        resolve(
            "{{field:text}}", new Object[] {"${PROMPT_TEMPLATE_TEST_VAR}", "b", 1L}, variables));
  }

  @Test
  void variableInTemplateTextResolves() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("PROMPT_TEMPLATE_TEST_VAR", "world");
    assertEquals(
        "hello world",
        resolve("hello ${PROMPT_TEMPLATE_TEST_VAR}", new Object[] {"a", "b", 1L}, variables));
  }

  @Test
  void escapedPlaceholderStaysLiteral() throws Exception {
    assertEquals(
        "{{field:text}}", resolve("\\{{field:text}}", new Object[] {"alpha", "b", 1L}, null));
  }

  @Test
  void unclosedPlaceholderStaysLiteral() throws Exception {
    assertEquals(
        "hello {{field:text", resolve("hello {{field:text", new Object[] {"a", "b", 1L}, null));
  }

  @Test
  void placeholderWithoutColonStaysLiteral() throws Exception {
    assertEquals(
        "hello {{something}}", resolve("hello {{something}}", new Object[] {"a", "b", 1L}, null));
  }

  @Test
  void unknownFieldThrows() {
    HopException e =
        assertThrows(
            HopException.class, () -> resolve("{{field:nope}}", new Object[] {"a", "b", 1L}, null));
    assertTrue(e.getMessage().contains("nope"), e.getMessage());
  }

  @Test
  void unknownKindStaysLiteral() throws Exception {
    // Only {{field:...}} is meaningful so far; other {{word:word}} shapes pass through unchanged.
    assertEquals("{{file:text}}", resolve("{{file:text}}", new Object[] {"a", "b", 1L}, null));
  }

  @Test
  void emptyReferenceThrows() {
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{field:}}"));
  }

  @Test
  void emptyKindThrows() {
    assertThrows(HopException.class, () -> PromptTemplate.parse("{{:text}}"));
  }
}
