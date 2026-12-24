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
package org.apache.hop.pipeline.transforms.languagemodelchat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

@Timeout(15)
class LanguageModelChatPromptTemplateTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @TempDir Path dir;

  private TransformMockHelper<LanguageModelChatMeta, LanguageModelChatData> helper;

  @BeforeEach
  void setUp() throws Exception {
    helper =
        new TransformMockHelper<>("chat", LanguageModelChatMeta.class, LanguageModelChatData.class);
    when(helper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(helper.iLogChannel);
    when(helper.pipeline.isRunning()).thenReturn(true);
    HopEnvironment.init();
  }

  @AfterEach
  void cleanUp() {
    helper.cleanUp();
  }

  private LanguageModelChat transform(LanguageModelChatMeta meta, RowMeta rowMeta, Object[] row) {
    final var transform =
        new LanguageModelChat(
            helper.transformMeta,
            meta,
            new LanguageModelChatData(),
            0,
            helper.pipelineMeta,
            helper.pipeline);
    transform.setInputRowMeta(rowMeta);
    final var input = helper.getMockInputRowSet(row);
    when(input.getRowMeta()).thenReturn(rowMeta);
    transform.addRowSetToInputRowSets(input);
    transform.addRowSetToOutputRowSets(new QueueRowSet());
    return transform;
  }

  private static LanguageModelChatMeta mockMeta() {
    final var meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setMock(true);
    meta.setMockOutputValue("answer");
    meta.setParallelism(1);
    return meta;
  }

  private static LanguageModelChatMeta templateMeta() {
    final var meta = mockMeta();
    meta.setResolvePlaceholders(true);
    return meta;
  }

  private static RowMeta rowMeta() {
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("input"));
    rowMeta.addValueMeta(new ValueMetaString("text1"));
    rowMeta.addValueMeta(new ValueMetaString("text2"));
    return rowMeta;
  }

  @Test
  void fieldPlaceholdersAreResolvedInThePrompt() throws Exception {
    final var meta = templateMeta();
    meta.setOutputChatJson(true);
    final var transform =
        transform(
            meta,
            rowMeta(),
            new Object[] {"Summarize {{field:text1}} and {{field:text2}}", "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Summarize alpha and beta"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void placeholdersAreOptIn() throws Exception {
    // Default is off: the input field holds row data and must pass through unchanged unless the
    // pipeline author enabled placeholder resolution.
    final var meta = mockMeta();
    meta.setOutputChatJson(true);
    final var transform =
        transform(meta, rowMeta(), new Object[] {"Summarize {{field:text1}}", "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Summarize {{field:text1}}"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void unknownFieldFailsTheRow() throws Exception {
    final var transform =
        transform(templateMeta(), rowMeta(), new Object[] {"Summarize {{field:nope}}", "a", "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertEquals(1, transform.getErrors());
    assertEquals(0, transform.getOutputRowSets().getFirst().size());
    transform.dispose();
  }

  @Test
  void blankResolvedPromptSkipsTheRow() throws Exception {
    // A prompt that is only a placeholder for a null field resolves to an empty string. It must
    // be skipped like a blank input prompt, not fail in inputToChatMessages.
    final var meta = templateMeta();
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"{{field:text1}}", null, "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertEquals(0, transform.getErrors());
    assertEquals(0, transform.getOutputRowSets().getFirst().size());
    transform.dispose();
  }

  @Test
  void chatJsonInputIsNeverTemplated() throws Exception {
    // Even when placeholder resolution is enabled, chat JSON input passes through untouched, so
    // pipelines embedding code or docs in message contents keep working byte for byte.
    final var meta = templateMeta();
    meta.setInputChatJson(true);
    meta.setOutputChatJson(true);
    final var prompt =
        "[{\"role\":\"user\",\"content\":\"Audit {{field:text1}} and keep ${SOME_VAR} literal\"}]";
    final var transform = transform(meta, rowMeta(), new Object[] {prompt, "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Audit {{field:text1}} and keep ${SOME_VAR} literal"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void promptTemplateIsThePromptForEveryRow() throws Exception {
    // The template is author-written: placeholders resolve without the opt-in checkbox, and the
    // input field is not read — a null input value would skip the row without a template.
    final var meta = mockMeta();
    meta.setPromptTemplate("Summarize {{field:text1}} and {{field:text2}}");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {null, "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Summarize alpha and beta"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void promptTemplateResolvesVariables() throws Exception {
    final var meta = mockMeta();
    meta.setPromptTemplate("Hello ${GREETING}, {{field:text1}}");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"ignored", "alpha", "beta"});
    transform.setVariable("GREETING", "world");

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Hello world, alpha"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void promptTemplateMakesTheInputFieldOptional() throws Exception {
    final var meta = mockMeta();
    meta.setInputField("");
    meta.setPromptTemplate("Static prompt");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"x", "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Static prompt"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void blankResolvedTemplateSkipsTheRow() throws Exception {
    final var meta = mockMeta();
    meta.setPromptTemplate("{{field:text1}}");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"x", null, "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertEquals(0, transform.getErrors());
    assertEquals(0, transform.getOutputRowSets().getFirst().size());
    transform.dispose();
  }

  @Test
  void systemPromptGoesOutBeforeThePrompt() throws Exception {
    final var meta = mockMeta();
    meta.setSystemPrompt("Answer in ${STYLE} style");
    meta.setOutputChatJson(true);
    // Placeholder resolution stays off: row data keeps {{field:text1}} literal.
    final var transform =
        transform(meta, rowMeta(), new Object[] {"Summarize {{field:text1}}", "alpha", "beta"});
    transform.setVariable("STYLE", "pirate");

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("\"role\":\"system\""), output);
    assertTrue(output.contains("Answer in pirate style"), output);
    assertTrue(output.contains("Summarize {{field:text1}}"), output);
    assertTrue(output.indexOf("pirate") < output.indexOf("Summarize"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void systemPromptPrependsToChatJsonInput() throws Exception {
    final var meta = mockMeta();
    meta.setInputChatJson(true);
    meta.setSystemPrompt("Be brief");
    meta.setOutputChatJson(true);
    final var prompt = "[{\"role\":\"user\",\"content\":\"hello\"}]";
    final var transform = transform(meta, rowMeta(), new Object[] {prompt, "a", "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("\"role\":\"system\""), output);
    assertTrue(output.indexOf("Be brief") < output.indexOf("hello"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void promptTemplateFileReferenceIsReadInMockMode() throws Exception {
    // The dialog template is author-written: a literal file reference reads the file through VFS
    // and its text joins the prompt.
    Path doc = Files.writeString(dir.resolve("doc.txt"), "the full document text");
    final var meta = mockMeta();
    meta.setPromptTemplate("Summarize {{file:" + doc + "}} please");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"ignored", "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("the full document text"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void promptTemplateFileReferenceFromRowField() throws Exception {
    // A reference naming a row field reads the VFS path that field holds.
    Path doc = Files.writeString(dir.resolve("doc.txt"), "row field document");
    final var meta = mockMeta();
    meta.setPromptTemplate("Summarize {{file:text1}}");
    meta.setOutputChatJson(true);
    final var transform =
        transform(meta, rowMeta(), new Object[] {"ignored", doc.toString(), "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("row field document"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void rowDataFileReferenceStaysLiteral() throws Exception {
    // Even with placeholder resolution opted in, row data never triggers a file read: the
    // reference passes through byte for byte.
    final var meta = templateMeta();
    meta.setOutputChatJson(true);
    final var transform =
        transform(meta, rowMeta(), new Object[] {"Summarize {{file:text1}}", "alpha", "beta"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Summarize {{file:text1}}"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void blankFileFieldAttachesNothing() throws Exception {
    final var meta = mockMeta();
    meta.setPromptTemplate("Look {{file:text1}} here");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"x", null, "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Look"), output);
    assertTrue(output.contains("here"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void missingFileFailsTheRow() throws Exception {
    final var meta = mockMeta();
    meta.setPromptTemplate("Summarize {{file:" + dir.resolve("nope.txt") + "}}");
    final var transform = transform(meta, rowMeta(), new Object[] {"x", "a", "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertEquals(1, transform.getErrors());
    assertEquals(0, transform.getOutputRowSets().getFirst().size());
    transform.dispose();
  }

  @Test
  void fileFieldFileGoesAfterThePrompt() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "the attached text");
    final var meta = mockMeta();
    meta.setFileField("text1");
    meta.setFileUsage(FileUsage.AUTO);
    meta.setOutputChatJson(true);
    final var transform =
        transform(meta, rowMeta(), new Object[] {"Summarize this file", doc.toString(), "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("Summarize this file"), output);
    assertTrue(output.contains("the attached text"), output);
    assertTrue(output.indexOf("Summarize this file") < output.indexOf("the attached text"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void fileFieldFileGoesAfterTheTemplateAndItsFiles() throws Exception {
    Path first = Files.writeString(dir.resolve("first.txt"), "from the template");
    Path second = Files.writeString(dir.resolve("second.txt"), "from the file field");
    final var meta = mockMeta();
    meta.setPromptTemplate("Compare {{file:" + first + "}} with");
    meta.setFileField("text1");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"x", second.toString(), "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.indexOf("from the template") < output.indexOf("from the file field"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void emptyFileFieldSendsThePromptAlone() throws Exception {
    final var meta = mockMeta();
    meta.setFileField("text1");
    meta.setOutputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"just the prompt", null, "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    final var row = transform.getOutputRowSets().getFirst().getRow();
    final var output = (String) row[transform.getData().indexOfOutput];
    assertTrue(output.contains("just the prompt"), output);
    assertEquals(0, transform.getErrors());
    transform.dispose();
  }

  @Test
  void missingFileFieldFileFailsTheRow() throws Exception {
    final var meta = mockMeta();
    meta.setFileField("text1");
    final var transform =
        transform(
            meta, rowMeta(), new Object[] {"prompt", dir.resolve("nope.pdf").toString(), "b"});

    assertTrue(transform.processRow());
    assertFalse(transform.processRow());

    assertEquals(1, transform.getErrors());
    assertEquals(0, transform.getOutputRowSets().getFirst().size());
    transform.dispose();
  }

  @Test
  void fileFieldWithChatJsonInputStopsTheTransform() throws Exception {
    final var meta = mockMeta();
    meta.setFileField("text1");
    meta.setInputChatJson(true);
    final var transform = transform(meta, rowMeta(), new Object[] {"[]", "a", "b"});

    assertThrows(HopException.class, transform::processRow);
    transform.dispose();
  }

  @Test
  void unknownFileFieldStopsTheTransform() throws Exception {
    final var meta = mockMeta();
    meta.setFileField("no_such_field");
    final var transform = transform(meta, rowMeta(), new Object[] {"prompt", "a", "b"});

    assertThrows(HopException.class, transform::processRow);
    transform.dispose();
  }
}
