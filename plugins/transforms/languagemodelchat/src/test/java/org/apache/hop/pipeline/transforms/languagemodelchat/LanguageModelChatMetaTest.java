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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.w3c.dom.Node;

class LanguageModelChatMetaTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  @Test
  void theGeneralSettingsSurviveASave() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setInputField("question");
    meta.setInputChatJson(true);
    meta.setOutputChatJson(true);
    meta.setMock(true);
    meta.setMockOutputValue("mocked answer");
    meta.setOutputFieldNamePrefix("chat_");
    meta.setIdentifierValue("run-42");
    meta.setModelType(ModelType.OLLAMA.code());
    meta.setParallelism(4);
    meta.setOpenAiTemperature(0.2);
    meta.setOpenAiMaxTokens(512);

    LanguageModelChatMeta copy = fromXml(meta.getXml());

    assertEquals("question", copy.getInputField());
    assertTrue(copy.isInputChatJson());
    assertTrue(copy.isOutputChatJson());
    assertTrue(copy.isMock());
    assertEquals("mocked answer", copy.getMockOutputValue());
    assertEquals("chat_", copy.getOutputFieldNamePrefix());
    assertEquals("run-42", copy.getIdentifierValue());
    assertEquals(ModelType.OLLAMA.code(), copy.getModelType());
    assertEquals(4, copy.getParallelism());
    assertEquals(0.2, copy.getOpenAiTemperature());
    assertEquals(512, copy.getOpenAiMaxTokens());
  }

  @Test
  void theModelOverrideSurvivesASave() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setAiProviderName("claude");
    meta.setModelName("${CHAT_MODEL}");

    LanguageModelChatMeta copy = fromXml(meta.getXml());

    assertEquals("claude", copy.getAiProviderName());
    assertEquals("${CHAT_MODEL}", copy.getModelName());
  }

  @Test
  void aSavedModelLoadsAsItWasSaved() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setModelType(ModelType.ANTHROPIC.code());
    meta.setAnthropicModelName("claude-sonnet-5");

    assertEquals("claude-sonnet-5", fromXml(meta.getXml()).getAnthropicModelName());
  }

  @Test
  void aTransformWithoutModelIsReported() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setModelType(ModelType.OPEN_AI.code());

    assertTrue(hasNoModelRemark(check(meta)));

    meta.setOpenAiModelName("gpt-4.1-mini");
    assertFalse(hasNoModelRemark(check(meta)));

    // A mock does not call a model.
    meta.setOpenAiModelName("");
    meta.setMock(true);
    assertFalse(hasNoModelRemark(check(meta)));
  }

  @Test
  void thePromptTextsSurviveASave() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("Summarize {{field:text1}}");
    meta.setSystemPrompt("Be brief");

    LanguageModelChatMeta copy = fromXml(meta.getXml());

    assertEquals("Summarize {{field:text1}}", copy.getPromptTemplate());
    assertEquals("Be brief", copy.getSystemPrompt());
  }

  @Test
  void aPromptTemplateReplacesTheInputFieldCheck() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setInputField("");
    meta.setPromptTemplate("Summarize {{field:text1}}");

    List<ICheckResult> remarks = check(meta, prevWithText1());

    assertFalse(
        hasRemark(
            remarks,
            "LanguageModelChatMeta.CheckResult.InputFieldMissing",
            ICheckResult.TYPE_RESULT_ERROR));
    assertTrue(
        hasRemark(
            remarks,
            "LanguageModelChatMeta.CheckResult.PromptTemplateOK",
            ICheckResult.TYPE_RESULT_OK));
  }

  @Test
  void anEmptyInputFieldWithoutTemplateIsStillAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setInputField("");

    assertTrue(
        hasRemark(
            check(meta),
            "LanguageModelChatMeta.CheckResult.InputFieldMissing",
            ICheckResult.TYPE_RESULT_ERROR));
  }

  @Test
  void aPromptTemplateWithChatJsonIsAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setInputChatJson(true);
    meta.setPromptTemplate("Summarize {{field:text1}}");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.PromptTemplateWithChatJson",
            ICheckResult.TYPE_RESULT_ERROR));
  }

  @Test
  void aPromptTemplateNamingAnUnknownFieldIsAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("Summarize {{field:nope}}");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.PromptTemplateUnknownField",
            ICheckResult.TYPE_RESULT_ERROR,
            "nope"));
  }

  @Test
  void aMalformedPromptTemplateIsAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("{{field:}}");

    String prefix =
        BaseMessages.getString(
            LanguageModelChatMeta.class,
            "LanguageModelChatMeta.CheckResult.PromptTemplateMalformed",
            "");
    assertTrue(
        check(meta, prevWithText1()).stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && r.getText().startsWith(prefix)));
  }

  @Test
  void theFileSettingsSurviveASave() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setMaxFileSizeBytes("2097152");
    meta.setFileEncoding("ISO-8859-1");
    meta.setCacheFileContent(true);

    LanguageModelChatMeta copy = fromXml(meta.getXml());

    assertEquals("2097152", copy.getMaxFileSizeBytes());
    assertEquals("ISO-8859-1", copy.getFileEncoding());
    assertTrue(copy.isCacheFileContent());
  }

  @Test
  void theFileSettingsHaveDefaults() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();

    assertEquals(
        Long.toString(LanguageModelChatMeta.DEFAULT_MAX_FILE_SIZE_BYTES),
        meta.getMaxFileSizeBytes());
    assertEquals("UTF-8", meta.getFileEncoding());
    assertFalse(meta.isCacheFileContent());
  }

  @Test
  void anInvalidMaxFileSizeIsAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("Summarize {{file:doc.txt}}");
    meta.setMaxFileSizeBytes("abc");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.MaxFileSizeInvalid",
            ICheckResult.TYPE_RESULT_ERROR,
            "abc"));

    meta.setMaxFileSizeBytes("-5");
    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.MaxFileSizeInvalid",
            ICheckResult.TYPE_RESULT_ERROR,
            "-5"));

    meta.setMaxFileSizeBytes("1024");
    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.PromptTemplateOK",
            ICheckResult.TYPE_RESULT_OK));
  }

  @Test
  void anInvalidFileEncodingIsAnError() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("Summarize {{file:doc.txt}}");
    meta.setFileEncoding("NOPE");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.FileEncodingInvalid",
            ICheckResult.TYPE_RESULT_ERROR,
            "NOPE"));
  }

  @Test
  void fileSettingsAreOnlyValidatedWithFileReferences() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setPromptTemplate("Summarize {{field:text1}}");
    meta.setMaxFileSizeBytes("abc");
    meta.setFileEncoding("NOPE");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.PromptTemplateOK",
            ICheckResult.TYPE_RESULT_OK));
  }

  @Test
  void theFileFieldSurvivesASaveWithTheUsageCode() throws Exception {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setFileField("invoice_path");
    meta.setFileUsage(FileUsage.PDF);

    String xml = meta.getXml();
    LanguageModelChatMeta copy = fromXml(xml);

    assertEquals("invoice_path", copy.getFileField());
    assertEquals(FileUsage.PDF, copy.getFileUsage());
    assertTrue(xml.contains("<fileUsage>PDF</fileUsage>"), xml);
  }

  @Test
  void aTransformSavedWithoutAFileFieldLoadsWithAutoUsage() throws Exception {
    LanguageModelChatMeta meta = fromXml("<inputField>input</inputField>");

    assertEquals("", meta.getFileField() == null ? "" : meta.getFileField());
    assertEquals(FileUsage.AUTO, meta.getFileUsage());
  }

  @Test
  void theFileFieldMustExistAndCannotGoWithChatJson() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setFileField("text1");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.FileFieldOK",
            ICheckResult.TYPE_RESULT_OK));

    meta.setFileField("missing");
    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.FileFieldUnknown",
            ICheckResult.TYPE_RESULT_ERROR,
            "missing"));

    meta.setFileField("text1");
    meta.setInputChatJson(true);
    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.FileFieldWithChatJson",
            ICheckResult.TYPE_RESULT_ERROR));
  }

  @Test
  void theFileFieldNeedsValidFileSettings() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setFileField("text1");
    meta.setMaxFileSizeBytes("abc");

    assertTrue(
        hasRemark(
            check(meta, prevWithText1()),
            "LanguageModelChatMeta.CheckResult.MaxFileSizeInvalid",
            ICheckResult.TYPE_RESULT_ERROR,
            "abc"));
  }

  @Test
  void huggingFaceIsWarnedAboutFilesThatAreNoText() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setModelType(ModelType.HUGGING_FACE.code());
    meta.setFileField("text1");
    String key = "LanguageModelChatMeta.CheckResult.HuggingFaceTextOnly";

    assertTrue(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));

    meta.setFileUsage(FileUsage.TEXT);
    assertFalse(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));

    meta.setFileField("");
    meta.setPromptTemplate("Describe {{image:text1}}");
    assertTrue(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));
  }

  @Test
  void ollamaIsWarnedAboutPdfFilesOnly() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setModelType(ModelType.OLLAMA.code());
    meta.setFileField("text1");
    String key = "LanguageModelChatMeta.CheckResult.OllamaNoPdf";

    meta.setFileUsage(FileUsage.PDF);
    assertTrue(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));
    meta.setFileUsage(FileUsage.AUTO);
    assertTrue(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));
    meta.setFileUsage(FileUsage.IMAGE);
    assertFalse(hasRemark(check(meta, prevWithText1()), key, ICheckResult.TYPE_RESULT_WARNING));
  }

  @Test
  void otherModelApisGetNoFileWarning() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    meta.setFileField("text1");
    for (ModelType type : List.of(ModelType.OPEN_AI, ModelType.ANTHROPIC, ModelType.MISTRAL)) {
      meta.setModelType(type.code());
      assertTrue(
          check(meta, prevWithText1()).stream()
              .noneMatch(r -> r.getType() == ICheckResult.TYPE_RESULT_WARNING),
          type.code());
    }
  }

  private static List<ICheckResult> check(LanguageModelChatMeta meta) {
    return check(meta, new RowMeta());
  }

  private static List<ICheckResult> check(LanguageModelChatMeta meta, RowMeta prev) {
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        new PipelineMeta(),
        new TransformMeta("chat", meta),
        prev,
        new String[] {"input"},
        new String[0],
        null,
        new Variables(),
        new MemoryMetadataProvider());
    return remarks;
  }

  private static boolean hasRemark(
      List<ICheckResult> remarks, String key, int type, String... params) {
    String text = BaseMessages.getString(LanguageModelChatMeta.class, key, params);
    return remarks.stream().anyMatch(r -> r.getType() == type && text.equals(r.getText()));
  }

  private static RowMeta prevWithText1() {
    RowMeta prev = new RowMeta();
    prev.addValueMeta(new ValueMetaString("text1"));
    return prev;
  }

  private static boolean hasNoModelRemark(List<ICheckResult> remarks) {
    String noModel =
        BaseMessages.getString(
            LanguageModelChatMeta.class, "LanguageModelChatMeta.CheckResult.NoModel");
    return remarks.stream()
        .anyMatch(
            r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR && noModel.equals(r.getText()));
  }

  private LanguageModelChatMeta fromXml(String xml) throws Exception {
    Node node =
        XmlHandler.loadXmlString(
            XmlHandler.openTag("transform") + xml + XmlHandler.closeTag("transform"), "transform");
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.loadXml(node, new MemoryMetadataProvider());
    return meta;
  }
}
