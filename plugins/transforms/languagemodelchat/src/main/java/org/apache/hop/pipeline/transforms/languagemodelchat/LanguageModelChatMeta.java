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

import static org.apache.hop.core.ICheckResult.TYPE_RESULT_ERROR;
import static org.apache.hop.core.ICheckResult.TYPE_RESULT_OK;
import static org.apache.hop.core.util.Utils.isEmpty;
import static org.apache.hop.i18n.BaseMessages.getString;
import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType.OPEN_AI;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.LanguageModel;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.OllamaThink;

@Transform(
    id = "LanguageModelChat",
    image = "languagemodelchat.svg",
    name = "i18n::BaseTransform.TypeLongDesc.LanguageModelChat",
    description = "i18n::BaseTransform.TypeTooltipDesc.LanguageModelChat",
    keywords = "llm,ai,chat,openai,gpt",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Transform",
    documentationUrl = "/pipeline/transforms/languagemodelchat.html",
    classLoaderGroup = "hop-ai")
@GuiPlugin(classLoaderGroup = "hop-ai")
@Getter
@Setter
public class LanguageModelChatMeta
    extends BaseTransformMeta<LanguageModelChat, LanguageModelChatData> {
  private static final Class<?> PKG = LanguageModelChatMeta.class; // For Translator

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "LanguageModelChatMeta.Widgets";
  public static final String WIDGET_AI_PROVIDER = "0100-ai-provider";
  public static final String WIDGET_MODEL_NAME = "0110-model-name";

  /**
   * The environment variables the key fields default to. Pipelines written before the defaults
   * became variables hold these names as the key itself; see {@code
   * LanguageModelFacade#resolveApiKey}, which takes the variable name from the {@code DEFAULT_*}
   * value below.
   */
  public static final String OPENAI_API_KEY_VARIABLE = "OPENAI_API_KEY";

  public static final String HUGGING_FACE_ACCESS_TOKEN_VARIABLE = "HF_ACCESS_TOKEN";
  public static final String MISTRAL_API_KEY_VARIABLE = "MISTRAL_API_KEY";
  public static final String ANTHROPIC_API_KEY_VARIABLE = "ANTHROPIC_API_KEY";

  public static final String DEFAULT_OPENAI_API_KEY = "${" + OPENAI_API_KEY_VARIABLE + "}";
  public static final String DEFAULT_HUGGING_FACE_ACCESS_TOKEN =
      "${" + HUGGING_FACE_ACCESS_TOKEN_VARIABLE + "}";
  public static final String DEFAULT_MISTRAL_API_KEY = "${" + MISTRAL_API_KEY_VARIABLE + "}";
  public static final String DEFAULT_ANTHROPIC_API_KEY = "${" + ANTHROPIC_API_KEY_VARIABLE + "}";

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.AI_PROVIDER)
  @GuiWidgetElement(
      id = WIDGET_AI_PROVIDER,
      order = "0100",
      type = GuiElementType.METADATA,
      metadataKey = "ai-provider",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      label = "i18n::LanguageModelChatDialog.AiProvider.Label",
      toolTip = "i18n::LanguageModelChatDialog.AiProvider.Tooltip")
  private String aiProviderName = "";

  /**
   * The model to use instead of the AI provider's chat model. Empty uses the provider's. Only
   * applies with an AI provider; without one the model is set per provider type below.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_MODEL_NAME,
      order = "0110",
      type = GuiElementType.COMBO,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      label = "i18n::LanguageModelChatDialog.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.ModelName.Tooltip")
  private String modelName = "";

  @HopMetadataProperty private String inputField = "input";
  @HopMetadataProperty private boolean inputChatJson = false;
  @HopMetadataProperty private boolean outputChatJson = false;
  @HopMetadataProperty private boolean mock = false;
  @HopMetadataProperty private String outputFieldNamePrefix = "llm_";
  @HopMetadataProperty private String mockOutputValue = "";
  @HopMetadataProperty private String identifierValue = "";
  @HopMetadataProperty private String modelType = OPEN_AI.code();
  @HopMetadataProperty private int parallelism = 1;

  // OpenAI
  @HopMetadataProperty private String openAiBaseUrl = "https://api.openai.com/v1";

  @HopMetadataProperty(password = true)
  private String openAiApiKey = DEFAULT_OPENAI_API_KEY;

  @HopMetadataProperty private String openAiOrganizationId;
  @HopMetadataProperty private String openAiModelName = "";
  @HopMetadataProperty private Double openAiTemperature = 0.7;
  @HopMetadataProperty private Double openAiTopP;
  // TODO private List<String> openAiStop;
  @HopMetadataProperty private Integer openAiMaxTokens;
  @HopMetadataProperty private Double openAiPresencePenalty;
  @HopMetadataProperty private Double openAiFrequencyPenalty;
  // TODO private Map<String, Integer> openAiLogitBias;
  @HopMetadataProperty private String openAiResponseFormat = "text"; // json_object
  @HopMetadataProperty private Integer openAiSeed;
  @HopMetadataProperty private String openAiUser;
  @HopMetadataProperty private Integer openAiTimeout = 60;
  @HopMetadataProperty private Integer openAiMaxRetries = 3;
  @HopMetadataProperty private boolean openAiUseProxy = false;
  @HopMetadataProperty private String openAiProxyHost = "127.0.0.1";
  @HopMetadataProperty private Integer openAiProxyPort = 30000;
  @HopMetadataProperty private boolean openAiLogRequests = false;
  @HopMetadataProperty private boolean openAiLogResponses = false;

  // TODO private Tokenizer openAiTokenizer = new OpenAiTokenizer();

  // HuggingFace
  @HopMetadataProperty(password = true)
  private String huggingFaceAccessToken = DEFAULT_HUGGING_FACE_ACCESS_TOKEN;

  @HopMetadataProperty private String huggingFaceModelId = "";

  @HopMetadataProperty private Integer huggingFaceTimeout = 15;
  @HopMetadataProperty private Double huggingFaceTemperature;
  @HopMetadataProperty private Integer huggingFaceMaxNewTokens;
  @HopMetadataProperty private boolean huggingFaceReturnFullText = false;
  @HopMetadataProperty private boolean huggingFaceWaitForModel = true;

  // Mistral
  @HopMetadataProperty private String mistralBaseUrl = "https://api.mistral.ai/v1";

  @HopMetadataProperty(password = true)
  private String mistralApiKey = DEFAULT_MISTRAL_API_KEY;

  @HopMetadataProperty private String mistralModelName = "";
  @HopMetadataProperty private Double mistralTemperature;
  @HopMetadataProperty private Double mistralTopP;
  @HopMetadataProperty private Integer mistralMaxTokens;
  @HopMetadataProperty private boolean mistralSafePrompt = true;
  @HopMetadataProperty private Integer mistralRandomSeed;
  @HopMetadataProperty private String mistralResponseFormat;
  @HopMetadataProperty private Integer mistralTimeout = 60;
  @HopMetadataProperty private boolean mistralLogRequests = false;
  @HopMetadataProperty private boolean mistralLogResponses = false;
  @HopMetadataProperty private Integer mistralMaxRetries = 3;

  // Ollama
  @HopMetadataProperty private String ollamaImageEndpoint;
  @HopMetadataProperty private String ollamaModelName = "";
  @HopMetadataProperty private Double ollamaTemperature;
  @HopMetadataProperty private Integer ollamaTopK;
  @HopMetadataProperty private Double ollamaTopP;
  @HopMetadataProperty private Double ollamaRepeatPenalty;
  @HopMetadataProperty private Integer ollamaSeed;
  @HopMetadataProperty private Integer ollamaNumPredict;
  @HopMetadataProperty private Integer ollamaNumCtx;
  // TODO private List<String> ollamaStop;
  @HopMetadataProperty private String ollamaFormat;

  /** Whether a thinking model reasons before it answers. Default leaves it to the model. */
  @HopMetadataProperty private OllamaThink ollamaThink = OllamaThink.DEFAULT;

  @HopMetadataProperty private Integer ollamaTimeout = 60;
  @HopMetadataProperty private Integer ollamaMaxRetries = 3;

  // Anthropic
  @HopMetadataProperty private String anthropicBaseUrl = "https://api.anthropic.com/v1/";

  @HopMetadataProperty(password = true)
  private String anthropicApiKey = DEFAULT_ANTHROPIC_API_KEY;

  @HopMetadataProperty private String anthropicVersion = "2023-06-01";

  @HopMetadataProperty private String anthropicModelName = "";

  @HopMetadataProperty private Double anthropicTemperature;
  @HopMetadataProperty private Double anthropicTopP;
  @HopMetadataProperty private Integer anthropicTopK;
  @HopMetadataProperty private Integer anthropicMaxTokens = 1024;
  // TODO private List<String> anthropicStopSequences;
  @HopMetadataProperty private Integer anthropicTimeout = 15;
  @HopMetadataProperty private Integer anthropicMaxRetries = 3;
  @HopMetadataProperty private boolean anthropicLogRequests = false;
  @HopMetadataProperty private boolean anthropicLogResponses = false;

  public LanguageModelChatMeta() {
    super();
  }

  @Override
  public void setDefault() {
    aiProviderName = "";
    modelName = "";
    inputField = "input";
    inputChatJson = false;
    outputChatJson = false;
    mock = false;
    outputFieldNamePrefix = "llm_";
    mockOutputValue = "";
    identifierValue = "";
    modelType = OPEN_AI.code();
    parallelism = 1;

    openAiBaseUrl = "https://api.openai.com/v1";
    openAiApiKey = DEFAULT_OPENAI_API_KEY;
    openAiModelName = "";
    openAiResponseFormat = "text";
    openAiTemperature = 0.7;
    openAiTimeout = 60;
    openAiMaxRetries = 3;
    openAiUseProxy = false;
    openAiProxyHost = "127.0.0.1";
    openAiProxyPort = 30000;
    openAiLogRequests = false;
    openAiLogResponses = false;

    huggingFaceAccessToken = DEFAULT_HUGGING_FACE_ACCESS_TOKEN;
    huggingFaceModelId = "";
    huggingFaceTimeout = 15;
    huggingFaceReturnFullText = false;
    huggingFaceWaitForModel = true;

    mistralBaseUrl = "https://api.mistral.ai/v1";
    mistralApiKey = DEFAULT_MISTRAL_API_KEY;
    mistralModelName = "";
    mistralSafePrompt = true;
    mistralTimeout = 60;
    mistralLogRequests = false;
    mistralLogResponses = false;
    mistralMaxRetries = 3;

    ollamaImageEndpoint = "";
    ollamaModelName = "";
    ollamaTimeout = 60;
    ollamaMaxRetries = 3;

    anthropicBaseUrl = "https://api.anthropic.com/v1/";
    anthropicApiKey = DEFAULT_ANTHROPIC_API_KEY;
    anthropicVersion = "2023-06-01";
    anthropicModelName = "";
    anthropicMaxTokens = 1024;
    anthropicTimeout = 15;
    anthropicMaxRetries = 3;
    anthropicLogRequests = false;
    anthropicLogResponses = false;
  }

  @Override
  public void getFields(
      IRowMeta r,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {

    valueMetaString(r, name, variables.resolve(outputFieldNamePrefix + "identifier"));
    valueMetaString(r, name, variables.resolve(outputFieldNamePrefix + "model_type"));
    valueMetaString(r, name, variables.resolve(outputFieldNamePrefix + "model_name"));
    valueMetaString(r, name, variables.resolve(outputFieldNamePrefix + "finish_reason"));
    valueMetaInteger(r, name, variables.resolve(outputFieldNamePrefix + "input_token_count"));
    valueMetaInteger(r, name, variables.resolve(outputFieldNamePrefix + "output_token_count"));
    valueMetaInteger(r, name, variables.resolve(outputFieldNamePrefix + "total_token_count"));
    valueMetaInteger(r, name, variables.resolve(outputFieldNamePrefix + "inference_time"));
    valueMetaString(r, name, variables.resolve(outputFieldNamePrefix + "output"));
  }

  private void valueMetaString(IRowMeta r, String name, String metaName) {
    IValueMeta sText = new ValueMetaString(metaName);
    sText.setOrigin(name);
    r.addValueMeta(sText);
  }

  private void valueMetaBoolean(IRowMeta r, String name, String metaName) {
    IValueMeta sText = new ValueMetaBoolean(metaName);
    sText.setOrigin(name);
    r.addValueMeta(sText);
  }

  private void valueMetaInteger(IRowMeta r, String name, String metaName) {
    IValueMeta sText = new ValueMetaInteger(metaName);
    sText.setOrigin(name);
    r.addValueMeta(sText);
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    CheckResult cr;

    if (isEmpty(inputField)) {
      cr =
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.InputFieldMissing"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.InputFieldOK"),
              transformMeta);
    }
    remarks.add(cr);

    if (isEmpty(outputFieldNamePrefix)) {
      cr =
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.OutputFieldNamePrefixMissing"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.OutputFieldNamePrefixOK"),
              transformMeta);
    }
    remarks.add(cr);

    if (isEmpty(modelType)) {
      cr =
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.ModelTypeMissing"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.ModelTypeOK"),
              transformMeta);
    }
    remarks.add(cr);

    LanguageModelChatMeta resolved = this;
    if (!isEmpty(aiProviderName)) {
      try {
        resolved = LanguageModelChatAiProviderSupport.resolve(this, variables, metadataProvider);
        cr =
            new CheckResult(
                TYPE_RESULT_OK,
                getString(PKG, "LanguageModelChatMeta.CheckResult.AiProviderOK"),
                transformMeta);
      } catch (Exception e) {
        resolved = null;
        cr =
            new CheckResult(
                TYPE_RESULT_ERROR,
                getString(PKG, "LanguageModelChatMeta.CheckResult.AiProviderError", e.getMessage()),
                transformMeta);
      }
      remarks.add(cr);
    }

    // No built-in model list any more: a transform without an AI provider names its model.
    if (resolved != null && !mock && namesNoModel(resolved, variables)) {
      remarks.add(
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.NoModel"),
              transformMeta));
    }

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.ReceivingInfoFromOtherTransforms"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.NoInpuReceived"),
              transformMeta);
    }
    remarks.add(cr);
  }

  /** Whether this configuration names no model for its model type. */
  private static boolean namesNoModel(LanguageModelChatMeta meta, IVariables variables) {
    try {
      String name = new LanguageModel(meta).getName();
      return isEmpty(name) || isEmpty(variables.resolve(name));
    } catch (IllegalArgumentException | NullPointerException e) {
      // No or an unknown model type, which is reported on its own.
      return false;
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
