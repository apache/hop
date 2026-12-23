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

package org.apache.hop.pipeline.transforms.languagemodelchat;

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.hop.core.ICheckResult.TYPE_RESULT_ERROR;
import static org.apache.hop.core.ICheckResult.TYPE_RESULT_OK;
import static org.apache.hop.core.ICheckResult.TYPE_RESULT_WARNING;
import static org.apache.hop.core.util.Utils.isEmpty;
import static org.apache.hop.i18n.BaseMessages.getString;
import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType.OPEN_AI;

import java.nio.charset.Charset;
import java.nio.charset.IllegalCharsetNameException;
import java.nio.charset.UnsupportedCharsetException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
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
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelType;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.OllamaThink;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate;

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
  public static final String WIDGET_MODEL_TYPE = "0120-model-type";
  public static final String WIDGET_INPUT_FIELD = "0100-input-field";

  /**
   * Widget ids of the Prompt tab annotations without an explicit id: the widgets framework keys
   * those by field name.
   */
  public static final String WIDGET_INPUT_CHAT_JSON = "inputChatJson";

  public static final String WIDGET_RESOLVE_PLACEHOLDERS = "resolvePlaceholders";
  public static final String WIDGET_PROMPT_TEMPLATE = "promptTemplate";
  public static final String WIDGET_SYSTEM_PROMPT = "systemPrompt";
  public static final String WIDGET_FILE_FIELD = "fileField";
  public static final String WIDGET_FILE_USAGE = "fileUsage";

  /** The default maximum size of a file read for a prompt file reference: 10 MiB. */
  public static final long DEFAULT_MAX_FILE_SIZE_BYTES = 10L * 1024 * 1024;

  /**
   * Dialog tabs. Numeric fields are not annotated: the widgets framework writes back String values
   * only, so they are built by the dialog in extra groups merged into these tabs.
   */
  public static final String TAB_PROMPT = "i18n::LanguageModelChatDialog.Tab.Prompt";

  public static final String TAB_PROMPT_ORDER = "0100";
  public static final String TAB_CONNECTION = "i18n::LanguageModelChatDialog.Tab.Connection";
  public static final String TAB_CONNECTION_ORDER = "0200";
  public static final String TAB_OUTPUT = "i18n::LanguageModelChatDialog.Tab.Output";
  public static final String TAB_OUTPUT_ORDER = "0300";

  /** Widget id prefixes of the per-provider options, used to show only the selected provider. */
  public static final String WIDGET_PREFIX_OPEN_AI = "openai.";

  public static final String WIDGET_PREFIX_ANTHROPIC = "anthropic.";
  public static final String WIDGET_PREFIX_OLLAMA = "ollama.";
  public static final String WIDGET_PREFIX_MISTRAL = "mistral.";
  public static final String WIDGET_PREFIX_HUGGING_FACE = "huggingface.";
  public static final String WIDGET_OPEN_AI_USE_PROXY = WIDGET_PREFIX_OPEN_AI + "useProxy";
  public static final String WIDGET_OPEN_AI_PROXY_HOST = WIDGET_PREFIX_OPEN_AI + "proxyHost";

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
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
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
      order = "0200",
      type = GuiElementType.COMBO,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.ModelName.Tooltip")
  private String modelName = "";

  /** The provider type whose options are shown. The dialog lists the ModelType descriptions. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_MODEL_TYPE,
      order = "0300",
      type = GuiElementType.COMBO,
      comboValuesMethod = "getModelTypeDescriptions",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ModelType.Label",
      toolTip = "i18n::LanguageModelChatDialog.ModelType.Tooltip")
  private String modelType = OPEN_AI.code();

  /** The Model API combo items: the translated {@link ModelType} descriptions. */
  public List<String> getModelTypeDescriptions(
      ILogChannel log, IHopMetadataProvider metadataProvider) {
    return Arrays.asList(ModelType.modelTypeDescriptions());
  }

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_INPUT_FIELD,
      order = "0100",
      type = GuiElementType.COMBO,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.InputFieldName.Label",
      toolTip = "i18n::LanguageModelChatDialog.InputFieldName.Tooltip")
  private String inputField = "input";

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0200",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.InputChatJson.Label",
      toolTip = "i18n::LanguageModelChatDialog.InputChatJson.Tooltip")
  private boolean inputChatJson = false;

  /**
   * Whether {{field:name}} placeholders in the prompt text are resolved against the row. Off by
   * default: the input field holds row data, and evaluating it as a template unless the pipeline
   * author opted in would change existing pipelines. Chat JSON input is never templated.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0300",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.ResolvePlaceholders.Label",
      toolTip = "i18n::LanguageModelChatDialog.ResolvePlaceholders.Tooltip")
  private boolean resolvePlaceholders = false;

  /**
   * The prompt template, resolved for every row. When set it replaces the input field as the prompt
   * source and the input field becomes optional. The text is author-written, so {@code
   * {{field:name}}} placeholders and ${VAR} variables resolve without the opt-in above; file
   * references will only ever be allowed in this author-written text, never in row data.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0400",
      type = GuiElementType.MULTI_LINE_TEXT,
      multiLineTextHeight = 4,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.PromptTemplate.Label",
      toolTip = "i18n::LanguageModelChatDialog.PromptTemplate.Tooltip")
  private String promptTemplate = "";

  /**
   * Static text sent as a system message before the prompt. Variables resolve, field placeholders
   * do not.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0500",
      type = GuiElementType.MULTI_LINE_TEXT,
      multiLineTextHeight = 3,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.SystemPrompt.Label",
      toolTip = "i18n::LanguageModelChatDialog.SystemPrompt.Tooltip")
  private String systemPrompt = "";

  /**
   * The row field holding the VFS path or URL of a file to send after the prompt, one file per row.
   * A row whose field is empty sends the prompt alone. Cannot be combined with chat JSON input.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_FILE_FIELD,
      order = "0550",
      type = GuiElementType.COMBO,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.FileField.Label",
      toolTip = "i18n::LanguageModelChatDialog.FileField.Tooltip")
  private String fileField = "";

  /** How the file of the file field is sent: as text, an image, a PDF, or by its MIME type. */
  @HopMetadataProperty(storeWithCode = true)
  @GuiWidgetElement(
      id = WIDGET_FILE_USAGE,
      order = "0560",
      type = GuiElementType.COMBO,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.FileUsage.Label",
      toolTip = "i18n::LanguageModelChatDialog.FileUsage.Tooltip")
  private FileUsage fileUsage = FileUsage.AUTO;

  /**
   * The maximum size of a file read for a {{file:...}} or {{image:...}} reference in the prompt
   * template or for the file field, in bytes; larger files fail the row. Blank means the default of
   * 10 MiB. Stored as text: the widgets framework writes back String values only, so numeric fields
   * cannot be annotated.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0600",
      type = GuiElementType.TEXT,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.MaxFileSizeBytes.Label",
      toolTip = "i18n::LanguageModelChatDialog.MaxFileSizeBytes.Tooltip")
  private String maxFileSizeBytes = Long.toString(DEFAULT_MAX_FILE_SIZE_BYTES);

  /** The charset used to decode {{file:...}} references and a file field file sent as text. */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0610",
      type = GuiElementType.TEXT,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.FileEncoding.Label",
      toolTip = "i18n::LanguageModelChatDialog.FileEncoding.Tooltip")
  private String fileEncoding = "UTF-8";

  /**
   * Whether file content read for {{file:...}} and {{image:...}} references and the file field is
   * cached by path and last-modified time, so repeated rows do not re-read the same file.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0620",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_PROMPT,
      groupOrder = TAB_PROMPT_ORDER,
      label = "i18n::LanguageModelChatDialog.CacheFileContent.Label",
      toolTip = "i18n::LanguageModelChatDialog.CacheFileContent.Tooltip")
  private boolean cacheFileContent = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0200",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_OUTPUT,
      groupOrder = TAB_OUTPUT_ORDER,
      label = "i18n::LanguageModelChatDialog.OutputChatJson.Label",
      toolTip = "i18n::LanguageModelChatDialog.OutputChatJson.Tooltip")
  private boolean outputChatJson = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0500",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_OUTPUT,
      groupOrder = TAB_OUTPUT_ORDER,
      label = "i18n::LanguageModelChatDialog.Mock.Label",
      toolTip = "i18n::LanguageModelChatDialog.Mock.Tooltip")
  private boolean mock = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0100",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_OUTPUT,
      groupOrder = TAB_OUTPUT_ORDER,
      label = "i18n::LanguageModelChatDialog.OutputFieldNamePrefixName.Label",
      toolTip = "i18n::LanguageModelChatDialog.OutputFieldNamePrefixName.Tooltip")
  private String outputFieldNamePrefix = "llm_";

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0600",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_OUTPUT,
      groupOrder = TAB_OUTPUT_ORDER,
      label = "i18n::LanguageModelChatDialog.MockOutputValue.Label",
      toolTip = "i18n::LanguageModelChatDialog.MockOutputValue.Tooltip")
  private String mockOutputValue = "";

  @HopMetadataProperty
  @GuiWidgetElement(
      order = "0300",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_OUTPUT,
      groupOrder = TAB_OUTPUT_ORDER,
      label = "i18n::LanguageModelChatDialog.Identifier.Label",
      toolTip = "i18n::LanguageModelChatDialog.Identifier.Tooltip")
  private String identifierValue = "";

  @HopMetadataProperty private int parallelism = 1;

  // OpenAI
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "baseUrl",
      order = "1000",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.BaseUrl.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.BaseUrl.Tooltip")
  private String openAiBaseUrl = "https://api.openai.com/v1";

  @HopMetadataProperty(password = true)
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "apiKey",
      order = "1010",
      type = GuiElementType.TEXT,
      password = true,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.ApiKey.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.ApiKey.Tooltip")
  private String openAiApiKey = DEFAULT_OPENAI_API_KEY;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "organisation",
      order = "1020",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.Organisation.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.Organisation.Tooltip")
  private String openAiOrganizationId;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "modelName",
      order = "1030",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.ModelName.Tooltip")
  private String openAiModelName = "";

  @HopMetadataProperty private Double openAiTemperature = 0.7;
  @HopMetadataProperty private Double openAiTopP;
  // TODO private List<String> openAiStop;
  @HopMetadataProperty private Integer openAiMaxTokens;
  @HopMetadataProperty private Double openAiPresencePenalty;
  @HopMetadataProperty private Double openAiFrequencyPenalty;

  // TODO private Map<String, Integer> openAiLogitBias;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "responseFormat",
      order = "1040",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.ResponseFormat.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.ResponseFormat.Tooltip")
  private String openAiResponseFormat = "text"; // json_object

  @HopMetadataProperty private Integer openAiSeed;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "user",
      order = "1050",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.User.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.User.Tooltip")
  private String openAiUser;

  @HopMetadataProperty private Integer openAiTimeout = 60;
  @HopMetadataProperty private Integer openAiMaxRetries = 3;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_OPEN_AI_USE_PROXY,
      order = "1060",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.UseProxy.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.UseProxy.Tooltip")
  private boolean openAiUseProxy = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_OPEN_AI_PROXY_HOST,
      order = "1070",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.ProxyHost.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.ProxyHost.Tooltip")
  private String openAiProxyHost = "127.0.0.1";

  @HopMetadataProperty private Integer openAiProxyPort = 30000;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "logRequests",
      order = "1080",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.LogRequests.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.LogRequests.Tooltip")
  private boolean openAiLogRequests = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OPEN_AI + "logResponses",
      order = "1090",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OPEN_AI.LogResponses.Label",
      toolTip = "i18n::LanguageModelChatDialog.OPEN_AI.LogResponses.Tooltip")
  private boolean openAiLogResponses = false;

  // TODO private Tokenizer openAiTokenizer = new OpenAiTokenizer();

  // HuggingFace
  @HopMetadataProperty(password = true)
  @GuiWidgetElement(
      id = WIDGET_PREFIX_HUGGING_FACE + "accessToken",
      order = "5000",
      type = GuiElementType.TEXT,
      password = true,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.HUGGING_FACE.AccessToken.Label",
      toolTip = "i18n::LanguageModelChatDialog.HUGGING_FACE.AccessToken.Tooltip")
  private String huggingFaceAccessToken = DEFAULT_HUGGING_FACE_ACCESS_TOKEN;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_HUGGING_FACE + "modelId",
      order = "5010",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.HUGGING_FACE.ModelId.Label",
      toolTip = "i18n::LanguageModelChatDialog.HUGGING_FACE.ModelId.Tooltip")
  private String huggingFaceModelId = "";

  @HopMetadataProperty private Integer huggingFaceTimeout = 15;
  @HopMetadataProperty private Double huggingFaceTemperature;
  @HopMetadataProperty private Integer huggingFaceMaxNewTokens;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_HUGGING_FACE + "returnFullText",
      order = "5020",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.HUGGING_FACE.ReturnFullText.Label",
      toolTip = "i18n::LanguageModelChatDialog.HUGGING_FACE.ReturnFullText.Tooltip")
  private boolean huggingFaceReturnFullText = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_HUGGING_FACE + "waitForModel",
      order = "5030",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.HUGGING_FACE.WaitForModel.Label",
      toolTip = "i18n::LanguageModelChatDialog.HUGGING_FACE.WaitForModel.Tooltip")
  private boolean huggingFaceWaitForModel = true;

  // Mistral
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "baseUrl",
      order = "4000",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.BaseUrl.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.BaseUrl.Tooltip")
  private String mistralBaseUrl = "https://api.mistral.ai/v1";

  @HopMetadataProperty(password = true)
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "apiKey",
      order = "4010",
      type = GuiElementType.TEXT,
      password = true,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.ApiKey.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.ApiKey.Tooltip")
  private String mistralApiKey = DEFAULT_MISTRAL_API_KEY;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "modelName",
      order = "4020",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.ModelName.Tooltip")
  private String mistralModelName = "";

  @HopMetadataProperty private Double mistralTemperature;
  @HopMetadataProperty private Double mistralTopP;
  @HopMetadataProperty private Integer mistralMaxTokens;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "safePrompt",
      order = "4030",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.SafePrompt.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.SafePrompt.Tooltip")
  private boolean mistralSafePrompt = true;

  @HopMetadataProperty private Integer mistralRandomSeed;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "responseFormat",
      order = "4040",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.ResponseFormat.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.ResponseFormat.Tooltip")
  private String mistralResponseFormat;

  @HopMetadataProperty private Integer mistralTimeout = 60;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "logRequests",
      order = "4050",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.LogRequests.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.LogRequests.Tooltip")
  private boolean mistralLogRequests = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_MISTRAL + "logResponses",
      order = "4060",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.MISTRAL.LogResponses.Label",
      toolTip = "i18n::LanguageModelChatDialog.MISTRAL.LogResponses.Tooltip")
  private boolean mistralLogResponses = false;

  @HopMetadataProperty private Integer mistralMaxRetries = 3;

  // Ollama
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OLLAMA + "imageEndpoint",
      order = "3000",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OLLAMA.ImageEndpoint.Label",
      toolTip = "i18n::LanguageModelChatDialog.OLLAMA.ImageEndpoint.Tooltip")
  private String ollamaImageEndpoint;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OLLAMA + "modelName",
      order = "3010",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OLLAMA.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.OLLAMA.ModelName.Tooltip")
  private String ollamaModelName = "";

  @HopMetadataProperty private Double ollamaTemperature;
  @HopMetadataProperty private Integer ollamaTopK;
  @HopMetadataProperty private Double ollamaTopP;
  @HopMetadataProperty private Double ollamaRepeatPenalty;
  @HopMetadataProperty private Integer ollamaSeed;
  @HopMetadataProperty private Integer ollamaNumPredict;
  @HopMetadataProperty private Integer ollamaNumCtx;

  // TODO private List<String> ollamaStop;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OLLAMA + "format",
      order = "3020",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OLLAMA.Format.Label",
      toolTip = "i18n::LanguageModelChatDialog.OLLAMA.Format.Tooltip")
  private String ollamaFormat;

  /** Whether a thinking model reasons before it answers. Default leaves it to the model. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_OLLAMA + "think",
      order = "3030",
      type = GuiElementType.COMBO,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.OLLAMA.Think.Label",
      toolTip = "i18n::LanguageModelChatDialog.OLLAMA.Think.Tooltip")
  private OllamaThink ollamaThink = OllamaThink.DEFAULT;

  @HopMetadataProperty private Integer ollamaTimeout = 60;
  @HopMetadataProperty private Integer ollamaMaxRetries = 3;

  // Anthropic
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "baseUrl",
      order = "2000",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.BaseUrl.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.BaseUrl.Tooltip")
  private String anthropicBaseUrl = "https://api.anthropic.com/v1/";

  @HopMetadataProperty(password = true)
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "apiKey",
      order = "2010",
      type = GuiElementType.TEXT,
      password = true,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.ApiKey.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.ApiKey.Tooltip")
  private String anthropicApiKey = DEFAULT_ANTHROPIC_API_KEY;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "version",
      order = "2020",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.Version.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.Version.Tooltip")
  private String anthropicVersion = "2023-06-01";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "modelName",
      order = "2030",
      type = GuiElementType.TEXT,
      variables = true,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.ModelName.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.ModelName.Tooltip")
  private String anthropicModelName = "";

  @HopMetadataProperty private Double anthropicTemperature;
  @HopMetadataProperty private Double anthropicTopP;
  @HopMetadataProperty private Integer anthropicTopK;
  @HopMetadataProperty private Integer anthropicMaxTokens = 1024;
  // TODO private List<String> anthropicStopSequences;
  @HopMetadataProperty private Integer anthropicTimeout = 15;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "logRequests",
      order = "2040",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.LogRequests.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.LogRequests.Tooltip")
  private boolean anthropicLogRequests = false;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_PREFIX_ANTHROPIC + "logResponses",
      order = "2050",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_CONNECTION,
      groupOrder = TAB_CONNECTION_ORDER,
      label = "i18n::LanguageModelChatDialog.ANTHROPIC.LogResponses.Label",
      toolTip = "i18n::LanguageModelChatDialog.ANTHROPIC.LogResponses.Tooltip")
  private boolean anthropicLogResponses = false;

  @HopMetadataProperty private Integer anthropicMaxRetries = 3;

  public LanguageModelChatMeta() {
    super();
  }

  @Override
  public void setDefault() {
    aiProviderName = "";
    modelName = "";
    inputField = "input";
    inputChatJson = false;
    resolvePlaceholders = false;
    promptTemplate = "";
    systemPrompt = "";
    fileField = "";
    fileUsage = FileUsage.AUTO;
    maxFileSizeBytes = Long.toString(DEFAULT_MAX_FILE_SIZE_BYTES);
    fileEncoding = "UTF-8";
    cacheFileContent = false;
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

    if (isNotBlank(promptTemplate)) {
      checkPromptTemplate(remarks, transformMeta, prev);
    } else if (isEmpty(inputField)) {
      cr =
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.InputFieldMissing"),
              transformMeta);
      remarks.add(cr);
    } else {
      cr =
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.InputFieldOK"),
              transformMeta);
      remarks.add(cr);
    }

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

    if (isNotBlank(fileField)) {
      checkFileField(remarks, transformMeta, prev);
    }
    if (resolved != null) {
      checkFileContentSupport(remarks, transformMeta, resolved);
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

  /**
   * Design-time validation of the prompt template: it cannot be combined with chat JSON input, it
   * must parse, and every {{field:...}} reference must exist in the input row meta. The runtime
   * backstop for an unknown field is the row error path in the transform.
   */
  private void checkPromptTemplate(
      List<ICheckResult> remarks, TransformMeta transformMeta, IRowMeta prev) {
    List<ICheckResult> errors = new ArrayList<>();
    if (inputChatJson) {
      errors.add(
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.PromptTemplateWithChatJson"),
              transformMeta));
    }
    PromptTemplate template = null;
    try {
      template = PromptTemplate.parse(promptTemplate);
    } catch (HopException e) {
      errors.add(
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(
                  PKG, "LanguageModelChatMeta.CheckResult.PromptTemplateMalformed", e.getMessage()),
              transformMeta));
    }
    if (template != null && prev != null && prev.size() > 0) {
      for (String reference : template.fieldReferences()) {
        if (prev.indexOfValue(reference) < 0) {
          errors.add(
              new CheckResult(
                  TYPE_RESULT_ERROR,
                  getString(
                      PKG,
                      "LanguageModelChatMeta.CheckResult.PromptTemplateUnknownField",
                      reference),
                  transformMeta));
        }
      }
    }
    // With a file field the file settings are checked there.
    if (template != null && template.hasFileReferences() && isBlank(fileField)) {
      errors.addAll(checkFileSettings(transformMeta));
    }
    if (errors.isEmpty()) {
      remarks.add(
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.PromptTemplateOK"),
              transformMeta));
    } else {
      remarks.addAll(errors);
    }
  }

  /** The maximum file size and the file encoding must be valid when files are read. */
  private List<ICheckResult> checkFileSettings(TransformMeta transformMeta) {
    List<ICheckResult> errors = new ArrayList<>();
    if (isNotBlank(maxFileSizeBytes)) {
      try {
        if (Long.parseLong(maxFileSizeBytes.trim()) <= 0) {
          throw new NumberFormatException("not positive");
        }
      } catch (NumberFormatException e) {
        errors.add(
            new CheckResult(
                TYPE_RESULT_ERROR,
                getString(
                    PKG, "LanguageModelChatMeta.CheckResult.MaxFileSizeInvalid", maxFileSizeBytes),
                transformMeta));
      }
    }
    if (isNotBlank(fileEncoding)) {
      try {
        Charset.forName(fileEncoding.trim());
      } catch (IllegalCharsetNameException | UnsupportedCharsetException e) {
        errors.add(
            new CheckResult(
                TYPE_RESULT_ERROR,
                getString(
                    PKG, "LanguageModelChatMeta.CheckResult.FileEncodingInvalid", fileEncoding),
                transformMeta));
      }
    }
    return errors;
  }

  /**
   * The file field cannot be combined with chat JSON input, must exist in the input row meta, and
   * needs valid file settings.
   */
  private void checkFileField(
      List<ICheckResult> remarks, TransformMeta transformMeta, IRowMeta prev) {
    List<ICheckResult> errors = new ArrayList<>();
    if (inputChatJson) {
      errors.add(
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.FileFieldWithChatJson"),
              transformMeta));
    }
    if (prev != null && prev.size() > 0 && prev.indexOfValue(fileField) < 0) {
      errors.add(
          new CheckResult(
              TYPE_RESULT_ERROR,
              getString(PKG, "LanguageModelChatMeta.CheckResult.FileFieldUnknown", fileField),
              transformMeta));
    }
    errors.addAll(checkFileSettings(transformMeta));
    if (errors.isEmpty()) {
      remarks.add(
          new CheckResult(
              TYPE_RESULT_OK,
              getString(PKG, "LanguageModelChatMeta.CheckResult.FileFieldOK"),
              transformMeta));
    } else {
      remarks.addAll(errors);
    }
  }

  /**
   * Warns when the model API cannot take what the transform may send it: Hugging Face models get
   * text only, and Ollama takes no PDF files. Which models of an API read images or PDF files is up
   * to the model; a model that cannot gives an error in the output (finish reason ERROR).
   */
  private void checkFileContentSupport(
      List<ICheckResult> remarks, TransformMeta transformMeta, LanguageModelChatMeta resolved) {
    boolean images =
        isNotBlank(fileField) && fileUsage != FileUsage.TEXT && fileUsage != FileUsage.PDF;
    boolean pdfs =
        isNotBlank(fileField) && (fileUsage == FileUsage.PDF || fileUsage == FileUsage.AUTO);
    if (isNotBlank(promptTemplate)) {
      try {
        images |= PromptTemplate.parse(promptTemplate).hasImageReferences();
      } catch (HopException e) {
        // A malformed template is reported on its own.
      }
    }
    // No or an unknown model type is reported on its own.
    ModelType type = ModelType.parseOrNull(resolved.getModelType());
    String what = null;
    if (type == ModelType.HUGGING_FACE && (images || pdfs)) {
      what = "LanguageModelChatMeta.CheckResult.HuggingFaceTextOnly";
    } else if (type == ModelType.OLLAMA && pdfs) {
      what = "LanguageModelChatMeta.CheckResult.OllamaNoPdf";
    }
    if (what != null) {
      remarks.add(new CheckResult(TYPE_RESULT_WARNING, getString(PKG, what), transformMeta));
    }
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
