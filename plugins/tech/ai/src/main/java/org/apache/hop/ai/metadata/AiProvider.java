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

package org.apache.hop.ai.metadata;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.ai.engine.AiChatFactory;
import org.apache.hop.ai.provider.IAiProvider;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/** Named AI provider (model + credentials) stored as project metadata. */
@Getter
@Setter
@GuiPlugin(classLoaderGroup = "hop-ai")
@SuppressWarnings("java:S2160")
@HopMetadata(
    key = "ai-provider",
    name = "i18n::AiProvider.name",
    description = "i18n::AiProvider.description",
    image = "ai-provider.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/ai-provider.html",
    hopMetadataPropertyType = HopMetadataPropertyType.AI_PROVIDER,
    classLoaderGroup = "hop-ai")
public class AiProvider extends HopMetadataBase implements IHopMetadata {

  private static final Class<?> PKG = AiProvider.class;

  public static final String GUI_WIDGETS_PARENT_ID = "AiProviderEditor.Widgets";
  public static final String WIDGET_BASE_URL = "0100-base-url";
  public static final String WIDGET_API_KEY = "0200-api-key";
  public static final String WIDGET_TIMEOUT = "0300-timeout";
  public static final String WIDGET_MODEL_NAME = "0400-model-name";
  public static final String WIDGET_TEMPERATURE = "0500-temperature";
  public static final String WIDGET_CONTEXT_SIZE = "0510-context-size";
  public static final String WIDGET_MAX_OUTPUT_TOKENS = "0520-max-output-tokens";
  public static final String WIDGET_THINKING = "0525-thinking";
  public static final String WIDGET_STRUCTURED_ANSWERS = "0530-structured-answers";
  public static final String WIDGET_MODELS = "0600-models";

  @HopMetadataProperty(key = "provider")
  private IAiProvider provider;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_BASE_URL,
      order = "0100",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Connection",
      groupOrder = "10",
      label = "i18n::AiProvider.BaseUrl.Label",
      toolTip = "i18n::AiProvider.BaseUrl.Tooltip")
  private String baseUrl = "";

  @HopMetadataProperty(password = true)
  @GuiWidgetElement(
      id = WIDGET_API_KEY,
      order = "0200",
      type = GuiElementType.TEXT,
      password = true,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Connection",
      groupOrder = "10",
      label = "i18n::AiProvider.ApiKey.Label",
      toolTip = "i18n::AiProvider.ApiKey.Tooltip")
  private String apiKey = "";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_TIMEOUT,
      order = "0300",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Connection",
      groupOrder = "10",
      label = "i18n::AiProvider.Timeout.Label",
      toolTip = "i18n::AiProvider.Timeout.Tooltip")
  private String timeoutSeconds = "60";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_MODEL_NAME,
      order = "0400",
      type = GuiElementType.COMBO,
      comboValuesMethod = "getModelNameChoices",
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.ModelName.Label",
      toolTip = "i18n::AiProvider.ModelName.Tooltip")
  private String modelName = "";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_TEMPERATURE,
      order = "0500",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.Temperature.Label",
      toolTip = "i18n::AiProvider.Temperature.Tooltip")
  /**
   * Empty leaves the parameter off the request, so the model's own default applies. Some models
   * reject the parameter altogether. Providers saved with a value keep it.
   */
  private String temperature = "";

  /**
   * The model's context window in tokens. Ollama loads the model with this window ({@code
   * num_ctx}); for every provider it is the budget a prompt is checked against before it is sent.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_CONTEXT_SIZE,
      order = "0510",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.ContextSize.Label",
      toolTip = "i18n::AiProvider.ContextSize.Tooltip")
  private String contextSize = "";

  /** The longest answer the model may write, in tokens. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_MAX_OUTPUT_TOKENS,
      order = "0520",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.MaxOutputTokens.Label",
      toolTip = "i18n::AiProvider.MaxOutputTokens.Tooltip")
  private String maxOutputTokens = "";

  /**
   * Whether the model reasons before it answers: the code of one of the {@link AiThinking}
   * settings, or a variable that resolves to one. Empty leaves it to the model. Only Ollama applies
   * it so far.
   *
   * <p>The editor shows the label and {@link #setThinking} stores the code, so a provider saved in
   * one language loads the same in another.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_THINKING,
      order = "0525",
      type = GuiElementType.COMBO,
      comboValuesMethod = "getThinkingChoices",
      getterMethod = "getThinkingLabel",
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.Thinking.Label",
      toolTip = "i18n::AiProvider.Thinking.Tooltip")
  private String thinking = "";

  /**
   * Have the AI Assistant's answers follow a JSON schema, where the provider type can hold a model
   * to one (Ollama, OpenAI, Anthropic, Mistral). Off by default until it is checked with the
   * evaluation set for the models in use.
   */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = WIDGET_STRUCTURED_ANSWERS,
      order = "0530",
      type = GuiElementType.CHECKBOX,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Group.Model",
      groupOrder = "20",
      label = "i18n::AiProvider.StructuredAnswers.Label",
      toolTip = "i18n::AiProvider.StructuredAnswers.Tooltip")
  private boolean structuredAnswers;

  /**
   * Models this provider serves, one entry per {@link AiModelRole}. A transform resolves the role
   * it needs, so one provider can back a chat transform, an embedding transform and a reranker at
   * once.
   *
   * <p>Empty on a provider created before roles existed, in which case {@link AiModelRole#CHAT}
   * falls back to {@link #modelName} and nothing changes.
   */
  @HopMetadataProperty(key = "models", injectionGroupKey = "MODELS")
  @GuiWidgetElement(
      id = WIDGET_MODELS,
      order = "0600",
      type = GuiElementType.TABLE,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = "i18n::AiProviderEditor.Models.Label",
      groupOrder = "30",
      label = "i18n::AiProviderEditor.Models.Explanation",
      toolTip = "i18n::AiProviderEditor.Models.Tooltip",
      tableRows = 4)
  private List<AiProviderModel> models = new ArrayList<>();

  public AiProvider() {}

  public AiProvider(AiProvider other) {
    super(other.name);
    if (other.provider != null) {
      this.provider = other.provider.clone();
    }
    this.baseUrl = other.baseUrl;
    this.apiKey = other.apiKey;
    this.timeoutSeconds = other.timeoutSeconds;
    this.modelName = other.modelName;
    this.temperature = other.temperature;
    this.contextSize = other.contextSize;
    this.maxOutputTokens = other.maxOutputTokens;
    this.thinking = other.thinking;
    this.structuredAnswers = other.structuredAnswers;
    for (AiProviderModel model : other.models) {
      this.models.add(new AiProviderModel(model));
    }
  }

  /**
   * The model name to use for a role: the entry for that role when there is one, otherwise {@link
   * #modelName} for {@link AiModelRole#CHAT}.
   *
   * <p>{@code modelName} is the chat model, so it is deliberately not a fallback for the other
   * roles: embedding a text with a chat model fails at the provider with a confusing error, and an
   * empty result here produces a clear one instead.
   *
   * @param role the role the caller needs a model for
   * @return the model name, or an empty string when none is configured for that role
   */
  public String resolveModelName(AiModelRole role) {
    for (AiProviderModel model : models) {
      if (model != null && model.getRole() == role && !Utils.isEmpty(model.getModelName())) {
        return model.getModelName();
      }
    }
    return role == AiModelRole.CHAT ? Const.NVL(modelName, "") : "";
  }

  public String getPluginId() {
    return provider != null ? provider.getPluginId() : null;
  }

  /**
   * Whether a provider type is set. A provider saved without its plugin id loads without a type
   * until the user selects one in the editor.
   */
  public boolean hasProviderType() {
    return provider != null && !Utils.isEmpty(provider.getPluginId());
  }

  public String getPluginName() {
    return provider != null ? provider.getPluginName() : null;
  }

  public String getHopModelType() {
    return provider != null ? provider.getHopModelType() : "OPEN_AI";
  }

  /**
   * Replace the backend plugin. An empty base URL, or the old type's default, becomes the new
   * type's default URL; a filled one is kept.
   *
   * <p>The model is not filled in: the built-in default of a type goes out of date when the vendor
   * retires the model. The editor offers the models the provider lists instead. A model that was
   * the old type's built-in default is cleared, as it belongs to the old type.
   */
  public void setProviderType(String pluginNameOrId) throws HopException {
    IAiProvider loaded = AiProviderPlugins.load(pluginNameOrId);
    if (provider != null) {
      if (Utils.isEmpty(baseUrl) || baseUrl.equals(provider.getDefaultBaseUrl())) {
        baseUrl = loaded.getDefaultBaseUrl();
      }
      if (!Utils.isEmpty(modelName) && modelName.equals(provider.getDefaultModelName())) {
        modelName = "";
      }
    } else if (Utils.isEmpty(baseUrl)) {
      baseUrl = loaded.getDefaultBaseUrl();
    }
    this.provider = loaded;
  }

  /**
   * A copy that uses {@code chatModelName} as its chat model: a transform or the AI Assistant that
   * overrides the provider's model. Models for the other roles stay.
   */
  public AiProvider withChatModel(String chatModelName) {
    AiProvider copy = new AiProvider(this);
    copy.setModelName(chatModelName);
    copy.getModels().removeIf(model -> model == null || model.getRole() == AiModelRole.CHAT);
    return copy;
  }

  public void applyProviderDefaults() {
    if (provider == null) {
      return;
    }
    if (Utils.isEmpty(baseUrl)) {
      baseUrl = provider.getDefaultBaseUrl();
    }
    if (Utils.isEmpty(modelName)) {
      modelName = provider.getDefaultModelName();
    }
  }

  /**
   * Problems that would make the provider fail or behave unexpectedly, as messages for the user.
   * Values that use a variable are only checked when the provider is used.
   */
  public List<String> validate() {
    List<String> problems = new ArrayList<>();
    if (!hasProviderType()) {
      problems.add(BaseMessages.getString(PKG, "AiProvider.Validate.NoType"));
    }
    if (!isVariable(temperature) && !Utils.isEmpty(temperature)) {
      try {
        double value = Double.parseDouble(temperature.trim());
        if (value < 0 || value > 2) {
          problems.add(BaseMessages.getString(PKG, "AiProvider.Validate.Temperature", temperature));
        }
      } catch (NumberFormatException e) {
        problems.add(BaseMessages.getString(PKG, "AiProvider.Validate.Temperature", temperature));
      }
    }
    checkPositiveInt(problems, "AiProvider.Timeout.Label", timeoutSeconds);
    checkPositiveInt(problems, "AiProvider.ContextSize.Label", contextSize);
    checkPositiveInt(problems, "AiProvider.MaxOutputTokens.Label", maxOutputTokens);
    if (!isVariable(thinking) && AiThinking.lookup(thinking) == null) {
      problems.add(
          BaseMessages.getString(
              PKG,
              "AiProvider.Validate.Thinking",
              thinking,
              String.join(", ", AiThinking.descriptions())));
    }
    return problems;
  }

  private static void checkPositiveInt(List<String> problems, String labelKey, String value) {
    if (Utils.isEmpty(value) || isVariable(value)) {
      return;
    }
    try {
      if (Integer.parseInt(value.trim()) > 0) {
        return;
      }
    } catch (NumberFormatException e) {
      // Reported below.
    }
    problems.add(
        BaseMessages.getString(
            PKG,
            "AiProvider.Validate.PositiveNumber",
            BaseMessages.getString(PKG, labelKey),
            value));
  }

  private static boolean isVariable(String value) {
    return value != null && (value.contains("${") || value.contains("%%") || value.contains("$["));
  }

  public String test(IVariables variables) throws HopException {
    return AiChatFactory.healthCheck(this, variables);
  }

  /**
   * Stores the code of a recognised setting, given as a code or a label. A variable, or a value
   * that is not a setting, is kept as it is so it can be resolved or reported later.
   */
  public void setThinking(String thinking) {
    this.thinking = AiThinking.toCode(thinking);
  }

  /** The label the editor shows for the stored setting. */
  public String getThinkingLabel() {
    return AiThinking.toDescription(thinking);
  }

  /** The Thinking settings, by the label the editor shows. */
  public List<String> getThinkingChoices(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of(AiThinking.descriptions());
  }

  /**
   * Initial combo items only: the current value, and the type's built-in default as a suggestion.
   * The editor adds the models the provider lists.
   */
  public List<String> getModelNameChoices(ILogChannel log, IHopMetadataProvider metadataProvider) {
    List<String> items = new ArrayList<>();
    if (!Utils.isEmpty(modelName)) {
      items.add(modelName);
    }
    String fallback = provider != null ? provider.getDefaultModelName() : "";
    if (!Utils.isEmpty(fallback) && items.stream().noneMatch(fallback::equals)) {
      items.add(fallback);
    }
    return items;
  }
}
