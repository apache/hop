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

package org.apache.hop.ai.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.UserMessage;
import java.time.Duration;
import java.util.List;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.provider.AiChatMessage;
import org.apache.hop.ai.provider.AiChatRequest;
import org.apache.hop.ai.provider.AiChatResponse;
import org.apache.hop.ai.provider.BaseAiProvider;
import org.apache.hop.ai.provider.IAiChatProvider;
import org.apache.hop.ai.providers.AnthropicProvider;
import org.apache.hop.ai.providers.GrokProvider;
import org.apache.hop.ai.providers.HuggingFaceProvider;
import org.apache.hop.ai.providers.OllamaProvider;
import org.apache.hop.ai.providers.OpenAiProvider;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.OllamaThink;
import org.junit.jupiter.api.Test;

class AiChatFactoryTest {

  @Test
  void dispatchesProviderNeutralChatRequestsToNativeProvider() throws Exception {
    NativeChatProvider backend = new NativeChatProvider();
    AiProvider provider = new AiProvider();
    backend.setPluginId("native");
    backend.setPluginName("Native");
    provider.setProvider(backend);
    provider.setName("native-provider");
    provider.setModelName("native-model");
    provider.setTimeoutSeconds("23");

    AiChatResult result =
        AiChatFactory.generateResult(
            provider,
            new Variables(),
            "system prompt",
            "current question",
            List.of(new UserMessage("prior question"), new AiMessage("prior answer")));

    assertEquals("native answer", result.getText());
    assertEquals(7, result.getDurationMs());
    assertEquals("native-model", backend.request.modelName());
    assertEquals("system prompt", backend.request.systemPrompt());
    assertEquals("current question", backend.request.userPrompt());
    assertEquals(Duration.ofSeconds(23), backend.request.timeout());
    assertEquals(
        List.of(
            new AiChatMessage(AiChatMessage.Role.USER, "prior question"),
            new AiChatMessage(AiChatMessage.Role.ASSISTANT, "prior answer")),
        backend.request.conversationHistory());
  }

  @Test
  void doesNotMapNativeProviderToLanguageModelChatMetadata() {
    NativeChatProvider backend = new NativeChatProvider();
    backend.setPluginId("native");
    AiProvider provider = new AiProvider();
    provider.setName("native-provider");
    provider.setProvider(backend);

    assertThrows(
        HopException.class, () -> AiChatFactory.toLanguageModelChatMeta(provider, new Variables()));
  }

  /** Structured Extract and Extract Graph build their chat model here. */
  @Test
  void transformsCannotBuildAChatModelFromANativeProvider() {
    NativeChatProvider backend = new NativeChatProvider();
    backend.setPluginId("native");
    AiProvider provider = new AiProvider();
    provider.setName("native-provider");
    provider.setModelName("native-model");
    provider.setProvider(backend);

    HopException error =
        assertThrows(
            HopException.class,
            () -> AiChatModelFactory.createChatModel(provider, "", new Variables()));
    assertTrue(error.getMessage().contains("only works with the AI Assistant"), error.getMessage());
  }

  @Test
  void mapsOpenAiCompatibleFields() throws Exception {
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    backend.setPluginName("OpenAI");
    provider.setProvider(backend);
    provider.setBaseUrl("https://api.openai.com/v1");
    provider.setApiKey("sk-test");
    provider.setModelName("gpt-4o-mini");
    provider.setTemperature("0.2");
    provider.setTimeoutSeconds("45");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());
    assertEquals("OPEN_AI", meta.getModelType());
    assertEquals("https://api.openai.com/v1", meta.getOpenAiBaseUrl());
    assertEquals("sk-test", meta.getOpenAiApiKey());
    assertEquals("gpt-4o-mini", meta.getOpenAiModelName());
    assertEquals(0.2, meta.getOpenAiTemperature());
    assertEquals(45, meta.getOpenAiTimeout());
  }

  private static final class NativeChatProvider extends BaseAiProvider implements IAiChatProvider {
    private AiChatRequest request;

    private NativeChatProvider() {
      setRequiresApiKey(false);
    }

    @Override
    public AiChatResponse chat(AiChatRequest request, IVariables variables) {
      this.request = request;
      return new AiChatResponse("native answer", 3, 4, 7);
    }

    @Override
    public List<String> listModelNames(IVariables variables, Duration timeout) {
      return List.of("native-model");
    }
  }

  @Test
  void mapsGrokOntoOpenAi() throws Exception {
    AiProvider provider = new AiProvider();
    GrokProvider backend = new GrokProvider();
    backend.setPluginId("grok");
    backend.setPluginName("Grok (xAI)");
    provider.setProvider(backend);
    provider.setApiKey("xai-key");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());
    assertEquals("OPEN_AI", meta.getModelType());
    assertEquals("https://api.x.ai/v1", meta.getOpenAiBaseUrl());
    assertEquals("grok-4", meta.getOpenAiModelName());
    assertEquals("xai-key", meta.getOpenAiApiKey());
  }

  @Test
  void mapsAnthropicAndOllama() throws Exception {
    AiProvider anthropic = new AiProvider();
    AnthropicProvider anthropicBackend = new AnthropicProvider();
    anthropicBackend.setPluginId("anthropic");
    anthropic.setProvider(anthropicBackend);
    anthropic.setApiKey("claude-key");
    anthropic.setModelName("claude-3-5-sonnet-20241022");
    LanguageModelChatMeta anthropicMeta =
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables());
    assertEquals("ANTHROPIC", anthropicMeta.getModelType());
    assertEquals("claude-key", anthropicMeta.getAnthropicApiKey());

    AiProvider ollama = new AiProvider();
    OllamaProvider ollamaBackend = new OllamaProvider();
    ollamaBackend.setPluginId("ollama");
    ollama.setProvider(ollamaBackend);
    LanguageModelChatMeta ollamaMeta =
        AiChatFactory.toLanguageModelChatMeta(ollama, new Variables());
    assertEquals("OLLAMA", ollamaMeta.getModelType());
    assertEquals("http://localhost:11434", ollamaMeta.getOllamaImageEndpoint());
    assertEquals("llama3.2", ollamaMeta.getOllamaModelName());
  }

  @Test
  void aProviderWithoutModelStillUsesTheBuiltInDefaultAndSendsNoTemperature() throws Exception {
    AiProvider provider = new AiProvider();
    provider.setName("claude");
    AnthropicProvider backend = new AnthropicProvider();
    backend.setPluginId("anthropic");
    provider.setProvider(backend);
    provider.setApiKey("claude-key");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());

    // Providers saved without a model keep working.
    assertEquals("claude-sonnet-4-6", meta.getAnthropicModelName());
    // A new provider has no temperature, so the parameter is left off and the model's own default
    // applies. Some models reject temperature altogether.
    assertNull(meta.getAnthropicTemperature());
  }

  @Test
  void aSavedTemperatureIsStillSent() throws Exception {
    AiProvider provider = new AiProvider();
    AnthropicProvider backend = new AnthropicProvider();
    backend.setPluginId("anthropic");
    provider.setProvider(backend);
    provider.setApiKey("claude-key");
    provider.setModelName("claude-opus-4-5");
    provider.setTemperature("0.3");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());

    assertEquals("claude-opus-4-5", meta.getAnthropicModelName());
    assertEquals(0.3, meta.getAnthropicTemperature());
  }

  @Test
  void anUnknownModelIsNamedWithTheWayToPickAnother() {
    HopException error =
        AiChatFactory.requestFailed(
            new RuntimeException(
                "{\"type\":\"error\",\"error\":{\"type\":\"not_found_error\","
                    + "\"message\":\"model: claude-3-5-sonnet-20240620\"}}"),
            "claude-3-5-sonnet-20240620",
            "claude");

    assertTrue(error instanceof AiUserException, error.getClass().getName());
    assertTrue(error.getMessage().contains("'claude-3-5-sonnet-20240620'"), error.getMessage());
    assertTrue(error.getMessage().contains("'claude'"), error.getMessage());
    assertTrue(error.getMessage().contains("Refresh models"), error.getMessage());
  }

  @Test
  void otherFailuresKeepTheProviderMessage() {
    HopException error =
        AiChatFactory.requestFailed(new RuntimeException("Connection refused"), "m", "p");

    assertFalse(error instanceof AiUserException);
    assertTrue(error.getMessage().contains("Connection refused"), error.getMessage());
  }

  @Test
  void ollamaGetsAContextWindowThatHoldsAnAdvisorPrompt() throws Exception {
    AiProvider ollama = new AiProvider();
    OllamaProvider backend = new OllamaProvider();
    backend.setPluginId("ollama");
    ollama.setProvider(backend);

    LanguageModelChatMeta defaults = AiChatFactory.toLanguageModelChatMeta(ollama, new Variables());
    assertEquals(AiProviderSettings.DEFAULT_OLLAMA_CONTEXT_SIZE, defaults.getOllamaNumCtx());
    assertNull(defaults.getOllamaNumPredict());

    Variables variables = new Variables();
    variables.setVariable("AI_CTX", "32768");
    ollama.setContextSize("${AI_CTX}");
    ollama.setMaxOutputTokens("2000");
    LanguageModelChatMeta configured = AiChatFactory.toLanguageModelChatMeta(ollama, variables);
    assertEquals(32768, configured.getOllamaNumCtx());
    assertEquals(2000, configured.getOllamaNumPredict());
  }

  @Test
  void ollamaThinkingReachesLanguageModelChat() throws Exception {
    AiProvider ollama = new AiProvider();
    OllamaProvider backend = new OllamaProvider();
    backend.setPluginId("ollama");
    ollama.setProvider(backend);

    // Default sets nothing, so the model decides as it did before the option existed.
    assertEquals(
        OllamaThink.DEFAULT,
        AiChatFactory.toLanguageModelChatMeta(ollama, new Variables()).getOllamaThink());

    ollama.setThinking("Off");
    assertEquals(
        OllamaThink.OFF,
        AiChatFactory.toLanguageModelChatMeta(ollama, new Variables()).getOllamaThink());

    Variables variables = new Variables();
    variables.setVariable("AI_THINKING", "On");
    ollama.setThinking("${AI_THINKING}");
    assertEquals(
        OllamaThink.ON, AiChatFactory.toLanguageModelChatMeta(ollama, variables).getOllamaThink());
  }

  @Test
  void overlayWithThinkingDefaultKeepsTheInlineThink() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    AiProvider provider = new AiProvider();
    OllamaProvider backend = new OllamaProvider();
    backend.setPluginId("ollama");
    provider.setName("local");
    provider.setProvider(backend);
    metadata.getSerializer(AiProvider.class).save(provider);

    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    source.setOllamaThink(OllamaThink.OFF);

    assertEquals(
        OllamaThink.OFF,
        AiChatFactory.overlayNamedProvider(source, "local", new Variables(), metadata)
            .getOllamaThink());

    provider.setThinking("On");
    metadata.getSerializer(AiProvider.class).save(provider);
    assertEquals(
        OllamaThink.ON,
        AiChatFactory.overlayNamedProvider(source, "local", new Variables(), metadata)
            .getOllamaThink());
  }

  @Test
  void thinkingIsIgnoredForOtherProviderTypes() throws Exception {
    AiProvider openAi = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    openAi.setProvider(backend);
    openAi.setApiKey("sk-test");
    openAi.setThinking("Off");

    assertEquals(
        OllamaThink.DEFAULT,
        AiChatFactory.toLanguageModelChatMeta(openAi, new Variables()).getOllamaThink());
  }

  @Test
  void anthropicAnswersAreNotCutAtTheOldDefault() throws Exception {
    AiProvider anthropic = new AiProvider();
    AnthropicProvider backend = new AnthropicProvider();
    backend.setPluginId("anthropic");
    anthropic.setProvider(backend);
    anthropic.setApiKey("claude-key");

    LanguageModelChatMeta defaults =
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables());
    assertEquals(
        AiProviderSettings.DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS, defaults.getAnthropicMaxTokens());

    anthropic.setMaxOutputTokens("8000");
    assertEquals(
        8000,
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables()).getAnthropicMaxTokens());
  }

  @Test
  void openAiMaxOutputTokensIsOptional() throws Exception {
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setProvider(backend);
    provider.setApiKey("sk-test");
    assertNull(
        AiChatFactory.toLanguageModelChatMeta(provider, new Variables()).getOpenAiMaxTokens());

    provider.setMaxOutputTokens("not a number");
    assertNull(
        AiChatFactory.toLanguageModelChatMeta(provider, new Variables()).getOpenAiMaxTokens());

    provider.setMaxOutputTokens("1500");
    assertEquals(
        1500,
        AiChatFactory.toLanguageModelChatMeta(provider, new Variables()).getOpenAiMaxTokens());
  }

  @Test
  void huggingFaceDedicatedEndpointFallsBackToBaseUrl() throws Exception {
    AiProvider provider = new AiProvider();
    HuggingFaceProvider backend = new HuggingFaceProvider();
    backend.setPluginId("hugging-face");
    provider.setProvider(backend);
    provider.setApiKey("hf-token");
    provider.setBaseUrl("https://xyz.endpoints.huggingface.cloud");
    provider.setModelName("");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());
    assertEquals("HUGGING_FACE", meta.getModelType());
    assertEquals("hf-token", meta.getHuggingFaceAccessToken());
    assertEquals("https://xyz.endpoints.huggingface.cloud", meta.getHuggingFaceModelId());
  }

  @Test
  void huggingFaceModelNameWinsOverBaseUrl() throws Exception {
    AiProvider provider = new AiProvider();
    HuggingFaceProvider backend = new HuggingFaceProvider();
    backend.setPluginId("hugging-face");
    provider.setProvider(backend);
    provider.setApiKey("hf-token");
    provider.setBaseUrl("https://xyz.endpoints.huggingface.cloud");
    provider.setModelName("meta-llama/Llama-3.3-70B-Instruct");

    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, new Variables());
    assertEquals("meta-llama/Llama-3.3-70B-Instruct", meta.getHuggingFaceModelId());
  }

  @Test
  void resolvesVariables() throws Exception {
    Variables variables = new Variables();
    variables.setVariable("AI_KEY", "from-var");
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setProvider(backend);
    provider.setApiKey("${AI_KEY}");
    LanguageModelChatMeta meta = AiChatFactory.toLanguageModelChatMeta(provider, variables);
    assertEquals("from-var", meta.getOpenAiApiKey());
  }

  @Test
  void validateRequiresApiKey() {
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setProvider(backend);
    HopException e = assertThrows(HopException.class, () -> AiChatFactory.validate(provider));
    assertTrue(e.getMessage().contains("API key"));
  }

  @Test
  void overlayNamedProviderAppliesConnectionAndKeepsInlineFallbacks() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    backend.setPluginName("OpenAI");
    provider.setName("prod-openai");
    provider.setProvider(backend);
    provider.setBaseUrl("https://api.openai.com/v1");
    provider.setApiKey("sk-prod");
    provider.setModelName("gpt-4o");
    provider.setTemperature("0.1");
    provider.setTimeoutSeconds("");
    metadata.getSerializer(AiProvider.class).save(provider);

    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    source.setOpenAiApiKey("inline-key");
    source.setOpenAiModelName("gpt-inline");
    source.setOpenAiTemperature(0.7);
    source.setOpenAiTimeout(90);
    source.setOpenAiMaxRetries(7);
    source.setMock(true);
    source.setInputField("prompt");
    source.setAiProviderName("prod-openai");

    LanguageModelChatMeta overlaid =
        AiChatFactory.overlayNamedProvider(source, "prod-openai", new Variables(), metadata);

    assertNotSame(source, overlaid);
    assertEquals("inline-key", source.getOpenAiApiKey());
    assertEquals("gpt-inline", source.getOpenAiModelName());
    assertEquals("OPEN_AI", overlaid.getModelType());
    assertEquals("https://api.openai.com/v1", overlaid.getOpenAiBaseUrl());
    assertEquals("sk-prod", overlaid.getOpenAiApiKey());
    assertEquals("gpt-4o", overlaid.getOpenAiModelName());
    assertEquals(0.1, overlaid.getOpenAiTemperature());
    assertEquals(90, overlaid.getOpenAiTimeout());
    assertEquals(7, overlaid.getOpenAiMaxRetries());
    assertTrue(overlaid.isMock());
    assertEquals("prompt", overlaid.getInputField());
  }

  @Test
  void overlayNamedProviderKeepsInlineWhenProviderFieldsEmpty() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setName("partial");
    provider.setProvider(backend);
    provider.setApiKey("");
    provider.setModelName("");
    provider.setTemperature("");
    provider.setTimeoutSeconds("");
    metadata.getSerializer(AiProvider.class).save(provider);

    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    source.setOpenAiBaseUrl("https://inline.example/v1");
    source.setOpenAiApiKey("inline-key");
    source.setOpenAiModelName("gpt-inline");
    source.setOpenAiTemperature(0.9);
    source.setOpenAiTimeout(12);

    LanguageModelChatMeta overlaid =
        AiChatFactory.overlayNamedProvider(source, "partial", new Variables(), metadata);

    assertEquals("OPEN_AI", overlaid.getModelType());
    assertEquals("https://inline.example/v1", overlaid.getOpenAiBaseUrl());
    assertEquals("inline-key", overlaid.getOpenAiApiKey());
    assertEquals("gpt-inline", overlaid.getOpenAiModelName());
    assertEquals(0.9, overlaid.getOpenAiTemperature());
    assertEquals(12, overlaid.getOpenAiTimeout());
  }

  @Test
  void overlayNamedProviderUsesTheTransformModelOverride() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setName("prod-openai");
    provider.setProvider(backend);
    provider.setApiKey("sk-prod");
    provider.setModelName("gpt-4o");
    metadata.getSerializer(AiProvider.class).save(provider);

    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    Variables variables = new Variables();
    variables.setVariable("MODEL", "gpt-4.1-mini");

    LanguageModelChatMeta overlaid =
        AiChatFactory.overlayNamedProvider(source, "prod-openai", "${MODEL}", variables, metadata);
    assertEquals("gpt-4.1-mini", overlaid.getOpenAiModelName());

    LanguageModelChatMeta noOverride =
        AiChatFactory.overlayNamedProvider(source, "prod-openai", "", variables, metadata);
    assertEquals("gpt-4o", noOverride.getOpenAiModelName());
  }

  @Test
  void overlayWithoutAnyModelFallsBackToTheBuiltInDefault() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    AiProvider provider = new AiProvider();
    OpenAiProvider backend = new OpenAiProvider();
    backend.setPluginId("openai");
    provider.setName("no-model");
    provider.setProvider(backend);
    provider.setApiKey("sk");
    provider.setModelName("");
    metadata.getSerializer(AiProvider.class).save(provider);

    // A new transform names no model of its own any more.
    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    assertEquals("", source.getOpenAiModelName());

    LanguageModelChatMeta overlaid =
        AiChatFactory.overlayNamedProvider(source, "no-model", new Variables(), metadata);
    assertEquals(backend.getDefaultModelName(), overlaid.getOpenAiModelName());
  }

  @Test
  void overlayNamedProviderBlankNameReturnsSource() throws Exception {
    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    assertSame(source, AiChatFactory.overlayNamedProvider(source, "  ", new Variables(), null));
    assertSame(source, AiChatFactory.overlayNamedProvider(source, "", new Variables(), null));
  }

  @Test
  void overlayNamedProviderMissingObjectThrows() {
    LanguageModelChatMeta source = new LanguageModelChatMeta();
    source.setDefault();
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                AiChatFactory.overlayNamedProvider(
                    source, "missing", new Variables(), new MemoryMetadataProvider()));
    assertTrue(e.getMessage().contains("missing"));
  }

  @Test
  void parseHelpers() {
    assertNull(AiChatFactory.parseTemperature(null));
    assertNull(AiChatFactory.parseTemperature(""));
    assertNull(AiChatFactory.parseTemperature("nope"));
    assertEquals(0.7, AiChatFactory.parseTemperature("0.7"));
    assertEquals(60, AiChatFactory.parseTimeout("60"));
  }

  /**
   * issue 9701: some Anthropic models (for example claude-opus-4-7) reject a temperature parameter.
   * An empty or unreadable Temperature must stay unset, even when toLanguageModelChatMeta applies
   * provider defaults, so the value is not sent. setDefault() would otherwise leave OpenAI at 0.7.
   * A resolved variable and a set value are still copied through.
   */
  @Test
  void emptyTemperatureIsLeftUnset() throws Exception {
    AiProvider anthropic = new AiProvider();
    AnthropicProvider anthropicBackend = new AnthropicProvider();
    anthropicBackend.setPluginId("anthropic");
    anthropic.setProvider(anthropicBackend);
    anthropic.setApiKey("claude-key");
    anthropic.setTemperature("");

    LanguageModelChatMeta anthropicMeta =
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables());
    assertNull(anthropicMeta.getAnthropicTemperature());

    anthropic.setTemperature("nope");
    assertNull(
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables())
            .getAnthropicTemperature());

    Variables variables = new Variables();
    variables.setVariable("AI_TEMP", "0.4");
    anthropic.setTemperature("${AI_TEMP}");
    assertEquals(
        0.4, AiChatFactory.toLanguageModelChatMeta(anthropic, variables).getAnthropicTemperature());

    anthropic.setTemperature("0.2");
    assertEquals(
        0.2,
        AiChatFactory.toLanguageModelChatMeta(anthropic, new Variables())
            .getAnthropicTemperature());

    AiProvider openAi = new AiProvider();
    OpenAiProvider openAiBackend = new OpenAiProvider();
    openAiBackend.setPluginId("openai");
    openAi.setProvider(openAiBackend);
    openAi.setApiKey("sk-test");
    openAi.setTemperature("");
    assertNull(
        AiChatFactory.toLanguageModelChatMeta(openAi, new Variables()).getOpenAiTemperature());
  }
}
