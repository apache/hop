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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.model.catalog.ModelCatalog;
import dev.langchain4j.model.catalog.ModelDescription;
import dev.langchain4j.model.catalog.ModelType;
import dev.langchain4j.model.mistralai.MistralAiModelCatalog;
import dev.langchain4j.model.openai.OpenAiModelCatalog;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.provider.IAiChatProvider;
import org.apache.hop.ai.provider.IAiProvider;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * Live model-id lists for {@link AiProvider}. Uses langchain4j {@code ModelCatalog} where it exists
 * (OpenAI, Anthropic, Mistral), Ollama {@code /api/tags} otherwise, and OpenAI {@code /models} as a
 * fallback for compatible endpoints.
 */
public final class AiModelCatalog {

  public static final int MAX_MODELS = 500;

  static final String ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1";

  /** The API version Language Model Chat sends; see {@code LanguageModelChatMeta}. */
  static final String ANTHROPIC_VERSION = "2023-06-01";

  /** How long a listed set of models is reused before the provider is asked again. */
  static final Duration CACHE_TTL = Duration.ofMinutes(15);

  private static final Class<?> PKG = AiModelCatalog.class;

  private record CachedList(
      List<String> names, Map<String, AiModelInfo> infos, long listedAtMillis) {

    boolean isFresh() {
      return System.currentTimeMillis() - listedAtMillis < CACHE_TTL.toMillis();
    }
  }

  /**
   * Model lists by provider type, URL and key, so every model combo in Hop offers what the AI
   * provider editor or another combo already fetched, without asking the provider again.
   */
  private static final Map<String, CachedList> CACHE = new ConcurrentHashMap<>();

  /**
   * When listing a provider's models last failed for {@link #modelInfo}, so a provider that cannot
   * be reached is not asked again on every call.
   */
  private static final Map<String, Long> INFO_FAILURES = new ConcurrentHashMap<>();

  private AiModelCatalog() {}

  /**
   * The models of the AI provider with this name, from the provider itself. A list fetched in the
   * last {@link #CACHE_TTL} is reused.
   *
   * <p>Language Model Chat calls this by reflection, so keep the signature.
   */
  public static List<String> listModelNames(
      String providerName, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    if (Utils.isEmpty(providerName)) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.NoProvider"));
    }
    AiProvider provider = AiProviderLoader.load(resolve(variables, providerName), metadataProvider);
    String key = cacheKey(provider, variables);
    CachedList cached = CACHE.get(key);
    if (cached != null && cached.isFresh()) {
      return cached.names();
    }
    return listModelNames(provider, variables);
  }

  /**
   * Models already listed for this provider, without contacting it. Empty when none were listed
   * yet, or the list is older than {@link #CACHE_TTL}.
   */
  public static List<String> cachedModelNames(AiProvider provider, IVariables variables) {
    if (provider == null || !provider.hasProviderType()) {
      return List.of();
    }
    CachedList cached = CACHE.get(cacheKey(provider, variables));
    if (cached == null || !cached.isFresh()) {
      return List.of();
    }
    return cached.names();
  }

  /**
   * What the provider reports about a model, or null when it reports nothing or cannot be asked.
   * Only Anthropic reports anything; the list is fetched when it is not cached, once per {@link
   * #CACHE_TTL}, also when that fails.
   */
  public static AiModelInfo modelInfo(AiProvider provider, IVariables variables, String model) {
    if (provider == null
        || !provider.hasProviderType()
        || Utils.isEmpty(model)
        || !"ANTHROPIC".equals(provider.getHopModelType())) {
      return null;
    }
    String key = cacheKey(provider, variables);
    CachedList cached = CACHE.get(key);
    if (cached == null || !cached.isFresh()) {
      Long failedAt = INFO_FAILURES.get(key);
      if (failedAt != null && System.currentTimeMillis() - failedAt < CACHE_TTL.toMillis()) {
        return null;
      }
      try {
        listModelNames(provider, variables);
      } catch (Exception e) {
        INFO_FAILURES.put(key, System.currentTimeMillis());
        return null;
      }
      cached = CACHE.get(key);
    }
    return cached == null ? null : cached.infos().get(model);
  }

  static void clearCache() {
    CACHE.clear();
    INFO_FAILURES.clear();
  }

  /**
   * Type, URL and a hash of the key: a provider edited to point somewhere else, or to use another
   * account, gets its own list. The key itself is not kept.
   */
  public static String cacheKey(AiProvider provider, IVariables variables) {
    IAiProvider backend = provider.getProvider();
    String baseUrl = resolve(variables, provider.getBaseUrl());
    if (Utils.isEmpty(baseUrl) && backend != null) {
      baseUrl = Const.NVL(backend.getDefaultBaseUrl(), "");
    }
    String apiKey = resolve(variables, provider.getApiKey());
    return provider.getPluginId()
        + "|"
        + stripTrailingSlash(baseUrl)
        + "|"
        + Integer.toHexString(apiKey.hashCode());
  }

  /** The models of this provider, from the provider itself. The list is cached. */
  public static List<String> listModelNames(AiProvider provider, IVariables variables)
      throws HopException {
    List<AiModelInfo> models = fetchModels(provider, variables);
    Map<String, AiModelInfo> infos = new LinkedHashMap<>();
    for (AiModelInfo model : models) {
      infos.put(model.name(), model);
    }
    List<String> names = uniqueSorted(new ArrayList<>(infos.keySet()));
    String key = cacheKey(provider, variables);
    CACHE.put(
        key, new CachedList(List.copyOf(names), Map.copyOf(infos), System.currentTimeMillis()));
    INFO_FAILURES.remove(key);
    return names;
  }

  private static List<AiModelInfo> fetchModels(AiProvider provider, IVariables variables)
      throws HopException {
    if (provider == null || !provider.hasProviderType()) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.NoType"));
    }
    IAiProvider backend = provider.getProvider();
    if (backend instanceof IAiChatProvider chatProvider) {
      return namesOnly(
          chatProvider.listModelNames(
              variables, timeoutOf(resolve(variables, provider.getTimeoutSeconds()))));
    }
    String hopType = Const.NVL(backend.getHopModelType(), "OPEN_AI");
    if ("HUGGING_FACE".equals(hopType)) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.HuggingFace"));
    }
    String baseUrl = resolve(variables, provider.getBaseUrl());
    if (Utils.isEmpty(baseUrl)) {
      baseUrl = Const.NVL(backend.getDefaultBaseUrl(), "");
    }
    String apiKey = resolve(variables, provider.getApiKey());
    if (backend.requiresApiKey() && Utils.isEmpty(apiKey)) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.NoApiKey"));
    }
    Duration timeout = timeoutOf(provider.getTimeoutSeconds());
    try {
      List<AiModelInfo> models =
          switch (hopType) {
            case "OLLAMA" -> namesOnly(listOllama(baseUrl, timeout));
            // langchain4j's AnthropicModelCatalog drops the capabilities, so read the list here.
            case "ANTHROPIC" -> listAnthropic(baseUrl, apiKey, timeout);
            case "MISTRAL" ->
                namesOnly(
                    namesFromCatalog(
                        MistralAiModelCatalog.builder()
                            .apiKey(apiKey)
                            .baseUrl(emptyToNull(baseUrl))
                            .timeout(timeout)
                            .build()));
            default -> namesOnly(listOpenAiFamily(baseUrl, apiKey, timeout));
          };
      if (models.isEmpty()) {
        throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.NoModels"));
      }
      return models;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "AiModelCatalog.ListFailed",
              e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()),
          e);
    }
  }

  static List<String> listOpenAiFamily(String baseUrl, String apiKey, Duration timeout)
      throws Exception {
    try {
      OpenAiModelCatalog.Builder builder =
          OpenAiModelCatalog.builder()
              .apiKey(Const.NVL(apiKey, "none"))
              .connectTimeout(timeout)
              .readTimeout(timeout);
      if (!Utils.isEmpty(baseUrl)) {
        builder.baseUrl(baseUrl);
      }
      List<String> names = namesFromCatalog(builder.build());
      if (!names.isEmpty()) {
        return names;
      }
    } catch (Exception ignored) {
      // Compatible endpoints that do not implement langchain4j's catalog still often serve /models.
    }
    return listOpenAiHttp(baseUrl, apiKey, timeout);
  }

  static List<String> namesFromCatalog(ModelCatalog catalog) {
    List<String> names = new ArrayList<>();
    if (catalog == null) {
      return names;
    }
    for (ModelDescription description : catalog.listModels()) {
      if (description == null || Utils.isEmpty(description.name())) {
        continue;
      }
      if (skipModelType(description.type())) {
        continue;
      }
      names.add(description.name().trim());
    }
    return uniqueSorted(names);
  }

  static boolean skipModelType(ModelType type) {
    if (type == null || type == ModelType.CHAT || type == ModelType.OTHER) {
      return false;
    }
    return true;
  }

  static List<String> listOllama(String baseUrl, Duration timeout) throws Exception {
    String root = stripKnownSuffix(Const.NVL(baseUrl, "http://localhost:11434"), "/v1", "/api");
    String body = httpGet(root + "/api/tags", (String) null, timeout);
    return parseOllamaTags(body);
  }

  static List<String> listOpenAiHttp(String baseUrl, String apiKey, Duration timeout)
      throws Exception {
    if (Utils.isEmpty(baseUrl)) {
      throw new AiUserException(BaseMessages.getString(PKG, "AiModelCatalog.NoBaseUrl"));
    }
    String root = stripTrailingSlash(baseUrl);
    String body = httpGet(root + "/models", apiKey, timeout);
    return parseOpenAiModels(body);
  }

  private static List<AiModelInfo> namesOnly(List<String> names) {
    List<AiModelInfo> models = new ArrayList<>();
    for (String name : names) {
      models.add(new AiModelInfo(name, null, null, null, null));
    }
    return models;
  }

  /** Anthropic's Models API, page by page. Retired models are not listed. */
  static List<AiModelInfo> listAnthropic(String baseUrl, String apiKey, Duration timeout)
      throws Exception {
    String root = stripTrailingSlash(Const.NVL(emptyToNull(baseUrl), ANTHROPIC_BASE_URL));
    List<AiModelInfo> models = new ArrayList<>();
    String after = null;
    do {
      String url = root + "/models?limit=1000" + (after == null ? "" : "&after_id=" + after);
      JsonNode page =
          HopJson.newMapper()
              .readTree(
                  httpGet(
                      url,
                      Map.of(
                          "x-api-key",
                          Const.NVL(apiKey, ""),
                          "anthropic-version",
                          ANTHROPIC_VERSION),
                      timeout));
      List<AiModelInfo> pageModels = parseAnthropicModels(page);
      models.addAll(pageModels);
      // A page without models cannot move the listing on, whatever has_more says.
      after =
          page.path("has_more").asBoolean(false) && !pageModels.isEmpty()
              ? text(page, "last_id")
              : null;
    } while (!Utils.isEmpty(after) && models.size() < MAX_MODELS);
    return models;
  }

  static List<AiModelInfo> parseAnthropicModels(JsonNode page) {
    List<AiModelInfo> models = new ArrayList<>();
    JsonNode data = page != null ? page.get("data") : null;
    if (data == null || !data.isArray()) {
      return models;
    }
    for (JsonNode model : data) {
      String id = text(model, "id");
      if (Utils.isEmpty(id)) {
        continue;
      }
      JsonNode structured = model.path("capabilities").path("structured_outputs").path("supported");
      JsonNode maxTokens = model.path("max_tokens");
      models.add(
          new AiModelInfo(
              id,
              structured.isBoolean() ? structured.asBoolean() : null,
              maxTokens.isInt() && maxTokens.asInt() > 0 ? maxTokens.asInt() : null,
              emptyToNull(text(model, "lifecycle")),
              emptyToNull(text(model, "retires_at"))));
    }
    return models;
  }

  static List<String> parseOllamaTags(String json) throws Exception {
    ObjectMapper mapper = HopJson.newMapper();
    JsonNode root = mapper.readTree(json);
    JsonNode models = root != null ? root.get("models") : null;
    List<String> names = new ArrayList<>();
    if (models != null && models.isArray()) {
      for (JsonNode model : models) {
        String name = text(model, "name", "model");
        if (!Utils.isEmpty(name)) {
          names.add(name);
        }
      }
    }
    return uniqueSorted(names);
  }

  static List<String> parseOpenAiModels(String json) throws Exception {
    ObjectMapper mapper = HopJson.newMapper();
    JsonNode root = mapper.readTree(json);
    JsonNode data = root != null ? root.get("data") : null;
    List<String> names = new ArrayList<>();
    if (data != null && data.isArray()) {
      for (JsonNode model : data) {
        String id = text(model, "id", "name");
        if (!Utils.isEmpty(id)) {
          names.add(id);
        }
      }
    }
    return uniqueSorted(names);
  }

  static String httpGet(String url, String bearerToken, Duration timeout) throws Exception {
    return httpGet(
        url,
        Utils.isEmpty(bearerToken) ? Map.of() : Map.of("Authorization", "Bearer " + bearerToken),
        timeout);
  }

  static String httpGet(String url, Map<String, String> headers, Duration timeout)
      throws Exception {
    // HTTP/1.1: a plain http:// request otherwise asks to upgrade to h2c, which some servers
    // refuse.
    HttpClient client =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(timeout)
            .build();
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(URI.create(url))
            .timeout(timeout)
            .GET()
            .header("Accept", "application/json");
    headers.forEach(builder::header);
    HttpResponse<String> response =
        client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    int status = response.statusCode();
    if (status < 200 || status >= 300) {
      throw new HopException(
          BaseMessages.getString(PKG, "AiModelCatalog.HttpStatus", Integer.toString(status), url));
    }
    return Const.NVL(response.body(), "");
  }

  static List<String> uniqueSorted(List<String> names) {
    Set<String> unique = new LinkedHashSet<>();
    for (String name : names) {
      if (!Utils.isEmpty(name)) {
        unique.add(name.trim());
      }
    }
    List<String> sorted = new ArrayList<>(unique);
    sorted.sort(String.CASE_INSENSITIVE_ORDER);
    if (sorted.size() > MAX_MODELS) {
      return new ArrayList<>(sorted.subList(0, MAX_MODELS));
    }
    return sorted;
  }

  static String text(JsonNode node, String... fields) {
    if (node == null || fields == null) {
      return "";
    }
    for (String field : fields) {
      JsonNode value = node.get(field);
      if (value != null && value.isValueNode() && !value.isNull()) {
        String text = value.asText("");
        if (!Utils.isEmpty(text)) {
          return text.trim();
        }
      }
    }
    return "";
  }

  static String stripKnownSuffix(String url, String... suffixes) {
    String root = stripTrailingSlash(url);
    if (Utils.isEmpty(root) || suffixes == null) {
      return root;
    }
    String lower = root.toLowerCase(Locale.ROOT);
    for (String suffix : suffixes) {
      if (lower.endsWith(suffix)) {
        return stripTrailingSlash(root.substring(0, root.length() - suffix.length()));
      }
    }
    return root;
  }

  static String stripTrailingSlash(String url) {
    if (Utils.isEmpty(url)) {
      return "";
    }
    String trimmed = url.trim();
    while (trimmed.endsWith("/")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1);
    }
    return trimmed;
  }

  static String emptyToNull(String value) {
    return Utils.isEmpty(value) ? null : value;
  }

  static Duration timeoutOf(String timeoutSeconds) {
    int seconds = 30;
    if (!Utils.isEmpty(timeoutSeconds)) {
      try {
        seconds = Math.max(1, Integer.parseInt(timeoutSeconds.trim()));
      } catch (NumberFormatException ignored) {
        seconds = 30;
      }
    }
    return Duration.ofSeconds(seconds);
  }

  static String resolve(IVariables variables, String value) {
    if (value == null) {
      return "";
    }
    return variables != null ? variables.resolve(value) : value;
  }
}
