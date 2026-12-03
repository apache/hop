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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.ai.metadata.AiProvider;
import org.apache.hop.ai.providers.AnthropicProvider;
import org.apache.hop.ai.providers.OllamaProvider;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** What Anthropic's Models API reports about each model, and what Hop does with it. */
class AiModelCapabilitiesTest {

  private static final String PAGE_1 =
      """
      {"data":[
        {"type":"model","id":"claude-new","display_name":"New","lifecycle":"active",
         "max_input_tokens":1000000,"max_tokens":128000,"retires_at":null,
         "capabilities":{"structured_outputs":{"supported":true}}},
        {"type":"model","id":"claude-old","display_name":"Old","lifecycle":"deprecated",
         "max_input_tokens":200000,"max_tokens":2048,"retires_at":"2027-01-05T00:00:00Z",
         "capabilities":{"structured_outputs":{"supported":false}}}],
       "has_more":true,"first_id":"claude-new","last_id":"claude-old"}
      """;

  private static final String PAGE_2 =
      """
      {"data":[{"type":"model","id":"claude-plain","capabilities":null}],
       "has_more":false,"first_id":"claude-plain","last_id":"claude-plain"}
      """;

  private HttpServer server;
  private final List<String> requests = new CopyOnWriteArrayList<>();
  private final AtomicInteger endlessRequests = new AtomicInteger();

  @BeforeEach
  void startServer() throws Exception {
    AiModelCatalog.clearCache();
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext(
        "/v1/models",
        exchange -> {
          requests.add(
              exchange.getRequestURI().getQuery()
                  + " key="
                  + exchange.getRequestHeaders().getFirst("x-api-key")
                  + " version="
                  + exchange.getRequestHeaders().getFirst("anthropic-version"));
          String query = exchange.getRequestURI().getQuery();
          byte[] bytes =
              (query != null && query.contains("after_id=claude-old") ? PAGE_2 : PAGE_1)
                  .getBytes(UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    // A proxy that says there is more, but sends no models.
    server.createContext(
        "/endless/models",
        exchange -> {
          endlessRequests.incrementAndGet();
          byte[] bytes =
              "{\"data\":[],\"has_more\":true,\"last_id\":\"claude-old\"}".getBytes(UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
    AiModelCatalog.clearCache();
  }

  private AiProvider anthropic() {
    AiProvider provider = new AiProvider();
    provider.setName("claude");
    AnthropicProvider backend = new AnthropicProvider();
    backend.setPluginId("anthropic");
    provider.setProvider(backend);
    provider.setBaseUrl("http://localhost:" + server.getAddress().getPort() + "/v1/");
    provider.setApiKey("sk-ant-test");
    return provider;
  }

  @Test
  void readsEveryPageWithTheKeyAndVersion() throws Exception {
    List<String> names = AiModelCatalog.listModelNames(anthropic(), new Variables());

    assertEquals(List.of("claude-new", "claude-old", "claude-plain"), names);
    assertEquals(2, requests.size(), requests.toString());
    assertTrue(requests.get(0).contains("key=sk-ant-test"), requests.get(0));
    assertTrue(requests.get(0).contains("version=2023-06-01"), requests.get(0));
    assertTrue(requests.get(1).contains("after_id=claude-old"), requests.get(1));
  }

  @Test
  void anEmptyPageEndsTheListingEvenWhenMoreIsPromised() {
    AiProvider provider = anthropic();
    provider.setBaseUrl("http://localhost:" + server.getAddress().getPort() + "/endless/");

    AiUserException error =
        assertTimeoutPreemptively(
            Duration.ofSeconds(10),
            () ->
                assertThrows(
                    AiUserException.class,
                    () -> AiModelCatalog.listModelNames(provider, new Variables())));

    assertTrue(error.getMessage().contains("no models"), error.getMessage());
    assertEquals(1, endlessRequests.get(), "the empty page is not asked for again");
  }

  @Test
  void keepsWhatEachModelReports() throws Exception {
    List<AiModelInfo> models =
        AiModelCatalog.parseAnthropicModels(HopJson.newMapper().readTree(PAGE_1));

    AiModelInfo current = models.get(0);
    assertEquals(Boolean.TRUE, current.structuredOutputs());
    assertEquals(128000, current.maxOutputTokens());
    assertFalse(current.isRetiring());

    AiModelInfo old = models.get(1);
    assertEquals(Boolean.FALSE, old.structuredOutputs());
    assertEquals(2048, old.maxOutputTokens());
    assertTrue(old.isRetiring());
    assertEquals("2027-01-05T00:00:00Z", old.retiresAt());

    AiModelInfo plain =
        AiModelCatalog.parseAnthropicModels(HopJson.newMapper().readTree(PAGE_2)).get(0);
    assertNull(plain.structuredOutputs());
    assertNull(plain.maxOutputTokens());
  }

  @Test
  void modelInfoListsOnceAndOnlyForAnthropic() {
    AiProvider provider = anthropic();
    Variables variables = new Variables();

    assertEquals(
        Boolean.FALSE,
        AiModelCatalog.modelInfo(provider, variables, "claude-old").structuredOutputs());
    assertEquals(
        128000, AiModelCatalog.modelInfo(provider, variables, "claude-new").maxOutputTokens());
    assertNull(AiModelCatalog.modelInfo(provider, variables, "claude-unknown"));
    assertEquals(2, requests.size());

    AiProvider ollama = new AiProvider();
    OllamaProvider backend = new OllamaProvider();
    backend.setPluginId("ollama");
    ollama.setProvider(backend);
    assertNull(AiModelCatalog.modelInfo(ollama, variables, "qwen3"));
  }

  @Test
  void aProviderThatCannotBeReachedIsNotAskedOnEveryCall() {
    AiProvider provider = anthropic();
    provider.setBaseUrl("http://localhost:" + server.getAddress().getPort() + "/nowhere/");
    Variables variables = new Variables();

    assertNull(AiModelCatalog.modelInfo(provider, variables, "claude-new"));
    assertNull(AiModelCatalog.modelInfo(provider, variables, "claude-new"));
    assertEquals(0, requests.size());
  }

  @Test
  void theOutputLimitStaysWithinWhatTheModelAccepts() {
    AiModelInfo small = new AiModelInfo("m", null, 2048, null, null);
    assertEquals(2048, AiChatModelFactory.anthropicMaxTokens(null, small));
    assertEquals(2048, AiChatModelFactory.anthropicMaxTokens(8000, small));
    assertEquals(1000, AiChatModelFactory.anthropicMaxTokens(1000, small));
    assertEquals(
        AiProviderSettings.DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS,
        AiChatModelFactory.anthropicMaxTokens(null, null));
  }

  @Test
  void aRetiringModelIsReported() {
    assertNull(AiChatFactory.retiringMessage(null));
    assertNull(AiChatFactory.retiringMessage(new AiModelInfo("m", null, null, "active", null)));
    String message =
        AiChatFactory.retiringMessage(
            new AiModelInfo("claude-old", null, null, "deprecated", "2027-01-05T00:00:00Z"));
    assertTrue(message.contains("'claude-old'"), message);
    assertTrue(message.contains("2027-01-05"), message);
  }
}
