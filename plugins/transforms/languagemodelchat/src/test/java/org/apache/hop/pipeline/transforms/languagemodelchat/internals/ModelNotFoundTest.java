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
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.langchain4j.exception.HttpException;
import dev.langchain4j.exception.ModelNotFoundException;
import org.junit.jupiter.api.Test;

class ModelNotFoundTest {

  @Test
  void recognisesWhatEachProviderSendsForAnUnknownModel() {
    // langchain4j maps some of these itself.
    assertTrue(ModelNotFound.isModelNotFound(new ModelNotFoundException("gone")));
    // Anthropic
    assertTrue(
        ModelNotFound.isModelNotFound(
            new HttpException(
                404,
                "{\"type\":\"error\",\"error\":{\"type\":\"not_found_error\","
                    + "\"message\":\"model: claude-3-5-sonnet-20240620\"}}")));
    // OpenAI
    assertTrue(
        ModelNotFound.isModelNotFound(
            new RuntimeException(
                "{\"error\":{\"message\":\"The model `gpt-9` does not exist or you do not have"
                    + " access to it.\",\"code\":\"model_not_found\"}}")));
    // Ollama
    assertTrue(
        ModelNotFound.isModelNotFound(
            new RuntimeException(
                "{\"error\":\"model \\\"llama3.2\\\" not found, try pulling it first\"}")));
    // Mistral
    assertTrue(
        ModelNotFound.isModelNotFound(
            new RuntimeException(
                "{\"object\":\"error\",\"message\":\"Invalid model: mistral-huge\","
                    + "\"type\":\"invalid_model\"}")));
    // Gemini, through its OpenAI compatible endpoint
    assertTrue(
        ModelNotFound.isModelNotFound(
            new RuntimeException(
                "models/gemini-1.0-pro is not found for API version v1beta, or is not supported"
                    + " for generateContent.")));
  }

  @Test
  void looksThroughTheCauses() {
    assertTrue(
        ModelNotFound.isModelNotFound(
            new IllegalStateException(
                "request failed", new RuntimeException("{\"code\":\"model_not_found\"}"))));
  }

  @Test
  void otherFailuresAreNotAnUnknownModel() {
    // A wrong base URL answers 404 too, without a word about the model.
    assertFalse(ModelNotFound.isModelNotFound(new HttpException(404, "404 page not found")));
    assertFalse(ModelNotFound.isModelNotFound(new RuntimeException("Connection refused")));
    assertFalse(ModelNotFound.isModelNotFound(new HttpException(401, "invalid x-api-key")));
    assertFalse(ModelNotFound.isModelNotFound(null));
  }

  @Test
  void theMessageNamesTheModelAndTheProvider() {
    String withProvider = ModelNotFound.message("claude-3-opus", "claude");
    assertTrue(withProvider.contains("'claude-3-opus'"), withProvider);
    assertTrue(withProvider.contains("'claude'"), withProvider);
    assertTrue(withProvider.contains("Refresh models"), withProvider);

    String inline = ModelNotFound.message("gpt-9", "");
    assertTrue(inline.contains("'gpt-9'"), inline);
    assertTrue(inline.contains("AI provider"), inline);
  }

  @Test
  void describeKeepsOtherMessages() {
    assertEquals(
        "Connection refused",
        ModelNotFound.describe(new RuntimeException("Connection refused"), "m", "p"));
  }
}
