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

package org.apache.hop.pipeline.engines.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonFactory;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.json.simple.JSONObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class LocalPipelineRunConfigurationTest {

  @BeforeAll
  static void init() throws HopException {
    HopEnvironment.init();
  }

  @Test
  void inlineChainingIsOffByDefaultAndSurvivesCloning() {
    final var local = new LocalPipelineRunConfiguration();
    assertFalse(local.isEnableInlineChaining());

    assertEquals(256, local.getInlineHandoffBatchSize());
    local.setEnableInlineChaining(true);
    local.setInlineHandoffBatchSize(42);
    assertTrue(local.clone().isEnableInlineChaining());
    assertEquals(42, local.clone().getInlineHandoffBatchSize());
  }

  @Test
  void inlineChainingPersistsAndMissingPropertyDefaultsToOff() throws Exception {
    final var local = new LocalPipelineRunConfiguration();
    local.setEnableInlineChaining(true);
    local.setInlineHandoffBatchSize(42);
    final var config = new PipelineRunConfiguration();
    config.setEngineRunConfiguration(local);

    final var parser =
        new JsonMetadataParser<>(PipelineRunConfiguration.class, new MemoryMetadataProvider());
    final var saved = parser.getJsonObject(config);
    final var engines = (JSONObject) saved.get("engineRunConfiguration");
    final var settings = (JSONObject) engines.get("Local");
    assertEquals(Boolean.TRUE, settings.get("enable_inline_chaining"));
    assertTrue(reload(parser, saved).isEnableInlineChaining());

    assertEquals(42, reload(parser, saved).getInlineHandoffBatchSize());
    settings.remove("inline_handoff_batch_size");
    assertEquals(256, reload(parser, saved).getInlineHandoffBatchSize());
    settings.remove("enable_inline_chaining");
    assertFalse(reload(parser, saved).isEnableInlineChaining());
  }

  private static LocalPipelineRunConfiguration reload(
      final JsonMetadataParser<PipelineRunConfiguration> parser, final JSONObject saved)
      throws Exception {
    try (var json = new JsonFactory().createParser(saved.toJSONString())) {
      json.nextToken();
      return (LocalPipelineRunConfiguration)
          parser.loadJsonObject(PipelineRunConfiguration.class, json).getEngineRunConfiguration();
    }
  }
}
