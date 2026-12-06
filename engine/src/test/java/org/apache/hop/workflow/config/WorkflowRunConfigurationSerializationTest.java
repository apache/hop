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

package org.apache.hop.workflow.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.json.simple.JSONObject;
import org.junit.jupiter.api.Test;

class WorkflowRunConfigurationSerializationTest {

  @Test
  void savedVariablesDoNotHideExecutionInfoLocationFromOlderReaders() throws Exception {
    var config = new WorkflowRunConfiguration("local", "Workflow config", "history", null, false);
    var first = new DescribedVariable("OTEL_SERVICE_NAME", "${PROJECT}", "Service \"name\"");
    var second = new DescribedVariable("OTEL_SERVICE_NAME", "line 1\nline 2", null);
    config.setConfigurationVariables(List.of(first, second));

    JSONObject saved = parser(WorkflowRunConfiguration.class).getJsonObject(config);
    // Reproduce the problematic order regardless of JSONObject's iteration order.
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("configurationVariables", saved.get("configurationVariables"));
    fields.putAll(saved);
    String json = JSONObject.toJSONString(fields);

    // With no unknown-property callback or variables field, this uses the same token loop
    // as the older reader: encountering a variable object would stop it at the first closing brace.
    var legacy = load(LegacyWorkflowRunConfiguration.class, json);
    assertEquals("history", legacy.getExecutionInfoLocationName());
    assertEquals("local", legacy.getName());
    assertEquals("Workflow config", legacy.getDescription());
    assertInstanceOf(String.class, saved.get("configurationVariables"));

    var reloaded = load(WorkflowRunConfiguration.class, json);
    assertEquals("history", reloaded.getExecutionInfoLocationName());
    List<DescribedVariable> variables = reloaded.getConfigurationVariables();
    assertEquals(2, variables.size());
    assertEquals(first.getName(), variables.get(0).getName());
    assertEquals(first.getValue(), variables.get(0).getValue());
    assertEquals(first.getDescription(), variables.get(0).getDescription());
    assertEquals(second.getName(), variables.get(1).getName());
    assertEquals(second.getValue(), variables.get(1).getValue());
    assertNull(variables.get(1).getDescription());
  }

  @Test
  void readsConfigurationVariablesWrittenAsNativeArray() throws Exception {
    var config =
        load(
            WorkflowRunConfiguration.class,
            """
            {
              "configurationVariables": [{"name": "VAR", "value": "value", "description": "note"}],
              "executionInfoLocationName": "history"
            }
            """);
    assertEquals("history", config.getExecutionInfoLocationName());
    assertEquals(1, config.getConfigurationVariables().size());
    var variable = config.getConfigurationVariables().getFirst();
    assertEquals("VAR", variable.getName());
    assertEquals("value", variable.getValue());
    assertEquals("note", variable.getDescription());
  }

  private static <T extends HopMetadataBase> T load(Class<T> type, String json) throws Exception {
    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      return parser(type).loadJsonObject(type, jsonParser);
    }
  }

  private static <T extends HopMetadataBase> JsonMetadataParser<T> parser(Class<T> type) {
    return new JsonMetadataParser<>(type, new MemoryMetadataProvider());
  }

  @Getter
  @Setter
  public static class LegacyWorkflowRunConfiguration extends HopMetadataBase {
    @HopMetadataProperty private String description;
    @HopMetadataProperty private String executionInfoLocationName;
  }
}
