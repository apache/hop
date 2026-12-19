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

package org.apache.hop.schema;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.Error;
import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataSchema;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class HopSchemaServiceTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @TempDir Path folder;

  @Test
  void everyRegisteredMetadataTypeHasASchemaItsNewObjectsValidateAgainst() throws Exception {
    MemoryMetadataProvider provider = new MemoryMetadataProvider();
    List<String> keys = HopSchemaService.metadataKeys();
    assertTrue(keys.contains("pipeline-run-configuration"), keys.toString());
    assertTrue(keys.contains("rdbms"), keys.toString());

    List<String> problems = new ArrayList<>();
    for (String key : keys) {
      ObjectNode schema = HopSchemaService.metadataSchema(key);
      assertEquals(key, schema.get(JsonMetadataSchema.METADATA).get("key").asText());
      Class<? extends IHopMetadata> metadataClass = HopSchemaService.metadataClass(key);
      List<String> errors =
          messages(schema, json(provider, metadataClass, newObject(metadataClass)));
      if (!errors.isEmpty()) {
        problems.add(key + ": " + errors);
      }
    }
    assertEquals(List.of(), problems);
  }

  @Test
  void aPipelineRunConfigurationValidatesWithItsEngine() throws Exception {
    JsonMetadataProvider provider =
        new JsonMetadataProvider(
            new HopTwoWayPasswordEncoder(),
            folder.toString(),
            Variables.getADefaultVariableSpace());
    LocalPipelineRunConfiguration local = new LocalPipelineRunConfiguration();
    local.setEnginePluginId("Local");
    local.setRowSetSize("5000");
    PipelineRunConfiguration configuration =
        new PipelineRunConfiguration(
            "local", "Runs here", null, new ArrayList<>(), local, null, false);
    provider.getSerializer(PipelineRunConfiguration.class).save(configuration);
    String json =
        Files.readString(folder.resolve("pipeline-run-configuration").resolve("local.json"), UTF_8);
    assertTrue(json.contains("\"Local\""), json);

    ObjectNode schema = HopSchemaService.metadataSchema("pipeline-run-configuration");
    assertEquals(List.of(), messages(schema, json));

    // The engine is one of the registered ones, under its plugin id
    JsonNode engines =
        schema.get("properties").get("engineRunConfiguration").get("anyOf").get(0).get("oneOf");
    Set<String> ids = new HashSet<>();
    engines.forEach(option -> option.get("required").forEach(id -> ids.add(id.asText())));
    assertTrue(ids.contains("Local"), ids.toString());
    assertFalse(messages(schema, "{\"engineRunConfiguration\": {\"Nowhere\": {}}}").isEmpty());
  }

  @Test
  void anUnknownKeyIsRefused() {
    assertThrows(HopException.class, () -> HopSchemaService.metadataSchema("no-such-type"));
  }

  @Test
  void theExtensionPointsListEveryHopExtensionPointAndItsPlugins() {
    ArrayNode list = HopSchemaService.extensionPoints();
    Set<String> ids = new HashSet<>();
    JsonNode pipelineStart = null;
    for (JsonNode entry : list) {
      ids.add(entry.get("id").asText());
      if (HopExtensionPoint.PipelineStart.id.equals(entry.get("id").asText())) {
        pipelineStart = entry;
      }
    }
    for (HopExtensionPoint extensionPoint : HopExtensionPoint.values()) {
      assertTrue(ids.contains(extensionPoint.id), extensionPoint.id);
    }
    assertEquals(
        HopExtensionPoint.PipelineStart.getDescription(),
        pipelineStart.get("description").asText());
    Set<String> plugins = new HashSet<>();
    pipelineStart.get("plugins").forEach(plugin -> plugins.add(plugin.get("id").asText()));
    assertTrue(plugins.contains("LineageHubPipelineStartXp"), plugins.toString());
  }

  @Test
  void anExportWritesASchemaPerTypeAndTheExtensionPoints() throws Exception {
    List<?> written = HopSchemaService.export(HopVfs.getFileObject(folder.toString()), true, true);

    assertEquals(HopSchemaService.metadataKeys().size() + 1, written.size());
    JsonNode schema =
        MAPPER.readTree(
            folder.resolve("metadata").resolve("pipeline-run-configuration.schema.json").toFile());
    assertEquals(JsonMetadataSchema.DIALECT, schema.get("$schema").asText());
    JsonNode extensionPoints = MAPPER.readTree(folder.resolve("extension-points.json").toFile());
    assertTrue(extensionPoints.isArray() && !extensionPoints.isEmpty());
  }

  @Test
  void theCommandPrintsASchemaOrExportsOnlyWhatItIsAskedFor() throws Exception {
    HopSchemaCommand command = command();
    command.setType("pipeline-run-configuration");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    command.setOut(new PrintStream(out, true, UTF_8));
    assertTrue(command.isStdoutReserved());
    assertEquals(0, command.call());
    assertEquals(
        "pipeline-run-configuration",
        MAPPER.readTree(out.toString(UTF_8)).get(JsonMetadataSchema.METADATA).get("key").asText());

    command = command();
    command.setListTypes(true);
    assertTrue(command.isStdoutReserved());

    command = command();
    command.setOutputFolder(folder.toString());
    command.setMetadata(true);
    assertFalse(command.isStdoutReserved());
    assertEquals(0, command.call());
    assertTrue(Files.exists(folder.resolve("metadata").resolve("rdbms.schema.json")));
    assertFalse(Files.exists(folder.resolve("extension-points.json")));
  }

  @Test
  void theCommandRefusesAnUnknownTypeOrNoAction() throws Exception {
    HopSchemaCommand command = command();
    command.setType("no-such-type");
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    command.setErr(new PrintStream(err, true, UTF_8));
    assertEquals(1, command.call());
    assertTrue(err.toString(UTF_8).contains("no-such-type"), err.toString(UTF_8));

    command = command();
    command.setErr(new PrintStream(new ByteArrayOutputStream(), true, UTF_8));
    assertEquals(1, command.call());
  }

  private static HopSchemaCommand command() throws HopException {
    HopSchemaCommand command = new HopSchemaCommand();
    command.initialize(null, Variables.getADefaultVariableSpace(), null);
    command.setOut(new PrintStream(new ByteArrayOutputStream(), true, UTF_8));
    return command;
  }

  private static IHopMetadata newObject(Class<? extends IHopMetadata> metadataClass)
      throws ReflectiveOperationException {
    IHopMetadata object = metadataClass.getDeclaredConstructor().newInstance();
    object.setName("new");
    return object;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static String json(
      MemoryMetadataProvider provider,
      Class<? extends IHopMetadata> metadataClass,
      IHopMetadata object)
      throws HopException {
    return new JsonMetadataParser(metadataClass, provider).getJsonObject(object).toJSONString();
  }

  private static List<String> messages(JsonNode schema, String json) {
    List<String> messages = new ArrayList<>();
    for (Error error :
        SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
            .getSchema(schema)
            .validate(json, InputFormat.JSON)) {
      messages.add(error.toString());
    }
    return messages;
  }
}
