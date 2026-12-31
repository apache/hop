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
package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.edit.EditCheck;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.edit.PipelineEdit;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.edit.WorkflowEdit;
import org.apache.hop.workflow.edit.WorkflowEditor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class McpComponentToolsTest {

  /** An action with a property of each kind. */
  @Action(id = "McpTestAction", name = "MCP test action", description = "For tests")
  @Getter
  @Setter
  public static class McpTestAction extends ActionBase {
    @HopMetadataProperty(key = "fail_if_empty")
    private boolean failIfEmpty;

    @HopMetadataProperty private int retries;

    @HopMetadataProperty private double ratio;

    @HopMetadataProperty private Mode mode;

    @HopMetadataProperty private List<String> names = new ArrayList<>();

    @HopMetadataProperty private Target target;

    @HopMetadataProperty(
        key = "store_name",
        injectionKeyDescription = "The store to write to",
        hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    private String storeName = "main";

    @HopMetadataProperty private List<Step> steps = new ArrayList<>();

    public McpTestAction() {
      super("", "");
    }

    @Override
    public Result execute(Result previousResult, int nr) {
      return previousResult;
    }
  }

  public enum Mode implements IEnumHasCode {
    FAST("fast"),
    SAFE("safe");

    private final String code;

    Mode(String code) {
      this.code = code;
    }

    @Override
    public String getCode() {
      return code;
    }
  }

  @Getter
  @Setter
  public static class Target {
    @HopMetadataProperty private String folder;

    @HopMetadataProperty(password = true)
    private String token;
  }

  /** An item of a list, with an object in it. */
  @Getter
  @Setter
  public static class Step {
    @HopMetadataProperty private String name;

    @HopMetadataProperty private Target target;
  }

  @TempDir Path tempDir;

  private IMcpKnowledgeStoreConnection connection;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
    ActionPluginType.getInstance().registerClassPathPlugin(McpTestAction.class);
  }

  @AfterEach
  void tearDown() throws HopException {
    if (connection != null) {
      connection.close();
    }
  }

  private static Map<String, Object> schema(String kind, String pluginId) throws HopException {
    return McpComponentTools.getComponentSchema(Map.of("kind", kind, "pluginId", pluginId));
  }

  @Test
  void theKeysOfATransformAreThoseConfigureTransformSets() throws Exception {
    Map<String, Object> result = schema("transform", "McpTestTransform");

    assertEquals("transform", result.get("kind"));
    assertEquals("McpTestTransform", result.get("pluginId"));
    assertEquals("MCP test transform", result.get("name"));
    assertEquals(
        List.of(
            Map.of("key", "connection", "type", "text", "metadataType", "rdbms"),
            Map.of("key", "filename", "type", "text"),
            Map.of("key", "password", "type", "text", "password", true),
            Map.of("key", "sql", "type", "text")),
        result.get("properties"));
    assertEquals(List.of(), result.get("otherKeys"));
    assertNull(result.get("note"));
    assertNull(result.get("xmlSchema"), "only on request");
  }

  @Test
  void theKeysOfAnActionHaveTheirTypesAndTheValuesOfAnEnum() throws Exception {
    Map<String, Object> result = schema("action", "McpTestAction");

    assertEquals(
        List.of(
            Map.of("key", "fail_if_empty", "type", "boolean"),
            Map.of("key", "mode", "type", "enum", "values", List.of("fast", "safe")),
            Map.of("key", "names", "type", "list", "items", Map.of("type", "text")),
            Map.of("key", "ratio", "type", "number", "default", 0.0),
            Map.of("key", "retries", "type", "integer", "default", 0),
            Map.of("key", "target.folder", "type", "text"),
            Map.of("key", "target.token", "type", "text", "password", true)),
        withoutBaseKeys(result.get("properties")));
    assertFalse(((List<?>) result.get("otherKeys")).contains("names"), result.toString());
  }

  @Test
  void aKeySaysWhatItIsForWhatItNamesAndItsDefault() throws Exception {
    Map<String, Object> properties = new LinkedHashMap<>();
    for (Object item : (List<?>) schema("action", "McpTestAction").get("properties")) {
      properties.put((String) ((Map<?, ?>) item).get("key"), item);
    }

    assertEquals(
        Map.of(
            "key",
            "store_name",
            "type",
            "text",
            "metadataType",
            "rdbms",
            "default",
            "main",
            "description",
            "The store to write to"),
        properties.get("store_name"));
    assertEquals(
        Map.of(
            "key",
            "steps",
            "type",
            "list",
            "items",
            Map.of(
                "type",
                "object",
                "properties",
                List.of(
                    Map.of("key", "name", "type", "text"),
                    Map.of(
                        "key",
                        "target",
                        "type",
                        "object",
                        "properties",
                        List.of(
                            Map.of("key", "folder", "type", "text"),
                            Map.of("key", "token", "type", "text", "password", true)))))),
        properties.get("steps"));
  }

  /** The properties of the action itself, without those every action has. */
  private static List<?> withoutBaseKeys(Object properties) {
    List<String> own =
        List.of(
            "fail_if_empty", "mode", "ratio", "retries", "target.folder", "target.token", "names");
    return ((List<?>) properties)
        .stream().filter(p -> own.contains((String) ((Map<?, ?>) p).get("key"))).toList();
  }

  @Test
  void aPluginWithoutKeysSaysToReplaceIt() throws Exception {
    Map<String, Object> result = schema("transform", "Dummy");

    assertEquals(List.of(), result.get("properties"));
    assertTrue(((String) result.get("note")).contains("replace_transform"), result.toString());
  }

  @Test
  void theXmlSchemaIsReturnedOnRequest() throws Exception {
    Map<String, Object> result =
        McpComponentTools.getComponentSchema(
            Map.of("kind", "transform", "pluginId", "McpTestTransform", "xmlSchema", true));

    String xsd = (String) result.get("xmlSchema");
    assertTrue(xsd.contains("http://www.w3.org/2001/XMLSchema"), xsd);
    assertTrue(xsd.contains("\"sql\""), xsd);
  }

  @Test
  void anUnknownPluginOrKindIsRefused() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> schema("transform", "NoSuchPlugin"));
    assertTrue(e.getMessage().contains("transform-type"), e.getMessage());
    assertThrows(IllegalArgumentException.class, () -> schema("action", "McpTestTransform"));
    assertThrows(IllegalArgumentException.class, () -> schema("database", "SQLITE"));
    assertThrows(
        IllegalArgumentException.class,
        () -> McpComponentTools.getComponentSchema(Map.of("pluginId", "Dummy")));
    assertThrows(
        IllegalArgumentException.class,
        () -> McpComponentTools.getComponentSchema(Map.of("kind", "pipeline")));
  }

  @Test
  void withoutAPluginTheSettingsOfEveryTransformOrActionAreListed() throws Exception {
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    for (String kind : List.of("transform", "action")) {
      Map<String, Object> result = McpComponentTools.getComponentSchema(Map.of("kind", kind));
      assertEquals(List.of("kind", "properties"), List.copyOf(result.keySet()));
      for (Object item : (List<?>) result.get("properties")) {
        Map<?, ?> property = (Map<?, ?>) item;
        assertTrue(property.get("description").toString().contains(" "), property::toString);
      }
    }
    Map<String, Object> transform =
        McpComponentTools.getComponentSchema(Map.of("kind", "transform"));
    List<?> settings = (List<?>) transform.get("properties");
    List<String> keys = settings.stream().map(s -> ((Map<?, ?>) s).get("key").toString()).toList();
    assertTrue(
        keys.containsAll(List.of("copies", "distribute", "partitioning.method")), keys::toString);
    // Those that need no partition schema are set as they are listed, on any transform
    PipelineMeta pipelineMeta = new PipelineMeta();
    PipelineEditor.apply(
        pipelineMeta,
        McpEdits.pipelineEdits(
            List.of(
                Map.of(
                    "op",
                    "add_transform",
                    "name",
                    "a",
                    "pluginId",
                    "Dummy",
                    "x",
                    1,
                    "y",
                    2,
                    "properties",
                    Map.of("copies", 2, "distribute", false, "description", "Does nothing")))),
        metadataProvider);
    assertEquals("2", pipelineMeta.findTransform("a").getCopiesString());
    assertFalse(pipelineMeta.findTransform("a").isDistributes());
    assertEquals("Does nothing", pipelineMeta.findTransform("a").getDescription());
  }

  /**
   * Every key listed for every plugin is one the edits set: added with a value of its type, none is
   * left out.
   */
  @Test
  void everyKeyOfEveryPluginIsOneTheEditsSet() throws Exception {
    MemoryMetadataProvider metadataProvider = new MemoryMetadataProvider();
    int checked = 0;
    for (IPlugin plugin : PluginRegistry.getInstance().getPlugins(TransformPluginType.class)) {
      String pluginId = plugin.getIds()[0];
      Map<String, String> values = values(schema("transform", pluginId));
      if (values.isEmpty()) {
        continue;
      }
      PipelineEdit add = new PipelineEdit.AddTransform("t", pluginId, 0, 0, null, values);
      EditCheck check =
          PipelineEditor.check(new PipelineMeta(), List.of(add), metadataProvider).get(0);
      assertFalse(check.blocked() || check.isWarning(), pluginId + ": " + check.message());
      checked++;
    }
    for (IPlugin plugin : PluginRegistry.getInstance().getPlugins(ActionPluginType.class)) {
      String pluginId = plugin.getIds()[0];
      Map<String, String> values = values(schema("action", pluginId));
      if (values.isEmpty()) {
        continue;
      }
      WorkflowEdit add = new WorkflowEdit.AddAction("a", pluginId, 0, 0, values);
      EditCheck check =
          WorkflowEditor.check(new WorkflowMeta(), List.of(add), metadataProvider).get(0);
      assertFalse(check.blocked() || check.isWarning(), pluginId + ": " + check.message());
      checked++;
    }
    assertTrue(checked >= 2, "checked " + checked + " plugins");
  }

  /** A value of its type for each key. */
  private static Map<String, String> values(Map<String, Object> schema) throws Exception {
    Map<String, String> values = new LinkedHashMap<>();
    for (Object item : (List<?>) schema.get("properties")) {
      Map<?, ?> property = (Map<?, ?>) item;
      Object value = value(property);
      values.put(
          (String) property.get("key"),
          value instanceof String text ? text : new ObjectMapper().writeValueAsString(value));
    }
    return values;
  }

  /** A value of a property: for a list, an array with one item. */
  private static Object value(Map<?, ?> property) {
    return switch ((String) property.get("type")) {
      case "boolean" -> "Y";
      case "integer" -> "2";
      case "number" -> "2.5";
      case "enum" -> (String) ((List<?>) property.get("values")).get(0);
      case "list" -> List.of(value((Map<?, ?>) property.get("items")));
      case "object" -> {
        Map<String, Object> object = new LinkedHashMap<>();
        for (Object item : (List<?>) property.get("properties")) {
          Map<?, ?> itemProperty = (Map<?, ?>) item;
          object.put((String) itemProperty.get("key"), value(itemProperty));
        }
        yield object;
      }
      default -> "text";
    };
  }

  @Test
  void theToolIsAReadToolWithOrWithoutAProject() throws Exception {
    SqliteMcpKnowledgeStore store = new SqliteMcpKnowledgeStore();
    store.setFilename(tempDir.resolve("store.db").toString());
    connection = store.connect(LogChannel.GENERAL, new Variables(), null);
    connection.initialize();
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    McpStdioServer server = new McpStdioServer();
    for (String project : new String[] {null, "sales"}) {
      List<SyncToolSpecification> tools =
          new McpReadTools(connection, project, redactor).specifications(server.getJsonMapper());
      SyncToolSpecification tool =
          tools.stream()
              .filter(t -> McpComponentTools.GET_COMPONENT_SCHEMA.equals(t.tool().name()))
              .findFirst()
              .orElseThrow();
      assertTrue(tool.tool().annotations().readOnlyHint());
      assertTrue(
          McpStdioServer.instructions(project, tools)
              .contains(McpComponentTools.GET_COMPONENT_SCHEMA));
    }
  }
}
