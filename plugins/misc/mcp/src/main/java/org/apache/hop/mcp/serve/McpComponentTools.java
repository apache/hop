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

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.hop.core.edit.MetadataPropertyKeys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Items;
import org.apache.hop.core.edit.MetadataPropertyKeys.Keys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.pipeline.edit.PipelineEditor;
import org.apache.hop.schema.HopXmlSchemas;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.edit.WorkflowEditor;

/**
 * The get_component_schema tool of the {@code read} scope: the property keys of a transform or
 * action plugin that configure_transform and configure_action set, and on request the XML Schema of
 * its element. It describes a plugin of the Hop installation, not a file of the project.
 */
public final class McpComponentTools {
  public static final String GET_COMPONENT_SCHEMA = "get_component_schema";

  static final String TRANSFORM = "transform";
  static final String ACTION = "action";

  private static final String PLUGIN_ID = "pluginId";
  private static final String KIND = "kind";

  private McpComponentTools() {}

  /** The tool. */
  public static SyncToolSpecification specification(McpJsonMapper jsonMapper) {
    return McpTools.specification(
        jsonMapper,
        GET_COMPONENT_SCHEMA,
        "Get the property keys of a transform or action plugin of the Hop installation: the keys"
            + " configure_transform and configure_action take, also in the properties of"
            + " add_transform and add_action, with their type (text, boolean, integer, number or"
            + " enum, with the values an enum takes) and whether a key holds a password. Dotted"
            + " keys, such as file.name, set a property of a nested object. A list property, of"
            + " type list, takes an array that replaces the whole list: its 'items' give the type"
            + " of an item, or for an object the keys of its properties, with values written as in"
            + " the XML of a file, as get_transform and get_action show them. 'otherKeys' are"
            + " properties these edits can't set, such as maps: change those with"
            + " replace_transform or replace_action. With xmlSchema true it also returns the XML"
            + " Schema of the plugin's transform or action element, as 'hop schema' writes it."
            + " list_nodes with label transform-type or action-type lists the plugin ids.",
        """
        {"type": "object",
         "properties": {
           "kind": {"type": "string", "enum": ["transform", "action"]},
           "pluginId": {"type": "string",
             "description": "The id of the plugin, such as TableInput or SQL"},
           "xmlSchema": {"type": "boolean",
             "description": "true to return the XML Schema as well; false by default"}},
         "required": ["kind", "pluginId"]}
        """,
        McpTools.READ_ONLY,
        null,
        McpComponentTools::getComponentSchema);
  }

  static Map<String, Object> getComponentSchema(Map<String, Object> arguments) throws HopException {
    String kind = McpTools.text(arguments, KIND).trim().toLowerCase(Locale.ROOT);
    String pluginId = McpTools.text(arguments, PLUGIN_ID).trim();
    boolean transform;
    if (TRANSFORM.equals(kind)) {
      transform = true;
    } else if (ACTION.equals(kind)) {
      transform = false;
    } else {
      throw new IllegalArgumentException("'kind' is transform or action, not '" + kind + "'");
    }
    Class<? extends IPluginType> pluginType =
        transform ? TransformPluginType.class : ActionPluginType.class;
    IPlugin plugin = PluginRegistry.getInstance().getPlugin(pluginType, pluginId);
    if (plugin == null) {
      throw new IllegalArgumentException(
          "There is no "
              + kind
              + " plugin with id '"
              + pluginId
              + "': list_nodes with label "
              + kind
              + "-type lists them");
    }
    // A new one, as the edits try the properties on
    Object target;
    if (transform) {
      target = PipelineEditor.loadTransformMeta(pluginId);
    } else {
      ActionMeta actionMeta = WorkflowEditor.newActionMeta(pluginId, pluginId);
      target = actionMeta.getAction();
    }
    Keys keys = MetadataPropertyKeys.of(target);

    Map<String, Object> result = new LinkedHashMap<>();
    result.put(KIND, kind);
    result.put(PLUGIN_ID, plugin.getIds()[0]);
    result.put("name", plugin.getName());
    List<Map<String, Object>> properties = new ArrayList<>();
    for (Settable settable : keys.settable()) {
      properties.add(property(settable));
    }
    result.put("properties", properties);
    result.put("otherKeys", keys.other());
    if (properties.isEmpty()) {
      result.put(
          "note",
          "configure_"
              + kind
              + " can't set any property of this plugin: use replace_"
              + kind
              + " with the whole "
              + kind
              + " element");
    }
    if (McpTools.bool(arguments, "xmlSchema", false)) {
      result.put(
          "xmlSchema",
          HopXmlSchemas.toXml(
              transform ? HopXmlSchemas.transform(pluginId) : HopXmlSchemas.action(pluginId)));
    }
    return result;
  }

  private static Map<String, Object> property(Settable settable) {
    Map<String, Object> property = new LinkedHashMap<>();
    property.put("key", settable.key());
    if (settable.items() != null) {
      property.put("type", "list");
      property.put("items", items(settable.items()));
    } else {
      putType(property, settable.type(), settable.values());
    }
    if (settable.password()) {
      property.put("password", true);
    }
    return property;
  }

  /** The items of a list: their type, or for objects the keys of their properties. */
  private static Map<String, Object> items(Items items) {
    Map<String, Object> result = new LinkedHashMap<>();
    if (items.keys() == null) {
      putType(result, items.type(), items.values());
      return result;
    }
    result.put("type", "object");
    List<Map<String, Object>> properties = new ArrayList<>();
    for (Settable settable : items.keys().settable()) {
      properties.add(property(settable));
    }
    result.put("properties", properties);
    if (!items.keys().other().isEmpty()) {
      result.put("otherKeys", items.keys().other());
    }
    return result;
  }

  /** The type of a value, with the values it takes when there is a fixed set of them. */
  private static void putType(Map<String, Object> property, Class<?> type, List<String> values) {
    if (values != null) {
      property.put("type", "enum");
      property.put("values", values);
    } else if (boolean.class.equals(type) || Boolean.class.equals(type)) {
      property.put("type", "boolean");
    } else if (double.class.equals(type) || Double.class.equals(type)) {
      property.put("type", "number");
    } else if (String.class.equals(type)) {
      property.put("type", "text");
    } else {
      property.put("type", "integer");
    }
  }
}
