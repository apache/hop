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
import java.lang.reflect.Field;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.util.Utils;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.workflow.action.IAction;

/**
 * Copies extra hop_proposals parameters onto transform/action metadata through {@link
 * MetadataPropertySetter}, by metadata property key (including dotted nested paths such as {@code
 * file.name}).
 */
public final class AiTransformConfigSupport {

  static final Set<String> TOPOLOGY_KEYS =
      Set.of(
          "transformpluginid",
          "actionpluginid",
          "name",
          "locationx",
          "locationy",
          "xml",
          "transformname",
          "actionname",
          "newname",
          "fromtransform",
          "totransform",
          "fromaction",
          "toaction",
          "enabled",
          "unconditional",
          "evaluation",
          "text",
          "width",
          "height",
          "typekey",
          "json",
          "id",
          "config");

  private AiTransformConfigSupport() {}

  public static void apply(Object target, AiProposal proposal) throws HopException {
    if (target == null || proposal == null) {
      return;
    }
    MetadataPropertySetter.set(target, properties(proposal, target.getClass()));
  }

  /**
   * The configuration parameters of a proposal as metadata property paths, such as {@code
   * file.name} for {@code filename}. When two parameters name the same property, the last wins.
   */
  public static Map<String, String> properties(AiProposal proposal) {
    return properties(proposal, resolveTargetClass(proposal));
  }

  /**
   * The configuration parameters of a proposal as metadata property paths resolved against the
   * target's metadata schema. Aliases such as {@code filename} land on the flat field when the
   * target has one and on the nested {@code file.name} otherwise. When two parameters name the same
   * property, the last wins.
   *
   * @param targetClass the transform or action metadata class to resolve aliases against, or null
   *     to keep the nested shape ({@code file.name}, ...) for every alias
   */
  public static Map<String, String> properties(AiProposal proposal, Class<?> targetClass) {
    Map<String, String> properties = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : configParameters(proposal).entrySet()) {
      if (Utils.isEmpty(entry.getKey()) || Utils.isEmpty(entry.getValue())) {
        continue;
      }
      // Put again so the last parameter for a path also comes last.
      String path = canonicalPath(targetClass, entry.getKey());
      properties.remove(path);
      properties.put(path, entry.getValue());
    }
    return properties;
  }

  static Map<String, String> configParameters(AiProposal proposal) {
    Map<String, String> config = new LinkedHashMap<>();
    if (proposal == null || proposal.getParameters() == null) {
      return config;
    }
    String nested = proposal.parameter("config");
    if (!Utils.isEmpty(nested) && nested.trim().startsWith("{")) {
      flattenJsonObject(nested, "", config);
    }
    for (Map.Entry<String, String> entry : proposal.getParameters().entrySet()) {
      if (isTopologyKey(entry.getKey()) || Utils.isEmpty(entry.getValue())) {
        continue;
      }
      config.put(entry.getKey(), entry.getValue());
    }
    return config;
  }

  static boolean isTopologyKey(String key) {
    return !Utils.isEmpty(key) && TOPOLOGY_KEYS.contains(key.trim().toLowerCase());
  }

  static String canonicalPath(Class<?> targetClass, String key) {
    if (Utils.isEmpty(key)) {
      return "";
    }
    String trimmed = key.trim();
    return switch (trimmed.toLowerCase()) {
      case "connectionname", "database" -> "connection";
      case "filename", "file", "file.name" -> flatOrNested(targetClass, "filename", "file", "name");
      case "sheet", "sheetname", "sheet_name", "file.sheetname" ->
          flatOrNested(targetClass, "sheetname", "file", "sheetname");
      case "extension", "file.extension" ->
          flatOrNested(targetClass, "extension", "file", "extension");
      case "headerenabled" -> "header";
      case "sqlfromfile" -> "sql_from_file";
      default -> trimmed;
    };
  }

  /**
   * The path an alias resolves to: the flat key when the target has a scalar property under it, the
   * nested {@code object.leaf} path otherwise. Without a target class the nested path is kept.
   */
  private static String flatOrNested(
      Class<?> targetClass, String flatKey, String nestedObject, String nestedLeaf) {
    if (targetClass != null) {
      Field field = MetadataPropertySetter.findPropertyField(targetClass, flatKey);
      if (field != null && isFlatScalar(field.getType())) {
        return flatKey;
      }
    }
    return nestedObject + "." + nestedLeaf;
  }

  /** A type the setter can write directly, so a field of this type is a flat scalar property. */
  private static boolean isFlatScalar(Class<?> type) {
    if (type == null) {
      return false;
    }
    return String.class.equals(type)
        || type.isEnum()
        || boolean.class.equals(type)
        || Boolean.class.equals(type)
        || int.class.equals(type)
        || Integer.class.equals(type)
        || long.class.equals(type)
        || Long.class.equals(type)
        || double.class.equals(type)
        || Double.class.equals(type);
  }

  /**
   * The transform or action metadata class a proposal configures, from its {@code
   * transformPluginId} or {@code actionPluginId}; null when neither names a loadable plugin. Used
   * to resolve aliases such as {@code filename} against the plugin's real schema before the target
   * is created.
   */
  private static Class<?> resolveTargetClass(AiProposal proposal) {
    if (proposal == null) {
      return null;
    }
    String transformId = proposal.parameter("transformPluginId");
    if (!Utils.isEmpty(transformId)) {
      Class<?> type = targetMetaClass(transformId, TransformPluginType.class, ITransformMeta.class);
      if (type != null) {
        return type;
      }
    }
    String actionId = proposal.parameter("actionPluginId");
    if (!Utils.isEmpty(actionId)) {
      return targetMetaClass(actionId, ActionPluginType.class, IAction.class);
    }
    return null;
  }

  /**
   * The concrete metadata class of a plugin, or null when the id is empty or the plugin cannot be
   * loaded. Used to resolve aliases against the plugin's real schema before the target is created.
   */
  private static Class<?> targetMetaClass(
      String pluginId, Class<? extends IPluginType> pluginType, Class<?> classType) {
    if (Utils.isEmpty(pluginId)) {
      return null;
    }
    try {
      Object meta = PluginRegistry.getInstance().loadClass(pluginType, pluginId, classType);
      return meta == null ? null : meta.getClass();
    } catch (Exception e) {
      return null;
    }
  }

  static void flattenJsonObject(String json, String prefix, Map<String, String> target) {
    try {
      JsonNode root = HopJson.newMapper().readTree(json);
      flattenJsonNode(root, prefix, target);
    } catch (Exception ignored) {
      // Leave the raw config string unused when it is not JSON.
    }
  }

  static void flattenJsonNode(JsonNode node, String prefix, Map<String, String> target) {
    if (node == null || !node.isObject()) {
      return;
    }
    node.fields()
        .forEachRemaining(
            entry -> {
              String key = Utils.isEmpty(prefix) ? entry.getKey() : prefix + "." + entry.getKey();
              JsonNode value = entry.getValue();
              if (value == null || value.isNull()) {
                return;
              }
              if (value.isObject()) {
                flattenJsonNode(value, key, target);
              } else if (!value.isArray()) {
                String text =
                    value.isTextual() || value.isNumber() || value.isBoolean()
                        ? value.asText("")
                        : value.toString();
                if (!Utils.isEmpty(text)) {
                  target.put(key, text);
                }
              }
            });
  }
}
