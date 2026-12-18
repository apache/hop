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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.hop.ai.advisor.AiProposal;
import org.apache.hop.core.edit.MetadataPropertySetter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.util.Utils;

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
    MetadataPropertySetter.set(target, properties(proposal));
  }

  /**
   * The configuration parameters of a proposal as metadata property paths, such as {@code
   * file.name} for {@code filename}. When two parameters name the same property, the last wins.
   */
  public static Map<String, String> properties(AiProposal proposal) {
    Map<String, String> properties = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : configParameters(proposal).entrySet()) {
      if (Utils.isEmpty(entry.getKey()) || Utils.isEmpty(entry.getValue())) {
        continue;
      }
      // Put again so the last parameter for a path also comes last.
      String path = canonicalPath(entry.getKey());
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

  static String canonicalPath(String key) {
    if (Utils.isEmpty(key)) {
      return "";
    }
    String trimmed = key.trim();
    return switch (trimmed.toLowerCase()) {
      case "connectionname", "database" -> "connection";
      case "filename", "file" -> "file.name";
      case "sheet", "sheetname", "sheet_name" -> "file.sheetname";
      case "extension" -> "file.extension";
      case "headerenabled" -> "header";
      case "sqlfromfile" -> "sql_from_file";
      default -> trimmed;
    };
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
