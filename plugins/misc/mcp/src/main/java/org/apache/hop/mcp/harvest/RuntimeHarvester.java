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

package org.apache.hop.mcp.harvest;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.resolver.VariableResolverPluginType;
import org.apache.hop.core.vfs.plugin.VfsPluginType;
import org.apache.hop.mcp.store.HarvestNode;
import org.apache.hop.mcp.store.HarvestSource;
import org.apache.hop.metadata.plugin.MetadataPluginType;

/**
 * The runtime layer: the types this Hop installation provides, such as its transforms, actions and
 * metadata types. One source per plugin, so adding or removing a plugin touches only that plugin.
 */
public class RuntimeHarvester {

  /** The plugin types to harvest, with the label of their nodes. */
  private static final Map<Class<? extends IPluginType>, String> PLUGIN_TYPES =
      new LinkedHashMap<>();

  static {
    PLUGIN_TYPES.put(TransformPluginType.class, McpIds.LABEL_TRANSFORM_TYPE);
    PLUGIN_TYPES.put(ActionPluginType.class, McpIds.LABEL_ACTION_TYPE);
    PLUGIN_TYPES.put(MetadataPluginType.class, McpIds.LABEL_METADATA_TYPE);
    PLUGIN_TYPES.put(DatabasePluginType.class, McpIds.LABEL_DATABASE_TYPE);
    PLUGIN_TYPES.put(VfsPluginType.class, McpIds.LABEL_VFS_TYPE);
    PLUGIN_TYPES.put(VariableResolverPluginType.class, McpIds.LABEL_VARIABLE_RESOLVER_TYPE);
  }

  private final PluginRegistry registry;

  public RuntimeHarvester(PluginRegistry registry) {
    this.registry = registry;
  }

  public List<HarvestSource> harvest() {
    List<HarvestSource> sources = new ArrayList<>();
    for (Map.Entry<Class<? extends IPluginType>, String> entry : PLUGIN_TYPES.entrySet()) {
      String label = entry.getValue();
      for (IPlugin plugin : registry.getPlugins(entry.getKey())) {
        String pluginId = plugin.getIds()[0];
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("pluginId", pluginId);
        putIfNotEmpty(properties, "category", plugin.getCategory());
        putIfNotEmpty(properties, "documentationUrl", plugin.getDocumentationUrl());
        if (plugin.getKeywords() != null && plugin.getKeywords().length > 0) {
          properties.put("keywords", String.join(", ", plugin.getKeywords()));
        }
        HarvestNode node =
            new HarvestNode(
                McpIds.runtimeNode(label, pluginId),
                null,
                label,
                plugin.getName(),
                McpIds.runtimeSource(label, pluginId),
                properties,
                StringUtils.trimToNull(plugin.getDescription()));
        sources.add(new HarvestSource(node.sourceId(), List.of(node), List.of()));
      }
    }
    return sources;
  }

  private static void putIfNotEmpty(Map<String, String> properties, String key, String value) {
    if (StringUtils.isNotEmpty(value)) {
      properties.put(key, value);
    }
  }
}
