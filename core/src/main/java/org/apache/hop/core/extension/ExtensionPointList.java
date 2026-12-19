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

package org.apache.hop.core.extension;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;

/**
 * The extension points of Hop and the plugins that hook into them: every {@link HopExtensionPoint}
 * and every extension point that a registered {@link ExtensionPoint} plugin names.
 */
public final class ExtensionPointList {

  private ExtensionPointList() {}

  /**
   * An extension point.
   *
   * @param id the id plugins name in {@link ExtensionPoint#extensionPointId()}
   * @param description what it is called for; null when it isn't a {@link HopExtensionPoint}
   * @param providedClass the class of the object it hands to plugins, when it says so
   * @param plugins the registered plugins that hook into it
   */
  public record Entry(
      String id, String description, String providedClass, List<Implementation> plugins) {}

  /**
   * A plugin that hooks into an extension point.
   *
   * @param id the plugin id
   * @param description what it does
   * @param className the class that implements it
   */
  public record Implementation(String id, String description, String className) {}

  /**
   * The extension points: those of {@link HopExtensionPoint} in their order, then the others that
   * plugins name, by id.
   */
  public static List<Entry> list() {
    Map<String, List<Implementation>> pluginsById = new TreeMap<>();
    PluginRegistry registry = PluginRegistry.getInstance();
    for (IPlugin plugin : registry.getPlugins(ExtensionPointPluginType.class)) {
      // The plugin type keeps the extension point id as the plugin name
      pluginsById
          .computeIfAbsent(plugin.getName(), id -> new ArrayList<>())
          .add(
              new Implementation(
                  plugin.getIds()[0],
                  plugin.getDescription(),
                  plugin.getClassMap().get(plugin.getMainType())));
    }
    pluginsById.values().forEach(list -> list.sort(Comparator.comparing(Implementation::id)));

    Map<String, Entry> entries = new LinkedHashMap<>();
    for (HopExtensionPoint extensionPoint : HopExtensionPoint.values()) {
      entries.put(
          extensionPoint.id,
          new Entry(
              extensionPoint.id,
              extensionPoint.getDescription(),
              Object.class.equals(extensionPoint.getProvidedClass())
                  ? null
                  : extensionPoint.getProvidedClass().getName(),
              pluginsById.getOrDefault(extensionPoint.id, List.of())));
    }
    pluginsById.forEach(
        (id, plugins) -> entries.putIfAbsent(id, new Entry(id, null, null, plugins)));
    return new ArrayList<>(entries.values());
  }
}
