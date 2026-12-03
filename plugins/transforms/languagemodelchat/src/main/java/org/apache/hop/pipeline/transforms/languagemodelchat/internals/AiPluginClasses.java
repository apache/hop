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

import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;

/**
 * Loads classes of the AI plugin (hop-tech-ai), which Language Model Chat uses without depending on
 * it.
 *
 * <p>Both plugins are in the {@code hop-ai} class loader group. That class loader only carries the
 * jars of the plugins Hop has loaded so far. Hop GUI loads AI plugins when it starts, but in
 * hop-run a pipeline whose only AI transform is Language Model Chat would not find the AI plugin.
 * Asking the registry for the class loader of the group's other plugins adds their jars.
 */
public final class AiPluginClasses {

  /** The class loader group of Language Model Chat and the AI plugin. */
  static final String CLASS_LOADER_GROUP = "hop-ai";

  private AiPluginClasses() {}

  /**
   * The class with this name from the AI plugin.
   *
   * @throws ClassNotFoundException when the AI plugin is not installed
   */
  public static Class<?> load(String className) throws ClassNotFoundException {
    try {
      return Class.forName(className);
    } catch (ClassNotFoundException notLoadedYet) {
      PluginRegistry registry = PluginRegistry.getInstance();
      for (Class<? extends IPluginType> type : registry.getPluginTypes()) {
        for (IPlugin plugin : registry.getPlugins(type)) {
          if (plugin.isNativePlugin() || !CLASS_LOADER_GROUP.equals(plugin.getClassLoaderGroup())) {
            continue;
          }
          try {
            registry.getClassLoader(plugin);
            return Class.forName(className);
          } catch (HopPluginException | ClassNotFoundException e) {
            // Not this plugin's jar: try the next one.
          }
        }
      }
      throw notLoadedYet;
    }
  }
}
