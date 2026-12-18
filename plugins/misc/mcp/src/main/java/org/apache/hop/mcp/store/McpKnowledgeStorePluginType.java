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

package org.apache.hop.mcp.store;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.plugins.BasePluginType;
import org.apache.hop.core.plugins.HopURLClassLoader;
import org.apache.hop.core.plugins.PluginAnnotationType;
import org.apache.hop.core.plugins.PluginMainClassType;
import org.apache.hop.core.plugins.PluginRegistry;

/**
 * The types of MCP knowledge store. The type lives in this plugin, not in Hop's core, so it is
 * registered the first time something asks for it: see {@link #registerWithHop()}.
 */
@PluginMainClassType(IMcpKnowledgeStore.class)
@PluginAnnotationType(McpKnowledgeStorePlugin.class)
public class McpKnowledgeStorePluginType extends BasePluginType<McpKnowledgeStorePlugin> {
  private static McpKnowledgeStorePluginType pluginType;

  private McpKnowledgeStorePluginType() {
    super(McpKnowledgeStorePlugin.class, "MCP_KNOWLEDGE_STORE", "MCP knowledge store");
  }

  public static synchronized McpKnowledgeStorePluginType getInstance() {
    if (pluginType == null) {
      pluginType = new McpKnowledgeStorePluginType();
    }
    return pluginType;
  }

  /**
   * Register this plugin type and search for its plugins, once. Call it before looking up a
   * knowledge store type.
   *
   * @throws HopPluginException when the plugins can't be searched
   */
  public static synchronized void registerWithHop() throws HopPluginException {
    PluginRegistry.getInstance().registerType(getInstance());
  }

  /**
   * The class loader plugins are searched with. Hop's own plugin types share their interfaces and
   * annotations through the {@code org.apache.hop.core} classes, which a plugin class loader always
   * takes from its parent. This type's interfaces and annotation are in the MCP plugin, so they
   * have to come from the parent, the MCP plugin's class loader, as well: a copy from the jar would
   * be another annotation class, and the plugin type would not find the annotation of a store.
   */
  @Override
  protected URLClassLoader createUrlClassLoader(URL jarFileUrl, ClassLoader classLoader) {
    URL[] urls;
    try (URLClassLoader loader = super.createUrlClassLoader(jarFileUrl, classLoader)) {
      urls = loader.getURLs();
    } catch (IOException e) {
      throw new IllegalStateException("Unable to close a plugin class loader", e);
    }
    return new McpPluginClassLoader(urls, classLoader);
  }

  /** Takes the classes of the MCP plugin from its parent first. */
  private static final class McpPluginClassLoader extends HopURLClassLoader {
    private static final String MCP_PACKAGE = "org.apache.hop.mcp.";

    McpPluginClassLoader(URL[] urls, ClassLoader parent) {
      super(urls, parent);
    }

    @Override
    protected boolean isParentFirst(String name) {
      return super.isParentFirst(name) || (name != null && name.startsWith(MCP_PACKAGE));
    }
  }

  @Override
  protected String extractID(McpKnowledgeStorePlugin annotation) {
    return annotation.id();
  }

  @Override
  protected String extractName(McpKnowledgeStorePlugin annotation) {
    return annotation.name();
  }

  @Override
  protected String extractDesc(McpKnowledgeStorePlugin annotation) {
    return annotation.description();
  }

  @Override
  protected String extractDocumentationUrl(McpKnowledgeStorePlugin annotation) {
    return annotation.documentationUrl();
  }

  @Override
  protected String extractClassLoaderGroup(McpKnowledgeStorePlugin annotation) {
    return annotation.classLoaderGroup();
  }
}
