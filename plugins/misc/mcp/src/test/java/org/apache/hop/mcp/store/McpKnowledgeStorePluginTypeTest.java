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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.net.URL;
import java.net.URLClassLoader;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class McpKnowledgeStorePluginTypeTest {

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  /**
   * Plugins in a plugin folder are found with a class loader over their jar. That loader must take
   * the MCP plugin's own classes from the MCP plugin, or the store class it loads carries another
   * copy of the annotation and the plugin type can't read it.
   */
  @Test
  void theScanClassLoaderSharesTheMcpClassesWithThePlugin() throws Exception {
    URL classes = SqliteMcpKnowledgeStore.class.getProtectionDomain().getCodeSource().getLocation();
    ClassLoader parent = McpKnowledgeStorePluginType.class.getClassLoader();
    try (URLClassLoader loader =
        McpKnowledgeStorePluginType.getInstance().createUrlClassLoader(classes, parent)) {
      Class<?> store = loader.loadClass(SqliteMcpKnowledgeStore.class.getName());
      assertSame(SqliteMcpKnowledgeStore.class, store);
      assertNotNull(store.getAnnotation(McpKnowledgeStorePlugin.class));
    }
  }
}
