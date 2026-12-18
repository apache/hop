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

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/** Where {@code hop mcp harvest} writes what it finds, and where an MCP server reads it. */
@HopMetadata(
    key = "mcp-knowledge-store",
    name = "i18n::McpKnowledgeStoreMeta.name",
    description = "i18n::McpKnowledgeStoreMeta.description",
    image = "mcp-knowledge-store.svg",
    documentationUrl = "/metadata-types/mcp-knowledge-store.html")
@Getter
@Setter
public class McpKnowledgeStoreMeta extends HopMetadataBase implements IHopMetadata {
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID =
      "McpKnowledgeStoreMeta-PluginSpecific-Options";

  @HopMetadataProperty private IMcpKnowledgeStore store;

  public McpKnowledgeStoreMeta() {}

  public McpKnowledgeStoreMeta(String name, IMcpKnowledgeStore store) {
    this.name = name;
    this.store = store;
  }

  public McpKnowledgeStoreMeta(McpKnowledgeStoreMeta source) {
    this.name = source.name;
    this.store = source.store == null ? null : source.store.clone();
  }

  /** A new store of the type with this plugin ID, with its default settings. */
  public static IMcpKnowledgeStore createStore(String pluginId) throws HopException {
    return (IMcpKnowledgeStore) new McpKnowledgeStoreObjectFactory().createObject(pluginId, null);
  }

  /** Open the store. The caller closes the connection. */
  public IMcpKnowledgeStoreConnection connect(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    if (store == null) {
      throw new HopException("No store type set in MCP knowledge store " + name);
    }
    return store.connect(log, variables, metadataProvider);
  }

  /** Load a knowledge store by name, null when the name is empty. */
  public static McpKnowledgeStoreMeta load(IHopMetadataProvider metadataProvider, String name)
      throws HopException {
    if (metadataProvider == null || StringUtils.isEmpty(name)) {
      return null;
    }
    return metadataProvider.getSerializer(McpKnowledgeStoreMeta.class).load(name);
  }

  @Override
  public String toString() {
    return name == null ? super.toString() : name;
  }
}
