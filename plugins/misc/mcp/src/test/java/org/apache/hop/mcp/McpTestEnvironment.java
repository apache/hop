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

package org.apache.hop.mcp;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.encryption.TwoWayPasswordEncoderPluginType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.databases.sqlite.SqliteDatabaseMeta;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.McpKnowledgeStorePluginType;
import org.apache.hop.mcp.store.sqlite.SqliteMcpKnowledgeStore;
import org.apache.hop.metadata.plugin.MetadataPluginType;
import org.apache.hop.www.service.WebService;

/** Brings up Hop with the plugins the tests of this module need on the class path. */
public final class McpTestEnvironment {
  private static boolean initialized;

  private McpTestEnvironment() {}

  public static synchronized void init() throws HopException {
    if (initialized) {
      return;
    }
    HopEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(SqliteDatabaseMeta.class);
    TransformPluginType.getInstance().registerClassPathPlugin(McpTestTransformMeta.class);
    TwoWayPasswordEncoderPluginType.getInstance()
        .registerClassPathPlugin(McpTestSaltedPasswordEncoder.class);
    MetadataPluginType metadataPluginType = MetadataPluginType.getInstance();
    metadataPluginType.registerClassPathPlugin(DatabaseMeta.class);
    metadataPluginType.registerClassPathPlugin(WebService.class);
    metadataPluginType.registerClassPathPlugin(ExecutionInfoLocation.class);
    metadataPluginType.registerClassPathPlugin(McpKnowledgeStoreMeta.class);
    metadataPluginType.registerClassPathPlugin(McpConfiguration.class);
    metadataPluginType.registerClassPathPlugin(McpTestMetadata.class);
    metadataPluginType.registerClassPathPlugin(McpTestDeprecatedMetadata.class);
    McpKnowledgeStorePluginType.registerWithHop();
    McpKnowledgeStorePluginType.getInstance()
        .registerClassPathPlugin(SqliteMcpKnowledgeStore.class);
    initialized = true;
  }
}
