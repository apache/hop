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

package org.apache.hop.mcp.store.sqlite;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.store.BaseMcpKnowledgeStore;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.McpKnowledgeStorePlugin;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * A knowledge store in a SQLite file. It connects through Hop's SQLite database type, so the driver
 * is the one in {@code lib/jdbc}.
 */
@McpKnowledgeStorePlugin(
    id = SqliteMcpKnowledgeStore.PLUGIN_ID,
    name = "i18n::SqliteMcpKnowledgeStore.name",
    description = "i18n::SqliteMcpKnowledgeStore.description",
    documentationUrl = "/metadata-types/mcp-knowledge-store.html")
@GuiPlugin
@Getter
@Setter
public class SqliteMcpKnowledgeStore extends BaseMcpKnowledgeStore {
  public static final String PLUGIN_ID = "sqlite";

  public static final String DEFAULT_FILENAME = "${HOP_CONFIG_FOLDER}/mcp/knowledge-store.db";

  private static final String VARIABLE_HOP_CONFIG_FOLDER = "HOP_CONFIG_FOLDER";

  @GuiWidgetElement(
      id = "filename",
      order = "0010",
      parentId = McpKnowledgeStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.FILENAME,
      label = "i18n::SqliteMcpKnowledgeStore.filename.Label",
      toolTip = "i18n::SqliteMcpKnowledgeStore.filename.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::SqliteMcpKnowledgeStore.Group")
  @HopMetadataProperty
  private String filename;

  public SqliteMcpKnowledgeStore() {
    filename = DEFAULT_FILENAME;
  }

  /**
   * The local path of the database file. SQLite only opens local files, so a VFS location of
   * another kind is refused.
   */
  public String getRealFilename(IVariables variables) throws HopException {
    String raw = StringUtils.defaultIfBlank(filename, DEFAULT_FILENAME);
    // Hop's launchers pass the configuration folder as a system property; a test or an embedded
    // Hop may not, and then the folder Hop uses itself is the right one.
    if (StringUtils.isEmpty(variables.getVariable(VARIABLE_HOP_CONFIG_FOLDER))) {
      raw = raw.replace("${" + VARIABLE_HOP_CONFIG_FOLDER + "}", Const.HOP_CONFIG_FOLDER);
    }
    String resolved = variables.resolve(raw);
    if (StringUtils.isBlank(resolved) || resolved.contains("${")) {
      throw new HopException(
          "The SQLite file of the MCP knowledge store can't be resolved: '" + resolved + "'");
    }
    FileObject file = HopVfs.getFileObject(resolved, variables);
    if (!"file".equals(file.getName().getScheme())) {
      throw new HopException(
          "An SQLite MCP knowledge store needs a local file, not '" + resolved + "'");
    }
    return file.getName().getPath();
  }

  @SuppressWarnings("java:S2095") // the returned connection owns and closes it
  @Override
  public IMcpKnowledgeStoreConnection connect(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    String realFilename = getRealFilename(variables);
    try {
      FileObject parent = HopVfs.getFileObject(realFilename, variables).getParent();
      if (parent != null && !parent.exists()) {
        parent.createFolder();
      }
    } catch (Exception e) {
      throw new HopException(
          "Unable to create the folder of the MCP knowledge store '" + realFilename + "'", e);
    }

    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "mcp-knowledge-store", "SQLITE", "Native", null, realFilename, null, null, null);
    Database database =
        new Database(
            new SimpleLoggingObject("MCP knowledge store", LoggingObjectType.GENERAL, null),
            variables,
            databaseMeta);
    database.connect();
    return new SqliteMcpKnowledgeStoreConnection(database);
  }
}
