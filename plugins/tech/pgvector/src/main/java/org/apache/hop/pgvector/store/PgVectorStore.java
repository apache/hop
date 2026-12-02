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

package org.apache.hop.pgvector.store;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vectorstore.BaseVectorStore;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorStoreMeta;
import org.apache.hop.core.vectorstore.VectorStorePlugin;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pgvector.util.PgVectorDatabase;

/**
 * PostgreSQL with the pgvector extension, through a relational database connection. A collection is
 * a table, with the layout of the pgvector upsert transform.
 */
@VectorStorePlugin(
    id = "PGVECTOR",
    name = "i18n::PgVectorStore.name",
    description = "i18n::PgVectorStore.description",
    documentationUrl = "/metadata-types/vector-store-connection.html")
@GuiPlugin
@Getter
@Setter
public class PgVectorStore extends BaseVectorStore {
  private static final String GROUP = "i18n::PgVectorStore.Group.Connection";

  @GuiWidgetElement(
      id = "connection",
      order = "0010",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.METADATA,
      metadata = DatabaseMeta.class,
      label = "i18n::PgVectorStore.connection.Label",
      toolTip = "i18n::PgVectorStore.connection.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  @GuiWidgetElement(
      id = "schemaName",
      order = "0020",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::PgVectorStore.schemaName.Label",
      toolTip = "i18n::PgVectorStore.schemaName.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String schemaName;

  @GuiWidgetElement(
      id = "createHnswIndex",
      order = "0030",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::PgVectorStore.createHnswIndex.Label",
      toolTip = "i18n::PgVectorStore.createHnswIndex.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private boolean createHnswIndex;

  public PgVectorStore() {
    schemaName = "public";
    createHnswIndex = true;
  }

  @Override
  public IVectorStoreConnection connect(
      ILogChannel log,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String connectionName)
      throws HopException {
    if (StringUtils.isEmpty(variables.resolve(connection))) {
      throw new HopException(
          "Please specify the database connection of vector store connection " + connectionName);
    }
    Database database =
        PgVectorDatabase.connect(
            new LoggingObject("Vector store connection " + connectionName),
            variables,
            metadataProvider,
            connection);
    return new PgVectorStoreConnection(
        database, variables.resolve(schemaName), createHnswIndex, log);
  }

  @Override
  public String test(
      IVariables variables, IHopMetadataProvider metadataProvider, String connectionName)
      throws HopException {
    try (IVectorStoreConnection open = connect(null, variables, metadataProvider, connectionName)) {
      return ((PgVectorStoreConnection) open).describe();
    }
  }
}
