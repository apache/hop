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

package org.apache.hop.core.vectorstore;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * A connection to a vector store. The vector store type is a {@link VectorStorePluginType} plugin
 * which holds the type specific settings.
 */
@HopMetadata(
    key = "vector-store-connection",
    name = "i18n::VectorStoreMeta.name",
    description = "i18n::VectorStoreMeta.description",
    image = "ui/images/vector-store.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/vector-store-connection.html",
    hopMetadataPropertyType = HopMetadataPropertyType.VECTOR_STORE_CONNECTION)
@Getter
@Setter
public class VectorStoreMeta extends HopMetadataBase implements IHopMetadata {
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID =
      "VectorStoreMeta-PluginSpecific-Options";

  @HopMetadataProperty private IVectorStore vectorStore;

  public VectorStoreMeta() {}

  public VectorStoreMeta(String name, IVectorStore vectorStore) {
    this.name = name;
    this.vectorStore = vectorStore;
  }

  public VectorStoreMeta(VectorStoreMeta source) {
    this.name = source.name;
    this.vectorStore = source.vectorStore == null ? null : source.vectorStore.clone();
  }

  /**
   * Load a vector store connection by name.
   *
   * @return The connection or null if there is no connection with that name
   */
  public static VectorStoreMeta load(IHopMetadataProvider metadataProvider, String name)
      throws HopException {
    if (metadataProvider == null || StringUtils.isEmpty(name)) {
      return null;
    }
    return metadataProvider.getSerializer(VectorStoreMeta.class).load(name);
  }

  /**
   * Create an empty vector store type with the given plugin ID.
   *
   * @throws HopException if there is no vector store type plugin with that ID
   */
  public static IVectorStore createVectorStore(String pluginId) throws HopException {
    return (IVectorStore) new VectorStoreObjectFactory().createObject(pluginId, null);
  }

  /** The plugin ID of the vector store type, or null if no type is set. */
  public String getPluginId() {
    return vectorStore == null ? null : vectorStore.getPluginId();
  }

  /** Open a connection. The caller closes it. */
  public IVectorStoreConnection connect(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    return getValidVectorStore().connect(log, variables, metadataProvider, name);
  }

  /** Test the connection, returns a description of what was tested. */
  public String test(IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    return getValidVectorStore().test(variables, metadataProvider, name);
  }

  private IVectorStore getValidVectorStore() throws HopException {
    if (vectorStore == null) {
      throw new HopException("No vector store type set in vector store connection " + name);
    }
    return vectorStore;
  }

  @Override
  public String toString() {
    return name == null ? super.toString() : name;
  }
}
