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

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.metadata.api.IHopMetadataObjectFactory;

/** Creates the {@link IVectorStore} of a vector store connection from its plugin ID. */
public class VectorStoreObjectFactory implements IHopMetadataObjectFactory {

  @Override
  public Object createObject(String id, Object parentObject) throws HopException {
    PluginRegistry registry = PluginRegistry.getInstance();
    IPlugin plugin = registry.findPluginWithId(VectorStorePluginType.class, id);
    if (plugin == null) {
      throw new HopException("Unable to find vector store type plugin with ID '" + id + "'");
    }
    IVectorStore vectorStore = (IVectorStore) registry.loadClass(plugin);
    vectorStore.setPluginId(plugin.getIds()[0]);
    vectorStore.setPluginName(plugin.getName());
    return vectorStore;
  }

  @Override
  public List<String> getObjectIds() {
    return IHopMetadataObjectFactory.pluginIds(VectorStorePluginType.class);
  }

  @Override
  public String getObjectId(Object object) throws HopException {
    if (!(object instanceof IVectorStore vectorStore)) {
      throw new HopException(
          "Object is not of class IVectorStore but of '" + object.getClass().getName() + "'");
    }
    String pluginId = vectorStore.getPluginId();
    if (pluginId == null) {
      IPlugin plugin = PluginRegistry.getInstance().getPlugin(VectorStorePluginType.class, object);
      if (plugin != null) {
        pluginId = plugin.getIds()[0];
        vectorStore.setPluginId(pluginId);
      }
    }
    return pluginId;
  }
}
