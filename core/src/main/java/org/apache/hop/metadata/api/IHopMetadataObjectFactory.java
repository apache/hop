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

package org.apache.hop.metadata.api;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopMissingPluginsException;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;

/**
 * This describes a standard interface for instantiating metadata objects and providing the unique
 * identifier for serialization.
 */
public interface IHopMetadataObjectFactory {

  /**
   * Given an ID (usually a plugin ID), instantiate the appropriate object for it.
   *
   * @param id The ID to use to create the object
   * @param parentObject The optional parent object if certain things like variables need to be
   *     inherited from it.
   * @return The instantiated object
   * @throws HopException in case something went seriously wrong creating the object.
   * @throws HopMissingPluginsException in case the plugin with the given ID isn't available.
   */
  Object createObject(String id, Object parentObject)
      throws HopException, HopMissingPluginsException;

  /**
   * get the ID for the given object. Usually this is the plugin ID.
   *
   * @param object The object to get the ID for
   * @return The object ID
   * @throws HopException
   */
  String getObjectId(Object object) throws HopException;

  /**
   * The ids {@link #createObject(String, Object)} accepts, when the factory can list them, such as
   * the ids of the plugins it makes objects of. A tool that describes the serialized form, such as
   * a schema, uses them.
   *
   * @return the ids, or an empty list when the factory can't tell
   */
  default List<String> getObjectIds() {
    return List.of();
  }

  /** The id of every registered plugin of a plugin type, for {@link #getObjectIds()}. */
  static List<String> pluginIds(Class<? extends IPluginType> pluginType) {
    List<String> ids = new ArrayList<>();
    for (IPlugin plugin : PluginRegistry.getInstance().getPlugins(pluginType)) {
      ids.add(plugin.getIds()[0]);
    }
    return ids;
  }
}
