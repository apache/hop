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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/** A type of knowledge store: where a harvest writes its nodes and edges. */
@HopMetadataObject(objectFactory = McpKnowledgeStoreObjectFactory.class)
public interface IMcpKnowledgeStore extends Cloneable {
  String getPluginId();

  void setPluginId(String pluginId);

  String getPluginName();

  void setPluginName(String pluginName);

  IMcpKnowledgeStore clone();

  /**
   * Open the store. The caller closes the connection.
   *
   * @param log where to log to
   * @param variables to resolve the settings of the store with
   * @param metadataProvider to look up other metadata the store refers to
   * @return an open connection
   * @throws HopException when the store can't be opened
   */
  IMcpKnowledgeStoreConnection connect(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException;
}
