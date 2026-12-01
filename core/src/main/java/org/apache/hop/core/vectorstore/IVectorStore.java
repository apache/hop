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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * The type specific part of a {@link VectorStoreMeta}: the settings of one vector store type.
 * Implementations hold settings only. Everything that needs a live connection goes through {@link
 * #connect(ILogChannel, IVariables, IHopMetadataProvider, String)}.
 */
@HopMetadataObject(objectFactory = VectorStoreObjectFactory.class)
public interface IVectorStore extends Cloneable {
  String getPluginId();

  void setPluginId(String pluginId);

  String getPluginName();

  void setPluginName(String pluginName);

  IVectorStore clone();

  /**
   * Open a connection to the vector store. The caller closes it.
   *
   * @param log The log channel to log to
   * @param variables The variables to resolve the settings with
   * @param metadataProvider The metadata, for the types that refer to other metadata like a
   *     relational database connection
   * @param connectionName The name of the vector store connection, used in messages
   * @return An open connection
   * @throws HopException In case the connection could not be opened
   */
  IVectorStoreConnection connect(
      ILogChannel log,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String connectionName)
      throws HopException;

  /**
   * Test the connection.
   *
   * @return A description of what was tested, for example the URL
   * @throws HopException In case the vector store could not be reached
   */
  String test(IVariables variables, IHopMetadataProvider metadataProvider, String connectionName)
      throws HopException;
}
