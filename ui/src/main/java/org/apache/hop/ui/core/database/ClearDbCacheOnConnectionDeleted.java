/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.ui.core.database;

import org.apache.hop.core.DbCache;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * Clears what is cached for a database connection when it is deleted. Open pipelines notice the
 * clear and drop the fields they derived from the database as well.
 */
@ExtensionPoint(
    id = "ClearDbCacheOnConnectionDeleted",
    extensionPointId = "HopGuiMetadataObjectDeleted",
    description = "Clears the database cache of a connection when it is deleted")
public class ClearDbCacheOnConnectionDeleted implements IExtensionPoint<IHopMetadata> {

  @Override
  public void callExtensionPoint(ILogChannel log, IVariables variables, IHopMetadata metadata) {
    if (metadata instanceof DatabaseMeta databaseMeta) {
      DbCache.getInstance().clear(databaseMeta.getName());
    }
  }
}
