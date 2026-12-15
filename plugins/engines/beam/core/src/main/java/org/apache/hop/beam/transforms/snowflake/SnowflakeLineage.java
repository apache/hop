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

package org.apache.hop.beam.transforms.snowflake;

import java.util.List;
import org.apache.hop.core.util.Utils;
import org.apache.hop.lineage.LineageDatasetNames;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.DatasetIoOperation;

/** The table a Beam Snowflake transform reads or writes, as lineage names it. */
final class SnowflakeLineage {

  private SnowflakeLineage() {}

  /**
   * The table, named as the tables of a Snowflake connection to the same server are: {@code
   * <database>.<schema>.<table>} in {@code snowflake://<server>:<port>}. Nothing without a server
   * or a table. All values are resolved.
   */
  static List<IDeclaresLineage.Declaration> table(
      DatasetIoOperation operation,
      String serverName,
      String port,
      String database,
      String schema,
      String tableName) {
    String namespace = LineageDatasetNames.snowflakeNamespace(serverName, port);
    if (namespace == null || Utils.isEmpty(tableName)) {
      return List.of();
    }
    StringBuilder name = new StringBuilder();
    for (String part : new String[] {database, schema}) {
      if (!Utils.isEmpty(part)) {
        name.append(part.trim()).append('.');
      }
    }
    name.append(tableName.trim());
    return List.of(new IDeclaresLineage.DeclaredDataset(operation, namespace, name.toString()));
  }
}
