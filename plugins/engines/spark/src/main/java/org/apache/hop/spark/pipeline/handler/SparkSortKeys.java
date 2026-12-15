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

package org.apache.hop.spark.pipeline.handler;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.spark.core.SparkHopColumns;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;

/**
 * The keys a transform sorts rows on, as Hop compares them ({@link SparkHopColumns#sortKey}). Spark
 * works out an expression it sorts on again for every comparison. A key that is trimmed, padded or
 * compared without case is therefore a column of its own, worked out once per row; any other key is
 * cheaper as it is than as a second copy of the value in every row.
 */
class SparkSortKeys {

  private final String prefix;
  private final Map<String, Column> columns = new LinkedHashMap<>();

  /**
   * @param prefix the start of the names of the key columns, which no field has
   */
  SparkSortKeys(String prefix) {
    this.prefix = prefix;
  }

  /** The key to sort on, with the case of the field itself. */
  Column key(Column value, IValueMeta valueMeta) {
    return key(value, valueMeta, valueMeta == null || !valueMeta.isCaseInsensitive());
  }

  /** The key to sort on, for the rows {@link #addTo} gives. */
  Column key(Column value, IValueMeta valueMeta, boolean caseSensitive) {
    Column key = SparkHopColumns.sortKey(value, valueMeta, caseSensitive);
    if (valueMeta == null
        || !valueMeta.isString()
        || caseSensitive && SparkHopColumns.isReadAsIs(valueMeta)) {
      return key;
    }
    String name = prefix + columns.size();
    columns.put(name, key);
    return functions.col(name);
  }

  /** The rows with the columns of the keys. */
  Dataset<Row> addTo(Dataset<Row> rows) {
    return columns.isEmpty() ? rows : rows.withColumns(columns);
  }

  /** The sorted rows without the columns of the keys. */
  Dataset<Row> dropFrom(Dataset<Row> rows) {
    return columns.isEmpty() ? rows : rows.drop(columns.keySet().toArray(new String[0]));
  }
}
