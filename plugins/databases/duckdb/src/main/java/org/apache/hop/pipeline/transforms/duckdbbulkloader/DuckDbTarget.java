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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;

/**
 * The table the bulk loader writes to, as the user entered it, with variables resolved.
 *
 * <p>The schema may be {@code catalog.schema} for a database attached to the connection; it is
 * split at the first dot. An empty schema is the connection's current schema. DuckDB identifiers
 * are not case sensitive, so the names are compared with the database's ignoring case.
 */
public record DuckDbTarget(String catalog, String schema, String table) {

  /** A column of the table, as DuckDB describes it. */
  public record Column(String name, String type) {}

  /**
   * @param schemaName the schema, {@code catalog.schema}, or empty
   * @param tableName the table
   */
  public static DuckDbTarget of(String schemaName, String tableName) {
    String schema = StringUtils.trimToNull(schemaName);
    String table = StringUtils.trimToEmpty(tableName);
    if (schema != null && schema.contains(".")) {
      return new DuckDbTarget(
          StringUtils.substringBefore(schema, "."), StringUtils.substringAfter(schema, "."), table);
    }
    return new DuckDbTarget(null, schema, table);
  }

  /** The name to use in SQL, every part quoted. */
  public String qualifiedName() {
    StringBuilder name = new StringBuilder();
    if (catalog != null) {
      name.append(quote(catalog)).append('.');
    }
    if (schema != null) {
      name.append(quote(schema)).append('.');
    }
    return name.append(quote(table)).toString();
  }

  static String quote(String identifier) {
    return "\"" + identifier.replace("\"", "\"\"") + "\"";
  }

  /**
   * The columns of the table, in their order. Empty when there is no such table.
   *
   * @param connection a DuckDB connection
   */
  public List<Column> readColumns(Connection connection) throws SQLException {
    String sql =
        "SELECT column_name, data_type FROM duckdb_columns()"
            + " WHERE lower(database_name) = lower("
            + (catalog == null ? "current_database()" : "?")
            + ") AND lower(schema_name) = lower("
            + (schema == null ? "current_schema()" : "?")
            + ") AND lower(table_name) = lower(?)"
            + " ORDER BY column_index";
    List<Column> columns = new ArrayList<>();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      int index = 1;
      if (catalog != null) {
        statement.setString(index++, catalog);
      }
      if (schema != null) {
        statement.setString(index++, schema);
      }
      statement.setString(index, table);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          columns.add(new Column(resultSet.getString(1), resultSet.getString(2)));
        }
      }
    }
    return columns;
  }
}
