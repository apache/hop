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
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.duckdb.DuckDBConnection;

/**
 * Appends the input rows to a DuckDB table with the DuckDB appender, in one transaction: the table
 * gets all the rows or, when anything fails, none of them. The rows are passed on unchanged.
 */
public class DuckDbBulkLoader extends BaseTransform<DuckDbBulkLoaderMeta, DuckDbBulkLoaderData> {
  private static final Class<?> PKG = DuckDbBulkLoaderMeta.class;

  public DuckDbBulkLoader(
      TransformMeta transformMeta,
      DuckDbBulkLoaderMeta meta,
      DuckDbBulkLoaderData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    if (!super.init()) {
      return false;
    }
    try {
      if (Utils.isEmpty(meta.getConnection())) {
        throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Check.NoConnection"));
      }
      data.databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
      if (data.databaseMeta == null) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "DuckDbBulkLoader.Check.ConnectionNotFound", meta.getConnection()));
      }
      if (!data.databaseMeta.getIDatabase().isDuckDbVariant()) {
        throw new HopException(
            BaseMessages.getString(PKG, "DuckDbBulkLoader.Check.NotDuckDb", meta.getConnection()));
      }
      if (Utils.isEmpty(resolve(meta.getTableName()))) {
        throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Check.NoTable"));
      }

      data.db = new Database(this, this, data.databaseMeta);
      data.db.connect();
      // One transaction for the whole load: committed at the end, rolled back on any failure.
      data.db.setCommit(Integer.MAX_VALUE);
      return true;
    } catch (Exception e) {
      logError(BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.Init"), e);
      return false;
    }
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      if (first) {
        // No rows at all: a table that is to hold only this run's rows is emptied all the same.
        resolveTable();
        if (meta.isTruncateTable()) {
          truncate();
        }
      }
      finish();
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      resolveTable();
      if (meta.isTruncateTable()) {
        truncate();
      }
      prepare(getInputRowMeta());
    }

    try {
      data.appender.beginRow();
      for (DuckDbColumnWriter writer : data.writers) {
        writer.write(data.appender, row);
      }
      data.appender.endRow();
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.AppendRow", e.getMessage()), e);
    }
    incrementLinesOutput();

    putRow(getInputRowMeta(), row);
    if (checkFeedback(getLinesOutput()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "DuckDbBulkLoader.Log.LineNumber", getLinesOutput()));
    }
    return true;
  }

  /**
   * Writes the appender's last rows, then commits.
   *
   * <p>The flush has to be asked for: {@code close()} flushes too, but swallows what goes wrong
   * there (DuckDB JDBC 1.5), so a duplicate key in the last rows would leave the table without them
   * and the load reporting success. When the flush fails, the appender is left for {@link
   * #dispose()} to close, which then rolls the load back.
   */
  private void finish() throws HopException {
    if (data.appender != null) {
      try {
        data.appender.flush();
        data.appender.close();
        data.appender = null;
      } catch (SQLException e) {
        throw new HopException(
            BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.Flush", e.getMessage()), e);
      }
    }
    data.db.commit();
    data.committed = true;
  }

  /**
   * The schema may be {@code catalog.schema} for a database attached to the connection. Empty is
   * the connection's current schema.
   */
  private void resolveTable() {
    data.schemaName = StringUtils.trimToNull(resolve(meta.getSchemaName()));
    data.tableName = resolve(meta.getTableName()).trim();
  }

  private String catalogName() {
    if (data.schemaName == null || !data.schemaName.contains(".")) {
      return null;
    }
    return StringUtils.substringBefore(data.schemaName, ".");
  }

  private String schemaOnly() {
    if (data.schemaName == null) {
      return null;
    }
    return data.schemaName.contains(".")
        ? StringUtils.substringAfter(data.schemaName, ".")
        : data.schemaName;
  }

  private String qualifiedTableName() {
    StringBuilder name = new StringBuilder();
    if (catalogName() != null) {
      name.append(quoteIdentifier(catalogName())).append('.');
    }
    if (schemaOnly() != null) {
      name.append(quoteIdentifier(schemaOnly())).append('.');
    }
    return name.append(quoteIdentifier(data.tableName)).toString();
  }

  static String quoteIdentifier(String identifier) {
    return "\"" + identifier.replace("\"", "\"\"") + "\"";
  }

  private void truncate() throws HopException {
    String sql = "TRUNCATE TABLE " + qualifiedTableName();
    try (PreparedStatement statement = data.db.getConnection().prepareStatement(sql)) {
      statement.execute();
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Truncate", qualifiedTableName(), e.getMessage()),
          e);
    }
    if (isDetailed()) {
      logDetailed(sql);
    }
  }

  /** A column of the table, as DuckDB describes it. */
  record TableColumn(String name, String type) {}

  /** Looks the columns up, decides what goes into each one, and opens the appender. */
  private void prepare(IRowMeta inputRowMeta) throws HopException {
    List<TableColumn> columns = readColumns();
    if (columns.isEmpty()) {
      throw new HopException(
          BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.NoTable", qualifiedTableName()));
    }
    data.writers = writers(columns, inputRowMeta, meta.getFields());
    if (isDetailed()) {
      for (DuckDbColumnWriter writer : data.writers) {
        logDetailed(
            "Column "
                + writer.getColumnName()
                + (writer.isMapped() ? " is loaded" : " gets its default value"));
      }
    }

    try {
      Connection connection = data.db.getConnection();
      if (!connection.isWrapperFor(DuckDBConnection.class)) {
        throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.NotDuckDb"));
      }
      data.appender =
          connection
              .unwrap(DuckDBConnection.class)
              .createAppender(
                  catalogName(), data.schemaName == null ? null : schemaOnly(), data.tableName);
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Appender", qualifiedTableName(), e.getMessage()),
          e);
    }
  }

  private List<TableColumn> readColumns() throws HopException {
    String catalog = catalogName();
    String schema = schemaOnly();
    String sql =
        "SELECT column_name, data_type FROM duckdb_columns()"
            + " WHERE database_name = "
            + (catalog == null ? "current_database()" : "?")
            + " AND schema_name = "
            + (schema == null ? "current_schema()" : "?")
            + " AND lower(table_name) = lower(?)"
            + " ORDER BY column_index";
    List<TableColumn> columns = new ArrayList<>();
    try (PreparedStatement statement = data.db.getConnection().prepareStatement(sql)) {
      int index = 1;
      if (catalog != null) {
        statement.setString(index++, catalog);
      }
      if (schema != null) {
        statement.setString(index++, schema);
      }
      statement.setString(index, data.tableName);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          columns.add(new TableColumn(resultSet.getString(1), resultSet.getString(2)));
        }
      }
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Columns", qualifiedTableName(), e.getMessage()),
          e);
    }
    return columns;
  }

  /**
   * One writer for every column of the table, in the table's order, since the appender fills a
   * whole row. Without a mapping, an input field goes into the column with its name.
   */
  static List<DuckDbColumnWriter> writers(
      List<TableColumn> columns, IRowMeta inputRowMeta, List<DuckDbBulkLoaderField> fields)
      throws HopException {
    Map<String, Integer> fieldOfColumn = new HashMap<>();
    if (fields == null || fields.isEmpty()) {
      for (TableColumn column : columns) {
        int index = indexOfIgnoreCase(inputRowMeta, column.name());
        if (index >= 0) {
          fieldOfColumn.put(key(column.name()), index);
        }
      }
    } else {
      for (DuckDbBulkLoaderField field : fields) {
        String columnName =
            Utils.isEmpty(field.getColumnName()) ? field.getStreamField() : field.getColumnName();
        if (Utils.isEmpty(columnName) || Utils.isEmpty(field.getStreamField())) {
          continue;
        }
        int index = inputRowMeta.indexOfValue(field.getStreamField());
        if (index < 0) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "DuckDbBulkLoader.Check.FieldNotFound", field.getStreamField()));
        }
        if (columns.stream().noneMatch(c -> key(c.name()).equals(key(columnName)))) {
          throw new HopException(
              BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.NoColumn", columnName));
        }
        if (fieldOfColumn.put(key(columnName), index) != null) {
          throw new HopException(
              BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.ColumnTwice", columnName));
        }
      }
    }
    if (fieldOfColumn.isEmpty()) {
      throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.NothingToLoad"));
    }

    List<DuckDbColumnWriter> writers = new ArrayList<>();
    for (TableColumn column : columns) {
      Integer index = fieldOfColumn.get(key(column.name()));
      writers.add(
          index == null
              ? DuckDbColumnWriter.unmapped(column.name(), column.type())
              : DuckDbColumnWriter.mapped(
                  column.name(), column.type(), index, inputRowMeta.getValueMeta(index)));
    }
    return writers;
  }

  /** DuckDB identifiers are not case sensitive. */
  private static String key(String name) {
    return name.toLowerCase(Locale.ROOT);
  }

  private static int indexOfIgnoreCase(IRowMeta rowMeta, String name) {
    for (int i = 0; i < rowMeta.size(); i++) {
      if (rowMeta.getValueMeta(i).getName().equalsIgnoreCase(name)) {
        return i;
      }
    }
    return -1;
  }

  @Override
  public void dispose() {
    if (data.appender != null) {
      try {
        data.appender.close();
      } catch (SQLException e) {
        // The load failed already; the rollback below takes the rows back out.
        logDetailed("Closing the appender after a failure: " + e.getMessage());
      }
      data.appender = null;
    }
    if (data.db != null) {
      try {
        if (!data.committed) {
          data.db.rollback();
        }
      } catch (Exception e) {
        logError(BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.Rollback"), e);
      } finally {
        data.db.disconnect();
        data.db = null;
      }
    }
    super.dispose();
  }
}
