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
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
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
      if (getTransformMeta().getCopies(this) > 1) {
        // Every copy would load and commit in a transaction of its own, and truncate on its own.
        throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Check.Copies"));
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
    if (row == null && isStopped()) {
      // The pipeline was stopped, or another transform failed and stopped it: that is not the end
      // of the input. Nothing is committed, so dispose() rolls the load and the truncate back.
      logBasic(BaseMessages.getString(PKG, "DuckDbBulkLoader.Log.StoppedRolledBack"));
      return false;
    }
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
   * there (DuckDB JDBC 1.5 and 2.0), so a duplicate key in the last rows would leave the table
   * without them and the load reporting success. When the flush fails, the appender is left for
   * {@link #dispose()} to close, which then rolls the load back.
   */
  private void finish() throws HopException {
    if (isStopped()) {
      return;
    }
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

  private void resolveTable() {
    data.target = DuckDbTarget.of(resolve(meta.getSchemaName()), resolve(meta.getTableName()));
  }

  @SuppressWarnings("java:S2077") // quoted identifiers, the table name comes from the pipeline
  private void truncate() throws HopException {
    String sql = "TRUNCATE TABLE " + data.target.qualifiedName();
    try (PreparedStatement statement = data.db.getConnection().prepareStatement(sql)) {
      statement.execute();
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Truncate", data.target.qualifiedName(), e.getMessage()),
          e);
    }
    if (isDetailed()) {
      logDetailed(sql);
    }
  }

  /** Looks the columns up, decides what goes into each one, and opens the appender. */
  private void prepare(IRowMeta inputRowMeta) throws HopException {
    List<DuckDbTarget.Column> columns = readColumns();
    if (columns.isEmpty()) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.NoTable", data.target.qualifiedName()));
    }
    data.writers = writers(columns, inputRowMeta, meta.getFields());
    for (DuckDbColumnWriter writer : data.writers) {
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG,
                writer.isMapped()
                    ? "DuckDbBulkLoader.Log.ColumnLoaded"
                    : "DuckDbBulkLoader.Log.ColumnDefault",
                writer.getColumnName()));
      }
      writer.setOnFirstRounding(
          value ->
              logDetailed(
                  BaseMessages.getString(
                      PKG,
                      "DuckDbBulkLoader.Log.Rounded",
                      writer.getColumnName(),
                      writer.getColumnType(),
                      value.toPlainString())));
    }

    try {
      Connection connection = data.db.getConnection();
      if (!connection.isWrapperFor(DuckDBConnection.class)) {
        throw new HopException(BaseMessages.getString(PKG, "DuckDbBulkLoader.Error.NotDuckDb"));
      }
      data.appender =
          connection
              .unwrap(DuckDBConnection.class)
              .createAppender(data.target.catalog(), data.target.schema(), data.target.table());
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Appender", data.target.qualifiedName(), e.getMessage()),
          e);
    }
  }

  private List<DuckDbTarget.Column> readColumns() throws HopException {
    try {
      return data.target.readColumns(data.db.getConnection());
    } catch (SQLException e) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "DuckDbBulkLoader.Error.Columns", data.target.qualifiedName(), e.getMessage()),
          e);
    }
  }

  /**
   * One writer for every column of the table, in the table's order, since the appender fills a
   * whole row. Without a mapping, an input field goes into the column with its name.
   */
  static List<DuckDbColumnWriter> writers(
      List<DuckDbTarget.Column> columns, IRowMeta inputRowMeta, List<DuckDbBulkLoaderField> fields)
      throws HopException {
    Map<String, Integer> fieldOfColumn = fieldOfColumn(columns, inputRowMeta, fields);
    List<DuckDbColumnWriter> writers = new ArrayList<>();
    for (DuckDbTarget.Column column : columns) {
      Integer index = fieldOfColumn.get(key(column.name()));
      writers.add(
          index == null
              ? DuckDbColumnWriter.unmapped(column.name(), column.type())
              : DuckDbColumnWriter.mapped(
                  column.name(), column.type(), index, inputRowMeta.getValueMeta(index)));
    }
    return writers;
  }

  /**
   * Which input field goes into which column: the index of the field by the lower case name of the
   * column. Without a mapping, an input field goes into the column with its name.
   *
   * @throws HopException when the mapping names a field or column that is not there, loads two
   *     fields into one column, or loads nothing at all
   */
  static Map<String, Integer> fieldOfColumn(
      List<DuckDbTarget.Column> columns, IRowMeta inputRowMeta, List<DuckDbBulkLoaderField> fields)
      throws HopException {
    Map<String, Integer> fieldOfColumn = new HashMap<>();
    if (fields == null || fields.isEmpty()) {
      for (DuckDbTarget.Column column : columns) {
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
    return fieldOfColumn;
  }

  /** DuckDB identifiers are not case sensitive. */
  static String key(String name) {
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
        logDetailed(
            BaseMessages.getString(PKG, "DuckDbBulkLoader.Log.AppenderClosed", e.getMessage()));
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
