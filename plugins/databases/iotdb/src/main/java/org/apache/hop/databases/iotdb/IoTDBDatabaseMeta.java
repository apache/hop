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

package org.apache.hop.databases.iotdb;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.types.ColumnContext;
import org.apache.hop.core.database.types.DatabaseTypes;
import org.apache.hop.core.database.types.IDatabaseTypeRule;
import org.apache.hop.core.database.types.IValueBinding;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;

/**
 * Apache IoTDB connections using the JDBC table model.
 *
 * <p>The driver only selects the table model when the connection URL requests it; its default is
 * the tree model. The URL therefore appends {@code sql_dialect=table}.
 *
 * <p>IoTDB tables are created in IoTDB with TIME, TAG and FIELD columns. Hop's generic table
 * creation cannot express those categories, so tables are created before a pipeline writes to them.
 * Columns added later become FIELD columns. IoTDB has no transactions and no auto-increment
 * columns. UPDATE only changes ATTRIBUTE columns; it cannot change TIME, TAG or FIELD columns.
 */
@DatabaseMetaPlugin(
    type = "IOTDB",
    typeDescription = "Apache IoTDB",
    documentationUrl = "/database/databases/iotdb.html",
    classLoaderGroup = "iotdb-db")
@GuiPlugin(id = "GUI-IoTDBDatabaseMeta")
public class IoTDBDatabaseMeta extends BaseDatabaseMeta implements IDatabase {

  private static final String JDBC_URL_PREFIX = "jdbc:iotdb://";
  private static final String DRIVER_CLASS = "org.apache.iotdb.jdbc.IoTDBDriver";
  private static final String TABLE_DIALECT_OPTION = "sql_dialect=table";
  private static final int DEFAULT_PORT = 6667;

  /**
   * IoTDB has no fixed-point decimal type. Hop BigNumber values are written as DOUBLE, the widest
   * numeric column the table model provides.
   */
  private static final IValueBinding BIG_NUMBER_AS_DOUBLE =
      new IValueBinding() {
        @Override
        public Object read(IDatabase database, IValueMeta valueMeta, ResultSet resultSet, int index)
            throws SQLException {
          return resultSet.getBigDecimal(index);
        }

        @Override
        public void write(
            IDatabase database,
            IValueMeta valueMeta,
            PreparedStatement preparedStatement,
            int index,
            Object value)
            throws SQLException, HopValueException {
          if (valueMeta.isNull(value)) {
            preparedStatement.setNull(index, Types.DOUBLE);
          } else {
            preparedStatement.setDouble(index, valueMeta.getNumber(value));
          }
        }
      };

  /**
   * The driver reads a DATE column through {@code getTimestamp()} as epoch milliseconds, while
   * {@code getDate()} decodes the stored date. Hop also uses this binding to write Hop Date values,
   * so the write stays on {@code setTimestamp()} to keep the time part of the value.
   */
  private static final IValueBinding DATE_COLUMN =
      new IValueBinding() {
        @Override
        public Object read(IDatabase database, IValueMeta valueMeta, ResultSet resultSet, int index)
            throws SQLException {
          return resultSet.getDate(index);
        }

        @Override
        public void write(
            IDatabase database,
            IValueMeta valueMeta,
            PreparedStatement preparedStatement,
            int index,
            Object value)
            throws SQLException, HopValueException {
          if (valueMeta.isNull(value)) {
            preparedStatement.setNull(index, Types.TIMESTAMP);
            return;
          }
          Timestamp timestamp =
              value instanceof Timestamp existing
                  ? existing
                  : new Timestamp(valueMeta.getInteger(value));
          preparedStatement.setTimestamp(index, timestamp);
        }
      };

  private static final List<IDatabaseTypeRule> TYPE_RULES =
      DatabaseTypes.rules()
          .readNative("BOOLEAN")
          .as(IValueMeta.TYPE_BOOLEAN)
          .readNative("INT32", "INT64")
          .as(IValueMeta.TYPE_INTEGER)
          .readNative("FLOAT", "DOUBLE")
          .as(IValueMeta.TYPE_NUMBER)
          .readNative("STRING", "TEXT")
          .as(IValueMeta.TYPE_STRING)
          .readNative("BLOB")
          .as(IValueMeta.TYPE_BINARY)
          .readNative("TIMESTAMP")
          .as(IValueMeta.TYPE_TIMESTAMP)
          .readNative("DATE")
          .bind(DATE_COLUMN)
          .as(IValueMeta.TYPE_DATE)
          .write(IValueMeta.TYPE_BOOLEAN)
          .as("BOOLEAN")
          .write(IValueMeta.TYPE_INTEGER)
          .as("INT64")
          .write(IValueMeta.TYPE_NUMBER)
          .as("DOUBLE")
          .write(IValueMeta.TYPE_BIGNUMBER)
          .as("DOUBLE")
          .write(IValueMeta.TYPE_STRING)
          .as("STRING")
          .write(IValueMeta.TYPE_BINARY)
          .as("BLOB")
          .write(IValueMeta.TYPE_DATE)
          .as("TIMESTAMP")
          .write(IValueMeta.TYPE_TIMESTAMP)
          .as("TIMESTAMP")
          .bind(IValueMeta.TYPE_BIGNUMBER, BIG_NUMBER_AS_DOUBLE)
          .build();

  @Override
  public List<IDatabaseTypeRule> getTypeRules() {
    return TYPE_RULES;
  }

  @Override
  public int[] getAccessTypeList() {
    return new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE};
  }

  @Override
  public int getDefaultDatabasePort() {
    if (getAccessType() == DatabaseMeta.TYPE_ACCESS_NATIVE) {
      return DEFAULT_PORT;
    }
    return -1;
  }

  @Override
  public String getDriverClass() {
    return DRIVER_CLASS;
  }

  @Override
  public DriverDownload getDriverDownload() {
    // Install the self-contained archive so the driver does not depend on its POM dependency graph.
    return DriverDownload.builder()
        .mavenCoordinate("org.apache.iotdb:iotdb-jdbc:jar:jar-with-dependencies")
        .defaultVersion("2.0.12")
        .licenseCategory("A")
        .licenseName("Apache-2.0")
        .licenseUrl("https://www.apache.org/licenses/LICENSE-2.0.txt")
        .vendor("Apache IoTDB")
        .vendorUrl("https://iotdb.apache.org/")
        .excludes(List.of("*:*"))
        .build();
  }

  @Override
  public String getURL(String hostname, String port, String databaseName) {
    StringBuilder url = new StringBuilder(JDBC_URL_PREFIX).append(hostname);
    url.append(':').append(Utils.isEmpty(port) ? DEFAULT_PORT : port);
    if (!Utils.isEmpty(databaseName)) {
      url.append('/').append(databaseName);
    }
    return url.append("?").append(TABLE_DIALECT_OPTION).toString();
  }

  @Override
  public String getExtraOptionSeparator() {
    return "&";
  }

  @Override
  public String getExtraOptionIndicator() {
    return "?";
  }

  @Override
  public String getExtraOptionsHelpText() {
    return "https://iotdb.apache.org/";
  }

  @Override
  public String getFieldDefinition(
      IValueMeta v, String tk, String pk, boolean useAutoinc, boolean addFieldName, boolean addCr) {
    if (v == null) {
      return null;
    }

    String columnType =
        switch (v.getType()) {
          case IValueMeta.TYPE_BOOLEAN -> "BOOLEAN";
          case IValueMeta.TYPE_INTEGER -> "INT64";
          case IValueMeta.TYPE_NUMBER, IValueMeta.TYPE_BIGNUMBER -> "DOUBLE";
          case IValueMeta.TYPE_DATE -> "TIMESTAMP";
          case IValueMeta.TYPE_TIMESTAMP -> "TIMESTAMP";
          case IValueMeta.TYPE_STRING -> "STRING";
          case IValueMeta.TYPE_BINARY -> "BLOB";
          default -> "UNKNOWN";
        };

    StringBuilder definition = new StringBuilder();
    if (addFieldName) {
      definition.append(v.getName()).append(' ');
    }
    definition.append(columnType);
    if (addCr) {
      definition.append(Const.CR);
    }
    return definition.toString();
  }

  @Override
  public String getAddColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return "ALTER TABLE "
        + tableName
        + " ADD COLUMN "
        + getColumnDefinition(v, tk, pk, useAutoinc, true, false, ColumnContext.Purpose.ADD_COLUMN);
  }

  @Override
  public String getModifyColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return "ALTER TABLE "
        + tableName
        + " ALTER COLUMN "
        + v.getName()
        + " SET DATA TYPE "
        + getColumnDefinition(
            v, tk, pk, useAutoinc, false, false, ColumnContext.Purpose.MODIFY_COLUMN);
  }

  @Override
  public String getDropColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return "ALTER TABLE " + tableName + " DROP COLUMN " + v.getName();
  }

  @Override
  public String getTruncateTableStatement(String tableName) {
    return "DELETE FROM " + tableName;
  }

  @Override
  public boolean isSupportsSetCharacterStream() {
    return false;
  }

  @Override
  public boolean isSupportsSchemas() {
    return true;
  }

  @Override
  public boolean isSupportsCatalogs() {
    return false;
  }

  @Override
  public boolean isSupportsAutoInc() {
    return false;
  }

  @Override
  public boolean isSupportsAutoGeneratedKeys() {
    return false;
  }

  @Override
  public boolean isSupportsBatchUpdates() {
    return false;
  }

  /** The driver has no result metadata on a prepared statement until the query has run. */
  @Override
  public boolean isSupportsPreparedStatementMetadataRetrieval() {
    return false;
  }

  @Override
  public boolean isSupportsTransactions() {
    return false;
  }

  @Override
  public boolean isSupportsSequences() {
    return false;
  }

  @Override
  public boolean isSupportsBitmapIndex() {
    return false;
  }

  @Override
  public boolean isSupportsSynonyms() {
    return false;
  }

  @Override
  public boolean isRequiringTransactionsOnQueries() {
    return false;
  }

  @Override
  public String[] getReservedWords() {
    return new String[] {
      "ALTER",
      "AND",
      "AS",
      "BETWEEN",
      "BY",
      "CASE",
      "CAST",
      "CONSTRAINT",
      "CREATE",
      "CROSS",
      "CUBE",
      "CURRENT_CATALOG",
      "CURRENT_DATE",
      "CURRENT_ROLE",
      "CURRENT_SCHEMA",
      "CURRENT_TIME",
      "CURRENT_TIMESTAMP",
      "CURRENT_USER",
      "DEALLOCATE",
      "DELETE",
      "DESCRIBE",
      "DISTINCT",
      "DROP",
      "ELSE",
      "END",
      "ESCAPE",
      "EXCEPT",
      "EXISTS",
      "EXTRACT",
      "FALSE",
      "FILL",
      "FOR",
      "FROM",
      "FULL",
      "GROUP",
      "GROUPING",
      "HAVING",
      "IN",
      "INNER",
      "INSERT",
      "INTERSECT",
      "INTO",
      "IS",
      "JOIN",
      "JSON_ARRAY",
      "JSON_EXISTS",
      "JSON_OBJECT",
      "JSON_QUERY",
      "JSON_TABLE",
      "JSON_VALUE",
      "LEFT",
      "LIKE",
      "LISTAGG",
      "LOCALTIME",
      "LOCALTIMESTAMP",
      "NATURAL",
      "NORMALIZE",
      "NOT",
      "NULL",
      "ON",
      "OR",
      "ORDER",
      "OUTER",
      "PREPARE",
      "RECURSIVE",
      "RIGHT",
      "ROLLUP",
      "SELECT",
      "SET",
      "SHOW",
      "SKIP",
      "TABLE",
      "THEN",
      "TRIM",
      "TRUE",
      "UESCAPE",
      "UNION",
      "UNNEST",
      "UPDATE",
      "USE",
      "USING",
      "VALUES",
      "WHEN",
      "WHERE",
      "WITH"
    };
  }

  @Override
  public void addDefaultOptions() {
    setSupportsBooleanDataType(true);
    setSupportsTimestampDataType(true);
  }
}
