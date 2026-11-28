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

package org.apache.hop.databases.h2;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.core.database.types.ColumnContext;
import org.apache.hop.core.database.types.DatabaseTypes;
import org.apache.hop.core.database.types.IDatabaseTypeRule;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;

/** Contains H2 specific information through static final members */
@DatabaseMetaPlugin(
    type = "H2",
    typeDescription = "H2",
    documentationUrl = "/database/databases/h2.html",
    classLoaderGroup = "h2-db",
    image = "h2.svg")
@GuiPlugin(id = "GUI-H2DatabaseMeta")
public class H2DatabaseMeta extends BaseDatabaseMeta implements IDatabase {

  private static final List<IDatabaseTypeRule> TYPE_RULES =
      DatabaseTypes.rules()
          // H2 has both of these as column types of its own.
          .write(IValueMeta.TYPE_UUID)
          .as("UUID")
          .write(IValueMeta.TYPE_JSON)
          .as("JSON")
          .build();

  @Override
  public List<IDatabaseTypeRule> getTypeRules() {
    return TYPE_RULES;
  }

  @Override
  public String getLimitClause(int nrRows) {
    return " LIMIT " + nrRows;
  }

  @Override
  public int[] getAccessTypeList() {
    return new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE};
  }

  /**
   * @see IDatabase#getNotFoundTK(boolean)
   */
  @Override
  public int getNotFoundTK(boolean useAutoinc) {
    return super.getNotFoundTK(useAutoinc);
  }

  @Override
  public String getDriverClass() {
    return "org.h2.Driver";
  }

  @Override
  public DriverDownload getDriverDownload() {
    return DriverDownload.builder()
        .mavenCoordinate("com.h2database:h2")
        .defaultVersion("2.5.252")
        .licenseCategory("B")
        .licenseName("EPL-1.0 / MPL-2.0")
        .licenseUrl("https://www.h2database.com/html/license.html")
        .vendor("H2 Database Engine")
        .vendorUrl("https://www.h2database.com/")
        .build();
  }

  @Override
  public int getDefaultDatabasePort() {
    if (getAccessType() == DatabaseMeta.TYPE_ACCESS_NATIVE) {
      return 8082;
    }
    return -1;
  }

  @Override
  public String getURL(String hostname, String port, String databaseName) {
    // If the database is an in-memory DB or if there is no valid port and hostname, go embedded
    //
    if ((databaseName != null && databaseName.startsWith("mem:"))
        || ((Utils.isEmpty(port) || "-1".equals(port)) && Utils.isEmpty(hostname))) {
      return "jdbc:h2:" + databaseName;
    } else {
      // Connect over TCP/IP
      //
      return "jdbc:h2:tcp://" + hostname + ":" + port + "/" + databaseName;
    }
  }

  /**
   * Checks whether the command setFetchSize() is supported by the JDBC driver...
   *
   * @return true is setFetchSize() is supported!
   */
  @Override
  public boolean isFetchSizeSupported() {
    return true;
  }

  /**
   * @return true if the database supports bitmap indexes
   */
  @Override
  public boolean isSupportsBitmapIndex() {
    return false;
  }

  @Override
  public boolean isSupportsAutoInc() {
    return true;
  }

  @Override
  public boolean isSupportsGetBlob() {
    return true;
  }

  @Override
  public boolean isSupportsSetCharacterStream() {
    return false;
  }

  /**
   * Generates the SQL statement to add a column to the specified table For this generic type, i set
   * it to the most common possibility.
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoinc whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to add a column to the specified table
   */
  @Override
  public String getAddColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return "ALTER TABLE "
        + tableName
        + " ADD "
        + getColumnDefinition(v, tk, pk, useAutoinc, true, false, ColumnContext.Purpose.ADD_COLUMN);
  }

  /**
   * Generates the SQL statement to modify a column in the specified table
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoinc whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to modify a column in the specified table
   */
  @Override
  public String getModifyColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return "ALTER TABLE "
        + tableName
        + " ALTER "
        + getColumnDefinition(
            v, tk, pk, useAutoinc, true, false, ColumnContext.Purpose.MODIFY_COLUMN);
  }

  @Override
  public String getFieldDefinition(
      IValueMeta v, String tk, String pk, boolean useAutoinc, boolean addFieldName, boolean addCr) {
    String retval = "";

    String fieldName = v.getName();
    int length = v.getLength();
    int precision = v.getPrecision();

    if (addFieldName) {
      retval += fieldName + " ";
    }

    int type = v.getType();
    switch (type) {
      case IValueMeta.TYPE_TIMESTAMP, IValueMeta.TYPE_DATE:
        retval += "TIMESTAMP";
        break;
      case IValueMeta.TYPE_BOOLEAN:
        if (isSupportsBooleanDataType()) {
          retval += "BOOLEAN";
        } else {
          retval += "CHAR(1)";
        }
        break;
      case IValueMeta.TYPE_NUMBER, IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_BIGNUMBER:
        if (fieldName.equalsIgnoreCase(tk)
            || // Technical key
            fieldName.equalsIgnoreCase(pk) // Primary key
        ) {
          retval += "IDENTITY";
        } else {
          switch (type) {
            case IValueMeta.TYPE_INTEGER -> {
              if (length < 3) {
                retval += "TINYINT";
              } else if (length < 5) {
                retval += "SMALLINT";
              } else if (length < 10) {
                retval += "INT";
              } else if (length < 20) {
                retval += "BIGINT";
              } else {
                retval += "DECIMAL(" + length + ")";
              }
            }
            case IValueMeta.TYPE_BIGNUMBER -> {
              int len = (length < 1) ? 16 : length;
              int p = (precision < 1) ? 16 : precision;
              retval += "DECIMAL(" + len + "," + p + ")";
            }
            default -> retval += "DOUBLE PRECISION";
          }
        }
        break;
      case IValueMeta.TYPE_STRING:
        if (length >= DatabaseMeta.CLOB_LENGTH) {
          retval += "TEXT";
        } else {
          retval += "VARCHAR";
          if (length > 0) {
            retval += "(" + length;
          } else {
            // http://www.h2database.com/html/datatypes.html#varchar_type
            retval += "(" + Integer.MAX_VALUE;
          }
          retval += ")";
        }
        break;
      case IValueMeta.TYPE_BINARY:
        retval += "BLOB";
        break;
      default:
        retval += "UNKNOWN";
        break;
    }

    if (addCr) {
      retval += Const.CR;
    }

    return retval;
  }

  @Override
  public String[] getReservedWords() {
    return new String[] {
      "CURRENT_TIMESTAMP",
      "CURRENT_TIME",
      "CURRENT_DATE",
      "CROSS",
      "DISTINCT",
      "EXCEPT",
      "EXISTS",
      "FROM",
      "FOR",
      "FALSE",
      "FULL",
      "GROUP",
      "HAVING",
      "INNER",
      "INTERSECT",
      "IS",
      "JOIN",
      "LIKE",
      "MINUS",
      "NATURAL",
      "NOT",
      "NULL",
      "ON",
      "ORDER",
      "PRIMARY",
      "ROWNUM",
      "SELECT",
      "SYSDATE",
      "SYSTIME",
      "SYSTIMESTAMP",
      "TODAY",
      "TRUE",
      "UNION",
      "WHERE",
    };
  }

  /**
   * Most databases allow you to retrieve result metadata by preparing a SELECT statement.
   *
   * @return true if the database supports retrieval of query metadata from a prepared statement.
   *     False if the query needs to be executed first.
   */
  @Override
  public boolean isSupportsPreparedStatementMetadataRetrieval() {
    return false;
  }

  @Override
  public boolean isSupportsSequences() {
    return true;
  }

  /**
   * H2 takes the single word NOMAXVALUE that {@link BaseDatabaseMeta} supplies, and rejects the
   * MAXVALUE -1 that Hop would write for an unbounded sequence otherwise.
   */
  @Override
  public boolean isSupportsSequenceNoMaxValueOption() {
    return true;
  }

  @Override
  public String getSqlListOfSequences() {
    return "SELECT SEQUENCE_NAME FROM INFORMATION_SCHEMA.SEQUENCES"
        + " ORDER BY SEQUENCE_SCHEMA, SEQUENCE_NAME";
  }

  /** The standard form takes an identifier, so a quoted or schema qualified name works as it is. */
  @Override
  public String getSqlNextSequenceValue(String sequenceName) {
    return "SELECT NEXT VALUE FOR " + sequenceName;
  }

  @Override
  public String getSqlCurrentSequenceValue(String sequenceName) {
    return "SELECT CURRENT VALUE FOR " + sequenceName;
  }

  @Override
  public String getSqlSequenceExists(String sequenceName) {
    // The name arrives the way getQuotedSchemaTableCombination built it, so it can carry a schema.
    List<String> parts = splitQualifiedName(sequenceName.toUpperCase(Locale.ROOT));
    StringBuilder sql =
        new StringBuilder("SELECT SEQUENCE_NAME FROM INFORMATION_SCHEMA.SEQUENCES WHERE ")
            // H2 folds an unquoted identifier to upper case, so a lookup cannot be case-sensitive.
            .append("UPPER(SEQUENCE_NAME) = ")
            .append(quoteSqlString(parts.getLast()));
    if (parts.size() > 1) {
      sql.append(" AND UPPER(SEQUENCE_SCHEMA) = ")
          .append(quoteSqlString(parts.get(parts.size() - 2)));
    }
    return sql.toString();
  }

  /**
   * Splits a qualified name into its parts, on the dots outside a quoted identifier, and gives
   * every part back the way the catalog holds it: unquoted.
   */
  private static List<String> splitQualifiedName(String name) {
    List<String> parts = new ArrayList<>();
    StringBuilder part = new StringBuilder();
    boolean quoted = false;
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      if (c == '"') {
        // Two quotes within a quoted identifier stand for one quote in the name itself.
        if (quoted && i + 1 < name.length() && name.charAt(i + 1) == '"') {
          part.append('"');
          i++;
        } else {
          quoted = !quoted;
        }
      } else if (c == '.' && !quoted) {
        parts.add(part.toString().trim());
        part.setLength(0);
      } else {
        part.append(c);
      }
    }
    parts.add(part.toString().trim());
    return parts;
  }

  /**
   * Measured with H2 2.5 in memory, file and TCP server mode: the driver runs every row of a failed
   * batch and marks the failed ones.
   */
  @Override
  public BatchFailureContract getBatchFailureContract() {
    if (getClass() != H2DatabaseMeta.class) {
      return null;
    }
    return BatchFailureContract.MARKS_FAILED_ROWS;
  }

  /**
   * H2 2.x runs the standard MERGE with a {@code VALUES} source and infers the parameter types from
   * the target columns, also with several source rows. It has no {@code ON CONFLICT}. Several rows
   * go in one statement for INSERT and MERGE only: an UPDATE (as a MERGE with only {@code WHEN
   * MATCHED}) or a DELETE with a row value {@code IN} list of 100 rows was measured 1.7x and 1.4x
   * slower than one row per statement on an in-process database, which has no round trips to save.
   * Checked by {@code H2MergeTest} and {@code H2DmlTest}.
   *
   * <p>Only declared for this dialect itself, not for the ones that extend it.
   */
  @Override
  public DmlSyntax getDmlSyntax() {
    if (getClass() != H2DatabaseMeta.class) {
      return null;
    }
    // H2 refuses a statement of more than 100,000 parameters (Constants.MAX_PARAMETER_INDEX).
    return DmlSyntax.builder()
        .rowSource(DmlSyntax.RowSource.VALUES)
        .upsert(DmlSyntax.Upsert.of(UpsertForm.MERGE).withMultiRow(true))
        .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
        .maxParameters(100_000)
        .build();
  }
}
