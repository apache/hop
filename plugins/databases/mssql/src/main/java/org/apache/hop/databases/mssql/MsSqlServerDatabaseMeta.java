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

package org.apache.hop.databases.mssql;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.dml.DmlColumns;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.core.database.types.ColumnContext;
import org.apache.hop.core.database.types.DatabaseTypes;
import org.apache.hop.core.database.types.IDatabaseTypeRule;
import org.apache.hop.core.database.types.JdbcDateValues;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.metadata.api.HopMetadataProperty;

/** Contains MS SQL specific information through static final members */
@DatabaseMetaPlugin(
    type = "MSSQL",
    typeDescription = "MS SQL Server",
    image = "microsoft-sql.svg",
    documentationUrl = "/database/databases/mssql.html",
    classLoaderGroup = "mssql-db")
@GuiPlugin(id = "GUI-MSSQLServerDatabaseMeta")
public class MsSqlServerDatabaseMeta extends BaseDatabaseMeta implements IDatabase {

  /** SQL Server NVARCHAR(n) / NCHAR(n) stop at 4000 UTF-16 code units. */
  private static final int MAX_NVARCHAR_LENGTH = 4000;

  private static final List<IDatabaseTypeRule> TYPE_RULES =
      DatabaseTypes.rules()
          // SQL Server spells a UUID UNIQUEIDENTIFIER, and grew a JSON type in 2025: a server
          // older than that says so through its type list and the column becomes NVARCHAR. There
          // is no address type at all, so an address falls back to text on its own.
          .write(IValueMeta.TYPE_UUID)
          .as("UNIQUEIDENTIFIER")
          .write(IValueMeta.TYPE_JSON)
          .as("JSON")
          .write(IValueMeta.TYPE_DATE, IValueMeta.TYPE_TIMESTAMP)
          .as(MsSqlServerDatabaseMeta::dateTimeColumnType)
          .write(IValueMeta.TYPE_STRING)
          .as(MsSqlServerDatabaseMeta::stringColumnType)
          // SQL Server 2025 has a VECTOR type, and its dimension is not optional: there is no
          // spelling for a vector of unknown length, so one without a dimension is left to fall
          // back to text rather than written as a column the server would reject.
          .write(IValueMeta.TYPE_VECTOR)
          .where(v -> v.getLength() > 0)
          .as(v -> "VECTOR(" + v.getLength() + ")")
          .build();

  @Override
  public List<IDatabaseTypeRule> getTypeRules() {
    return TYPE_RULES;
  }

  /**
   * SQL Server date/time spelling. Preserve DATE/TIME/DATETIME2 when the original JDBC type is
   * known; new Hop Date fields stay DATETIME, new Timestamp fields become DATETIME2.
   */
  static String dateTimeColumnType(IValueMeta valueMeta) {
    // Hop type first: a DATE column the user converted to Timestamp must keep the time.
    if (valueMeta.getType() == IValueMeta.TYPE_TIMESTAMP
        || "datetime2".equalsIgnoreCase(valueMeta.getOriginalColumnTypeName())) {
      return "DATETIME2";
    }
    int original = valueMeta.getOriginalColumnType();
    if (original == Types.DATE) {
      return "DATE";
    }
    if (original == Types.TIME) {
      return "TIME";
    }
    return "DATETIME";
  }

  /**
   * SQL Server string spelling. National-character source columns stay NVARCHAR/NCHAR; long strings
   * use VARCHAR(MAX) rather than the deprecated TEXT type.
   */
  static String stringColumnType(IValueMeta valueMeta) {
    int length = valueMeta.getLength();
    if (isNationalString(valueMeta)) {
      if (valueMeta.getOriginalColumnType() == Types.NCHAR
          && length > 0
          && length <= MAX_NVARCHAR_LENGTH) {
        return "NCHAR(" + length + ")";
      }
      if (length > 0 && length <= MAX_NVARCHAR_LENGTH) {
        return "NVARCHAR(" + length + ")";
      }
      if (length <= 0) {
        return "NVARCHAR(100)";
      }
      return "NVARCHAR(MAX)";
    }
    if (length > 0 && length < 8000) {
      return "VARCHAR(" + length + ")";
    }
    if (length <= 0) {
      return "VARCHAR(100)";
    }
    return "VARCHAR(MAX)";
  }

  private static boolean isNationalString(IValueMeta valueMeta) {
    int original = valueMeta.getOriginalColumnType();
    if (original == Types.NCHAR
        || original == Types.NVARCHAR
        || original == Types.LONGNVARCHAR
        || original == Types.NCLOB) {
      return true;
    }
    String typeName = valueMeta.getOriginalColumnTypeName();
    if (typeName == null) {
      return false;
    }
    String upper = typeName.toUpperCase(Locale.ROOT);
    return upper.startsWith("NCHAR") || upper.startsWith("NVARCHAR") || upper.startsWith("NTEXT");
  }

  /** SQL Server 2025, which is major version 17, is the first with a JSON type. */
  private static final int FIRST_VERSION_WITH_JSON = 17;

  /** SQL Server 2025 is also the first with a VECTOR type. */
  private static final int FIRST_VERSION_WITH_VECTOR = 17;

  @Override
  public boolean isColumnTypeAvailable(String columnType) {
    if ("JSON".equals(columnType)) {
      return serverIsAtLeast(FIRST_VERSION_WITH_JSON);
    }
    if ("VECTOR".equals(columnType)) {
      return serverIsAtLeast(FIRST_VERSION_WITH_VECTOR);
    }
    return true;
  }

  /**
   * SQL Server limits rows with TOP, between SELECT and the column list.
   *
   * <p>Inherited by the native dialect, which shares this syntax.
   */
  @Override
  public String getLimitClausePrefix(int nrRows) {
    return " TOP " + nrRows;
  }

  public static final String CONST_ALTER_TABLE = "ALTER TABLE ";

  @GuiWidgetElement(
      id = "instanceName",
      order = "20",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.label.SQLServerInstance")
  @HopMetadataProperty
  private String instanceName;

  public String getInstanceName() {
    return instanceName;
  }

  public void setInstanceName(String instanceName) {
    this.instanceName = instanceName;
  }

  @GuiWidgetElement(
      id = "usingDoubleDigit",
      order = "22",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n:org.apache.hop.ui.core.database:DatabaseDialog.label.UseDoubleDecimalSeparator")
  @HopMetadataProperty
  private boolean usingDoubleDigit;

  /**
   * Gets usingDoubleDigit
   *
   * @return value of usingDoubleDigit
   */
  public boolean isUsingDoubleDigit() {
    return usingDoubleDigit;
  }

  /**
   * @param usingDoubleDigit The usingDoubleDigit to set
   */
  public void setUsingDoubleDigit(boolean usingDoubleDigit) {
    this.usingDoubleDigit = usingDoubleDigit;
  }

  @Override
  public boolean isSupportsCatalogs() {
    return false;
  }

  @Override
  public int[] getAccessTypeList() {
    return new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE};
  }

  @Override
  public int getDefaultDatabasePort() {
    if (getAccessType() == DatabaseMeta.TYPE_ACCESS_NATIVE) {
      return 1433;
    }
    return -1;
  }

  @Override
  public String getDriverClass() {
    return "net.sourceforge.jtds.jdbc.Driver";
  }

  @Override
  public DriverDownload getDriverDownload() {
    return DriverDownload.builder()
        .mavenCoordinate("net.sourceforge.jtds:jtds")
        .defaultVersion("1.3.1")
        .licenseCategory("X")
        .licenseName("LGPL-2.1")
        .licenseUrl("https://jtds.sourceforge.net/license.html")
        .vendor("jTDS")
        .vendorUrl("https://jtds.sourceforge.net/")
        .build();
  }

  /**
   * The URL format for jTDS is:
   *
   * <p>{@literal
   * jdbc:jtds:<server_type>://<server>[:<port>][/<database>][;<property>=<value>[;...]]}
   */
  @Override
  public String getURL(String hostname, String port, String databaseName) {
    StringBuilder sb = new StringBuilder("jdbc:jtds:sqlserver://");
    sb.append(hostname);

    if (!Utils.isEmpty(port) && Const.toInt(port, -1) > 0) {
      sb.append(':');
      sb.append(port);
    }

    if (!Utils.isEmpty(databaseName)) {
      sb.append('/');
      sb.append(databaseName);
    }

    // With jTDS you will have to use the instance name as a property.
    if (!Utils.isEmpty(this.instanceName)) {
      sb.append(";instance=");
      sb.append(instanceName);
    }

    return sb.toString();
  }

  @Override
  public String getSchemaTableCombination(String schemaName, String tablePart) {
    // Something special for MSSQL
    //
    if (isUsingDoubleDecimalAsSchemaTableSeparator()) {
      return schemaName + ".." + tablePart;
    } else {
      return schemaName + "." + tablePart;
    }
  }

  /**
   * @return true if the database supports bitmap indexes
   */
  @Override
  public boolean isSupportsBitmapIndex() {
    return false;
  }

  /**
   * @return true if the database supports synonyms
   */
  @Override
  public boolean isSupportsSynonyms() {
    return false;
  }

  @Override
  public String getSqlQueryFields(String tableName) {
    return "SELECT TOP 1 * FROM " + tableName;
  }

  @Override
  public String getSqlTableExists(String tableName) {
    return getSqlQueryFields(tableName);
  }

  @Override
  public String getSqlColumnExists(String columnname, String tableName) {
    return getSqlQueryColumnFields(columnname, tableName);
  }

  public String getSqlQueryColumnFields(String columnname, String tableName) {
    return "SELECT TOP 1 " + columnname + " FROM " + tableName;
  }

  /**
   * @param tableNames The names of the tables to lock
   * @return The SQL command to lock database tables for write purposes. null is returned in case
   *     locking is not supported on the target database. null is the default value
   */
  @Override
  public String getSqlLockTables(String[] tableNames) {
    StringBuilder sql = new StringBuilder(128);
    for (String tableName : tableNames) {
      sql.append("SELECT top 0 * FROM ")
          .append(tableName)
          .append(" WITH (UPDLOCK, HOLDLOCK);")
          .append(Const.CR);
    }
    return sql.toString();
  }

  /**
   * Generates the SQL statement to add a column to the specified table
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
    return CONST_ALTER_TABLE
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
    return CONST_ALTER_TABLE
        + tableName
        + " ALTER COLUMN "
        + getColumnDefinition(
            v, tk, pk, useAutoinc, true, false, ColumnContext.Purpose.MODIFY_COLUMN);
  }

  /**
   * Generates the SQL statement to drop a column from the specified table
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoinc whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to drop a column from the specified table
   */
  @Override
  public String getDropColumnStatement(
      String tableName, IValueMeta v, String tk, boolean useAutoinc, String pk, boolean semicolon) {
    return CONST_ALTER_TABLE + tableName + " DROP COLUMN " + v.getName() + Const.CR;
  }

  @Override
  public String getFieldDefinition(
      IValueMeta v, String tk, String pk, boolean useAutoinc, boolean addFieldName, boolean addCr) {
    String retval = "";

    String fieldname = v.getName();
    int length = v.getLength();
    int precision = v.getPrecision();

    if (addFieldName) {
      retval += fieldname + " ";
    }

    int type = v.getType();
    switch (type) {
      case IValueMeta.TYPE_TIMESTAMP, IValueMeta.TYPE_DATE:
        retval += dateTimeColumnType(v);
        break;
      case IValueMeta.TYPE_BOOLEAN:
        if (isSupportsBooleanDataType()) {
          retval += "BIT";
        } else {
          retval += "CHAR(1)";
        }
        break;
      case IValueMeta.TYPE_NUMBER, IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_BIGNUMBER:
        if (fieldname.equalsIgnoreCase(tk)
            || // Technical key
            fieldname.equalsIgnoreCase(pk) // Primary key
        ) {
          if (useAutoinc) {
            retval += "BIGINT PRIMARY KEY IDENTITY(0,1)";
          } else {
            retval += "BIGINT PRIMARY KEY";
          }
        } else {
          if (precision == 0) {
            if (length > 18) {
              retval += "DECIMAL(" + length + ",0)";
            } else {
              if (length > 9) {
                retval += "BIGINT";
              } else {
                retval += "INT";
              }
            }
          } else {
            if (precision > 0 && length > 0) {
              retval += "DECIMAL(" + length + "," + precision + ")";
            } else {
              retval += "FLOAT(53)";
            }
          }
        }
        break;
      case IValueMeta.TYPE_STRING:
        retval += stringColumnType(v);
        break;
      case IValueMeta.TYPE_BINARY:
        retval += "VARBINARY(MAX)";
        break;
      default:
        retval += " UNKNOWN";
        break;
    }

    if (addCr) {
      retval += Const.CR;
    }

    return retval;
  }

  /**
   * @return The SQL on this database to get a list of stored procedures.
   */
  @Override
  public String getSqlListOfProcedures() {
    return "select o.name "
        + "from sysobjects o, sysusers u "
        + "where  xtype in ( 'FN', 'P' ) and o.uid = u.uid "
        + "order by o.name";
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.database.IDatabase#getReservedWords()
   */
  @Override
  public String[] getReservedWords() {
    return new String[] {
      /*
       * Transact-SQL Reference: Reserved Keywords Includes future keywords: could be reserved in future releases of SQL
       * Server as new features are implemented. REMARK: When SET QUOTED_IDENTIFIER is ON (default), identifiers can be
       * delimited by double quotation marks, and literals must be delimited by single quotation marks. When SET
       * QUOTED_IDENTIFIER is OFF, identifiers cannot be quoted and must follow all Transact-SQL rules for identifiers.
       */
      "ABSOLUTE",
      "ACTION",
      "ADD",
      "ADMIN",
      "AFTER",
      "AGGREGATE",
      "ALIAS",
      "ALL",
      "ALLOCATE",
      "ALTER",
      "AND",
      "ANY",
      "ARE",
      "ARRAY",
      "AS",
      "ASC",
      "ASSERTION",
      "AT",
      "AUTHORIZATION",
      "BACKUP",
      "BEFORE",
      "BEGIN",
      "BETWEEN",
      "BINARY",
      "BIT",
      "BLOB",
      "BOOLEAN",
      "BOTH",
      "BREADTH",
      "BREAK",
      "BROWSE",
      "BULK",
      "BY",
      "CALL",
      "CASCADE",
      "CASCADED",
      "CASE",
      "CAST",
      "CATALOG",
      "CHAR",
      "CHARACTER",
      "CHECK",
      "CHECKPOINT",
      "CLASS",
      "CLOB",
      "CLOSE",
      "CLUSTERED",
      "COALESCE",
      "COLLATE",
      "COLLATION",
      "COLUMN",
      "COMMIT",
      "COMPLETION",
      "COMPUTE",
      "CONNECT",
      "CONNECTION",
      "CONSTRAINT",
      "CONSTRAINTS",
      "CONSTRUCTOR",
      "CONTAINS",
      "CONTAINSTABLE",
      "CONTINUE",
      "CONVERT",
      "CORRESPONDING",
      "CREATE",
      "CROSS",
      "CUBE",
      "CURRENT",
      "CURRENT_DATE",
      "CURRENT_PATH",
      "CURRENT_ROLE",
      "CURRENT_TIME",
      "CURRENT_TIMESTAMP",
      "CURRENT_USER",
      "CURSOR",
      "CYCLE",
      "DATA",
      "DATABASE",
      "DATE",
      "DAY",
      "DBCC",
      "DEALLOCATE",
      "DEC",
      "DECIMAL",
      "DECLARE",
      "DEFAULT",
      "DEFERRABLE",
      "DEFERRED",
      "DELETE",
      "DENY",
      "DEPTH",
      "DEREF",
      "DESC",
      "DESCRIBE",
      "DESCRIPTOR",
      "DESTROY",
      "DESTRUCTOR",
      "DETERMINISTIC",
      "DIAGNOSTICS",
      "DICTIONARY",
      "DISCONNECT",
      "DISK",
      "DISTINCT",
      "DISTRIBUTED",
      "DOMAIN",
      "DOUBLE",
      "DROP",
      "DUMMY",
      "DUMP",
      "DYNAMIC",
      "EACH",
      "ELSE",
      "END",
      "END-EXEC",
      "EQUALS",
      "ERRLVL",
      "ESCAPE",
      "EVERY",
      "EXCEPT",
      "EXCEPTION",
      "EXEC",
      "EXECUTE",
      "EXISTS",
      "EXIT",
      "EXTERNAL",
      "FALSE",
      "FETCH",
      "FILE",
      "FILLFACTOR",
      "FIRST",
      "FLOAT",
      "FOR",
      "FOREIGN",
      "FOUND",
      "FREE",
      "FREETEXT",
      "FREETEXTTABLE",
      "FROM",
      "FULL",
      "FUNCTION",
      "GENERAL",
      "GET",
      "GLOBAL",
      "GO",
      "GOTO",
      "GRANT",
      "GROUP",
      "GROUPING",
      "HAVING",
      "HOLDLOCK",
      "HOST",
      "HOUR",
      "IDENTITY",
      "IDENTITY_INSERT",
      "IDENTITYCOL",
      "IF",
      "IGNORE",
      "IMMEDIATE",
      "IN",
      "INDEX",
      "INDICATOR",
      "INITIALIZE",
      "INITIALLY",
      "INNER",
      "INOUT",
      "INPUT",
      "INSERT",
      "INT",
      "INTEGER",
      "INTERSECT",
      "INTERVAL",
      "INTO",
      "IS",
      "ISOLATION",
      "ITERATE",
      "JOIN",
      "KEY",
      "KILL",
      "LANGUAGE",
      "LARGE",
      "LAST",
      "LATERAL",
      "LEADING",
      "LEFT",
      "LESS",
      "LEVEL",
      "LIKE",
      "LIMIT",
      "LINENO",
      "LOAD",
      "LOCAL",
      "LOCALTIME",
      "LOCALTIMESTAMP",
      "LOCATOR",
      "MAP",
      "MATCH",
      "MINUTE",
      "MODIFIES",
      "MODIFY",
      "MODULE",
      "MONTH",
      "NAMES",
      "NATIONAL",
      "NATURAL",
      "NCHAR",
      "NCLOB",
      "NEW",
      "NEXT",
      "NO",
      "NOCHECK",
      "NONCLUSTERED",
      "NONE",
      "NOT",
      "NULL",
      "NULLIF",
      "NUMERIC",
      "OBJECT",
      "OF",
      "OFF",
      "OFFSETS",
      "OLD",
      "ON",
      "ONLY",
      "OPEN",
      "OPENDATASOURCE",
      "OPENQUERY",
      "OPENROWSET",
      "OPENXML",
      "OPERATION",
      "OPTION",
      "OR",
      "ORDER",
      "ORDINALITY",
      "OUT",
      "OUTER",
      "OUTPUT",
      "OVER",
      "PAD",
      "PARAMETER",
      "PARAMETERS",
      "PARTIAL",
      "PATH",
      "PERCENT",
      "PLAN",
      "POSTFIX",
      "PRECISION",
      "PREFIX",
      "PREORDER",
      "PREPARE",
      "PRESERVE",
      "PRIMARY",
      "PRINT",
      "PRIOR",
      "PRIVILEGES",
      "PROC",
      "PROCEDURE",
      "PUBLIC",
      "RAISERROR",
      "READ",
      "READS",
      "READTEXT",
      "REAL",
      "RECONFIGURE",
      "RECURSIVE",
      "REF",
      "REFERENCES",
      "REFERENCING",
      "RELATIVE",
      "REPLICATION",
      "RESTORE",
      "RESTRICT",
      "RESULT",
      "RETURN",
      "RETURNS",
      "REVOKE",
      "RIGHT",
      "ROLE",
      "ROLLBACK",
      "ROLLUP",
      "ROUTINE",
      "ROW",
      "ROWCOUNT",
      "ROWGUIDCOL",
      "ROWS",
      "RULE",
      "SAVE",
      "SAVEPOINT",
      "SCHEMA",
      "SCOPE",
      "SCROLL",
      "SEARCH",
      "SECOND",
      "SECTION",
      "SELECT",
      "SEQUENCE",
      "SESSION",
      "SESSION_USER",
      "SET",
      "SETS",
      "SETUSER",
      "SHUTDOWN",
      "SIZE",
      "SMALLINT",
      "SOME",
      "SPACE",
      "SPECIFIC",
      "SPECIFICTYPE",
      "SQL",
      "SQLEXCEPTION",
      "SQLSTATE",
      "SQLWARNING",
      "START",
      "STATE",
      "STATEMENT",
      "STATIC",
      "STATISTICS",
      "STRUCTURE",
      "SYSTEM_USER",
      "TABLE",
      "TEMPORARY",
      "TERMINATE",
      "TEXTSIZE",
      "THAN",
      "THEN",
      "TIME",
      "TIMESTAMP",
      "TIMEZONE_HOUR",
      "TIMEZONE_MINUTE",
      "TO",
      "TOP",
      "TRAILING",
      "TRAN",
      "TRANSACTION",
      "TRANSLATION",
      "TREAT",
      "TRIGGER",
      "TRUE",
      "TRUNCATE",
      "TSEQUAL",
      "UNDER",
      "UNION",
      "UNIQUE",
      "UNKNOWN",
      "UNNEST",
      "UPDATE",
      "UPDATETEXT",
      "USAGE",
      "USE",
      "USER",
      "USING",
      "VALUE",
      "VALUES",
      "VARCHAR",
      "VARIABLE",
      "VARYING",
      "VIEW",
      "WAITFOR",
      "WHEN",
      "WHENEVER",
      "WHERE",
      "WHILE",
      "WITH",
      "WITHOUT",
      "WORK",
      "WRITE",
      "WRITETEXT",
      "YEAR",
      "ZONE"
    };
  }

  @Override
  public String getExtraOptionsHelpText() {
    return "http://jtds.sourceforge.net/faq.html#urlFormat";
  }

  /**
   * Verifies on the specified database connection if an index exists on the fields with the
   * specified name.
   *
   * @param database a connected database
   * @param schemaName
   * @param tableName
   * @param idxFields
   * @return true if the index exists, false if it doesn't.
   * @throws HopDatabaseException
   */
  @SuppressWarnings("java:S2583") // defensive null check
  @Override
  public boolean hasIndex(
      Database database, String schemaName, String tableName, String[] idxFields)
      throws HopDatabaseException {

    String schemaTable =
        database.getDatabaseMeta().getQuotedSchemaTableCombination(database, schemaName, tableName);

    boolean[] exists = new boolean[idxFields.length];
    for (int i = 0; i < exists.length; i++) {
      exists[i] = false;
    }

    try {
      //
      // Get the info from the data dictionary...
      //
      StringBuilder sql = new StringBuilder(128);
      sql.append("select i.name table_name, c.name column_name ");
      sql.append("from     sysindexes i, sysindexkeys k, syscolumns c ");
      sql.append("where    i.name = '" + schemaTable + "' ");
      sql.append("AND      i.id = k.id ");
      sql.append("AND      i.id = c.id ");
      sql.append("AND      k.colid = c.colid ");

      ResultSet res = null;
      try {
        res = database.openQuery(sql.toString());
        if (res != null) {
          Object[] row = database.getRow(res);
          while (row != null) {
            String column = database.getReturnRowMeta().getString(row, "column_name", "");
            int idx = Const.indexOfString(column, idxFields);
            if (idx >= 0) {
              exists[idx] = true;
            }

            row = database.getRow(res);
          }
        } else {
          return false;
        }
      } finally {
        if (res != null) {
          database.closeQuery(res);
        }
      }

      // See if all the fields are indexed...
      boolean all = true;
      for (int i = 0; i < exists.length && all; i++) {
        if (!exists[i]) {
          all = false;
        }
      }

      return all;
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Unable to determine if indexes exists on table [" + schemaTable + "]", e);
    }
  }

  @Override
  public String getSqlListOfSchemas() {
    return "select name from sys.schemas";
  }

  @Override
  public boolean isSupportsSchemas() {
    return true;
  }

  /**
   * Get the SQL to insert a new empty unknown record in a dimension.
   *
   * @param schemaTable the schema-table name to insert into
   * @param keyField The key field
   * @param versionField the version field
   * @return the SQL to insert the unknown record into the SCD.
   */
  @Override
  public String getSqlInsertAutoIncUnknownDimensionRow(
      String schemaTable, String keyField, String versionField) {
    return "insert into " + schemaTable + "(" + versionField + ") values (1)";
  }

  @Override
  public String getSqlNextSequenceValue(String sequenceName) {
    return String.format("SELECT NEXT VALUE FOR %s", sequenceName);
  }

  @Override
  public String getSqlCurrentSequenceValue(String sequenceName) {
    return String.format("SELECT current_value FROM sys.sequences WHERE name = '%s'", sequenceName);
  }

  @Override
  public String getSqlSequenceExists(String sequenceName) {
    return String.format("SELECT 1 FROM sys.sequences WHERE name = '%s'", sequenceName);
  }

  @Override
  public boolean isSupportsSequences() {
    return true;
  }

  @Override
  public boolean isSupportsSequenceNoMaxValueOption() {
    return true;
  }

  @Override
  public String getSqlListOfSequences() {
    return "SELECT name FROM sys.sequences";
  }

  /**
   * @param string
   * @return A string that is properly quoted for use in an Oracle SQL statement (insert, update,
   *     delete, etc)
   */
  @Override
  public String quoteSqlString(String string) {
    string = string.replace("'", "''");
    string = string.replace("\\n", "'+char(13)+'");
    string = string.replace("\\r", "'+char(10)+'");
    return "'" + string + "'";
  }

  @Override
  public boolean isUseSafePoints() {
    return false;
  }

  @Override
  public boolean IsSupportsErrorHandlingOnBatchUpdates() {
    return true;
  }

  @Override
  public int getMaxVARCHARLength() {
    return 8000;
  }

  @Override
  public boolean isMsSqlServerVariant() {
    return true;
  }

  @Override
  public String getStartQuote() {
    return "[";
  }

  @Override
  public String getEndQuote() {
    return "]";
  }

  @Override
  public void addDefaultOptions() {
    setSupportsBooleanDataType(true);
  }

  /**
   * SQL Server has MERGE since 2008 (major version 10), and a MERGE must end with a semicolon. The
   * parameters of the MERGE source are cast to the column types, see {@link #getDmlCastType}.
   * MERGE, INSERT ({@code VALUES} list), UPDATE ({@code UPDATE t SET ... FROM t INNER JOIN (VALUES
   * ...) s}) and DELETE ({@code DELETE t FROM t INNER JOIN (VALUES ...) s}) carry several rows.
   *
   * <p>Every parameter of a statement of several rows is cast to its column's type, also in the
   * VALUES list of an INSERT: SQL Server types a VALUES list of several rows from its parameters
   * before it assigns them to the columns, and mssql-jdbc declares a {@code BigDecimal} as {@code
   * decimal(38, scale)}. Two such rows of different scales need more than 38 digits, so the scale
   * is cut: 1 and 2.25 are written as 1.00 and 2.00 into a {@code numeric(10,2)} column, without an
   * error. One row is assigned directly and is not affected, except as the source of a MERGE, which
   * is cast as well. Character values in the VALUES list of an INSERT are cast to {@code
   * nvarchar(max)}, see {@link #getDmlValuesListCastType}.
   *
   * <p>One statement takes at most 2098 parameters with mssql-jdbc (the server's 2100 less the two
   * the driver adds), and an INSERT at most 1000 rows in its VALUES list. Checked against SQL
   * Server 2022 with mssql-jdbc by {@code MsSqlServerMergeIT}, {@code MsSqlServerCastIT} and {@code
   * MsSqlServerDmlIT} in the mssqlnative plugin, through both SQL Server dialects; the jTDS driver
   * of this plugin was not run.
   *
   * <p>Only declared for this dialect itself and for {@code MsSqlServerNativeDatabaseMeta}, which
   * declares it again: other dialects that extend it talk to other servers.
   */
  @Override
  public DmlSyntax getDmlSyntax() {
    if (getClass() != MsSqlServerDatabaseMeta.class) {
      return null;
    }
    return SQL_SERVER_DML_SYNTAX;
  }

  /** The DML syntax of SQL Server 2008 and later, for both SQL Server dialects. */
  public static final DmlSyntax SQL_SERVER_DML_SYNTAX =
      DmlSyntax.builder()
          .castParameters(true)
          .castValuesLists(true)
          .upsert(
              DmlSyntax.Upsert.of(UpsertForm.MERGE)
                  .withMultiRow(true)
                  .withMinimumMajorVersion(10)
                  .withTerminator(";"))
          .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
          .updateForm(DmlSyntax.UpdateForm.FROM_JOIN)
          .deleteForm(DmlSyntax.DeleteForm.JOIN)
          .maxParameters(2098)
          .maxRowsPerStatement(1000)
          .build();

  /** The precision of the widest {@code decimal}. */
  private static final int MAX_DECIMAL_PRECISION = 38;

  /**
   * The column's type, widened so that the cast changes no value: SQL Server cuts a value cast to
   * {@code varchar(5)}, {@code nvarchar(5)}, {@code char(5)}, {@code varbinary(4)}, {@code sysname}
   * and the like without an error, where a plain INSERT or UPDATE fails with "String or binary data
   * would be truncated". Character and binary types are therefore cast to {@code varchar(max)},
   * {@code nvarchar(max)} or {@code varbinary(max)}; a plain {@code varchar} would mean {@code
   * varchar(30)}. The column then refuses a longer value as for the plain statement.
   *
   * <p>A {@code decimal(p,s)} keeps its type, as all rows of a VALUES list need one (see {@link
   * #getDmlSyntax()}), but with the widest scale for its integer digits, {@code decimal(38,
   * 38-(p-s))}: a cast to {@code decimal(p,s)} rounds a key before it is compared, so 1.234 would
   * match the row that holds 1.23. Too many integer digits overflow the cast as they overflow the
   * column, and the column rounds a stored value as it does for the plain statement. Checked by
   * {@code MsSqlServerCastIT} against the plain statements, with both SQL Server dialects.
   */
  @Override
  public String getDmlCastType(String typeName, int dataType, int columnSize, int decimalDigits) {
    String type = DmlColumns.nativeType(typeName, dataType, columnSize, decimalDigits, true);
    if (type == null) {
      return null;
    }
    int parenthesis = type.indexOf('(');
    String base =
        (parenthesis < 0 ? type : type.substring(0, parenthesis)).trim().toLowerCase(Locale.ROOT);
    return switch (base) {
      case "varchar", "char" -> "varchar(max)";
      case "nvarchar", "nchar", "sysname" -> "nvarchar(max)";
      case "varbinary", "binary" -> "varbinary(max)";
      case "decimal", "numeric" -> {
        int integerDigits = columnSize - Math.max(decimalDigits, 0);
        if (columnSize <= 0 || columnSize > MAX_DECIMAL_PRECISION || integerDigits < 0) {
          yield type;
        }
        yield base
            + "("
            + MAX_DECIMAL_PRECISION
            + ","
            + (MAX_DECIMAL_PRECISION - integerDigits)
            + ")";
      }
      default -> type;
    };
  }

  /** The integer digits of the exact numeric types a decimal key is compared with. */
  private static final Map<String, Integer> INTEGER_DIGITS =
      Map.of("tinyint", 3, "smallint", 5, "int", 10, "bigint", 19, "smallmoney", 6, "money", 15);

  /**
   * The type the driver sends a key value with, which is what the one-row {@code key = ?} compares:
   * {@code bigint} for an Integer ({@code setLong}), {@code float} for a Number ({@code
   * setDouble}), {@code date} or {@code datetime2(7)} for a Date ({@code setDate} or {@code
   * setTimestamp}) and {@code datetime2(7)} for a Timestamp. A cast to the column type would cut
   * the time of a {@code date} key or round 1.5 to an {@code int} key, and match a row the one-row
   * statement leaves alone; a cast of a Number to a widened {@code decimal} would turn 0.1 into
   * 0.1000000000000000055 and miss the row that holds 0.10.
   *
   * <p>A BigNumber ({@code setBigDecimal}) is sent as a {@code decimal} of the value's own scale:
   * it keeps the widened {@code decimal} of a decimal column, and an integer or money column gets
   * the widest scale for its integer digits as well. Text, binary and other values keep the
   * column's cast type. Checked by {@code MsSqlServerCastIT} against the plain statements.
   */
  @Override
  public String getDmlKeyCastType(String castType, IValueMeta bindType) {
    if (castType == null || bindType == null) {
      return castType;
    }
    return switch (bindType.getType()) {
      case IValueMeta.TYPE_INTEGER -> isSupportsSetLong() ? "bigint" : "float";
      case IValueMeta.TYPE_NUMBER -> "float";
      case IValueMeta.TYPE_DATE ->
          JdbcDateValues.bindsAsDate(this, bindType) ? "date" : "datetime2(7)";
      case IValueMeta.TYPE_TIMESTAMP -> "datetime2(7)";
      case IValueMeta.TYPE_BIGNUMBER -> {
        String base = castType.split("[\\s(]", 2)[0].toLowerCase(Locale.ROOT);
        Integer integerDigits = INTEGER_DIGITS.get(base);
        yield integerDigits == null
            ? castType
            : "decimal("
                + MAX_DECIMAL_PRECISION
                + ","
                + (MAX_DECIMAL_PRECISION - integerDigits)
                + ")";
      }
      default -> castType;
    };
  }

  /**
   * The collation of every {@code char}, {@code varchar} and {@code text} column of the table, read
   * from {@code sys.columns}. A parameter of such a column in a derived table (the MERGE source,
   * the rows of an UPDATE or DELETE of several rows) is then cast as {@code CAST(? COLLATE
   * collation AS varchar(max))}: converted with the column's code page instead of the database's
   * default, it keeps every character the column can hold, and it still compares as {@code
   * varchar}, so an index on a key column is used. Cast to {@code varchar(max)} alone, a key with a
   * character the default code page lacks silently matched no row; cast to {@code nvarchar(max)},
   * the key matched but SQL Server scanned the index instead of seeking it, 24 times slower on
   * 200,000 rows with a SQL collation. Checked by {@code MsSqlServerDmlIT}.
   */
  @Override
  public Map<String, String> getDmlCastCollations(
      DatabaseMetaData metaData, String catalog, String schema, String table) throws SQLException {
    Connection connection = metaData.getConnection();
    if (connection == null) {
      return Map.of();
    }
    String sql =
        "SELECT c.name, c.collation_name FROM sys.columns c"
            + " WHERE c.object_id = OBJECT_ID("
            + (Utils.isEmpty(catalog) ? "" : "QUOTENAME(?) + '.' + ")
            + (Utils.isEmpty(schema) ? "" : "QUOTENAME(?) + '.' + ")
            + "QUOTENAME(?))"
            + " AND c.collation_name IS NOT NULL"
            + " AND TYPE_NAME(c.system_type_id) IN ('char', 'varchar', 'text')";
    Map<String, String> collations = new HashMap<>();
    try (PreparedStatement statement = connection.prepareStatement(sql)) {
      int index = 1;
      if (!Utils.isEmpty(catalog)) {
        statement.setString(index++, catalog);
      }
      if (!Utils.isEmpty(schema)) {
        statement.setString(index++, schema);
      }
      statement.setString(index, table);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          String collation = resultSet.getString(2);
          // A collation name is letters, digits and underscores; it is written into the statement.
          if (collation != null && COLLATION_NAME.matcher(collation).matches()) {
            collations.put(resultSet.getString(1), collation);
          }
        }
      }
    }
    return collations;
  }

  private static final Pattern COLLATION_NAME = Pattern.compile("[A-Za-z0-9_]+");

  /**
   * In a {@code VALUES} list of several rows, a character type is cast to {@code nvarchar(max)}
   * instead. A cast to {@code varchar} or {@code text} converts the Unicode parameter to the code
   * page of the database's default collation, not the column's: text in a column with another
   * collation (a {@code _UTF8} collation in a Latin1 database, say, or Greek_CI_AS) loses every
   * character the default code page lacks, written as '?' or as a look-alike without an error. Cast
   * to {@code nvarchar(max)}, the value reaches the column whole and the column converts it, as it
   * does the parameter of a one-row INSERT, and still refuses it when it is too long. Checked by
   * {@code MsSqlServerDmlIT}.
   */
  @Override
  public String getDmlValuesListCastType(String castType) {
    if (castType == null) {
      return null;
    }
    int parenthesis = castType.indexOf('(');
    String base =
        (parenthesis < 0 ? castType : castType.substring(0, parenthesis))
            .trim()
            .toLowerCase(Locale.ROOT);
    return switch (base) {
      case "varchar", "char", "text" -> "nvarchar(max)";
      default -> castType;
    };
  }

  /**
   * Types an update of changed rows only can't compare with {@code <>}: SQL Server refuses it on
   * {@code text}, {@code ntext}, {@code image}, {@code xml} and the spatial types. Checked by
   * {@code MsSqlServerMergeIT}, for both SQL Server dialects.
   */
  private static final Set<String> DML_NOT_COMPARABLE =
      Set.of("text", "ntext", "image", "xml", "geometry", "geography");

  @Override
  public boolean isDmlComparable(String typeName, int dataType) {
    return DmlColumns.comparable(typeName, dataType)
        && !DmlColumns.isOneOf(typeName, DML_NOT_COMPARABLE);
  }
}
