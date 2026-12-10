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

package org.apache.hop.databases.duckdb;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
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
import org.apache.hop.core.database.types.JdbcDateValues;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.api.HopMetadataProperty;

@DatabaseMetaPlugin(
    type = "DuckDB",
    typeDescription = "DuckDB",
    image = "duckdb.svg",
    documentationUrl = "/database/databases/duckdb.html",
    classLoaderGroup = "duckdb-db")
@GuiPlugin(id = "GUI-DuckDBDatabaseMeta")
@Getter
@Setter
public class DuckDBDatabaseMeta extends BaseDatabaseMeta implements IDatabase {

  /** The database name that stands for an in-memory database rather than a file. */
  public static final String IN_MEMORY_DATABASE_NAME = "memory";

  /** Set by the projects plugin to the name of the active project. */
  private static final String VARIABLE_HOP_PROJECT_NAME = "HOP_PROJECT_NAME";

  private static final String URL_PREFIX = "jdbc:duckdb:";

  /** The JDBC connection property that opens a database for reading only. */
  public static final String READ_ONLY_PROPERTY = "duckdb.read_only";

  /**
   * The name of an in-memory database that every connection with the same name shares, within one
   * project in one Hop process. Used only when the database name is {@value
   * #IN_MEMORY_DATABASE_NAME}. Empty gives every connection a database of its own, which is
   * DuckDB's default and of little use in a pipeline, where each transform opens its own
   * connection.
   */
  @GuiWidgetElement(
      id = "sharedInMemoryName",
      order = "10",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::DuckDBDatabaseMeta.label.SharedInMemoryName",
      toolTip = "i18n::DuckDBDatabaseMeta.toolTip.SharedInMemoryName")
  @HopMetadataProperty
  private String sharedInMemoryName;

  /** Open the file for reading only, so several Hop processes can read it at the same time. */
  @GuiWidgetElement(
      id = "readOnly",
      order = "20",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::DuckDBDatabaseMeta.label.ReadOnly",
      toolTip = "i18n::DuckDBDatabaseMeta.toolTip.ReadOnly")
  @HopMetadataProperty
  private boolean readOnly;

  /**
   * Where DuckDB keeps its extensions. Empty is DuckDB's default, a folder in the home folder. A
   * folder that already holds the extensions lets a server without internet access load them.
   */
  @GuiWidgetElement(
      id = "extensionDirectory",
      order = "30",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.FOLDER,
      label = "i18n::DuckDBDatabaseMeta.label.ExtensionDirectory",
      toolTip = "i18n::DuckDBDatabaseMeta.toolTip.ExtensionDirectory")
  @HopMetadataProperty
  private String extensionDirectory;

  /** The extensions to install and load on every connection, separated by commas. */
  @GuiWidgetElement(
      id = "extensions",
      order = "40",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::DuckDBDatabaseMeta.label.Extensions",
      toolTip = "i18n::DuckDBDatabaseMeta.toolTip.Extensions")
  @HopMetadataProperty
  private String extensions;

  /**
   * Hop storage connections (S3, MinIO, Azure) to make DuckDB secrets of, separated by commas. Each
   * one can be followed by {@code =} and the URL prefix its secret is for.
   */
  @GuiWidgetElement(
      id = "storageConnections",
      order = "50",
      parentId = DatabaseMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::DuckDBDatabaseMeta.label.StorageConnections",
      toolTip = "i18n::DuckDBDatabaseMeta.toolTip.StorageConnections")
  @HopMetadataProperty
  private String storageConnections;

  /** DuckDB limits rows at the end of the statement. */
  @Override
  public String getLimitClause(int nrRows) {
    return " LIMIT " + nrRows;
  }

  private static final List<IDatabaseTypeRule> TYPE_RULES =
      DatabaseTypes.rules()
          // A column that carries only a time cannot be read as a timestamp on DuckDB.
          .bind(IValueMeta.TYPE_DATE, DuckDbTimeValues::isTimeColumn, DuckDbTimeValues.BINDING)
          // As of DuckDB JDBC 0.10.0 the Calendar overloads of setDate and setTimestamp are not
          // implemented, so a configured time zone cannot be passed to the driver.
          .bind(IValueMeta.TYPE_DATE, JdbcDateValues.WITHOUT_CALENDAR_OVERLOADS)
          // Both are DuckDB types of their own.
          .write(IValueMeta.TYPE_UUID)
          .as("UUID")
          .write(IValueMeta.TYPE_JSON)
          .as("JSON")
          // DuckDB has no type called VECTOR; an embedding is a float array, fixed size when the
          // dimension is known and a plain list when it is not. Both take the canonical text form
          // of a vector as it stands, so no binding is needed.
          .write(IValueMeta.TYPE_VECTOR)
          .as(v -> v.getLength() > 0 ? "FLOAT[" + v.getLength() + "]" : "FLOAT[]")
          .build();

  @Override
  public List<IDatabaseTypeRule> getTypeRules() {
    return TYPE_RULES;
  }

  @Override
  public String getCreateTableStatement() {
    return super.getCreateTableStatement();
  }

  @Override
  public String getFieldDefinition(
      IValueMeta v,
      String tk,
      String pk,
      boolean useAutoIncrement,
      boolean addFieldName,
      boolean addCr) {
    // https://duckdb.org/docs/sql/data_types/overview.html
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
        if (fieldname.equalsIgnoreCase(tk)
            || // Technical key
            fieldname.equalsIgnoreCase(pk) // Primary key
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
              int p = (precision < 1) ? 16 : precision;
              int len = (length < 1) ? 16 : length;
              retval += "DECIMAL(" + len + "," + p + ")";
            }
            default -> retval += "DOUBLE";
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
  public int[] getAccessTypeList() {
    return new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE};
  }

  @Override
  public String getDriverClass() {
    return "org.duckdb.DuckDBDriver";
  }

  @Override
  @SuppressWarnings("java:S1313") // the driver version is not an IP address
  public DriverDownload getDriverDownload() {
    return DriverDownload.builder()
        .mavenCoordinate("org.duckdb:duckdb_jdbc")
        .defaultVersion("2.0.1.0")
        .licenseCategory("A")
        .licenseName("MIT")
        .licenseUrl("https://github.com/duckdb/duckdb-java/blob/main/LICENSE")
        .vendor("DuckDB")
        .vendorUrl("https://duckdb.org/docs/stable/clients/java")
        .build();
  }

  @Override
  public boolean isDuckDbVariant() {
    return true;
  }

  @Override
  public String getURL(String hostname, String port, String databaseName)
      throws HopDatabaseException {
    return getURL(new Variables(), hostname, port, databaseName);
  }

  /**
   * A file, or an in-memory database. DuckDB shares a file between all the connections of one
   * process, but gives each connection to {@code jdbc:duckdb:} a private in-memory database. A
   * named one, {@code jdbc:duckdb::memory:<name>}, is shared by every connection that uses the
   * name, which is what lets one transform read what another one wrote.
   */
  @Override
  public String getURL(IVariables variables, String hostname, String port, String databaseName)
      throws HopDatabaseException {
    if (!isInMemory(databaseName)) {
      return URL_PREFIX + databaseName;
    }
    String sharedName = StringUtils.trimToEmpty(variables.resolve(sharedInMemoryName));
    if (sharedName.isEmpty()) {
      return URL_PREFIX;
    }
    return URL_PREFIX + ":memory:" + projectPrefix(variables) + encode(sharedName);
  }

  /** Extensions and secrets, before the connect SQL so that SQL can use them. */
  @Override
  public void initializeConnection(
      java.sql.Connection connection, IVariables variables, ILogChannel log)
      throws HopDatabaseException {
    DuckDbSessionSetup.apply(this, connection, variables, log);
  }

  private static boolean isInMemory(String databaseName) {
    return StringUtils.isEmpty(databaseName) || IN_MEMORY_DATABASE_NAME.equals(databaseName);
  }

  /**
   * The name of an in-memory database counts for the whole Hop process, where Hop GUI, Hop Web and
   * Hop Server run several projects. The project in front of the name keeps them apart. The slash
   * cannot be part of an encoded name, so a name without a project is never that of a project.
   */
  private static String projectPrefix(IVariables variables) {
    String project = StringUtils.trimToEmpty(variables.getVariable(VARIABLE_HOP_PROJECT_NAME));
    return project.isEmpty() ? "" : encode(project) + "/";
  }

  /** The driver reads what follows a semicolon in the URL as options. */
  private static String encode(String name) {
    return URLEncoder.encode(name, StandardCharsets.UTF_8);
  }

  /**
   * Reading only is a property of the driver; an explicit option on the Options tab still wins.
   * DuckDB refuses to open an in-memory database for reading only, so it is left out for one.
   */
  @Override
  public Properties getConnectionProperties(IVariables variables) {
    Properties properties = new Properties();
    if (readOnly && !isInMemory(variables.resolve(getDatabaseName()))) {
      properties.setProperty(READ_ONLY_PROPERTY, "true");
    }
    return properties;
  }

  @Override
  public String getAddColumnStatement(
      String tableName,
      IValueMeta v,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon) {
    return "ALTER TABLE "
        + tableName
        + " ADD COLUMN "
        + getColumnDefinition(
            v, tk, pk, useAutoIncrement, true, false, ColumnContext.Purpose.ADD_COLUMN);
  }

  @Override
  public String getModifyColumnStatement(
      String tableName,
      IValueMeta v,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon) {
    // The column name and the TYPE keyword belong to the ALTER syntax, not to the column
    // definition. Asking for a definition without a field name has to return the type on its own,
    // the way it does for every other dialect. See issue #3738, which was fixed the other way
    // around, inside getFieldDefinition.
    return "ALTER TABLE "
        + tableName
        + " ALTER COLUMN "
        + v.getName()
        + " TYPE "
        + getColumnDefinition(
            v, tk, pk, useAutoIncrement, false, false, ColumnContext.Purpose.MODIFY_COLUMN);
  }

  @Override
  public boolean isSupportsOptionsInURL() {
    return false;
  }

  @Override
  public String getSqlListOfSchemas() {
    return "SELECT CONCAT(catalog_name, '.', schema_name) AS name FROM information_schema.schemata"
        + " ORDER BY catalog_name, schema_name";
  }

  @Override
  public String[] getTableTypes() {
    return new String[] {"TABLE", "BASE TABLE", "LOCAL TEMPORARY"};
  }

  @Override
  public void addDefaultOptions() {
    setSupportsBooleanDataType(true);
    setSupportsTimestampDataType(true);
  }

  @Override
  public boolean isSupportsSequences() {
    return true;
  }

  @Override
  public boolean isSupportsSequenceNoMaxValueOption() {
    return true;
  }

  /** DuckDB's parser only knows the two word form; the default NOMAXVALUE is a syntax error. */
  @Override
  public String getSequenceNoMaxValueOption() {
    return "NO MAXVALUE";
  }

  /** Sequences live in the duckdb_sequences() catalog function; information_schema has no view. */
  @Override
  public String getSqlListOfSequences() {
    return "SELECT sequence_name FROM duckdb_sequences() ORDER BY schema_name, sequence_name";
  }

  @Override
  public String getSqlNextSequenceValue(String sequenceName) {
    return "SELECT nextval('" + sequenceName + "')";
  }

  @Override
  public String getSqlCurrentSequenceValue(String sequenceName) {
    return "SELECT currval('" + sequenceName + "')";
  }

  @Override
  public String getSqlSequenceExists(String sequenceName) {
    // The name arrives the way getQuotedSchemaTableCombination built it, so it can carry a schema
    // and, since a DuckDB schema is listed as catalog.schema, a catalog before that.
    List<String> parts = splitQualifiedName(sequenceName);
    StringBuilder sql =
        new StringBuilder("SELECT sequence_name FROM duckdb_sequences() WHERE ")
            // Identifiers are case-insensitive in DuckDB, quoted ones included.
            .append("lower(sequence_name) = ")
            .append(quoteSqlString(lower(parts.getLast())));
    if (parts.size() > 1) {
      sql.append(" AND lower(schema_name) = ")
          .append(quoteSqlString(lower(parts.get(parts.size() - 2))));
    }
    if (parts.size() > 2) {
      sql.append(" AND lower(database_name) = ")
          .append(quoteSqlString(lower(parts.get(parts.size() - 3))));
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

  private static String lower(String identifier) {
    return identifier.toLowerCase(Locale.ROOT);
  }

  /**
   * Measured with the DuckDB JDBC driver 2.0.1: a failed batch keeps none of its rows (nor anything
   * else written in the same transaction since the last commit), and the driver closes the
   * statement. Since 2.0 the driver returns counts for the rows before the failing one, but those
   * rows are lost as well.
   */
  @Override
  public BatchFailureContract getBatchFailureContract() {
    if (getClass() != DuckDBDatabaseMeta.class) {
      return null;
    }
    return BatchFailureContract.LOSES_WHOLE_BATCH;
  }

  /**
   * DuckDB has MERGE INTO since 1.4 and accepts a {@code VALUES} source with untyped parameters,
   * also with several rows. It also has {@code INSERT ... ON CONFLICT}, used when it is asked for
   * and the key columns are the primary key or a unique index, {@code UPDATE ... FROM} and row
   * value {@code IN} lists. Its driver reports major version 1 without the minor version, so the
   * 1.4 minimum can't be checked; Hop ships a newer driver, which embeds the database. Checked by
   * {@code DuckDBMergeTest} and {@code DuckDBDmlTest}.
   *
   * <p>Only declared for this dialect itself, not for the ones that extend it.
   */
  @Override
  public DmlSyntax getDmlSyntax() {
    if (getClass() != DuckDBDatabaseMeta.class) {
      return null;
    }
    return DmlSyntax.builder()
        .rowSource(DmlSyntax.RowSource.VALUES)
        .upsert(DmlSyntax.Upsert.of(UpsertForm.MERGE).withMultiRow(true))
        .upsert(DmlSyntax.Upsert.of(UpsertForm.ON_CONFLICT).withMultiRow(true))
        .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
        .updateForm(DmlSyntax.UpdateForm.FROM_SOURCE)
        .deleteForm(DmlSyntax.DeleteForm.ROW_VALUE_IN)
        .build();
  }
}
