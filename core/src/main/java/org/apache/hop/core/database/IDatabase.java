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

package org.apache.hop.core.database;

import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.types.DatabaseColumn;
import org.apache.hop.core.database.validation.ColumnValueConstraints;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataObject;

/**
 * This interface describes the methods that a database connection needs to have in order to
 * describe it properly.
 */
@HopMetadataObject(objectFactory = DatabaseMetaObjectFactory.class)
public interface IDatabase extends Cloneable {
  /** Returns the bind-type cache settings, or {@code null} if this dialect does not expose them. */
  default PreparedStatementParameterTypes getPreparedStatementParameterTypes() {
    return null;
  }

  /**
   * Looks up a JDBC type for a 1-based bind parameter. Call only from binders that need the target
   * type. Reuse the same resolver instance for the same resolution policy; this is not row or
   * result metadata. With caching disabled or unavailable the resolver runs on each request.
   */
  default int getPreparedStatementParameterType(
      final PreparedStatement statement,
      final int index,
      final PreparedStatementParameterTypes.Resolver resolver)
      throws SQLException {
    final var options = getPreparedStatementParameterTypes();
    return options == null
        ? PreparedStatementParameterTypes.resolveUncached(statement, index, resolver)
        : options.get(statement, index, resolver);
  }

  /**
   * Releases dialect state for this statement before Hop attempts to close it. Implementations must
   * not use JDBC or throw; Hop still owns the close and its error handling.
   */
  default void onPreparedStatementClosing(final PreparedStatement statement) {}

  /**
   * @return the plugin id of this database
   */
  String getPluginId();

  /**
   * @param pluginId set the plugin id of this plugin (after instantiation)
   */
  void setPluginId(String pluginId);

  /**
   * @return the plugin name of this database, the same thing as the annotation typeDescription
   */
  String getPluginName();

  /**
   * @param pluginName set the plugin name of this plugin (after instantiation)
   */
  void setPluginName(String pluginName);

  /**
   * @return Returns the accessType.
   */
  int getAccessType();

  /**
   * @param accessType The accessType to set.
   */
  void setAccessType(int accessType);

  /**
   * @return Returns the changed.
   */
  boolean isChanged();

  /**
   * @param changed The changed to set.
   */
  void setChanged(boolean changed);

  /**
   * @return Returns the databaseName.
   */
  String getDatabaseName();

  /**
   * @param databaseName The databaseName to set.
   */
  void setDatabaseName(String databaseName);

  /**
   * @return Returns the hostname.
   */
  String getHostname();

  /**
   * @param hostname The hostname to set.
   */
  void setHostname(String hostname);

  /**
   * @return the username to log onto the database
   */
  String getUsername();

  /**
   * @param username Sets the username to log onto the database with.
   */
  void setUsername(String username);

  /**
   * @return Returns the password.
   */
  String getPassword();

  /**
   * @param password The password to set.
   */
  void setPassword(String password);

  /**
   * @return Returns the servername.
   */
  String getServername();

  /**
   * @param servername The servername to set.
   */
  void setServername(String servername);

  /**
   * @return the tablespace to store data in. (create table)
   */
  String getDataTablespace();

  /**
   * @param dataTablespace the tablespace to store data in
   */
  void setDataTablespace(String dataTablespace);

  /**
   * @return the tablespace to store indexes in
   */
  String getIndexTablespace();

  /**
   * @param indexTablespace the tablespace to store indexes in
   */
  void setIndexTablespace(String indexTablespace);

  /**
   * @return The extra attributes for this database connection
   */
  Map<String, String> getAttributes();

  /**
   * Set extra attributes on this database connection
   *
   * @param attributes The extra attributes to set on this database connection.
   */
  void setAttributes(Map<String, String> attributes);

  /**
   * Add extra attribute on this connection
   *
   * @param attributeId the attribute identifier
   * @param value the value of the attribute
   */
  default void addAttribute(String attributeId, String value) {
    // Default implementation does nothing
  }

  /**
   * Gets an attribute from the connection
   *
   * @param attributeId the attribute identifier
   * @param defaultValue the default value in case the attribute is not found
   * @return the attribute value
   */
  default String getAttribute(String attributeId, String defaultValue) {
    return "";
  }

  /**
   * See if this database supports the setCharacterStream() method on a PreparedStatement.
   *
   * @return true if we can set a Stream on a field in a PreparedStatement. False if not.
   */
  boolean isSupportsSetCharacterStream();

  /**
   * @return Whether or not the database can use auto increment type of fields (pk)
   */
  boolean isSupportsAutoInc();

  /* Returns weather or not the database supports a custom SQL statement to perform delete operations */
  boolean isSupportsCustomDeleteStmt();

  /* Returns weather or not the database supports a custom SQL statement to perform update operations */
  boolean isSupportsCustomUpdateStmt();

  /**
   * Describe a Value as a field in the database.
   *
   * @param v The value to describe
   * @param tk The field that's going to be the technical key
   * @param pk The field that's going to be the primary key
   * @param useAutoIncrement Use autoincrement or not
   * @param addFieldName Add the fieldname to the definition or not
   * @param addCr Add a cariage return at the end of the definition or not.
   * @return a value described as a field in this database.
   */
  String getFieldDefinition(
      IValueMeta v,
      String tk,
      String pk,
      boolean useAutoIncrement,
      boolean addFieldName,
      boolean addCr);

  /**
   * Get the list of possible access types for a database.
   *
   * @return the list of possible access types for a database.
   */
  int[] getAccessTypeList();

  /**
   * @return the default database port number
   */
  int getDefaultDatabasePort();

  /**
   * @return default extra Options
   */
  Map<String, String> getDefaultOptions();

  /**
   * @param nrRows The number of rows to which we want to limit the result of the query.
   * @return the clause after a select statement to limit the number of rows
   */
  String getLimitClause(int nrRows);

  /**
   * The clause that limits the number of rows when the database puts it directly after SELECT,
   * rather than at the end of the statement.
   *
   * <p>SQL Server and Sybase IQ write {@code SELECT TOP 10 * FROM t}, where PostgreSQL writes
   * {@code SELECT * FROM t LIMIT 10}. A database uses one form or the other, so a dialect overrides
   * this or {@link #getLimitClause(int)}, not both.
   *
   * @param nrRows the number of rows to limit the result to
   * @return the clause to place after SELECT, with a leading space, or an empty string when this
   *     database limits rows at the end of the statement instead
   */
  default String getLimitClausePrefix(int nrRows) {
    return "";
  }

  /**
   * Returns the minimal SQL to launch in order to determine the layout of the resultset for a given
   * database table
   *
   * @param tableName The name of the table to determine the layout for
   * @return The SQL to launch.
   */
  String getSqlQueryFields(String tableName);

  /**
   * Catalog query whose result contains this view's definition (the SELECT, or a full {@code CREATE
   * VIEW}). The interesting column is named like {@code VIEW_DEFINITION}, {@code TEXT} or {@code
   * sql}.
   *
   * @param schemaName schema or catalog, or {@code null}
   * @param viewName view name
   * @return SQL to run, or {@code null} when this dialect has no catalog query
   */
  default String getSqlViewDefinition(String schemaName, String viewName) {
    return null;
  }

  /**
   * Catalog query whose result is the {@code CREATE TABLE} / {@code CREATE VIEW} statement (for
   * example {@code SHOW CREATE TABLE}). Used before synthesizing DDL from column metadata.
   *
   * @param schemaName schema or catalog, or {@code null}
   * @param objectName table or view name
   * @return SQL to run, or {@code null} when this dialect has no catalog DDL query
   */
  default String getSqlObjectDdl(String schemaName, String objectName) {
    return null;
  }

  /**
   * Get the not found technical key.
   *
   * @param useAutoIncrement Whether or not we want to use an auto increment field
   * @return the lowest possible technical key to be used as the NOT FOUND row in a slowly changing
   *     dimension.
   */
  int getNotFoundTK(boolean useAutoIncrement);

  /**
   * Obtain the name of the JDBC driver class that we need to use!
   *
   * @return the name of the JDBC driver class for the specific database
   */
  String getDriverClass();

  /**
   * Optional descriptor that lets Hop download this database's JDBC driver on demand. The default
   * is {@code null}, meaning there is no downloadable driver. Database plugins - including
   * external, third-party ones - override this to point Hop at their driver's Maven coordinate and
   * license, so the driver definition lives next to the rest of the database metadata.
   *
   * @return the driver download descriptor, or {@code null} when none is available
   */
  default DriverDownload getDriverDownload() {
    return null;
  }

  /**
   * @param hostname the hostname
   * @param port the port as a string
   * @param databaseName the database name
   * @return the URL to use for connecting to the database.
   * @throws HopDatabaseException in case a configuration error is detected.
   */
  String getURL(String hostname, String port, String databaseName) throws HopDatabaseException;

  /**
   * Build the URL with the variables of the connection at hand, for a database whose URL depends on
   * more than the host, the port and the database name: the project that is active, for example.
   * The default ignores the variables.
   *
   * @param variables the variables to resolve with
   * @param hostname the hostname, resolved
   * @param port the port as a string, resolved
   * @param databaseName the database name, resolved
   * @return the URL to use for connecting to the database.
   * @throws HopDatabaseException in case a configuration error is detected.
   */
  default String getURL(IVariables variables, String hostname, String port, String databaseName)
      throws HopDatabaseException {
    return getURL(hostname, port, databaseName);
  }

  /**
   * @return true if the database supports sequences
   */
  boolean isSupportsSequences();

  /**
   * Get the SQL to get the next value of a sequence.
   *
   * @param sequenceName The sequence name
   * @return the SQL to get the next value of a sequence.
   */
  String getSqlNextSequenceValue(String sequenceName);

  /**
   * Get the current value of a database sequence
   *
   * @param sequenceName The sequence to check
   * @return The current value of a database sequence
   */
  String getSqlCurrentSequenceValue(String sequenceName);

  /**
   * Check if a sequence exists.
   *
   * @param sequenceName The sequence to check
   * @return The SQL to get the name of the sequence back from the databases data dictionary
   */
  String getSqlSequenceExists(String sequenceName);

  /**
   * Checks whether or not the command setFetchSize() is supported by the JDBC driver...
   *
   * @return true is setFetchSize() is supported!
   */
  boolean isFetchSizeSupported();

  /**
   * @return true if the database supports transactions.
   */
  boolean isSupportsTransactions();

  /**
   * @return true if the database supports bitmap indexes
   */
  boolean isSupportsBitmapIndex();

  /**
   * @return true if the database JDBC driver supports the setLong command
   */
  boolean isSupportsSetLong();

  /**
   * @return true if the database supports schemas
   */
  boolean isSupportsSchemas();

  /**
   * @return true if the database supports catalogs
   */
  boolean isSupportsCatalogs();

  /**
   * @return true when the database engine supports empty transaction. (for example Informix does
   *     not!)
   */
  boolean isSupportsEmptyTransactions();

  /**
   * Indicates the need to insert a placeholder (0) for auto increment fields.
   *
   * @return true if we need a placeholder for auto increment fields in insert statements.
   */
  boolean isNeedsPlaceHolder();

  /**
   * @return the function for Sum agrregate
   */
  String getFunctionSum();

  /**
   * @return the function for Average agrregate
   */
  String getFunctionAverage();

  /**
   * @return the function for Minimum agrregate
   */
  String getFunctionMinimum();

  /**
   * @return the function for Maximum agrregate
   */
  String getFunctionMaximum();

  /**
   * @return the function for Count agrregate
   */
  String getFunctionCount();

  /**
   * Get the schema-table combination to query the right table. Usually that is SCHEMA.TABLENAME,
   * however there are exceptions to this rule...
   *
   * @param schemaName The schema name
   * @param tablePart The table name
   * @return the schema-table combination to query the right table.
   */
  String getSchemaTableCombination(String schemaName, String tablePart);

  /**
   * Get the maximum length of a text field for this database connection. This includes optional
   * CLOB, Memo and Text fields. (the maximum!)
   *
   * @return The maximum text field length for this database type. (mostly CLOB_LENGTH)
   */
  int getMaxTextFieldLength();

  /**
   * Get the maximum length of a text field (VARCHAR) for this database connection. If this size is
   * exceeded use a CLOB.
   *
   * @return The maximum VARCHAR field length for this database type. (mostly identical to
   *     getMaxTextFieldLength() - CLOB_LENGTH)
   */
  int getMaxVARCHARLength();

  /**
   * Generates the SQL statement to add a column to the specified table
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoIncrement whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to add a column to the specified table
   */
  String getAddColumnStatement(
      String tableName,
      IValueMeta v,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon);

  /**
   * Generates the SQL statement to drop a column from the specified table
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoIncrement whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to drop a column from the specified table
   */
  String getDropColumnStatement(
      String tableName,
      IValueMeta v,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon);

  /**
   * Generates the SQL statement to modify a column in the specified table
   *
   * @param tableName The table to add
   * @param v The column defined as a value
   * @param tk the name of the technical key field
   * @param useAutoIncrement whether or not this field uses auto increment
   * @param pk the name of the primary key field
   * @param semicolon whether or not to add a semi-colon behind the statement.
   * @return the SQL statement to modify a column in the specified table
   */
  String getModifyColumnStatement(
      String tableName,
      IValueMeta v,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon);

  /**
   * Clone this database interface: copy all info to a new object
   *
   * @return the cloned Database Interface object.
   */
  Object clone();

  /**
   * The reserved words of this database type.
   *
   * <p>{@link BaseDatabaseMeta} turns this list into a case-insensitive lookup the first time
   * {@link #isReservedWord(String)} is called and keeps it for the lifetime of the instance (clones
   * share it). An implementation whose list depends on instance state that changes after that point
   * must override {@link #isReservedWord(String)} too, or call {@link
   * BaseDatabaseMeta#clearReservedWordsCache()} when that state changes.
   *
   * @return an array of reserved words for the database type...
   */
  String[] getReservedWords();

  /**
   * Checks whether a word is one of the {@link #getReservedWords() reserved words}, ignoring case
   * the way {@link String#equalsIgnoreCase(String)} does. This is called for every identifier that
   * is quoted, so implementations should not rebuild the list on each call.
   *
   * @param word the word to check, may be null
   * @return true if the word is reserved on this database type
   */
  default boolean isReservedWord(String word) {
    return Const.indexOfString(word, getReservedWords()) >= 0;
  }

  /**
   * @return true if reserved words need to be double quoted ("password", "select", ...)
   */
  boolean isQuoteReservedWords();

  /**
   * @return The start quote sequence, mostly just double quote, but sometimes [, ...
   */
  String getStartQuote();

  /**
   * @return The end quote sequence, mostly just double quote, but sometimes ], ...
   */
  String getEndQuote();

  /**
   * @return a list of table types to retrieve tables for the database This is mostly just { "TABLE"
   *     }
   */
  String[] getTableTypes();

  /**
   * @return a list of table types to retrieve views for the database This is mostly just { "VIEW" }
   */
  String[] getViewTypes();

  /**
   * @return a list of table types to retrieve synonyms for the database
   */
  String[] getSynonymTypes();

  /**
   * @return true if we need to supply the schema-name to getTables in order to get a correct list
   *     of items.
   */
  boolean useSchemaNameForTableList();

  /**
   * @return true if the database supports views
   */
  boolean isSupportsViews();

  /**
   * @return true if the database supports synonyms
   */
  boolean isSupportsSynonyms();

  /**
   * @return The SQL on this database to get a list of stored procedures.
   */
  String getSqlListOfProcedures();

  /**
   * @param tableName The table to be truncated.
   * @return The SQL statement to truncate a table: remove all rows from it without a transaction
   */
  String getTruncateTableStatement(String tableName);

  /**
   * @return true if the database rounds floating point numbers to the right precision. For example
   *     if the target field is number(7,2) the value 12.399999999 is converted into 12.40
   */
  boolean isSupportsFloatRoundingOnUpdate();

  /**
   * @param tableNames The names of the tables to lock
   * @return The SQL command to lock database tables for write purposes. null is returned in case
   *     locking is not supported on the target database.
   */
  String getSqlLockTables(String[] tableNames);

  /**
   * @param tableNames The names of the tables to unlock
   * @return The SQL command to unlock the database tables. null is returned in case locking is not
   *     supported on the target database.
   */
  String getSqlUnlockTables(String[] tableNames);

  /**
   * @return true if the database resultsets support getTimeStamp() to retrieve date-time. (Date)
   */
  boolean isSupportsTimeStampToDateConversion();

  /**
   * @return true if the database JDBC driver supports batch updates For example Interbase doesn't
   *     support this!
   */
  boolean isSupportsBatchUpdates();

  /**
   * @return true if the database supports a boolean, bit, logical, ... datatype
   */
  boolean isSupportsBooleanDataType();

  /**
   * @param b Set to true if the database supports a boolean, bit, logical, ... datatype
   */
  void setSupportsBooleanDataType(boolean b);

  /**
   * @return true if reserved words' case should be preserved
   */
  boolean isPreserveReservedCase();

  /**
   * @param b Set to true if reserved words' case should be preserved
   */
  void setPreserveReservedCase(boolean b);

  /**
   * @return true if the database defaults to naming tables and fields in upper case. True for most
   *     databases except for stuborn stuff like Postgres ;-)
   */
  boolean isDefaultingToUppercase();

  /**
   * @return a map of all the extra URL options you want to set, retrieved from the attributes list
   *     (NOT synchronized!)
   */
  Map<String, String> getExtraOptions();

  /**
   * Add an extra option to the attributes list
   *
   * @param databaseTypeCode The database type code for which the option applies
   * @param option The option to set
   * @param value The value of the option
   */
  void addExtraOption(String databaseTypeCode, String option, String value);

  /**
   * @return The extra option separator in database URL for this platform (usually this is semicolon
   *     ; )
   */
  String getExtraOptionSeparator();

  /**
   * @return The extra option value separator in database URL for this platform (usually this is the
   *     equal sign = )
   */
  String getExtraOptionValueSeparator();

  /**
   * @return This indicator separates the normal URL from the options
   */
  String getExtraOptionIndicator();

  /**
   * @return true if the database supports connection options in the URL, false if they are put in a
   *     Properties object.
   */
  boolean isSupportsOptionsInURL();

  /**
   * JDBC connection properties contributed by the database plugin itself, on top of the extra
   * options the user entered on the Options tab.
   *
   * <p>This is the hook for plugin-specific settings that have to reach the driver as properties
   * rather than as part of the URL: TLS key stores, wallet locations and the like. The user's own
   * extra options are applied <em>after</em> these, so an explicit entry on the Options tab always
   * wins over a value computed here.
   *
   * @param variables the variables to resolve the values with
   * @return the properties to add to the connection, never {@code null}
   */
  default Properties getConnectionProperties(IVariables variables) {
    return new Properties();
  }

  /**
   * Prepares a connection the moment it is opened, before the SQL the user asked to run on connect.
   *
   * <p>This is the hook for session setup the plugin itself is responsible for, such as loading
   * extensions or registering credentials, which the user's own connect SQL may then rely on. It is
   * not logged the way the user's connect SQL is, so it may hold secrets.
   *
   * @param connection the connection that was just opened
   * @param variables the variables to resolve the settings with
   * @param log the log of the database the connection belongs to
   * @throws HopDatabaseException when the connection cannot be prepared; the connection is then
   *     closed and the connect fails
   */
  default void initializeConnection(
      java.sql.Connection connection, IVariables variables, ILogChannel log)
      throws HopDatabaseException {
    // Most databases need nothing beyond the URL and the connection properties.
  }

  /**
   * @return extra help text on the supported options on the selected database platform.
   */
  String getExtraOptionsHelpText();

  /**
   * @return true if the database JDBC driver supports getBlob on the resultset. If not we must use
   *     getBytes() to get the data.
   * @deprecated The getter a binary column needs is decided by the JDBC type the driver reports for
   *     that column, not by the connection: BLOB maps to {@code java.sql.Blob} and BINARY,
   *     VARBINARY and LONGVARBINARY map to {@code byte[]}. A flag answered once per connection
   *     could not tell those apart, so it fetched VARBINARY columns as Blobs and drivers that
   *     follow the specification refused (issue #8207). It is no longer consulted anywhere: every
   *     dialect that answered it did so to work around that defect, DB2 included, whose stated
   *     reason turned out to be a misreading of it — a current DB2 driver serves a real BLOB column
   *     through {@code getBlob()} without complaint. A driver that genuinely cannot says so with a
   *     value binding for {@link org.apache.hop.core.row.IValueMeta#TYPE_BINARY} in its own {@link
   *     #getTypeRules()}. No dialect Hop ships needs one. This method will be removed.
   */
  @Deprecated(since = "2.20")
  boolean isSupportsGetBlob();

  /**
   * @return The SQL to execute right after connecting
   */
  String getConnectSql();

  /**
   * @param sql The SQL to execute right after connecting
   */
  void setConnectSql(String sql);

  /**
   * @return true if the database supports setting the maximum number of return rows in a resultset.
   */
  boolean isSupportsSetMaxRows();

  /**
   * @param tableName The table to verify the existance for
   * @return The SQL to execute to verify if the given table exists. If an Exception is thrown for
   *     this SQL, we don't have the table.
   */
  String getSqlTableExists(String tableName);

  /**
   * @param column The column to verify the existance for
   * @param tableName The table to verify the existance for
   * @return The SQL to execute to verify if the given table exists. If an Exception is thrown for
   *     this SQL, we don't have the column.
   */
  String getSqlColumnExists(String column, String tableName);

  /**
   * @return true if the database is streaming results (normally this is an option just for MySQL).
   */
  boolean isStreamingResults();

  /**
   * @param useStreaming true if we want the database to stream results (normally this is an option
   *     just for MySQL).
   */
  void setStreamingResults(boolean useStreaming);

  /**
   * @return true if all fields should always be quoted in db
   */
  boolean isQuoteAllFields();

  /**
   * @param quoteAllFields true if all fields in DB should be quoted.
   */
  void setQuoteAllFields(boolean quoteAllFields);

  /**
   * @return true if all identifiers should be forced to lower case
   */
  boolean isForcingIdentifiersToLowerCase();

  /**
   * @param forceLowerCase true if all identifiers should be forced to lower case
   */
  void setForcingIdentifiersToLowerCase(boolean forceLowerCase);

  /**
   * @return true if all identifiers should be forced to upper case
   */
  boolean isForcingIdentifiersToUpperCase();

  /**
   * @param forceUpperCase true if all identifiers should be forced to upper case
   */
  void setForcingIdentifiersToUpperCase(boolean forceUpperCase);

  /**
   * @return true if we use a double decimal separator to specify schema/table combinations on
   *     MS-SQL server
   */
  boolean isUsingDoubleDecimalAsSchemaTableSeparator();

  /**
   * @param useDoubleDecimalSeparator true if we should use a double decimal separator to specify
   *     schema/table combinations on MS-SQL server
   */
  void setUsingDoubleDecimalAsSchemaTableSeparator(boolean useDoubleDecimalSeparator);

  /**
   * @return true if this database needs a transaction to perform a query (auto-commit turned off).
   */
  boolean isRequiringTransactionsOnQueries();

  /** Handles the special case of Oracle where NUMBER(38) is interpreted as Integer or BigNumber */
  /**
   * @deprecated An Oracle-specific option that has no business on the interface every dialect *
   *     implements. Oracle now expresses it through its own {@link #getTypeRules()}; this accessor
   *     * remains so that existing dialects and callers keep working.
   */
  @Deprecated(since = "2.20")
  boolean isStrictBigNumberInterpretation();

  /**
   * You can use this method to supply an alternate factory for the test method in the dialogs. This
   * is useful for plugins like SAP/R3 and PALO.
   *
   * @return the name of the database test factory to use.
   */
  String getDatabaseFactoryName();

  /**
   * @return The preferred schema name of this database connection.
   */
  String getPreferredSchemaName();

  /**
   * @param preferredSchemaName The preferred schema name of this database connection.
   */
  void setPreferredSchemaName(String preferredSchemaName);

  /**
   * Verifies on the specified database connection if an index exists on the fields with the
   * specified name.
   *
   * @param database
   * @param schemaName
   * @param tableName
   * @param idxFields
   * @return
   * @throws HopDatabaseException
   */
  boolean hasIndex(Database database, String schemaName, String tableName, String[] idxFields)
      throws HopDatabaseException;

  /**
   * @return true if the database supports sequences with a maximum value option. The default is
   *     true.
   */
  boolean isSupportsSequenceNoMaxValueOption();

  /**
   * @return true if we need to append the PRIMARY KEY block in the create table block after the
   *     fields, required for Cache.
   */
  boolean isRequiresCreateTablePrimaryKeyAppend();

  /**
   * @return true if the database requires you to cast a parameter to varchar before comparing to
   *     null.
   */
  boolean isRequiresCastToVariousForIsNull();

  /**
   * @return Handles the special case of DB2 where the display size returned is twice the precision.
   *     In that case, the length is the precision.
   */
  boolean isDisplaySizeTwiceThePrecision();

  /**
   * Most databases allow you to retrieve result metadata by preparing a SELECT statement.
   *
   * @return true if the database supports retrieval of query metadata from a prepared statement.
   *     False if the query needs to be executed first.
   */
  boolean isSupportsPreparedStatementMetadataRetrieval();

  /**
   * @param tableName
   * @return true if the specified table is a system table
   */
  boolean isSystemTable(String tableName);

  /**
   * @return true if the database supports newlines in a SQL statements.
   */
  boolean isSupportsNewLinesInSql();

  /**
   * @return the SQL to retrieve the list of schemas
   */
  String getSqlListOfSchemas();

  /**
   * @return The maximum number of columns in a database, {@literal <=}0 means: no known limit
   */
  int getMaxColumnsInIndex();

  /**
   * @return true if the database supports error handling (recovery of failure) while doing batch
   *     updates.
   */
  boolean IsSupportsErrorHandlingOnBatchUpdates();

  /**
   * What this database's JDBC driver does with a batch when one of its rows fails. Transforms use
   * it, through {@link org.apache.hop.core.database.batch.BatchSupport}, to keep batching with an
   * error hop attached and still route every row correctly.
   *
   * <p>Declare a value only after measuring it against a real server with {@link
   * org.apache.hop.core.database.batch.BatchContractProbe}. Leave it null when it hasn't been
   * measured: a failed batch is then handled the way it always was.
   *
   * @return the contract, or null if this dialect does not declare one
   */
  default org.apache.hop.core.database.batch.BatchFailureContract getBatchFailureContract() {
    return null;
  }

  /**
   * Which row of a failed batch the driver says caused the failure, when it says so. Drivers that
   * lose the whole batch on a failure (PostgreSQL) often name the failing entry in the exception
   * message. With that index, recovery re-runs the rows before it in one batch instead of searching
   * for the failing row, which saves most of the round trips.
   *
   * <p>The answer is used as a hint only: the named row is run on its own before it is rejected,
   * and a wrong index falls back to the slower search. Return -1 when the failure doesn't say.
   *
   * @param failure what {@code executeBatch()} threw
   * @return the zero-based index of the failing entry within that batch, or -1 if unknown
   */
  default int getFailedBatchEntry(java.sql.SQLException failure) {
    return -1;
  }

  /**
   * How this database writes the DML statements Hop generates beyond a plain one-row INSERT, UPDATE
   * or DELETE: its upsert forms (MERGE, ON CONFLICT, ON DUPLICATE KEY) and the statements that
   * carry several rows at once, see {@link org.apache.hop.core.database.dml.DmlSyntax}.
   *
   * <p>Return null when the database has none of these, or when nobody has verified that they work:
   * Hop then writes one row per statement, and a transform that needs an upsert refuses the
   * connection with a clear message instead of failing on the first row. Declare only the forms a
   * test ran against the database, and only for the dialect itself ({@code getClass() ==
   * MyDatabaseMeta.class}): a dialect that extends it talks to another server and has to declare
   * its own.
   *
   * @return the DML syntax, or null when the database has no upsert and only one-row statements in
   *     Hop
   */
  default org.apache.hop.core.database.dml.DmlSyntax getDmlSyntax() {
    return null;
  }

  /**
   * The type a parameter is cast to when {@link #getDmlSyntax()} casts its parameters ({@link
   * org.apache.hop.core.database.dml.DmlSyntax#castParameters()}), from what {@link
   * java.sql.DatabaseMetaData#getColumns} reports for the target column.
   *
   * <p>The cast gives an untyped parameter its column's type; the column itself then decides, as it
   * does for a plain INSERT or UPDATE, whether the value fits. A cast must therefore not change the
   * value: on a database where a cast to {@code varchar(5)} cuts a longer string without an error,
   * or a cast to {@code numeric(5,2)} rounds a key before it is compared, cast to the type without
   * its length or precision, or to the widest one. The default keeps the column's length and
   * precision, see {@link org.apache.hop.core.database.dml.DmlColumns#nativeType(String, int, int,
   * int)}: right for a database that refuses a value too long for a parameter cast to it, as DB2
   * does.
   *
   * @param typeName TYPE_NAME
   * @param dataType DATA_TYPE, a {@link java.sql.Types} constant
   * @param columnSize COLUMN_SIZE
   * @param decimalDigits DECIMAL_DIGITS, or -1 when the driver reports none
   * @return the type to cast to, or null when it is unknown
   */
  default String getDmlCastType(String typeName, int dataType, int columnSize, int decimalDigits) {
    return org.apache.hop.core.database.dml.DmlColumns.nativeType(
        typeName, dataType, columnSize, decimalDigits);
  }

  /**
   * Whether this database can compare two values of a column with {@code <>}, from what {@link
   * java.sql.DatabaseMetaData#getColumns} reports for it. An upsert that updates only changed rows
   * compares every updated column; when one can't be compared it updates every matched row instead,
   * since it can't tell whether that column changed.
   *
   * <p>The default refuses the large object, XML and structured types of JDBC, see {@link
   * org.apache.hop.core.database.dml.DmlColumns#comparable(String, int)}. Add the types of the
   * database that have no {@code <>}, or one that doesn't compare the whole value.
   *
   * @param typeName TYPE_NAME
   * @param dataType DATA_TYPE, a {@link java.sql.Types} constant
   * @return false when {@code a <> b} is an error, or not a comparison of the values, for this type
   */
  default boolean isDmlComparable(String typeName, int dataType) {
    return org.apache.hop.core.database.dml.DmlColumns.comparable(typeName, dataType);
  }

  /**
   * The collations to convert cast parameters with, by column name, for the columns of a table
   * whose cast would otherwise convert a value with the wrong code page. Asked once per table when
   * its columns are read for the casts ({@link org.apache.hop.core.database.dml.DmlColumns}), on
   * the open connection. A parameter of such a column is written {@code CAST(? COLLATE collation AS
   * type)}, which is SQL Server's syntax: only declare it for a database that has that syntax.
   *
   * <p>SQL Server needs it: mssql-jdbc sends a string as {@code nvarchar}, and a cast to {@code
   * varchar} converts it to the code page of the database's default collation, not the column's. A
   * character the default code page lacks then becomes '?' or a look-alike without an error, in a
   * value and in a key alike, so a key with such a character silently matches no row, or the wrong
   * one. Converted with the column's collation, the value keeps its characters and still compares
   * as {@code varchar}, so an index on the column is still used.
   *
   * @param metaData the metadata of the open connection
   * @param catalog the table's catalog as the metadata reports it; may be null
   * @param schema the table's schema as the metadata reports it; may be null
   * @param table the table name as the metadata reports it
   * @return the collation of each column that needs one; empty when none does, the default
   * @throws java.sql.SQLException when the collations can't be read
   */
  default java.util.Map<String, String> getDmlCastCollations(
      java.sql.DatabaseMetaData metaData, String catalog, String schema, String table)
      throws java.sql.SQLException {
    return java.util.Map.of();
  }

  /**
   * The type a parameter of a {@code VALUES} list of several rows is cast to, when the syntax casts
   * those lists ({@link org.apache.hop.core.database.dml.DmlSyntax#castValuesLists()}). The cast
   * has to change no value on its way to the column, which assigns it as it would assign the
   * parameter itself. The default is the column's cast type, {@link #getDmlCastType}.
   *
   * @param castType the column's cast type, as {@link #getDmlCastType} wrote it
   * @return the type to cast the parameter to
   */
  default String getDmlValuesListCastType(String castType) {
    return castType;
  }

  /**
   * The type a key parameter of a derived table is cast to, when the syntax casts its parameters
   * ({@link org.apache.hop.core.database.dml.DmlSyntax#castParameters()}): the source of an UPDATE,
   * DELETE or MERGE of several rows, matched on {@code t.key = s.key}. The one-row statement
   * compares {@code key = ?} with the parameter as the driver types it, so the cast has to give the
   * parameter that same type. A cast to the column type would cut or round the key before the
   * comparison: a timestamp cast to {@code date}, or 1.5 cast to {@code int}, then matches a row
   * that the one-row statement leaves alone.
   *
   * <p>The default is the column's cast type: right for a database that types a parameter compared
   * with a column as that column, as DB2 does with an untyped parameter marker. A database whose
   * driver sends a type with the value overrides this for the Hop types it binds that way.
   *
   * @param castType the column's cast type, as {@link #getDmlCastType} wrote it
   * @param bindType how Hop binds the key's value, see {@link IValueMeta#setPreparedStatementValue}
   * @return the type to cast the key parameter to
   */
  default String getDmlKeyCastType(String castType, IValueMeta bindType) {
    return castType;
  }

  /**
   * The type a parameter of a derived table is cast to because of how Hop binds it, for a dialect
   * that doesn't cast its parameters ({@link
   * org.apache.hop.core.database.dml.DmlSyntax#castParameters()} false): the source of an UPDATE of
   * several rows, {@code UPDATE t INNER JOIN (SELECT ? AS k, ? AS v UNION ALL ...) s}. In the
   * one-row statement the same parameter is compared with or written into its column and takes that
   * column's type; in a derived table it has no column, and the database types it from the value
   * alone.
   *
   * <p>The default, null, leaves every parameter bare.
   *
   * @param bindType how Hop binds the value, see {@link IValueMeta#setPreparedStatementValue}
   * @return the type to cast the parameter to, or null for a bare parameter
   */
  default String getDmlBoundParameterCastType(IValueMeta bindType) {
    return null;
  }

  /**
   * Why statements of several rows must not be used for a table on this open connection although
   * {@link #getDmlSyntax()} declares them: a session setting or a kind of table with which the
   * database treats a bad row in a statement of several rows differently from the same row in a
   * statement of its own. MySQL outside strict SQL mode, for one, writes a column's implicit
   * default for a NULL in a NOT NULL column of a multi-row INSERT and only warns, where the one-row
   * INSERT fails; a MyISAM table does the same in strict mode. The row would then be changed
   * silently instead of rejected.
   *
   * <p>Asked once per target table when the statements are planned, on the connection they will run
   * on, so it may run queries. When in doubt, give a reason: one row per statement costs speed
   * only.
   *
   * @param connection the open connection
   * @param spec the statement to write, with its target table
   * @return why one row per statement is written, or null when several rows per statement are fine
   */
  default String getMultiRowDmlRefusal(
      java.sql.Connection connection, org.apache.hop.core.database.dml.DmlSpec spec) {
    return null;
  }

  /**
   * The most bytes one statement may take on this open connection, the values of its parameters
   * included, where a statement of one row only has to fit its own row: MySQL's {@code
   * max_allowed_packet}, for one. Statements of several rows are then cut short before they reach
   * it.
   *
   * <p>Asked once per target table when the statements are planned, so it may run a query.
   *
   * @param connection the open connection
   * @return the limit in bytes, or 0 when the database has none that matters
   */
  default long getMaxDmlStatementBytes(java.sql.Connection connection) {
    return 0;
  }

  /**
   * Get the SQL to insert a new empty unknown record in a dimension.
   *
   * @param schemaTable the schema-table name to insert into
   * @param keyField The key field
   * @param versionField the version field
   * @return the SQL to insert the unknown record into the SCD.
   */
  String getSqlInsertAutoIncUnknownDimensionRow(
      String schemaTable, String keyField, String versionField);

  /**
   * @return true if this is a relational database you can explore. Return false for SAP, PALO, etc.
   */
  boolean isExplorable();

  /**
   * @return true if this is a relational database for which the connection can be tested.
   */
  boolean isTestable();

  /**
   * @return true if this is a relational database for which exploring is disabled
   */
  boolean isExploringDisabled();

  /**
   * @return The SQL on this database to get a list of sequences.
   */
  String getSqlListOfSequences();

  /**
   * Adds quotes around the string according to the database dialect and also escapes special
   * characters like CR, LF and the quote character itself.
   *
   * @param string
   * @return A string that is properly quoted for use in a SQL statement (insert, update, delete,
   *     etc.)
   */
  String quoteSqlString(String string);

  /**
   * Returns the SQL Statement that counts the number of rows in the table.
   *
   * @param tableName
   * @return
   */
  String getSelectCountStatement(String tableName);

  /**
   * Generate a column alias given the column index and suggested name.
   *
   * @param columnIndex Index of the column in the query
   * @param suggestedName Suggested column name
   * @return Column alias that is valid for this database
   */
  String generateColumnAlias(int columnIndex, String suggestedName);

  /**
   * Parse all possible statements from the provided SQL script.
   *
   * @param sqlScript Raw SQL Script to be parsed into executable statements.
   * @return List of parsed SQL statements to be executed separately.
   */
  List<String> parseStatements(String sqlScript);

  /**
   * Parse the statements in the provided SQL script, provide more information about where each was
   * found in the script.
   *
   * @param sqlScript Raw SQL Script to be parsed into executable statements.
   * @return List of SQL script statements to be executed separately.
   */
  List<SqlScriptStatement> getSqlScriptStatements(String sqlScript);

  /**
   * What the driver said about the server this connection reached, or null when nobody has asked it
   * yet. See {@link org.apache.hop.core.database.types.ServerInfo}.
   */
  default org.apache.hop.core.database.types.ServerInfo getServerInfo() {
    return null;
  }

  /** Hands the dialect what the driver said about the server. */
  default void setServerInfo(org.apache.hop.core.database.types.ServerInfo serverInfo) {
    // A dialect that does not keep it simply never overrules a declared type.
  }

  /**
   * Whether this server has the column type this dialect just named.
   *
   * <p>Only a dialect can answer this, because only it knows which version of its database grew
   * which type, and how to tell: {@code DatabaseMetaData.getTypeInfo()} looks like the answer but
   * several drivers compile that list in rather than asking the server. So the default is yes, and
   * a dialect with a version dependent type says otherwise by overriding this.
   *
   * <p>A no means the column is written as text instead; see {@link
   * org.apache.hop.core.database.types.ColumnTypeFallback}.
   *
   * @param columnType the type name, without any size after it, upper case
   */
  default boolean isColumnTypeAvailable(String columnType) {
    return true;
  }

  /**
   * The column type rules this dialect contributes, most specific first.
   *
   * <p>Rules are inherited through the class hierarchy in the ordinary Java way, so a dialect that
   * extends another starts from its rules and can prepend its own. This is the replacement for the
   * {@code isXVariant()} methods below: instead of core asking "is this Postgres-like?" and
   * switching on the answer, the dialect states what it does.
   *
   * @return the rules, empty by default
   */
  default java.util.List<org.apache.hop.core.database.types.IDatabaseTypeRule> getTypeRules() {
    return java.util.List.of();
  }

  /**
   * Whether a backslash in a string literal escapes the next character, so {@code 'O\'Brien'} is
   * one literal. MySQL and MariaDB do this by default. Hop needs it to tell a '?' parameter marker
   * from a '?' inside a literal.
   *
   * @return true when a backslash escapes the next character in a string literal
   */
  default boolean isBackslashEscapingStrings() {
    return false;
  }

  /**
   * Whether the dialect has operators that start with '?', such as the PostgreSQL JSONB operators
   * {@code ?|} and {@code ?&}, with {@code ??} for a '?' operator in JDBC. Hop then does not take
   * them for parameter markers. In other dialects {@code ?|} is a marker before a '|'.
   *
   * @return true when '?|', '?&amp;' and '??' are operators rather than parameter markers
   */
  default boolean isQuestionMarkOperators() {
    return false;
  }

  /**
   * @return true if the database is a MySQL variant, like MySQL 5.1, InfiniDB, InfoBright, and so
   *     on.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isMySqlVariant();

  /**
   * @return true if the database is a Postgres variant like Postgres, Greenplum, Redshift, and so
   *     on.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isPostgresVariant();

  /**
   * @return true if the database is a Sybase variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isSybaseVariant();

  /**
   * @return true if the database is a SybaseIQ variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isSybaseIQVariant();

  /**
   * @return true if the database is a neoview variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isNeoviewVariant();

  /**
   * @return true if the database is a DuckDB variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isDuckDbVariant();

  /**
   * @return true if the database is a DuckDB variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isExasolVariant();

  /**
   * @return true if the database is an Informix variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isInformixVariant();

  /**
   * @return true if the database is a MS SQL Server (native) variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isMsSqlServerNativeVariant();

  /**
   * @return true if the database is a MS SQL Server variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isMsSqlServerVariant();

  /**
   * @return true if the database is an Oracle variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isOracleVariant();

  /**
   * @return true if the database is a Netezza variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isNetezzaVariant();

  /**
   * @return true if the database is a SQLite variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isSqliteVariant();

  /**
   * @return true if the database is a Terradata variant.
   * @deprecated Dialects now describe their own column types through {@link #getTypeRules()}, which
   *     core matches by dialect plugin type and class hierarchy rather than by vendor name. This
   *     flag is still honoured for dialects that have not migrated, so existing implementations
   *     keep working, and will be removed once the migration completes.
   */
  @Deprecated(since = "2.20")
  boolean isTeradataVariant();

  /**
   * Returns a true if savepoints can be released, false if not.
   *
   * @return
   */
  boolean isReleaseSavepoint();

  /**
   * Returns the tablespace DDL fragment for a "Data" tablespace. In most databases that use
   * tablespaces this is where the tables are to be created.
   *
   * @param variables variables used for possible substitution
   * @param databaseMeta databaseMeta the database meta used for possible string enclosure of the
   *     tablespace. This method needs this as this is done after environmental substitution.
   * @return String the tablespace name for tables in the format "tablespace TABLESPACE_NAME". The
   *     TABLESPACE_NAME and the passed DatabaseMata determines if TABLESPACE_NAME is to be enclosed
   *     in quotes.
   */
  String getDataTablespaceDDL(IVariables variables, DatabaseMeta databaseMeta);

  /**
   * Returns the tablespace DDL fragment for an "Index" tablespace.
   *
   * @param variables variables used for possible substitution
   * @param databaseMeta databaseMeta the database meta used for possible string enclosure of the
   *     tablespace. This method needs this as this is done after environmental substitution.
   * @return String the tablespace name for indicis in the format "tablespace TABLESPACE_NAME". The
   *     TABLESPACE_NAME and the passed DatabaseMata determines if TABLESPACE_NAME is to be enclosed
   *     in quotes.
   */
  String getIndexTablespaceDDL(IVariables variables, DatabaseMeta databaseMeta);

  /**
   * This method allows a database dialect to convert database specific data types to Hop data
   * types.
   *
   * @param resultSet The result set, already positioned on a row
   * @param valueMeta The description of the value to retrieve
   * @param index the index on which we need to retrieve the value, 0-based.
   * @return The correctly converted Hop data type corresponding to the valueMeta description.
   * @throws HopDatabaseException
   */
  Object getValueFromResultSet(ResultSet resultSet, IValueMeta valueMeta, int index)
      throws HopDatabaseException;

  /**
   * @return true if the database supports the use of safe-points and if it is appropriate to ever
   *     use it (default to false)
   */
  boolean isUseSafePoints();

  /**
   * @return true if the database supports error handling (the default). Returns false for certain
   *     databases (SQLite) that invalidate a prepared statement or even the complete connection
   *     when an error occurs.
   */
  boolean isSupportsErrorHandling();

  /**
   * Convert a value in the SQL equivalent. For example, convert String "Apache" into 'Apache' or
   * into Oracle date format TO_DATE('2012/08/16 15:36:59', 'YYYY/MM/DD HH24:MI:SS')
   *
   * @param valueMeta The description of the value. The date format used is taken from this value
   *     unless dateFormat is specified (not null or empty)
   * @param valueData The data to convert.
   * @return The value SQL clause
   * @throws HopValueException in case there is a data conversion error.
   */
  String getSqlValue(IValueMeta valueMeta, Object valueData, String dateFormat)
      throws HopValueException;

  /**
   * Get the DELETE statement for the current database given the table name
   *
   * @param tableName
   * @return
   */
  String getSqlDeleteStmt(String tableName);

  /**
   * Get the UPDATE statement for the current database given the table name
   *
   * @param tableName
   * @return
   */
  String getSqlUpdateStmt(String tableName);

  /**
   * @return true if this database only supports metadata retrieval on a result set, never on a
   *     statement (even if the statement has been executed)
   */
  boolean isSupportsResultSetMetadataRetrievalOnly();

  /**
   * @return true if the database supports the Timestamp data type (nanosecond precision and all)
   */
  boolean isSupportsTimestampDataType();

  /**
   * @param b Set to true if the database supports the Timestamp data type (nanosecond precision and
   *     all)
   */
  void setSupportsTimestampDataType(boolean b);

  /**
   * Given a String, this will sanitize and return a value safe for usage as a column name
   *
   * @param fieldname value to sanitize
   * @return a String safe for usage as a column name without the need for quoting
   */
  String getSafeFieldname(String fieldname);

  /**
   * @return true if the database supports sequences with a maximum value option. The default is
   *     true.
   */
  String getSequenceNoMaxValueOption();

  /**
   * @return true if the database supports autoGeneratedKeys
   */
  boolean isSupportsAutoGeneratedKeys();

  /**
   * Customizes the IValueMeta defined in the base
   *
   * @param v the determined iValueMeta
   * @param rm the sql column type
   * @param index the index to the column to customize
   * @return IValueMeta customized with the data base specific types
   */
  IValueMeta customizeValueFromSqlType(IValueMeta v, ResultSetMetaData rm, int index)
      throws SQLException;

  /**
   * Customizes the IValueMeta defined in the base
   *
   * @return String the create table statement
   */
  String getCreateTableStatement();

  /** Set default options for this database */
  default void addDefaultOptions() {
    // Default implementation does nothing
  }

  /**
   * Create SqlScriptParser for current database dialect
   *
   * @return instance of SqlScriptParser for current database dialect
   */
  default SqlScriptParser createSqlScriptParser() {
    return new SqlScriptParser(true);
  }

  /**
   * @return true if database supports the standard table output transform
   */
  default boolean supportsStandardTableOutput() {
    return true;
  }

  /**
   * Names a class in the same plugin that adjusts this database's widgets in the connection dialog,
   * for example to hide options that do not apply. The class implements {@code
   * IGuiPluginCompositeWidgetsListener} and has a public constructor taking this {@link IDatabase}.
   * It is given as a name so that the database can be used without the GUI on the classpath.
   *
   * @return the class name, or null when the widgets need no adjusting
   */
  default String getGuiWidgetsListenerClassName() {
    return null;
  }

  /**
   * @return the unsupported message if database does not support standard table output transform
   */
  default String getUnsupportedTableOutputMessage() {
    return "";
  }

  /**
   * Allows to get the column name for JDBC drivers with different behavior for aliases depending on
   * the connector version.
   *
   * @param dbMetaData
   * @param rsMetaData
   * @param index
   * @return empty if the database doesn't support the legacy column name feature
   * @throws HopDatabaseException
   */
  default String getLegacyColumnName(
      DatabaseMetaData dbMetaData, ResultSetMetaData rsMetaData, int index)
      throws HopDatabaseException {
    return "";
  }

  /**
   * Forms the drop table statement specific for a certain RDBMS.
   *
   * @param tableName Name of the table to drop
   * @return Drop table statement specific for the current database
   */
  String getDropTableIfExistsStatement(String tableName);

  /**
   * Returns false if exception doesn't require full exception log. Could be used in cases of DB
   * vendor specific error which doesn't require stack trace log.
   *
   * @param e exception to check
   * @return decision result
   */
  boolean isFullExceptionLog(Exception e);

  String getPort();

  void setPort(String port);

  /**
   * @return A manually entered URL which will be used over the internally generated one
   */
  String getManualUrl();

  /**
   * @param manualUrl A manually entered URL which will be used over the internally generated one
   */
  void setManualUrl(String manualUrl);

  /**
   * @return true if the database name is a required parameter
   */
  boolean isRequiresName();

  /**
   * If the database requires it you can generate an additional clause before the 'fields'
   * specification in an insert statement. For example, you might have INSERT INTO table1(field1,
   * field2, field3) but you need to include a PARTITION clause. That's what you can do right here.
   * If you make this method return PARTITION(field4) you will get INSERT INTO table1
   * PARTITION(field4) (field1, field2, field3).
   *
   * @param variables the variables to resolve with.
   * @param schemaTable The schema-table name combination (Fully qualified table name) to generate
   *     the clause for.
   */
  String getSqlInsertClauseBeforeFields(IVariables variables, String schemaTable);

  /**
   * Returns a list of UI element IDs that should be excluded from the database editor. Databricks
   * doesn't need database name or manual URL fields.
   *
   * @return List of element IDs to exclude
   */
  List<String> getRemoveItems();

  /**
   * Returns whether URL information should be hidden in test connection dialogs. Databricks URLs
   * may contain sensitive authentication tokens.
   *
   * @return true to hide URL information in test connection results
   */
  boolean isHideUrlInTestConnection();

  // SSH Tunnel configuration methods

  boolean isSshTunnelEnabled();

  void setSshTunnelEnabled(boolean enabled);

  String getSshTunnelHost();

  void setSshTunnelHost(String host);

  String getSshTunnelPort();

  void setSshTunnelPort(String port);

  String getSshTunnelUsername();

  void setSshTunnelUsername(String username);

  String getSshTunnelPassword();

  void setSshTunnelPassword(String password);

  boolean isSshTunnelUsePrivateKey();

  void setSshTunnelUsePrivateKey(boolean usePrivateKey);

  String getSshTunnelPrivateKeyFile();

  void setSshTunnelPrivateKeyFile(String privateKeyFile);

  String getSshTunnelPassphrase();

  void setSshTunnelPassphrase(String passphrase);

  /**
   * @return the SSH jump hosts the tunnel passes, in order, before it reaches the SSH server of
   *     {@link #getSshTunnelHost()}; empty for a direct tunnel to that server
   */
  List<SshJumpHost> getSshTunnelJumpHosts();

  void setSshTunnelJumpHosts(List<SshJumpHost> jumpHosts);

  /**
   * Character set of this database, used to validate that stream strings can be stored. The default
   * is UTF-8; dialects that keep an encoding at the database level (PostgreSQL {@code
   * server_encoding}, MySQL {@code character_set_database}) override this.
   */
  default String getDatabaseCharacterSet(Database database) throws HopDatabaseException {
    return "UTF-8";
  }

  /**
   * Fill in dialect-specific column constraints (NUL policy, character vs byte length, integer
   * ranges, UUID/JSON flags). The default uses JDBC SQL types from {@code column}.
   */
  default void enrichColumnValueConstraints(
      ColumnValueConstraints spec, DatabaseColumn column, String characterSet) {
    ColumnValueConstraints.enrichFromJdbc(spec, column);
  }
}
