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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.sql.BatchUpdateException;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.hop.core.DbCache;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopDatabaseBatchException;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.TestUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;

@ExtendWith(RestoreHopEnvironmentExtension.class)
class DatabaseTest {

  private static final String SQL_MOCK_EXCEPTION_MESSAGE = "SQL mock exception";
  private static final SQLException SQL_EXCEPTION = new SQLException(SQL_MOCK_EXCEPTION_MESSAGE);
  private static final String EXISTING_TABLE_NAME = "TABLE";
  private static final String NOT_EXISTING_TABLE_NAME = "NOT_EXISTING_TABLE";
  private static final String SCHEMA_TO_CHECK = "schemaPattern";
  private static final String[] TABLE_TYPES_TO_GET = {"TABLE", "VIEW"};

  // common fields
  private final String sql = "select * from employees";
  private final String columnName = "salary";
  private final ResultSet rs = mock(ResultSet.class);
  private final DatabaseMeta dbMetaMock = mock(DatabaseMeta.class);
  private final DatabaseMetaData dbMetaDataMock = mock(DatabaseMetaData.class);
  private final ILoggingObject log = mock(ILoggingObject.class);
  private final IDatabase iDatabase = mock(IDatabase.class);

  private final DatabaseMeta meta = mock(DatabaseMeta.class);
  private final PreparedStatement ps = mock(PreparedStatement.class);
  private final DatabaseMetaData dbMetaData = mock(DatabaseMetaData.class);
  private final ResultSetMetaData rsMetaData = mock(ResultSetMetaData.class);
  private Connection conn;
  private IVariables variables;

  // end common fields

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    TestUtil.registerTestPluginTypes();
  }

  @BeforeEach
  void setUp() throws Exception {
    conn = mockConnection(mock(DatabaseMetaData.class));
    when(log.getLogLevel()).thenReturn(LogLevel.NOTHING);
    variables = new Variables();
  }

  @Test
  void databasesOnTheSameConnectionAreEqualAndHashAlike() {
    DatabaseMeta connection = new DatabaseMeta();
    connection.setName("warehouse");
    DatabaseMeta sameName = new DatabaseMeta();
    sameName.setName("warehouse");
    DatabaseMeta otherName = new DatabaseMeta();
    otherName.setName("staging");

    Database first = new Database(log, variables, connection);
    Database second = new Database(log, variables, sameName);

    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    assertEquals(1, new HashSet<>(List.of(first, second)).size());
    assertNotEquals(first, new Database(log, variables, otherName));
    // No ClassCastException for another type
    assertNotEquals(first, connection);
    assertFalse(first.equals(null));
  }

  @Test
  void testGetQueryFieldsFromDatabaseMetaData() throws Exception {
    DatabaseMeta meta = mock(DatabaseMeta.class);
    DatabaseMetaData dbMetaData = mock(DatabaseMetaData.class);
    Connection conn = mockConnection(dbMetaData);
    ResultSet rs = mock(ResultSet.class);
    String columnName = "year";
    String columnType = "Integer";
    int columnSize = 15;

    when(dbMetaData.getColumns(
            nullable(String.class),
            nullable(String.class),
            nullable(String.class),
            nullable(String.class)))
        .thenReturn(rs);
    when(rs.next()).thenReturn(true).thenReturn(false);
    when(rs.getString("COLUMN_NAME")).thenReturn(columnName);
    when(rs.getString("SOURCE_DATA_TYPE")).thenReturn(columnType);
    when(rs.getInt("COLUMN_SIZE")).thenReturn(columnSize);

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    IRowMeta iRowMeta = db.getQueryFieldsFromDatabaseMetaData();

    assertEquals(1, iRowMeta.size());
    assertEquals(columnName, iRowMeta.getValueMeta(0).getName());
    assertEquals(columnType, iRowMeta.getValueMeta(0).getOriginalColumnTypeName());
    assertEquals(columnSize, iRowMeta.getValueMeta(0).getLength());
  }

  @Test
  void getParameterMetaDataMapsNvarcharAndNumeric() throws Exception {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    ParameterMetaData parameterMetaData = mock(ParameterMetaData.class);
    when(ps.getParameterMetaData()).thenReturn(parameterMetaData);
    when(parameterMetaData.getParameterCount()).thenReturn(2);
    when(parameterMetaData.getParameterType(1)).thenReturn(Types.NVARCHAR);
    when(parameterMetaData.getPrecision(1)).thenReturn(20);
    when(parameterMetaData.getScale(1)).thenReturn(0);
    when(parameterMetaData.getParameterType(2)).thenReturn(Types.NUMERIC);
    when(parameterMetaData.getPrecision(2)).thenReturn(18);
    when(parameterMetaData.getScale(2)).thenReturn(4);

    Database db = new Database(log, variables, meta);
    IRowMeta rowMeta = db.getParameterMetaData(ps);

    assertEquals(2, rowMeta.size());
    assertTrue(rowMeta.getValueMeta(0).isString());
    assertTrue(rowMeta.getValueMeta(1).isNumeric());
    assertFalse(rowMeta.getValueMeta(1).isInteger());
    assertEquals(4, rowMeta.getValueMeta(1).getPrecision());
  }

  @Test
  void parameterDiscoveryOnlyCachesWhenEnabledAndEvictsOnClose() throws Exception {
    final var dialect = new NoneDatabaseMeta();
    when(meta.getIDatabase()).thenReturn(dialect);
    final var metadata = mock(ParameterMetaData.class);
    when(ps.getParameterMetaData()).thenReturn(metadata);
    when(metadata.getParameterCount()).thenReturn(1);
    when(metadata.getParameterType(1)).thenReturn(Types.NUMERIC);
    when(metadata.getPrecision(1)).thenReturn(18);
    when(metadata.getScale(1)).thenReturn(4, 5, 6, 7);

    final var db = new Database(log, variables, meta);
    assertEquals(4, db.getParameterMetaData(ps).getValueMeta(0).getPrecision());
    assertEquals(5, db.getParameterMetaData(ps).getValueMeta(0).getPrecision());

    dialect.setCachePreparedStatementParameterTypes(true);
    final var first = db.getParameterMetaData(ps);
    assertEquals(6, first.getValueMeta(0).getPrecision());
    first.getValueMeta(0).setName("changed");
    final var cached = db.getParameterMetaData(ps);
    assertEquals("par1", cached.getValueMeta(0).getName());
    assertEquals(6, cached.getValueMeta(0).getPrecision());
    verify(ps, times(3)).getParameterMetaData();

    db.closePreparedStatement(ps);
    assertEquals(7, db.getParameterMetaData(ps).getValueMeta(0).getPrecision());
    verify(ps, times(4)).getParameterMetaData();
  }

  @Test
  void getParameterMetaDataMapsUnsizedNumericToInteger() throws Exception {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    ParameterMetaData parameterMetaData = mock(ParameterMetaData.class);
    when(ps.getParameterMetaData()).thenReturn(parameterMetaData);
    when(parameterMetaData.getParameterCount()).thenReturn(1);
    when(parameterMetaData.getParameterType(1)).thenReturn(Types.NUMERIC);
    when(parameterMetaData.getPrecision(1)).thenReturn(0);
    when(parameterMetaData.getScale(1)).thenReturn(0);

    Database db = new Database(log, variables, meta);
    IRowMeta rowMeta = db.getParameterMetaData(ps);

    assertEquals(1, rowMeta.size());
    assertTrue(rowMeta.getValueMeta(0).isInteger());
  }

  @Test
  void parseSqlParameterSpecSkipsOnlyExplicitJsonbOperatorQuestionMarks() {
    String sql =
        "SELECT \"?identifier\", $$ ? $$ FROM t /* ? block */ "
            + "WHERE payload ? 'key' AND options ?| array['a'] AND flags ?& array['b'] "
            + "AND route = ?{route} -- ? line\nAND status = ?";

    Database.SqlParameterSpec spec = Database.parseSqlParameterSpec(sql);

    assertEquals(
        "SELECT \"?identifier\", $$ ? $$ FROM t /* ? block */ "
            + "WHERE payload ? 'key' AND options ?| array['a'] AND flags ?& array['b'] "
            + "AND route = ? -- ? line\nAND status = ?",
        spec.getPreparedSql());
    assertEquals(3, spec.getParameterCount());
    assertNull(spec.getParameterReferences().get(0));
    assertEquals("route", spec.getParameterReferences().get(1));
    assertNull(spec.getParameterReferences().get(2));
  }

  @Test
  void countParametersTreatsArrayConstructorsAsPositionalParameters() {
    Database db = new Database(log, variables, meta);
    String sql = "SELECT 1 WHERE x = ANY(ARRAY[?]) AND y = ARRAY[?, ?]";

    assertEquals(3, db.countParameters(sql));
  }

  @Test
  void countParametersUsesBracketIdentifierRulesForBracketQuotingDialects() {
    when(meta.getIDatabase()).thenReturn(iDatabase);
    when(iDatabase.getStartQuote()).thenReturn("[");
    when(iDatabase.getEndQuote()).thenReturn("]");

    Database db = new Database(log, variables, meta);
    String sql =
        "SELECT [a?b], `c?d`, \"e?f\" FROM t WHERE payload ? ? AND note = '?z' "
            + "AND id = ? -- ? comment\nAND type = ?";

    assertEquals(4, db.countParameters(sql));
  }

  @Test
  void countParametersTreatsCommonJdbcQuestionMarksAsParameters() {
    Database db = new Database(log, variables, meta);

    assertEquals(2, db.countParameters("WHERE name LIKE ? AND status = ?"));
    assertEquals(2, db.countParameters("WHERE val BETWEEN ? AND ?"));
    assertEquals(1, db.countParameters("SELECT ? FROM dual"));
    assertEquals(1, db.countParameters("WHERE col NOT LIKE ? OR active = true"));
  }

  @Test
  void parseSqlParameterSpecHandlesEscapedQuestionJsonbOperators() {
    String sql =
        "SELECT * FROM t WHERE col ?? ? "
            + "AND options ?| array['a'] "
            + "AND flags ??& array['b']";

    Database.SqlParameterSpec spec = Database.parseSqlParameterSpec(sql);

    assertEquals(sql, spec.getPreparedSql());
    assertEquals(1, spec.getParameterCount());
    assertNull(spec.getParameterReferences().get(0));
  }

  /** The SQL as the database receives it: parameters replaced, ?? escapes unescaped. */
  @Test
  void replaceSqlParametersSkipsWhatParseSqlParameterSpecSkips() {
    assertEquals(
        "SELECT '?', [a?] FROM t /*/ ? */ WHERE col ? NULL AND options ?| array['a'] "
            + "AND flags ?& array['b'] AND note <> $$?$$ AND id = NULL -- ?",
        Database.replaceSqlParameters(
            "SELECT '?', [a?] FROM t /*/ ? */ WHERE col ?? ? AND options ?| array['a'] "
                + "AND flags ??& array['b'] AND note <> $$?$$ AND id = ?{id} -- ?",
            new Database.SqlSyntax(true, false, true),
            "NULL"));
  }

  /**
   * MySQL's backslash escapes keep a quote in a literal: the ? after it is still in the literal.
   */
  @Test
  void replaceSqlParametersFollowsTheRulesOfTheDialect() {
    assertEquals(
        "SELECT 'O\\'Brien?' FROM t WHERE id = NULL",
        Database.replaceSqlParameters(
            "SELECT 'O\\'Brien?' FROM t WHERE id = ?",
            new Database.SqlSyntax(false, true, false),
            "NULL"));
  }

  @Test
  void parseSqlParameterSpecReportsMarkerPositionsOutsideLiteralsAndComments() {
    String sql =
        "INSERT INTO \"q?\" VALUES (?, 'what?', `b?`, $$ ? $$, ?) -- why?\n"
            + "/* or? */ AND x = ?{name} AND y ?| z AND w = ?";

    Database.SqlParameterSpec spec = Database.parseSqlParameterSpec(sql);

    assertEquals(4, spec.getParameterCount());
    List<Integer> positions = spec.getMarkerPositions();
    assertEquals(3, positions.size());
    for (int position : positions) {
      assertEquals('?', sql.charAt(position));
    }
    assertEquals(sql.indexOf("(?") + 1, (int) positions.get(0));
    assertEquals(sql.indexOf("?) --"), (int) positions.get(1));
    assertEquals(sql.lastIndexOf('?'), (int) positions.get(2));
  }

  @Test
  void parseSqlParameterSpecHasNoMarkerPositionsWithoutMarkers() {
    assertTrue(
        Database.parseSqlParameterSpec("SELECT 'a?' FROM t -- b?").getMarkerPositions().isEmpty());
    assertTrue(Database.parseSqlParameterSpec(null).getMarkerPositions().isEmpty());
    assertTrue(
        new Database.SqlParameterSpec("?", Collections.singletonList(null))
            .getMarkerPositions()
            .isEmpty());
  }

  @Test
  void parseSqlParameterSpecDoesNotStartADollarQuoteInsideAnIdentifier() {
    // Oracle style identifiers: SYS$A$B must not open a $A$ dollar quote that hides the marker
    String sql = "SELECT * FROM SYS$A$B WHERE V$X = ? AND w = $tag$ ? $tag$";

    Database.SqlParameterSpec spec = Database.parseSqlParameterSpec(sql);

    assertEquals(List.of(sql.indexOf('?')), spec.getMarkerPositions());
  }

  @Test
  void getSqlParameterSpecUsesBracketIdentifierRulesForBracketQuotingDialects() {
    when(meta.getIDatabase()).thenReturn(iDatabase);
    when(iDatabase.getStartQuote()).thenReturn("[");
    when(iDatabase.getEndQuote()).thenReturn("]");

    Database db = new Database(log, variables, meta);
    String sql = "UPDATE [a?b] SET c = ? WHERE d = ?";

    assertEquals(
        List.of(sql.indexOf("= ?") + 2, sql.lastIndexOf('?')),
        db.getSqlParameterSpec(sql).getMarkerPositions());
    assertEquals(3, Database.parseSqlParameterSpec(sql).getMarkerPositions().size());
  }

  private static final Database.SqlSyntax POSTGRES = new Database.SqlSyntax(false, false, true);
  private static final Database.SqlSyntax PLAIN = new Database.SqlSyntax(false, false, false);
  private static final Database.SqlSyntax MYSQL = new Database.SqlSyntax(false, true, false);

  /** ?|| and ?&amp;&amp; are a marker before || or &amp;&amp;: PostgreSQL has no such operator. */
  @Test
  void aMarkerBeforeConcatenationOrOverlapIsAMarker() {
    String sql = "INSERT INTO t VALUES (?, ?||'_x') -- and ?&&ARRAY[1]\n";
    assertEquals(2, Database.parseSqlParameterSpec(sql, POSTGRES).getParameterCount());
    assertEquals(2, Database.parseSqlParameterSpec(sql, PLAIN).getParameterCount());

    String overlap = "SELECT * FROM t WHERE ?&&tags AND doc ?| array['a'] AND f ?? 'k'";
    Database.SqlParameterSpec spec = Database.parseSqlParameterSpec(overlap, POSTGRES);
    assertEquals(List.of(overlap.indexOf('?')), spec.getMarkerPositions());

    // The escaped ? operator before a concatenation stays the operator
    assertEquals(0, Database.parseSqlParameterSpec("SELECT a ??||b", POSTGRES).getParameterCount());
  }

  /** In other dialects | and &amp; after a marker are bitwise operators, and ?? is two markers. */
  @Test
  void questionMarkOperatorsAreOnlyPostgres() {
    String sql = "SELECT ?|flags, ?&1, ?? FROM t";

    assertEquals(4, Database.parseSqlParameterSpec(sql, PLAIN).getParameterCount());
    assertEquals(0, Database.parseSqlParameterSpec(sql, POSTGRES).getParameterCount());
  }

  /** MySQL reads 'O\'Brien' as one literal: the marker after it is still a marker. */
  @Test
  void aBackslashEscapedQuoteDoesNotEndAMySqlLiteral() {
    String sql = "INSERT INTO t VALUES (?, 'O\\'Brien', \"a\\\"?\", ?)";

    assertEquals(
        List.of(sql.indexOf('?'), sql.lastIndexOf('?')),
        Database.parseSqlParameterSpec(sql, MYSQL).getMarkerPositions());
    // Standard SQL has no backslash escapes: there the literal ends at \'
    assertEquals(1, Database.parseSqlParameterSpec(sql, PLAIN).getParameterCount());
  }

  @Test
  void getSqlParameterSpecUsesTheRulesOfTheDialect() {
    when(meta.getIDatabase()).thenReturn(iDatabase);
    when(iDatabase.isBackslashEscapingStrings()).thenReturn(true);

    Database db = new Database(log, variables, meta);

    assertEquals(2, db.countParameters("INSERT INTO t VALUES (?, 'O\\'Brien', ?|1)"));
  }

  /** One DECIMAL column, mapped through a dialect without type rules of its own. */
  private void lookupReturnsOneDecimalColumn() throws SQLException {
    when(ps.executeQuery()).thenReturn(rs);
    when(rs.getMetaData()).thenReturn(rsMetaData);
    when(rsMetaData.getColumnCount()).thenReturn(1);
    when(rsMetaData.getColumnName(1)).thenReturn(columnName);
    when(rsMetaData.getColumnLabel(1)).thenReturn(columnName);
    when(rsMetaData.getColumnType(1)).thenReturn(Types.DECIMAL);
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
  }

  /**
   * When using getLookup calls there is no need to derive the row layout from the result set
   * metadata for every call. That may bring performance penalty depends on jdbc driver
   * implementation. For some drivers that penalty can be huge (postgres).
   *
   * <p>During the execution calling getLookup() method we changing usually only lookup where clause
   * which will not impact return row structure. The layout is derived once (the display size is
   * only read to derive it), and only the plain column properties are compared afterwards.
   */
  @Test
  void testGetLookupMetaCalls() throws HopDatabaseException, SQLException {
    when(meta.getQuotedSchemaTableCombination(
            nullable(IVariables.class), nullable(String.class), nullable(String.class)))
        .thenReturn("a");
    when(meta.quoteField(any())).thenReturn("a");
    lookupReturnsOneDecimalColumn();
    Database db = new Database(log, variables, meta);
    Connection conn = mock(Connection.class);
    when(conn.prepareStatement(any())).thenReturn(ps);

    db.setConnection(conn);
    String[] name = {"a"};
    db.setLookup("a", name, name, name, name, "a");
    for (int i = 0; i < 10; i++) {
      db.getLookup();
    }
    verify(rsMetaData, times(1)).getColumnDisplaySize(1);
    assertEquals(columnName, db.getReturnRowMeta().getValueMeta(0).getName());
  }

  /**
   * A PreparedStatement passed into lookup gets the layout derived from its own result set, once
   * per statement.
   */
  @Test
  void testGetLookupCallPSpassed() throws SQLException, HopDatabaseException {
    lookupReturnsOneDecimalColumn();

    Database db = new Database(log, variables, meta);
    db.getLookup(ps);
    db.getLookup(ps);
    verify(rsMetaData, times(1)).getColumnDisplaySize(1);

    PreparedStatement other = mock(PreparedStatement.class);
    when(other.executeQuery()).thenReturn(rs);
    db.getLookup(other);
    verify(rsMetaData, times(2)).getColumnDisplaySize(1);
  }

  /**
   * IS NULL and IS NOT NULL compare against nothing, so the WHERE clause must not get a "?" for
   * them. A wrong CONST_IS_NOT_NULL value turned "IS NOT NULL" into "IS NOT NULL ?" (#8897).
   */
  @Test
  void testSetLookupNullConditionsHaveNoPlaceholder() throws Exception {
    Database db = databaseForGeneratedSql();
    db.setLookup(
        "lookup_table",
        new String[] {"id", "code", "deleted_at"},
        new String[] {"=", "IS NOT NULL", "IS NULL"},
        new String[] {"value"},
        new String[] {null},
        null);

    assertNullConditionsHaveNoPlaceholder(capturedSql());
  }

  @Test
  void testPrepareUpdateNullConditionsHaveNoPlaceholder() throws Exception {
    Database db = databaseForGeneratedSql();
    assertTrue(
        db.prepareUpdate(
            "lookup_table",
            new String[] {"id", "code", "deleted_at"},
            new String[] {"=", "IS NOT NULL", "IS NULL"},
            new String[] {"value"}));

    assertNullConditionsHaveNoPlaceholder(capturedSql());
  }

  @Test
  void testPrepareDeleteNullConditionsHaveNoPlaceholder() throws Exception {
    Database db = databaseForGeneratedSql();
    assertTrue(
        db.prepareDelete(
            "lookup_table",
            new String[] {"id", "code", "deleted_at"},
            new String[] {"=", "IS NOT NULL", "IS NULL"}));

    assertNullConditionsHaveNoPlaceholder(capturedSql());
  }

  private Database databaseForGeneratedSql() throws SQLException {
    when(meta.getQuotedSchemaTableCombination(
            nullable(IVariables.class), nullable(String.class), anyString()))
        .thenAnswer(invocation -> invocation.getArgument(2));
    when(meta.quoteField(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(meta.getSqlUpdateStmt(anyString()))
        .thenAnswer(invocation -> "UPDATE " + invocation.getArgument(0) + " SET ");
    when(meta.getSqlDeleteStmt(anyString()))
        .thenAnswer(invocation -> "DELETE FROM " + invocation.getArgument(0));
    when(meta.stripCR(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(meta.stripCR(any(StringBuilder.class)))
        .thenAnswer(invocation -> invocation.getArgument(0).toString());
    when(conn.prepareStatement(anyString())).thenReturn(ps);

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    return db;
  }

  private String capturedSql() throws SQLException {
    ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    verify(conn).prepareStatement(sql.capture());
    return sql.getValue();
  }

  private static void assertNullConditionsHaveNoPlaceholder(String sql) {
    assertTrue(Pattern.compile("id\\s+=\\s+\\?").matcher(sql).find(), sql);
    assertTrue(sql.contains("code IS NOT NULL"), sql);
    assertTrue(sql.contains("deleted_at IS NULL"), sql);
    assertFalse(Pattern.compile("NULL\\s*\\?").matcher(sql).find(), sql);
  }

  @Test
  void testCreateHopDatabaseBatchExceptionNullUpdatesWhenSqlException() {
    assertNull(Database.createHopDatabaseBatchException("", new SQLException()).getUpdateCounts());
  }

  @Test
  void testCreateHopDatabaseBatchExceptionNotUpdatesWhenBatchUpdateException() {
    assertNotNull(
        Database.createHopDatabaseBatchException("", new BatchUpdateException(new int[0]))
            .getUpdateCounts());
  }

  @Test
  void testCreateHopDatabaseBatchExceptionConstructsExceptionList() {
    BatchUpdateException root = new BatchUpdateException();
    SQLException next = new SQLException();
    SQLException next2 = new SQLException();
    root.setNextException(next);
    next.setNextException(next2);
    List<Exception> exceptionList =
        Database.createHopDatabaseBatchException("", root).getExceptionsList();
    assertEquals(2, exceptionList.size());
    assertEquals(next, exceptionList.get(0));
    assertEquals(next2, exceptionList.get(1));
  }

  @Test
  void testInsertRowWithBatchAlwaysThrowsHopBatchException() {
    assertThrows(
        HopDatabaseException.class,
        () -> {
          when(meta.supportsBatchUpdates()).thenReturn(true);
          when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
          Connection conn = mockConnection(dbMetaData);
          when(ps.executeBatch()).thenThrow(new SQLException());

          Database database = new Database(log, variables, meta);
          database.setCommit(1);
          database.setConnection(conn);
          database.insertRow(ps, true, true);
        });
  }

  @Test
  void testInsertRowWithoutBatchDoesntThrowHopBatchException() throws SQLException {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
    when(ps.executeUpdate()).thenThrow(new SQLException());

    assertThrows(
        HopDatabaseException.class,
        () -> {
          Database database = new Database(log, variables, meta);
          database.setConnection(conn);
          database.insertRow(ps, true, true);
        });
  }

  @Test
  void testEmptyAndCommitWithBatchAlwaysThrowsHopBatchException() throws SQLException {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
    Connection mockConnection = mockConnection(dbMetaData);
    when(ps.executeBatch()).thenThrow(new SQLException());

    assertThrows(
        HopDatabaseBatchException.class,
        () -> {
          Database database = new Database(log, variables, meta);
          database.setCommit(1);
          database.setConnection(mockConnection);
          database.emptyAndCommit(ps, true, 1);
        });
  }

  @Test
  void testEmptyAndCommitWithoutBatchDoesntThrowHopBatchException() throws SQLException {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
    Connection mockConnection = mockConnection(dbMetaData);
    doThrow(new SQLException()).when(ps).close();

    assertThrows(
        HopDatabaseException.class,
        () -> {
          Database database = new Database(log, variables, meta);
          database.setConnection(mockConnection);
          database.emptyAndCommit(ps, true, 1);
        });
  }

  @Test
  void testInsertFinishedWithBatchAlwaysThrowsHopBatchException() throws SQLException {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
    Connection mockConnection = mockConnection(dbMetaData);
    when(ps.executeBatch()).thenThrow(new SQLException());

    assertThrows(
        HopDatabaseBatchException.class,
        () -> {
          Database database = new Database(log, variables, meta);
          database.setCommit(1);
          database.setConnection(mockConnection);
          database.emptyAndCommit(ps, true, 1);
        });
  }

  @Test
  void testInsertFinishedWithoutBatchDoesntThrowHopBatchException() throws SQLException {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);
    Connection mockConnection = mockConnection(dbMetaData);
    doThrow(new SQLException()).when(ps).close();

    assertThrows(
        HopDatabaseException.class,
        () -> {
          Database database = new Database(log, variables, meta);
          database.setConnection(mockConnection);
          database.emptyAndCommit(ps, true, 1);
        });
  }

  @Test
  void insertRowAndExecuteBatchCauseNoErrors() throws Exception {
    when(meta.supportsBatchUpdates()).thenReturn(true);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(true);

    Database db = new Database(log, variables, meta);
    db.setConnection(mockConnection(dbMetaData));
    db.setCommit(1);
    db.insertRow(ps, true, false);
    verify(ps).addBatch();

    db.executeAndClearBatch(ps);
    verify(ps).executeBatch();
    verify(ps).clearBatch();
  }

  @Test
  void insertRowWhenDbDoNotSupportBatchLeadsToCommit() throws Exception {
    when(meta.supportsBatchUpdates()).thenReturn(false);
    when(dbMetaData.supportsBatchUpdates()).thenReturn(false);

    Database db = new Database(log, variables, meta);
    db.setConnection(mockConnection(dbMetaData));
    db.setCommit(1);
    db.insertRow(ps, true, false);
    verify(ps, never()).addBatch();
    verify(ps).executeUpdate();
  }

  @Test
  void testGetCreateSequenceStatement() throws Exception {
    when(meta.supportsSequences()).thenReturn(true);
    when(meta.supportsSequenceNoMaxValueOption()).thenReturn(true);
    doReturn(iDatabase).when(meta).getIDatabase();

    Database db = new Database(log, variables, meta);
    db.setConnection(mockConnection(dbMetaData));
    db.setCommit(1);
    db.getCreateSequenceStatement("schemaName", "seq", "10", "1", "-1", false);
    verify(iDatabase, times(1)).getSequenceNoMaxValueOption();
  }

  @Test
  void testPrepareSql() throws Exception {
    doReturn(iDatabase).when(meta).getIDatabase();

    Database db = new Database(log, variables, meta);
    db.setConnection(mockConnection(dbMetaData));
    db.setCommit(1);
    db.prepareSql("SELECT * FROM DUMMY");
    db.prepareSql("SELECT * FROM DUMMY", true);

    verify(iDatabase, times(2)).isSupportsAutoGeneratedKeys();
  }

  @Test
  void testGetCreateTableStatement() throws Exception {
    IValueMeta v = mock(IValueMeta.class);
    doReturn(" ").when(iDatabase).getDataTablespaceDDL(any(IVariables.class), eq(meta));
    doReturn("CREATE TABLE ").when(iDatabase).getCreateTableStatement();

    doReturn(iDatabase).when(meta).getIDatabase();
    Database db = new Database(log, variables, meta);
    db.setConnection(mockConnection(dbMetaData));
    db.setCommit(1);

    String tableName = "DUMMY", tk = "tKey", pk = "pKey";
    IRowMeta fields = mock(IRowMeta.class);
    doReturn(1).when(fields).size();
    doReturn(v).when(fields).getValueMeta(0);
    boolean useAutoIncrement = true, semiColon = true;

    doReturn("double foo")
        .when(meta)
        .getFieldDefinition(any(IVariables.class), eq(v), eq(tk), eq(pk), eq(useAutoIncrement));
    doReturn(true).when(meta).requiresCreateTablePrimaryKeyAppend();
    String statement =
        db.getCreateTableStatement(tableName, fields, tk, useAutoIncrement, pk, semiColon);
    String expectedStatRegexp =
        concatWordsForRegexp(
            "CREATE TABLE DUMMY",
            "\\(",
            "double foo",
            ",",
            "PRIMARY KEY \\(tKey\\)",
            ",",
            "PRIMARY KEY \\(pKey\\)",
            "\\)",
            ";");
    assertTrue(statement.matches(expectedStatRegexp));
    doReturn("CREATE COLUMN TABLE ").when(iDatabase).getCreateTableStatement();
    statement = db.getCreateTableStatement(tableName, fields, tk, useAutoIncrement, pk, semiColon);

    expectedStatRegexp =
        concatWordsForRegexp(
            "CREATE COLUMN TABLE DUMMY",
            "\\(",
            "double foo",
            ",",
            "PRIMARY KEY \\(tKey\\)",
            ",",
            "PRIMARY KEY \\(pKey\\)",
            "\\)",
            ";");
    assertTrue(statement.matches(expectedStatRegexp));
  }

  @Test
  void testCheckTableNotExistsByDbMeta() throws Exception {
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn(EXISTING_TABLE_NAME);
    when(dbMetaDataMock.getTables(any(), anyString(), anyString(), aryEq(TABLE_TYPES_TO_GET)))
        .thenReturn(rs);
    Database db = new Database(log, variables, dbMetaMock);
    db.setConnection(mockConnection(dbMetaDataMock));

    assertFalse(
        db.checkTableExists(SCHEMA_TO_CHECK, NOT_EXISTING_TABLE_NAME),
        "The table " + NOT_EXISTING_TABLE_NAME + " is in db meta data but should not be here");
  }

  @Test
  @SuppressWarnings("java:S8714") // passes on false or on the expected HopDatabaseException
  void testCheckTableExistsByDbMetaThrowsHopDatabaseException_WhenUnableToGetTableNames() {
    HopDatabaseException kettleDatabaseException =
        new HopDatabaseException(
            "Unable to get table-names from the database meta-data.", SQL_EXCEPTION);
    try {
      when(rs.next()).thenReturn(true, false);
      when(dbMetaDataMock.getTables(any(), anyString(), anyString(), aryEq(TABLE_TYPES_TO_GET)))
          .thenThrow(SQL_EXCEPTION);
      Database db = new Database(log, variables, dbMetaMock);
      db.setConnection(mockConnection(dbMetaDataMock));
      assertFalse(db.checkTableExists(SCHEMA_TO_CHECK, EXISTING_TABLE_NAME));
    } catch (HopDatabaseException e) {
      assertInstanceOf(HopDatabaseException.class, e);
      assertEquals(kettleDatabaseException.getLocalizedMessage(), e.getLocalizedMessage());
    } catch (Exception ex) {
      fail("There should be thrown HopDatabaseException but was :" + ex.getMessage());
    }
  }

  @Test
  @SuppressWarnings("java:S8714") // passes on false or on the expected HopDatabaseException
  void testCheckTableExistsByDbMetaThrowsHopDatabaseException_WhenResultSetNull() {
    HopDatabaseException kettleDatabaseException =
        new HopDatabaseException("Unable to get table-names from the database meta-data.");
    try {
      when(rs.next()).thenReturn(true, false);
      when(dbMetaDataMock.getTables(any(), anyString(), anyString(), aryEq(TABLE_TYPES_TO_GET)))
          .thenReturn(null);
      Database db = new Database(log, variables, dbMetaMock);
      db.setConnection(mockConnection(dbMetaDataMock));
      assertFalse(db.checkTableExists(SCHEMA_TO_CHECK, EXISTING_TABLE_NAME));
    } catch (HopDatabaseException e) {
      assertInstanceOf(HopDatabaseException.class, e);
      assertEquals(kettleDatabaseException.getLocalizedMessage(), e.getLocalizedMessage());
    } catch (Exception ex) {
      fail("There should be thrown HopDatabaseException but was :" + ex.getMessage());
    }
  }

  private Connection mockConnection(DatabaseMetaData dbMetaData) throws SQLException {
    Connection conn = mock(Connection.class);
    when(conn.getMetaData()).thenReturn(dbMetaData);
    return conn;
  }

  @Test
  void testDisconnectPstmCloseFail()
      throws SQLException, NoSuchFieldException, IllegalAccessException {
    Database db = new Database(log, variables, meta);
    Connection connection = mockConnection(dbMetaData);
    db.setConnection(connection);
    db.setCommit(1);
    Class<Database> databaseClass = Database.class;
    Field fieldPstmt = databaseClass.getDeclaredField("pstmt");
    fieldPstmt.setAccessible(true);
    fieldPstmt.set(db, ps);
    doThrow(new SQLException("Test SQL exception")).when(ps).close();

    db.disconnect();
    verify(connection, times(1)).close();
  }

  @Test
  void testDisconnectCommitFail()
      throws SQLException, NoSuchFieldException, IllegalAccessException {
    when(meta.supportsEmptyTransactions()).thenReturn(true);
    when(dbMetaData.supportsTransactions()).thenReturn(true);

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    db.setCommit(1);

    Field fieldPstmt = Database.class.getDeclaredField("pstmt");
    fieldPstmt.setAccessible(true);
    fieldPstmt.set(db, ps);

    doThrow(new SQLException("Test SQL exception")).when(conn).commit();
    db.disconnect();
    verify(conn, times(1)).close();
  }

  @Test
  void testDisconnectConnectionGroup() throws SQLException {
    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    db.setConnectionGroup("1");
    db.disconnect();
    verify(conn, never()).close();
  }

  @Test
  void disconnectClearsCachedDatabaseMetaData() throws Exception {
    Database db = new Database(log, variables, meta);
    Connection connection = mockConnection(dbMetaData);
    db.setConnection(connection);
    assertNotNull(db.getDatabaseMetaData());

    db.disconnect();

    Field field = Database.class.getDeclaredField("dbmd");
    field.setAccessible(true);
    assertNull(field.get(db));
  }

  @Test
  void testGetTablenames() throws SQLException, HopDatabaseException {
    when(rs.next()).thenReturn(true, false);
    when(rs.getString("TABLE_NAME")).thenReturn(EXISTING_TABLE_NAME);
    when(dbMetaDataMock.getTables(
            nullable(String.class), nullable(String.class), nullable(String.class), any()))
        .thenReturn(rs);
    Database db = new Database(log, variables, dbMetaMock);
    db.setConnection(mockConnection(dbMetaDataMock));

    String[] tableNames = db.getTablenames();
    assertEquals(1, tableNames.length);
  }

  @Test
  void listsTablesAndViewsWithTheNamesOfGetTablenamesAndGetViews() throws Exception {
    DatabaseMeta databaseMeta = mock(DatabaseMeta.class);
    when(databaseMeta.getQuotedSchemaTableCombination(any(), any(), anyString()))
        .thenAnswer(
            invocation -> {
              String schema = invocation.getArgument(1);
              String name = "\"" + invocation.getArgument(2) + "\"";
              return schema == null ? name : "\"" + schema + "\"." + name;
            });
    Database db = spy(new Database(log, variables, databaseMeta));
    List<DatabaseObjectName> objects =
        List.of(
            new DatabaseObjectName("hop", "sales", "Orders"),
            new DatabaseObjectName("hop", "public", "customers"),
            new DatabaseObjectName("other", "public", "customers"));
    doReturn(objects).when(db).getTableObjectNames(nullable(String.class), any());
    doReturn(objects).when(db).getViewObjectNames(nullable(String.class));

    List<ListedDatabaseObject> tables = db.getListedTables(null, false, null);
    assertEquals(
        List.of("\"customers\"", "\"customers\"", "\"Orders\""),
        tables.stream().map(ListedDatabaseObject::outputName).toList());
    assertEquals(new DatabaseObjectName("hop", "public", "customers"), tables.get(0).object());
    assertEquals(new DatabaseObjectName("other", "public", "customers"), tables.get(1).object());
    assertEquals(
        List.of("\"public\".\"customers\"", "\"public\".\"customers\"", "\"sales\".\"Orders\""),
        db.getListedTables(null, true, null).stream()
            .map(ListedDatabaseObject::outputName)
            .toList());
    assertEquals(
        List.of("customers", "customers", "Orders"),
        db.getListedViews(null, false).stream().map(ListedDatabaseObject::outputName).toList());

    // The same schema and name in two catalogs is one name in the plain lists
    assertEquals(List.of("\"customers\"", "\"Orders\""), List.of(db.getTablenames(null, false)));
    assertEquals(
        List.of("\"public\".\"customers\"", "\"sales\".\"Orders\""),
        List.of(db.getTablenames(null, true)));
    assertEquals(List.of("customers", "Orders"), List.of(db.getViews(null, false)));
    assertEquals(
        List.of("\"public\".\"customers\"", "\"sales\".\"Orders\""),
        List.of(db.getViews(null, true)));
  }

  @Test
  void testCheckTableExistsNoProperty() throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    Database db = spy(new Database(log, variables, databaseMeta));

    db.checkTableExists(any(), any());
    verify(db, times(1)).checkTableExists(any(), any());
  }

  @Test
  void testCheckTableExistsFalseProperty() throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    Database db = spy(new Database(log, variables, databaseMeta));

    db.checkTableExists(any(), any());
    verify(db, times(1)).checkTableExists(any(), any());
  }

  @Test
  void testCheckColumnExistsNoProperty() throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    Database db = spy(new Database(log, variables, databaseMeta));

    db.checkColumnExists(any(), any(), any());
    verify(db, times(1)).checkColumnExists(any(), any(), any());
  }

  @Test
  void testGetTableFieldsMetaNoProperty() throws Exception {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    Database db = spy(new Database(log, variables, databaseMeta));

    try {
      db.getTableFieldsMeta(any(), any());
    } catch (Exception e) {
      e.printStackTrace();
    }
    verify(db, times(1)).getTableFieldsMeta(any(), any());
  }

  private String concatWordsForRegexp(String... words) {
    String emptySpace = "\\s*";
    StringBuilder sb = new StringBuilder(emptySpace);
    for (String word : words) {
      sb.append(word).append(emptySpace);
    }
    return sb.toString();
  }

  @Test
  void getQueryFieldsDropsARowQueriedAcrossAClear() throws Exception {
    DbCache cache = DbCache.getInstance();
    cache.clear(null);
    when(meta.getName()).thenReturn("conn");
    when(meta.supportsPreparedStatementMetadataRetrieval()).thenReturn(true);

    Database db = spy(new Database(log, variables, meta));
    db.setConnection(conn);
    RowMeta fresh = new RowMeta();
    fresh.addValueMeta(new ValueMetaString(columnName));
    doAnswer(
            invocation -> {
              cache.clear(null);
              return fresh;
            })
        .when(db)
        .getQueryFieldsFromPreparedStatement(sql);

    IRowMeta result = db.getQueryFields(sql, false);

    assertEquals(columnName, result.getValueMeta(0).getName());
    assertEquals(0, cache.size());
  }

  @Test
  void getQueryFieldsStoresARowQueriedAfterAClear() throws Exception {
    DbCache cache = DbCache.getInstance();
    cache.clear(null);
    when(meta.getName()).thenReturn("conn");
    when(meta.supportsPreparedStatementMetadataRetrieval()).thenReturn(true);

    Database db = spy(new Database(log, variables, meta));
    db.setConnection(conn);
    RowMeta fresh = new RowMeta();
    fresh.addValueMeta(new ValueMetaString(columnName));
    doReturn(fresh).when(db).getQueryFieldsFromPreparedStatement(sql);

    IRowMeta result = db.getQueryFields(sql, false);

    assertEquals(columnName, result.getValueMeta(0).getName());
    assertEquals(columnName, db.getQueryFields(sql, false).getValueMeta(0).getName());
    verify(db, times(1)).getQueryFieldsFromPreparedStatement(sql);
  }

  @Test
  void testGetQueryFieldsFromPreparedStatement() throws Exception {
    when(rsMetaData.getColumnCount()).thenReturn(1);
    when(rsMetaData.getColumnName(1)).thenReturn(columnName);
    when(rsMetaData.getColumnLabel(1)).thenReturn(columnName);
    when(rsMetaData.getColumnType(1)).thenReturn(Types.DECIMAL);

    when(meta.stripCR(anyString())).thenReturn(sql);
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta()); // MySQL specific ?
    when(conn.prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY))
        .thenReturn(ps);
    when(ps.getMetaData()).thenReturn(rsMetaData);

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    IRowMeta iRowMeta = db.getQueryFieldsFromPreparedStatement(sql);

    assertEquals(1, iRowMeta.size());
    assertEquals(columnName, iRowMeta.getValueMeta(0).getName());
    assertInstanceOf(ValueMetaNumber.class, iRowMeta.getValueMeta(0));
  }

  @Test
  void testGetQueryFieldsFallback() throws Exception {
    when(rsMetaData.getColumnCount()).thenReturn(1);
    when(rsMetaData.getColumnName(1)).thenReturn(columnName);
    when(rsMetaData.getColumnLabel(1)).thenReturn(columnName);
    when(rsMetaData.getColumnType(1)).thenReturn(Types.DECIMAL);
    when(ps.executeQuery()).thenReturn(rs);

    when(meta.stripCR(anyString())).thenReturn(sql);
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta()); // MySQL specific ?
    when(conn.prepareStatement(sql)).thenReturn(ps);
    when(rs.getMetaData()).thenReturn(rsMetaData);

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    IRowMeta iRowMeta = db.getQueryFieldsFallback(sql, false, null, null);

    assertEquals(1, iRowMeta.size());
    assertEquals(columnName, iRowMeta.getValueMeta(0).getName());
    assertInstanceOf(ValueMetaNumber.class, iRowMeta.getValueMeta(0));
  }

  @Test
  void testOpenQueryDerivesRowMetaOncePerPreparedStatement() throws Exception {
    Database db = mockDatabaseForOpenQuery();

    // Database Join re-executes the same prepared statement once per incoming row. Deriving the
    // result layout costs one plugin class load per column, so it has to happen only once.
    //
    for (int i = 0; i < 5; i++) {
      db.openQuery(ps, new RowMeta(), new Object[] {});

      assertEquals(1, db.getReturnRowMeta().size());
      assertEquals(columnName, db.getReturnRowMeta().getValueMeta(0).getName());
      assertInstanceOf(ValueMetaNumber.class, db.getReturnRowMeta().getValueMeta(0));
    }

    verify(rs, times(1)).getMetaData();
  }

  @Test
  void testOpenQueryDerivesRowMetaAgainAfterStatementIsClosed() throws Exception {
    Database db = mockDatabaseForOpenQuery();

    db.openQuery(ps, new RowMeta(), new Object[] {});
    db.closePreparedStatement(ps);
    db.openQuery(ps, new RowMeta(), new Object[] {});

    // A driver may hand the same statement object back for different SQL once it is closed, so the
    // cached layout must not survive it.
    verify(rs, times(2)).getMetaData();
  }

  @Test
  void testOpenQueryDerivesRowMetaPerStatementWhenStatementsAreAlternated() throws Exception {
    Database db = mockDatabaseForOpenQuery();

    // A second statement on the same connection, returning a different layout.
    PreparedStatement otherPs = mock(PreparedStatement.class);
    ResultSet otherRs = mock(ResultSet.class);
    ResultSetMetaData otherRsMetaData = mock(ResultSetMetaData.class);
    when(otherRsMetaData.getColumnCount()).thenReturn(1);
    when(otherRsMetaData.getColumnName(1)).thenReturn("bonus");
    when(otherRsMetaData.getColumnLabel(1)).thenReturn("bonus");
    when(otherRsMetaData.getColumnType(1)).thenReturn(Types.VARCHAR);
    when(otherRs.getMetaData()).thenReturn(otherRsMetaData);
    when(otherPs.executeQuery()).thenReturn(otherRs);

    // Alternating statements must never hand out the layout cached for the other one.
    //
    for (int i = 0; i < 3; i++) {
      db.openQuery(ps, new RowMeta(), new Object[] {});
      assertEquals(columnName, db.getReturnRowMeta().getValueMeta(0).getName());
      assertInstanceOf(ValueMetaNumber.class, db.getReturnRowMeta().getValueMeta(0));

      db.openQuery(otherPs, new RowMeta(), new Object[] {});
      assertEquals("bonus", db.getReturnRowMeta().getValueMeta(0).getName());
      assertInstanceOf(ValueMetaString.class, db.getReturnRowMeta().getValueMeta(0));
    }
  }

  private Database mockDatabaseForOpenQuery() throws SQLException {
    when(rsMetaData.getColumnCount()).thenReturn(1);
    when(rsMetaData.getColumnName(1)).thenReturn(columnName);
    when(rsMetaData.getColumnLabel(1)).thenReturn(columnName);
    when(rsMetaData.getColumnType(1)).thenReturn(Types.DECIMAL);
    when(rs.getMetaData()).thenReturn(rsMetaData);
    when(ps.executeQuery()).thenReturn(rs);
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    return db;
  }

  /** A database whose driver reports {@code count} affected rows for every non-query statement. */
  private Database databaseAffecting(int count) throws SQLException {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    when(meta.stripCR(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    Statement statement = mock(Statement.class);
    when(statement.execute(anyString())).thenReturn(false);
    when(statement.getUpdateCount()).thenReturn(count);
    when(conn.createStatement()).thenReturn(statement);
    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    return db;
  }

  @Test
  void execStatementCountsMergeAsUpdated() throws Exception {
    Result result =
        databaseAffecting(4)
            .execStatement(
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
                    + "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)");

    assertEquals(4, result.getNrLinesUpdated());
    assertEquals(0, result.getNrLinesOutput());
    assertEquals(0, result.getNrLinesDeleted());
  }

  @Test
  void execStatementCountsCtePrefixedDmlByItsVerb() throws Exception {
    Result result =
        databaseAffecting(2)
            .execStatement(
                "WITH s AS (SELECT id FROM src) UPDATE t SET v = 1 FROM s WHERE t.id = s.id");
    assertEquals(2, result.getNrLinesUpdated());

    result = databaseAffecting(3).execStatement("WITH s AS (SELECT 1) DELETE FROM t");
    assertEquals(3, result.getNrLinesDeleted());
  }

  @Test
  void execStatementKeepsInsertUpdateDeleteBuckets() throws Exception {
    assertEquals(
        5, databaseAffecting(5).execStatement("insert into t values (1)").getNrLinesOutput());
    assertEquals(6, databaseAffecting(6).execStatement("UPDATE t SET v = 1").getNrLinesUpdated());
    assertEquals(
        7, databaseAffecting(7).execStatement("-- all\nDELETE FROM t").getNrLinesDeleted());
  }

  @Test
  void execStatementCountsCustomUpdateAndDeleteStatements() throws Exception {
    when(meta.isSupportsCustomUpdateStmt()).thenReturn(true);
    when(meta.isSupportsCustomDeleteStmt()).thenReturn(true);

    assertEquals(
        2,
        databaseAffecting(2)
            .execStatement("ALTER TABLE t UPDATE v = 1 WHERE id = 1")
            .getNrLinesUpdated());
    assertEquals(
        3,
        databaseAffecting(3)
            .execStatement("ALTER TABLE t DELETE WHERE id = 1")
            .getNrLinesDeleted());
  }

  @Test
  void cancelQueryStopsTheStatementExecStatementIsRunning() throws Exception {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    when(meta.stripCR(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    Statement statement = mock(Statement.class);
    when(conn.createStatement()).thenReturn(statement);
    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    // The Stop button calls cancelQuery from another thread while execute() blocks.
    when(statement.execute(anyString()))
        .thenAnswer(
            invocation -> {
              db.cancelQuery();
              return false;
            });

    db.execStatement("CREATE TABLE big AS SELECT * FROM src");

    verify(statement).cancel();
    // Once the statement is done, cancelling does not touch it again.
    db.cancelQuery();
    verify(statement, times(1)).cancel();
  }

  @Test
  void cancelQueryStopsTheStatementExecuteStatementIsRunning() throws Exception {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    when(meta.stripCR(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    Statement statement = mock(Statement.class);
    when(conn.createStatement()).thenReturn(statement);
    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    when(statement.execute(anyString()))
        .thenAnswer(
            invocation -> {
              db.cancelQuery();
              return false;
            });
    when(statement.getUpdateCount()).thenReturn(0);

    db.executeStatement("UPDATE t SET v = 1", 10);

    verify(statement).cancel();
  }

  @Test
  void executeStatementReportsTheUpdateCount() throws Exception {
    ExecutedStatement executed =
        databaseAffecting(5).executeStatement("UPDATE t SET v = 1 WHERE id < 6", 1000);

    assertFalse(executed.hasRows());
    assertNull(executed.rowMeta());
    assertEquals(5, executed.updateCount());
    assertEquals(5, executed.result().getNrLinesUpdated());
  }

  @Test
  void execStatementIgnoresStatementsWithoutAffectedRows() throws Exception {
    Result result = databaseAffecting(0).execStatement("MERGE INTO t USING s ON t.id = s.id");
    assertEquals(0, result.getNrLinesUpdated());

    result = databaseAffecting(-1).execStatement("CREATE TABLE t (id INT)");
    assertEquals(0, result.getNrLinesUpdated());
    assertEquals(0, result.getNrLinesOutput());
  }

  private Database procedureDatabase(CallableStatement statement) throws SQLException {
    when(meta.getIDatabase()).thenReturn(new NoneDatabaseMeta());
    when(meta.isMySqlVariant()).thenReturn(false);
    when(conn.prepareCall(anyString())).thenReturn(statement);
    when(statement.getUpdateCount()).thenReturn(-1);
    when(statement.getMoreResults()).thenReturn(false);
    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    return db;
  }

  private ResultSetMetaData columnMetadata(String name, int sqlType) throws SQLException {
    ResultSetMetaData metadata = mock(ResultSetMetaData.class);
    when(metadata.getColumnCount()).thenReturn(1);
    when(metadata.getColumnName(1)).thenReturn(name);
    when(metadata.getColumnLabel(1)).thenReturn(name);
    when(metadata.getColumnType(1)).thenReturn(sqlType);
    when(metadata.getColumnTypeName(1)).thenReturn("type");
    return metadata;
  }

  @Test
  void setProcLookupKeepsTheHistoricalCallSyntax() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    Database db = procedureDatabase(statement);

    db.setProcLookup(
        "list_customers", new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE);
    verify(conn).prepareCall("{ call list_customers }");

    db.setProcLookup(
        "add_one",
        new String[] {"n"},
        new String[] {"IN"},
        new int[] {IValueMeta.TYPE_INTEGER},
        "result",
        IValueMeta.TYPE_INTEGER);
    verify(conn).prepareCall("{ ? = call add_one ( ?)}");
    verify(statement).registerOutParameter(1, Types.BIGINT);
  }

  @Test
  void callProcedureClosesResultSetsWhenNotRetained() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.execute()).thenReturn(true);
    when(statement.getResultSet()).thenReturn(resultSet);
    Database db = procedureDatabase(statement);

    db.setProcLookup(
        "list_customers", new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE);
    db.callProcedure(new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE);

    verify(resultSet).close();
    verify(statement).getMoreResults();
  }

  @Test
  void callProcedureKeepsTheFirstResultSetUntilDiscarded() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.execute()).thenReturn(true);
    when(statement.getResultSet()).thenReturn(resultSet);
    Database db = procedureDatabase(statement);

    db.setProcLookup(
        "list_customers", new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE);
    db.callProcedure(new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE, true);

    assertSame(resultSet, db.takeProcedureResultSet());
    verify(resultSet, never()).close();
    verify(statement, never()).getMoreResults();

    db.discardProcedureResults();
    verify(statement, times(2)).getMoreResults();
    verify(resultSet, never()).close();
  }

  @Test
  void callProcedureRetainsResultSetAfterAnUpdateCount() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.execute()).thenReturn(false);
    when(statement.getResultSet()).thenReturn(resultSet);
    Database db = procedureDatabase(statement);
    when(statement.getUpdateCount()).thenReturn(1, -1);
    when(statement.getMoreResults()).thenReturn(true, false);

    db.setProcLookup(
        "list_customers", new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE);
    db.callProcedure(new String[0], new String[0], new int[0], null, IValueMeta.TYPE_NONE, true);

    assertSame(resultSet, db.takeProcedureResultSet());
    verify(resultSet, never()).close();
    verify(statement, times(1)).getMoreResults();
    verify(statement, times(1)).getUpdateCount();
  }

  @Test
  void describeProcedureResultFieldsUsesStatementMetadataWithoutExecuting() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSetMetaData metadata = columnMetadata("customer", Types.VARCHAR);
    when(statement.getMetaData()).thenReturn(metadata);
    Database db = procedureDatabase(statement);

    IRowMeta fields =
        db.describeProcedureResultFields(
            "list_customers", new String[0], new String[0], new int[0]);

    assertEquals(1, fields.size());
    assertEquals("customer", fields.getValueMeta(0).getName());
    assertTrue(fields.getValueMeta(0).isString());
    verify(statement, never()).execute();
    verify(statement).close();
  }

  @Test
  void describeProcedureResultFieldsDoesNotExecuteWhenMetadataIsMissing() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    when(statement.getMetaData()).thenReturn(null);
    Database db = procedureDatabase(statement);

    assertNull(
        db.describeProcedureResultFields(
            "list_customers",
            new String[] {"id"},
            new String[] {"IN"},
            new int[] {IValueMeta.TYPE_INTEGER}));

    verify(statement, never()).execute();
    verify(statement, never()).setMaxRows(1);
    verify(statement).close();
  }

  @Test
  void describeProcedureResultFieldsDoesNotExecuteWhenTheDriverHasNoColumns() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSetMetaData metadata = mock(ResultSetMetaData.class);
    when(statement.getMetaData()).thenReturn(metadata);
    when(metadata.getColumnCount()).thenReturn(0);
    Database db = procedureDatabase(statement);

    assertNull(
        db.describeProcedureResultFields(
            "list_customers", new String[0], new String[0], new int[0]));

    verify(statement, never()).execute();
    verify(statement).close();
  }

  @Test
  void getProcedureResultFieldsUsesStatementMetadataWithoutExecuting() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSetMetaData metadata = columnMetadata("customer", Types.VARCHAR);
    when(statement.getMetaData()).thenReturn(metadata);
    Database db = procedureDatabase(statement);

    IRowMeta fields =
        db.getProcedureResultFields(
            "list_customers",
            new String[] {"id"},
            new String[] {"OUT"},
            new int[] {IValueMeta.TYPE_INTEGER});

    assertEquals(1, fields.size());
    assertEquals("customer", fields.getValueMeta(0).getName());
    assertTrue(fields.getValueMeta(0).isString());
    verify(conn).prepareCall("{ call list_customers ( ?)}");
    verify(statement, never()).execute();
    verify(statement).close();
  }

  @Test
  void getProcedureResultFieldsReadsTheFirstResultSetWhenMetadataIsMissing() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.getMetaData()).thenReturn(null);
    when(statement.execute()).thenReturn(true);
    when(statement.getResultSet()).thenReturn(resultSet);
    ResultSetMetaData metadata = columnMetadata("id", Types.INTEGER);
    when(resultSet.getMetaData()).thenReturn(metadata);
    Database db = procedureDatabase(statement);

    IRowMeta fields =
        db.getProcedureResultFields("list_customers", new String[0], new String[0], new int[0]);

    assertEquals(1, fields.size());
    assertEquals("id", fields.getValueMeta(0).getName());
    assertTrue(fields.getValueMeta(0).isInteger());
    verify(statement).execute();
    verify(statement).setMaxRows(1);
    verify(resultSet).close();
    verify(statement).close();
  }

  @Test
  void getProcedureResultFieldsReturnsNoColumnsWhenTheCallHasNoResultSet() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    when(statement.getMetaData()).thenReturn(null);
    when(statement.execute()).thenReturn(false);
    Database db = procedureDatabase(statement);

    IRowMeta fields =
        db.getProcedureResultFields("list_customers", new String[0], new String[0], new int[0]);

    assertNotNull(fields);
    assertEquals(0, fields.size());
    verify(statement).execute();
    verify(statement).close();
  }

  @Test
  void getProcedureResultFieldsReportsTheReadFailureWhenClosingFailsToo() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.getMetaData()).thenReturn(null);
    when(statement.execute()).thenReturn(true);
    when(statement.getResultSet()).thenReturn(resultSet);
    when(resultSet.getMetaData()).thenThrow(new SQLException("cannot read the columns"));
    doThrow(new SQLException("cannot close the result set")).when(resultSet).close();
    Database db = procedureDatabase(statement);

    HopDatabaseException failure =
        assertThrows(
            HopDatabaseException.class,
            () ->
                db.getProcedureResultFields(
                    "list_customers", new String[0], new String[0], new int[0]));

    assertTrue(failure.getMessage().contains("cannot read the columns"), failure.getMessage());
    verify(statement, atLeastOnce()).getMoreResults();
    verify(statement).close();
  }

  @Test
  void getProcedureResultFieldsDrainsTheCallWhenClosingTheResultSetFails() throws Exception {
    CallableStatement statement = mock(CallableStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(statement.getMetaData()).thenReturn(null);
    when(statement.execute()).thenReturn(true);
    when(statement.getResultSet()).thenReturn(resultSet);
    ResultSetMetaData metadata = columnMetadata("id", Types.INTEGER);
    when(resultSet.getMetaData()).thenReturn(metadata);
    doThrow(new SQLException("cannot close the result set")).when(resultSet).close();
    Database db = procedureDatabase(statement);

    assertThrows(
        HopDatabaseException.class,
        () ->
            db.getProcedureResultFields(
                "list_customers", new String[0], new String[0], new int[0]));

    verify(statement, atLeastOnce()).getMoreResults();
    verify(statement).close();
  }

  @Test
  void testGetSchemasFiltersNulls() throws Exception {
    DatabaseMeta meta = mock(DatabaseMeta.class);
    DatabaseMetaData dbMetaData = mock(DatabaseMetaData.class);
    Connection conn = mockConnection(dbMetaData);
    ResultSet rs = mock(ResultSet.class);

    when(dbMetaData.getSchemas()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, true, false);
    when(rs.getString(1)).thenReturn("schemaB", null, "schemaA");

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    String[] schemas = db.getSchemas();

    assertNotNull(schemas);
    assertEquals(2, schemas.length);
    assertEquals("schemaA", schemas[0]);
    assertEquals("schemaB", schemas[1]);
  }

  @Test
  void testGetCatalogsFiltersNulls() throws Exception {
    DatabaseMeta meta = mock(DatabaseMeta.class);
    DatabaseMetaData dbMetaData = mock(DatabaseMetaData.class);
    Connection conn = mockConnection(dbMetaData);
    ResultSet rs = mock(ResultSet.class);

    when(dbMetaData.getCatalogs()).thenReturn(rs);
    when(rs.next()).thenReturn(true, true, true, false);
    when(rs.getString(1)).thenReturn("catalogB", null, "catalogA");

    Database db = new Database(log, variables, meta);
    db.setConnection(conn);
    String[] catalogs = db.getCatalogs();

    assertNotNull(catalogs);
    assertEquals(2, catalogs.length);
    assertEquals("catalogA", catalogs[0]);
    assertEquals("catalogB", catalogs[1]);
  }

  private Database existenceDatabase() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new NoneDatabaseMeta());
    Database db = new Database(log, variables, databaseMeta);
    db.setConnection(conn);
    return db;
  }

  /**
   * Table exists and Column exists ask once per row. The answer is whether the dialect's query
   * runs; deriving row metadata from it (11 columns on PostgreSQL) was most of the cost.
   */
  @Test
  void testCheckTableAndColumnExistsOnlyRunTheQuery() throws Exception {
    Database db = existenceDatabase();
    Statement statement = mock(Statement.class);
    when(conn.createStatement()).thenReturn(statement);
    when(statement.executeQuery("SELECT 1 FROM orders")).thenReturn(rs);
    when(statement.executeQuery("SELECT amount FROM orders")).thenReturn(rs);

    assertTrue(db.checkTableExists(null, "orders"));
    assertTrue(db.checkColumnExists(null, "orders", "amount"));

    verify(rs, never()).getMetaData();
    verify(rs, times(2)).next();
    verify(rs, times(2)).close();
    verify(statement, times(2)).close();
  }

  @Test
  void testCheckTableExistsIsFalseWhenTheQueryFailsAndClosesTheStatement() throws Exception {
    Database db = existenceDatabase();
    Statement statement = mock(Statement.class);
    when(conn.createStatement()).thenReturn(statement);
    when(statement.executeQuery(anyString())).thenThrow(new SQLException("no such table"));

    assertFalse(db.checkTableExists(null, "missing"));
    assertFalse(db.checkColumnExists(null, "missing", "amount"));

    verify(statement, times(2)).close();
  }

  @Test
  void testCheckTableExistsIsFalseWhenReadingTheFirstRowFails() throws Exception {
    Database db = existenceDatabase();
    Statement statement = mock(Statement.class);
    when(conn.createStatement()).thenReturn(statement);
    when(statement.executeQuery(anyString())).thenReturn(rs);
    when(rs.next()).thenThrow(new SQLException("broken"));

    assertFalse(db.checkTableExists(null, "orders"));
  }
}
