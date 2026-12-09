/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.junit.dml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.batch.IBatchRowListener;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.dml.DmlColumn;
import org.apache.hop.core.database.dml.DmlColumns;
import org.apache.hop.core.database.dml.DmlOperation;
import org.apache.hop.core.database.dml.DmlPlan;
import org.apache.hop.core.database.dml.DmlSpec;
import org.apache.hop.core.database.dml.DmlStatements;
import org.apache.hop.core.database.dml.DmlSupport;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.core.exception.HopDatabaseException;

/**
 * Runs the multi-row INSERT, UPDATE, DELETE and UPSERT statements a dialect declares in its {@link
 * DmlSyntax} through a {@link MultiRowBatch} against a real JDBC driver, and checks both the table
 * and the verdict of every row: rows that fail on their own (a NOT NULL violation, a duplicate key)
 * are the only ones rejected, in input order, each row once. Database plugins use it to prove their
 * declaration on their own database.
 *
 * <p>The table is {@code (ID INTEGER, K2 INTEGER, LABEL VARCHAR(50) NOT NULL, AMOUNT NUMERIC(10,2),
 * PRIMARY KEY (ID, K2))}. Rows are matched on (ID, K2), and a second DELETE on ID alone checks the
 * {@code IN} list of a single key column.
 */
public final class RealDriverDmlScenario {

  private RealDriverDmlScenario() {}

  /** One row of the table. */
  public record Row(int id, int k2, String label, BigDecimal amount) {
    Object[] values() {
      return new Object[] {id, k2, label, amount};
    }

    @Override
    public String toString() {
      return id + "/" + k2 + ":" + label + ":" + amount;
    }
  }

  private static final List<String> COLUMNS = List.of("ID", "K2", "LABEL", "AMOUNT");
  private static final int[] SQL_TYPES = {
    Types.INTEGER, Types.INTEGER, Types.VARCHAR, Types.NUMERIC
  };

  /** A connection, its dialect and the columns of the test table. */
  private static final class Context {
    final Connection connection;
    final DatabaseMeta databaseMeta;
    final IDatabase dialect;
    final String table;
    final int rowsPerStatement;
    final List<DmlColumn> columns;
    final List<String> statements = new ArrayList<>();

    Context(Connection connection, DatabaseMeta databaseMeta, String table, int rowsPerStatement)
        throws HopDatabaseException, SQLException {
      this.connection = connection;
      this.databaseMeta = databaseMeta;
      this.dialect = databaseMeta.getIDatabase();
      this.table = table;
      this.rowsPerStatement = rowsPerStatement;
      this.columns = DmlColumns.fromTable(connection.getMetaData(), dialect, null, table, COLUMNS);
    }

    DmlColumn column(String name) {
      return columns.get(COLUMNS.indexOf(name));
    }

    List<DmlColumn> columns(String... names) {
      return Arrays.stream(names).map(this::column).toList();
    }
  }

  /** Writes rows through a multi-row batch and returns the verdicts, "w:id/k2" or "r:id/k2". */
  private static List<String> write(
      Context context, DmlSpec spec, DmlSyntax.Upsert upsert, Row... rows) throws Exception {
    UpsertForm form = upsert == null ? null : upsert.form();
    DmlPlan plan =
        DmlSupport.planStatements(
            context.databaseMeta,
            context.connection.getMetaData(),
            spec,
            null,
            context.table,
            new DmlSupport.Options(form, context.rowsPerStatement, false));
    assertTrue(plan.isSupported(), plan.getUnsupportedReason());
    if (upsert != null && plan.getUpsert() != upsert) {
      // A form declared twice (two version ranges): run the entry asked for.
      plan =
          DmlPlan.multiRow(
              plan.getOperation(),
              plan.getSyntax(),
              upsert,
              plan.getRowsPerStatement(),
              plan.getNote());
    }
    DmlSyntax syntax = context.dialect.getDmlSyntax();
    boolean multiRow =
        syntax != null
            && (spec.getOperation() == DmlOperation.UPSERT
                ? plan.getUpsert().multiRow()
                : syntax.hasMultiRow(spec.getOperation()));
    if (multiRow) {
      assertEquals(
          context.rowsPerStatement,
          plan.getRowsPerStatement(),
          "rows per statement: " + plan.getNote());
    }

    DmlStatements statements =
        new DmlStatements(
            context.databaseMeta,
            plan,
            spec,
            context.connection,
            (statement, parameterIndex, sourceIndex, value) -> {
              String column = spec.getSourceColumns().get(sourceIndex).column();
              int sqlType = SQL_TYPES[COLUMNS.indexOf(column.toUpperCase(Locale.ROOT))];
              try {
                if (value == null) {
                  statement.setNull(parameterIndex, sqlType);
                } else if (value instanceof BigDecimal decimal) {
                  // Derby drops the scale of a BigDecimal set as an object of type NUMERIC.
                  statement.setBigDecimal(parameterIndex, decimal);
                } else {
                  statement.setObject(parameterIndex, value, sqlType);
                }
              } catch (SQLException e) {
                throw new HopDatabaseException(e);
              }
            });
    context.statements.add(statements.statement(plan.getRowsPerStatement()).getSql());

    BatchFailureContract contract = context.dialect.getBatchFailureContract();
    MultiRowBatch batch =
        new MultiRowBatch(
                context.connection,
                statements,
                contract == null ? BatchFailureContract.UNKNOWN : contract,
                true)
            .withFailedEntryLocator(context.dialect::getFailedBatchEntry);
    List<String> verdicts = new ArrayList<>();
    List<Integer> counts = new ArrayList<>();
    try {
      for (Row row : rows) {
        Object[] bindRow = new Object[spec.getSourceColumns().size()];
        for (int i = 0; i < bindRow.length; i++) {
          String column = spec.getSourceColumns().get(i).column().toUpperCase(Locale.ROOT);
          bindRow[i] = row.values()[COLUMNS.indexOf(column)];
        }
        batch.add(bindRow, new Object[] {row});
      }
      batch.flush(
          new IBatchRowListener() {
            @Override
            public void rowWritten(Object[] outputRow) {
              throw new AssertionError("the count is passed on");
            }

            @Override
            public void rowWritten(Object[] outputRow, int updateCount) {
              Row row = (Row) outputRow[0];
              verdicts.add("w:" + row.id() + "/" + row.k2());
              counts.add(updateCount);
            }

            @Override
            public void rowRejected(Object[] outputRow, String message, boolean attempted) {
              Row row = (Row) outputRow[0];
              verdicts.add("r:" + row.id() + "/" + row.k2());
            }
          });
    } finally {
      batch.close();
    }
    assertEquals(rows.length, verdicts.size(), "every row gets one verdict: " + verdicts);
    if (spec.getOperation() == DmlOperation.INSERT) {
      for (int count : counts) {
        assertTrue(count == 1 || count == Statement.SUCCESS_NO_INFO, "INSERT count " + count);
      }
    }
    return verdicts;
  }

  /**
   * Runs every scenario on a fresh table and drops it again.
   *
   * @param connection an open connection; auto-commit is switched off
   * @param databaseMeta a connection of the dialect, for quoting and its DML syntax
   * @param table an unquoted table name that doesn't exist yet
   * @param rowsPerStatement the rows per statement to ask for
   * @return the SQL of the statements used, for the report
   */
  public static List<String> assertDeclaredStatements(
      Connection connection, DatabaseMeta databaseMeta, String table, int rowsPerStatement)
      throws Exception {
    connection.setAutoCommit(false);
    dropQuietly(connection, table);
    execute(
        connection,
        "CREATE TABLE "
            + table
            + " (ID INTEGER NOT NULL, K2 INTEGER NOT NULL, LABEL VARCHAR(50) NOT NULL,"
            + " AMOUNT NUMERIC(10,2), PRIMARY KEY (ID, K2))");
    connection.commit();
    try {
      Context context = new Context(connection, databaseMeta, table, rowsPerStatement);
      insert(context);
      update(context);
      DmlSyntax syntax = context.dialect.getDmlSyntax();
      if (syntax != null) {
        for (DmlSyntax.Upsert upsert : syntax.upserts()) {
          String tooOld = tooOld(connection, upsert);
          if (tooOld != null) {
            context.statements.add("skipped " + upsert + ": " + tooOld);
            continue;
          }
          upsert(context, upsert);
        }
      }
      delete(context);
      return context.statements;
    } finally {
      try {
        connection.rollback();
      } catch (SQLException e) {
        // nothing pending
      }
      dropQuietly(connection, table);
    }
  }

  private static void insert(Context context) throws Exception {
    DmlSpec spec = DmlSpec.insert(context.table, context.columns("ID", "K2", "LABEL", "AMOUNT"));
    List<Row> rows = new ArrayList<>();
    for (int id = 1; id <= 12; id++) {
      rows.add(row(id, 1, "label" + id, id + ".50"));
    }
    // A NOT NULL violation, and a key that is already in the same window.
    rows.set(4, row(5, 1, null, "5.50"));
    rows.add(8, row(3, 1, "again", null));
    List<String> verdicts = write(context, spec, null, rows.toArray(new Row[0]));

    List<String> expected = new ArrayList<>();
    for (Row row : rows) {
      expected.add((row.label() == null || "again".equals(row.label()) ? "r:" : "w:") + key(row));
    }
    assertEquals(expected, verdicts, "INSERT verdicts");
    List<Row> table = new ArrayList<>();
    for (int id = 1; id <= 12; id++) {
      if (id != 5) {
        table.add(row(id, 1, "label" + id, id + ".50"));
      }
    }
    assertTable(context, table);
  }

  private static void update(Context context) throws Exception {
    DmlSpec spec =
        DmlSpec.update(
            context.table, context.columns("ID", "K2"), context.columns("LABEL", "AMOUNT"));
    List<String> verdicts =
        write(
            context,
            spec,
            null,
            row(1, 1, "one", "1.00"),
            row(2, 1, "two", null),
            // The same key again: the later row wins.
            row(1, 1, "ONE", "1.10"),
            // No such row: a success that changes nothing.
            row(99, 1, "none", "9.00"),
            // A NOT NULL violation.
            row(4, 1, null, "4.00"),
            row(6, 1, "six", "6.00"),
            row(7, 1, "seven", "7.00"));
    assertEquals(
        List.of("w:1/1", "w:2/1", "w:1/1", "w:99/1", "r:4/1", "w:6/1", "w:7/1"),
        verdicts,
        "UPDATE verdicts");
    List<Row> table = new ArrayList<>();
    table.add(row(1, 1, "ONE", "1.10"));
    table.add(row(2, 1, "two", null));
    for (int id = 3; id <= 12; id++) {
      if (id == 6) {
        table.add(row(6, 1, "six", "6.00"));
      } else if (id == 7) {
        table.add(row(7, 1, "seven", "7.00"));
      } else if (id != 5) {
        table.add(row(id, 1, "label" + id, id + ".50"));
      }
    }
    assertTable(context, table);
  }

  /**
   * @return why the server is older than the upsert entry needs, or null when it is not
   */
  private static String tooOld(Connection connection, DmlSyntax.Upsert upsert) throws SQLException {
    if (upsert.minimumMajorVersion() <= 0) {
      return null;
    }
    int major = connection.getMetaData().getDatabaseMajorVersion();
    int minor = connection.getMetaData().getDatabaseMinorVersion();
    boolean old =
        major != upsert.minimumMajorVersion()
            ? major < upsert.minimumMajorVersion()
            : minor < upsert.minimumMinorVersion();
    return old ? "server " + major + "." + minor + " < " + upsert.minimumVersion() : null;
  }

  private static void upsert(Context context, DmlSyntax.Upsert upsert) throws Exception {
    UpsertForm form = upsert.form();
    List<Row> before = readTable(context);
    DmlSpec spec =
        DmlSpec.upsert(
            context.table,
            context.columns("ID", "K2"),
            context.columns("LABEL", "AMOUNT"),
            context.columns("LABEL", "AMOUNT"),
            false);
    List<String> verdicts =
        write(
            context,
            spec,
            upsert,
            row(20, 2, "twenty", null),
            row(2, 1, "TWO", "2.20"),
            row(21, 2, "twenty-one", "21.00"),
            // The new key again: inserted, then updated.
            row(20, 2, "TWENTY", "20.20"),
            // A NOT NULL violation on a new key.
            row(22, 2, null, "22.00"),
            row(23, 2, "twenty-three", null));
    assertEquals(
        List.of("w:20/2", "w:2/1", "w:21/2", "w:20/2", "r:22/2", "w:23/2"),
        verdicts,
        form + " verdicts");
    List<Row> expected = new ArrayList<>(before);
    replace(expected, row(2, 1, "TWO", "2.20"));
    replace(expected, row(20, 2, "TWENTY", "20.20"));
    replace(expected, row(21, 2, "twenty-one", "21.00"));
    replace(expected, row(23, 2, "twenty-three", null));
    assertTable(context, expected);

    // Insert-only: existing rows are left alone.
    DmlSpec insertOnly =
        DmlSpec.upsert(
            context.table,
            context.columns("ID", "K2"),
            context.columns("LABEL", "AMOUNT"),
            List.of(),
            false);
    verdicts =
        write(
            context,
            insertOnly,
            upsert,
            row(2, 1, "changed", "0.00"),
            row(24, 2, "twenty-four", "24.00"),
            row(20, 2, "changed", null));
    assertEquals(List.of("w:2/1", "w:24/2", "w:20/2"), verdicts, form + " insert-only verdicts");
    replace(expected, row(24, 2, "twenty-four", "24.00"));
    assertTable(context, expected);

    // Update only what changed, comparing NULLs as equal: the table ends up the same as a plain
    // update, which is all the update count could tell anyway.
    DmlSpec changedOnly =
        DmlSpec.upsert(
            context.table,
            context.columns("ID", "K2"),
            context.columns("LABEL", "AMOUNT"),
            context.columns("LABEL", "AMOUNT"),
            true);
    verdicts =
        write(
            context,
            changedOnly,
            upsert,
            row(2, 1, "TWO", "2.20"),
            row(23, 2, "twenty-three", "23.00"),
            row(21, 2, "twenty-one", null),
            row(25, 2, "twenty-five", null));
    assertEquals(
        List.of("w:2/1", "w:23/2", "w:21/2", "w:25/2"), verdicts, form + " changed-only verdicts");
    replace(expected, row(23, 2, "twenty-three", "23.00"));
    replace(expected, row(21, 2, "twenty-one", null));
    replace(expected, row(25, 2, "twenty-five", null));
    assertTable(context, expected);

    // Back to where this upsert started, for the next form.
    execute(context.connection, "DELETE FROM " + context.table + " WHERE K2 = 2");
    for (Row row : before) {
      if (row.id() == 2) {
        execute(
            context.connection,
            "UPDATE "
                + context.table
                + " SET LABEL = '"
                + row.label()
                + "', AMOUNT = "
                + row.amount()
                + " WHERE ID = 2 AND K2 = 1");
      }
    }
    context.connection.commit();
    assertTable(context, before);
  }

  private static void delete(Context context) throws Exception {
    List<Row> expected = readTable(context);
    DmlSpec composite = DmlSpec.delete(context.table, context.columns("ID", "K2"));
    List<String> verdicts =
        write(
            context,
            composite,
            null,
            row(1, 1, null, null),
            row(77, 1, null, null),
            row(2, 1, null, null),
            row(1, 1, null, null),
            row(6, 1, null, null));
    assertEquals(
        List.of("w:1/1", "w:77/1", "w:2/1", "w:1/1", "w:6/1"), verdicts, "DELETE verdicts");
    expected.removeIf(row -> row.id() == 1 || row.id() == 2 || row.id() == 6);
    assertTable(context, expected);

    DmlSpec single = DmlSpec.delete(context.table, context.columns("ID"));
    verdicts =
        write(
            context,
            single,
            null,
            row(3, 0, null, null),
            row(4, 0, null, null),
            row(78, 0, null, null),
            row(7, 0, null, null),
            row(8, 0, null, null),
            row(9, 0, null, null));
    assertEquals(6, verdicts.size());
    expected.removeIf(row -> row.id() >= 3 && row.id() <= 9);
    assertTable(context, expected);
  }

  /**
   * Writes statements as large as the dialect allows. For every operation, and every upsert entry
   * the server is new enough for, the plan for {@code rowsPerStatement} rows is capped by the
   * dialect's {@link DmlSyntax#maxParameters()} and {@link DmlSyntax#maxRowsPerStatement()}, and
   * two full statements plus a remainder of three rows are written and checked in the table. Every
   * row must be written: a statement the server refuses at the limit fails the test.
   *
   * @param connection an open connection; auto-commit is switched off
   * @param databaseMeta a connection of the dialect, for quoting and its DML syntax
   * @param table an unquoted table name that doesn't exist yet
   * @param rowsPerStatement the rows per statement to ask for, normally more than the limits allow
   * @return one line per operation with the rows per statement used and why, for the report
   */
  public static List<String> assertLimitsHold(
      Connection connection, DatabaseMeta databaseMeta, String table, int rowsPerStatement)
      throws Exception {
    List<String> report = new ArrayList<>();
    connection.setAutoCommit(false);
    dropQuietly(connection, table);
    execute(
        connection,
        "CREATE TABLE "
            + table
            + " (ID INTEGER NOT NULL, K2 INTEGER NOT NULL, LABEL VARCHAR(50) NOT NULL,"
            + " AMOUNT NUMERIC(10,2), PRIMARY KEY (ID, K2))");
    connection.commit();
    try {
      Context probe = new Context(connection, databaseMeta, table, rowsPerStatement);
      DmlSyntax syntax = probe.dialect.getDmlSyntax();

      DmlSpec insert = DmlSpec.insert(table, probe.columns("ID", "K2", "LABEL", "AMOUNT"));
      int inserted = full(probe, insert, null, report, 1, "i");
      assertEquals(inserted, count(probe, "i"), "INSERT at the limit");

      DmlSpec update =
          DmlSpec.update(table, probe.columns("ID", "K2"), probe.columns("LABEL", "AMOUNT"));
      int updated = full(probe, update, null, report, 1, "u");
      assertEquals(Math.min(updated, inserted), count(probe, "u"), "UPDATE at the limit");
      int total = inserted;

      if (syntax != null) {
        int prefix = 0;
        for (DmlSyntax.Upsert upsert : syntax.upserts()) {
          String tooOld = tooOld(connection, upsert);
          if (tooOld != null) {
            report.add("UPSERT " + upsert.form() + " skipped: " + tooOld);
            continue;
          }
          String label = "m" + prefix++;
          DmlSpec spec =
              DmlSpec.upsert(
                  table,
                  probe.columns("ID", "K2"),
                  probe.columns("LABEL", "AMOUNT"),
                  probe.columns("LABEL", "AMOUNT"),
                  false);
          // Half the keys exist, half are new.
          int upserted = full(probe, spec, upsert, report, total / 2 + 1, label);
          assertEquals(upserted, count(probe, label), "UPSERT " + upsert + " at the limit");
          total = Math.max(total, total / 2 + upserted);
        }
      }
      assertEquals(total, count(probe, ""), "rows in the table");

      DmlSpec single = DmlSpec.delete(table, probe.columns("ID"));
      int deleted = full(probe, single, null, report, 1, null);
      assertEquals(Math.max(0, total - deleted), count(probe, ""), "rows left after one key");
      DmlSpec composite = DmlSpec.delete(table, probe.columns("ID", "K2"));
      deleted += full(probe, composite, null, report, deleted + 1, null);
      assertEquals(Math.max(0, total - deleted), count(probe, ""), "rows left after two keys");
      return report;
    } finally {
      try {
        connection.rollback();
      } catch (SQLException e) {
        // nothing pending
      }
      dropQuietly(connection, table);
    }
  }

  private static DmlPlan planned(Context probe, DmlSpec spec, DmlSyntax.Upsert upsert)
      throws Exception {
    return DmlSupport.planStatements(
        probe.databaseMeta,
        probe.connection.getMetaData(),
        spec,
        null,
        probe.table,
        new DmlSupport.Options(
            upsert == null ? null : upsert.form(), probe.rowsPerStatement, false));
  }

  /**
   * Writes two full statements and three more rows of keys (id, 1) from {@code firstId} on.
   *
   * @param label the label prefix to write, or null for a DELETE
   * @return the number of rows written
   */
  private static int full(
      Context probe,
      DmlSpec spec,
      DmlSyntax.Upsert upsert,
      List<String> report,
      int firstId,
      String label)
      throws Exception {
    DmlPlan plan = planned(probe, spec, upsert);
    assertTrue(plan.isSupported(), plan.getUnsupportedReason());
    int n = plan.getRowsPerStatement();
    Context context = new Context(probe.connection, probe.databaseMeta, probe.table, n);
    int rows = 2 * n + 3;
    Row[] batch = new Row[rows];
    for (int i = 0; i < rows; i++) {
      int id = firstId + i;
      batch[i] =
          label == null
              ? row(id, 1, null, null)
              : row(id, 1, label + "-" + id, Integer.toString(id % 10000));
    }
    long start = System.nanoTime();
    List<String> verdicts = write(context, spec, upsert, batch);
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertTrue(verdicts.stream().allMatch(v -> v.startsWith("w:")), "every row written");
    String sql = context.statements.get(0);
    report.add(
        spec.getOperation()
            + (upsert == null ? "" : " " + upsert.form() + (upsert.rowAlias() ? " (alias)" : ""))
            + (spec.getKeys().size() == 1 ? " (one key)" : "")
            + ": "
            + n
            + " rows/statement, "
            + rows
            + " rows in "
            + millis
            + " ms, statement "
            + sql.length()
            + " chars"
            + (plan.getNote() == null ? "" : " - " + plan.getNote()));
    return rows;
  }

  private static int count(Context context, String labelPrefix) throws SQLException {
    try (Statement statement = context.connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT COUNT(*) FROM "
                    + context.table
                    + (labelPrefix.isEmpty() ? "" : " WHERE LABEL LIKE '" + labelPrefix + "-%'"))) {
      resultSet.next();
      int count = resultSet.getInt(1);
      context.connection.commit();
      return count;
    }
  }

  /**
   * Inserts rows of a wide table, {@code ID INTEGER} and {@code columns} value columns of {@code
   * columnType}, in statements as large as the dialect allows for {@code rowsPerStatement}: one
   * full statement and a remainder of three rows. The rows go without recovery, the way Table
   * output writes them without an error hop, so a statement the server or the driver refuses for
   * its size fails the test where one row per statement would have worked. Every value is read
   * back.
   *
   * @param connection an open connection; auto-commit is switched off
   * @param databaseMeta a connection of the dialect, for quoting and its DML syntax
   * @param table an unquoted table name that doesn't exist yet
   * @param columns the number of value columns
   * @param columnType the type of the value columns, for example {@code VARCHAR(10)}
   * @param valueLength the length of every value, at most what {@code columnType} holds
   * @param rowsPerStatement the rows per statement to ask for
   * @return a line with the rows per statement used, the length of the statement and the size of
   *     its values, for the report
   */
  public static String assertWideTableWritten(
      Connection connection,
      DatabaseMeta databaseMeta,
      String table,
      int columns,
      String columnType,
      int valueLength,
      int rowsPerStatement)
      throws Exception {
    connection.setAutoCommit(false);
    List<String> names = new ArrayList<>();
    names.add("ID");
    StringBuilder ddl =
        new StringBuilder("CREATE TABLE ")
            .append(table)
            .append(" (ID INTEGER NOT NULL PRIMARY KEY");
    for (int c = 1; c <= columns; c++) {
      String name = String.format(Locale.ROOT, "C%04d", c);
      names.add(name);
      ddl.append(", ").append(name).append(' ').append(columnType);
    }
    ddl.append(')');
    dropQuietly(connection, table);
    execute(connection, ddl.toString());
    connection.commit();
    try {
      IDatabase dialect = databaseMeta.getIDatabase();
      DmlSpec spec =
          DmlSpec.insert(
              table, DmlColumns.fromTable(connection.getMetaData(), dialect, null, table, names));
      DmlPlan plan =
          DmlSupport.planStatements(databaseMeta, connection.getMetaData(), spec, rowsPerStatement);
      assertTrue(plan.isSupported(), plan.getUnsupportedReason());
      int n = plan.getRowsPerStatement();
      DmlStatements statements =
          new DmlStatements(
              databaseMeta,
              plan,
              spec,
              connection,
              (statement, parameterIndex, sourceIndex, value) -> {
                try {
                  if (sourceIndex == 0) {
                    statement.setInt(parameterIndex, (Integer) value);
                  } else {
                    statement.setString(parameterIndex, (String) value);
                  }
                } catch (SQLException e) {
                  throw new HopDatabaseException(e);
                }
              });
      String sql = statements.statement(n).getSql();
      BatchFailureContract contract = dialect.getBatchFailureContract();
      MultiRowBatch batch =
          new MultiRowBatch(
                  connection,
                  statements,
                  contract == null ? BatchFailureContract.UNKNOWN : contract,
                  true)
              .withFailedEntryLocator(dialect::getFailedBatchEntry);
      int rows = n + 3;
      int[] written = {0};
      long start = System.nanoTime();
      try {
        for (int id = 1; id <= rows; id++) {
          Object[] values = wideRow(id, columns, valueLength);
          batch.add(values, values);
        }
        batch.flushOrFail(
            new IBatchRowListener() {
              @Override
              public void rowWritten(Object[] outputRow) {
                written[0]++;
              }

              @Override
              public void rowWritten(Object[] outputRow, int updateCount) {
                written[0]++;
              }

              @Override
              public void rowRejected(Object[] outputRow, String message, boolean attempted) {
                throw new AssertionError("row rejected: " + message);
              }
            });
      } finally {
        batch.close();
      }
      long millis = (System.nanoTime() - start) / 1_000_000;
      assertEquals(rows, written[0], "every row written");

      int read = 0;
      try (Statement statement = connection.createStatement();
          ResultSet resultSet = statement.executeQuery("SELECT * FROM " + table + " ORDER BY ID")) {
        while (resultSet.next()) {
          read++;
          Object[] expected = wideRow(read, columns, valueLength);
          assertEquals(read, resultSet.getInt(1), "ID");
          for (int c = 1; c <= columns; c++) {
            assertEquals(
                expected[c], resultSet.getString(c + 1), "row " + read + " " + names.get(c));
          }
        }
      }
      connection.commit();
      assertEquals(rows, read, "rows in the table");
      return String.format(
          Locale.ROOT,
          "wide INSERT: %d columns of %s, %d rows/statement asked, %d used, %d rows in %d ms,"
              + " statement %d chars, %d value bytes%s",
          columns + 1,
          columnType,
          rowsPerStatement,
          n,
          rows,
          millis,
          sql.length(),
          (long) n * columns * valueLength,
          plan.getNote() == null ? "" : " - " + plan.getNote());
    } finally {
      try {
        connection.rollback();
      } catch (SQLException e) {
        // nothing pending
      }
      dropQuietly(connection, table);
    }
  }

  /** Row {@code id} of the wide table: the key and a value of {@code length} per column. */
  private static Object[] wideRow(int id, int columns, int length) {
    Object[] values = new Object[columns + 1];
    values[0] = id;
    for (int c = 1; c <= columns; c++) {
      String seed = id + "-" + c + "-";
      StringBuilder value = new StringBuilder(length + seed.length());
      while (value.length() < length) {
        value.append(seed);
      }
      values[c] = value.substring(0, length);
    }
    return values;
  }

  /**
   * Times {@code rows} rows of every operation through a {@link MultiRowBatch}, one row per
   * statement against {@code rowsPerStatement}. Nothing is asserted but the end state.
   *
   * @return one line per operation and form, for the report
   */
  public static List<String> assertWrittenAndTime(
      Connection connection,
      DatabaseMeta databaseMeta,
      String table,
      int rows,
      int rowsPerStatement,
      int commitSize)
      throws Exception {
    return assertWrittenAndTime(
        connection, databaseMeta, table, rows, rowsPerStatement, commitSize, false);
  }

  /**
   * Like {@link #assertWrittenAndTime(Connection, DatabaseMeta, String, int, int, int)}, with the
   * order of the two passes chosen, so repeated runs can alternate it and neither pass always runs
   * cold.
   */
  public static List<String> assertWrittenAndTime(
      Connection connection,
      DatabaseMeta databaseMeta,
      String table,
      int rows,
      int rowsPerStatement,
      int commitSize,
      boolean multiRowFirst)
      throws Exception {
    List<String> report = new ArrayList<>();
    connection.setAutoCommit(false);
    DmlSyntax syntax = databaseMeta.getIDatabase().getDmlSyntax();
    List<UpsertForm> forms = new ArrayList<>();
    if (syntax != null) {
      syntax.upserts().forEach(upsert -> forms.add(upsert.form()));
    }
    int[] passes =
        multiRowFirst ? new int[] {rowsPerStatement, 1} : new int[] {1, rowsPerStatement};
    for (int n : passes) {
      dropQuietly(connection, table);
      execute(
          connection,
          "CREATE TABLE "
              + table
              + " (ID INTEGER NOT NULL, K2 INTEGER NOT NULL, LABEL VARCHAR(50) NOT NULL,"
              + " AMOUNT NUMERIC(10,2), PRIMARY KEY (ID, K2))");
      connection.commit();
      try {
        Context context = new Context(connection, databaseMeta, table, n);
        DmlSpec insert = DmlSpec.insert(table, context.columns("ID", "K2", "LABEL", "AMOUNT"));
        report.add(time(context, insert, null, rows, commitSize, 0, "INSERT"));
        DmlSpec update =
            DmlSpec.update(table, context.columns("ID", "K2"), context.columns("LABEL", "AMOUNT"));
        report.add(time(context, update, null, rows, commitSize, 0, "UPDATE"));
        for (UpsertForm form : forms) {
          DmlSpec upsert =
              DmlSpec.upsert(
                  table,
                  context.columns("ID", "K2"),
                  context.columns("LABEL", "AMOUNT"),
                  context.columns("LABEL", "AMOUNT"),
                  false);
          // Half the rows exist, half are new.
          report.add(time(context, upsert, form, rows, commitSize, rows / 2, "UPSERT " + form));
        }
        DmlSpec delete = DmlSpec.delete(table, context.columns("ID", "K2"));
        report.add(time(context, delete, null, rows, commitSize, 0, "DELETE"));
      } finally {
        dropQuietly(connection, table);
      }
    }
    return report;
  }

  private static String time(
      Context context,
      DmlSpec spec,
      UpsertForm form,
      int rows,
      int commitSize,
      int offset,
      String name)
      throws Exception {
    DmlPlan plan =
        DmlSupport.planStatements(
            context.databaseMeta,
            context.connection.getMetaData(),
            spec,
            null,
            context.table,
            new DmlSupport.Options(form, context.rowsPerStatement, false));
    assertTrue(plan.isSupported(), plan.getUnsupportedReason());
    DmlStatements statements =
        new DmlStatements(
            context.databaseMeta,
            plan,
            spec,
            context.connection,
            (statement, parameterIndex, sourceIndex, value) -> {
              try {
                if (value instanceof BigDecimal decimal) {
                  statement.setBigDecimal(parameterIndex, decimal);
                } else {
                  statement.setObject(parameterIndex, value);
                }
              } catch (SQLException e) {
                throw new HopDatabaseException(e);
              }
            });
    BatchFailureContract contract = context.dialect.getBatchFailureContract();
    MultiRowBatch batch =
        new MultiRowBatch(
            context.connection,
            statements,
            contract == null ? BatchFailureContract.UNKNOWN : contract,
            true);
    int[] written = {0};
    IBatchRowListener listener =
        new IBatchRowListener() {
          @Override
          public void rowWritten(Object[] outputRow) {
            written[0]++;
          }

          @Override
          public void rowRejected(Object[] outputRow, String message, boolean attempted) {
            throw new AssertionError("row rejected: " + message);
          }
        };
    long start = System.nanoTime();
    for (int i = 0; i < rows; i++) {
      int id = i + 1 + offset;
      Object[] values = {id, 1, "label" + id + name.length(), new BigDecimal(id).movePointLeft(2)};
      Object[] bindRow = new Object[spec.getSourceColumns().size()];
      for (int c = 0; c < bindRow.length; c++) {
        bindRow[c] =
            values[
                COLUMNS.indexOf(spec.getSourceColumns().get(c).column().toUpperCase(Locale.ROOT))];
      }
      batch.add(bindRow, values);
      if (batch.size() >= commitSize) {
        batch.flush(listener);
      }
    }
    batch.flush(listener);
    long millis = (System.nanoTime() - start) / 1_000_000;
    batch.close();
    assertEquals(rows, written[0]);
    return String.format(
        Locale.ROOT,
        "%-20s %6d rows, %4d rows/statement: %6d ms, %8.0f rows/s, %d statements",
        name,
        rows,
        plan.getRowsPerStatement(),
        millis,
        rows * 1000.0 / Math.max(1, millis),
        batch.getStatements());
  }

  private static void replace(List<Row> rows, Row row) {
    rows.removeIf(r -> r.id() == row.id() && r.k2() == row.k2());
    rows.add(row);
    rows.sort(
        (a, b) ->
            a.id() != b.id() ? Integer.compare(a.id(), b.id()) : Integer.compare(a.k2(), b.k2()));
  }

  private static String key(Row row) {
    return row.id() + "/" + row.k2();
  }

  private static Row row(int id, int k2, String label, String amount) {
    return new Row(id, k2, label, amount == null ? null : new BigDecimal(amount));
  }

  private static List<Row> readTable(Context context) throws SQLException {
    List<Row> rows = new ArrayList<>();
    try (Statement statement = context.connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT ID, K2, LABEL, AMOUNT FROM " + context.table + " ORDER BY ID, K2")) {
      while (resultSet.next()) {
        BigDecimal amount = resultSet.getBigDecimal(4);
        rows.add(
            new Row(
                resultSet.getInt(1),
                resultSet.getInt(2),
                resultSet.getString(3),
                amount == null ? null : amount.setScale(2)));
      }
    }
    context.connection.commit();
    return rows;
  }

  private static void assertTable(Context context, List<Row> expected) throws SQLException {
    List<Row> sorted = new ArrayList<>(expected);
    sorted.sort(
        (a, b) ->
            a.id() != b.id() ? Integer.compare(a.id(), b.id()) : Integer.compare(a.k2(), b.k2()));
    assertEquals(sorted, readTable(context));
  }

  private static void execute(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static void dropQuietly(Connection connection, String table) {
    try {
      execute(connection, "DROP TABLE " + table);
      connection.commit();
    } catch (SQLException e) {
      try {
        connection.rollback();
      } catch (SQLException ignored) {
        // nothing to undo
      }
    }
  }

  /** Fails when the dialect declares nothing to run. */
  public static void assertDeclared(DatabaseMeta databaseMeta) {
    assertNotNull(databaseMeta.getIDatabase().getDmlSyntax(), "the dialect declares a DML syntax");
  }
}
