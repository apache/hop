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

package org.apache.hop.core.database.dml;

import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;

/**
 * Writes the upsert statement of one row in the {@link UpsertForm} a dialect declares in its {@link
 * DmlSyntax}, and INSERT, UPDATE, DELETE and UPSERT statements that carry several rows in the
 * multi-row forms it declares. The standard MERGE, for example:
 *
 * <pre>
 * MERGE INTO target t
 * USING (VALUES (?, ?, ?)) AS s (id, name, amount)
 * ON (t.id = s.id)
 * WHEN MATCHED [AND (changed)] THEN UPDATE SET name = s.name, amount = s.amount
 * WHEN NOT MATCHED THEN INSERT (id, name, amount) VALUES (s.id, s.name, s.amount)
 * </pre>
 *
 * <p>One row of an INSERT, UPDATE or DELETE is written as plain SQL that every database runs:
 *
 * <pre>
 * INSERT INTO target (a, b) VALUES (?, ?)
 * UPDATE target SET b = ? WHERE a = ?
 * DELETE FROM target WHERE a = ?
 * </pre>
 *
 * <p>Several rows per statement use the declared {@link DmlSyntax.InsertForm}, {@link
 * DmlSyntax.UpdateForm}, {@link DmlSyntax.DeleteForm} or a multi-row {@link DmlSyntax.Upsert}.
 *
 * <p>The MERGE reads its rows from a derived table aliased {@code s}, written as the {@link
 * DmlSyntax.RowSource} says, and matches them to the target aliased {@code t}. Columns in a SET
 * list are not qualified, because PostgreSQL refuses a qualified target column there and every
 * other dialect accepts the plain name; MySQL's {@code JOIN ... SET} is the exception, it needs
 * {@code t.}. Key columns are never updated: Oracle refuses to update a column of a MERGE's ON
 * clause.
 */
public final class DmlStatementBuilder {

  /**
   * The column of the source of an UPDATE that numbers its rows 1, 2, ..., and that the statement
   * returns for every row that changed a record, see {@link DmlSpec#withRowNumbersReturned()}.
   */
  public static final String ROW_NUMBER_COLUMN = "hop_row_number";

  /** The alias of the inserted row in {@code INSERT ... AS new ON DUPLICATE KEY UPDATE}. */
  static final String ROW_ALIAS = "new";

  private DmlStatementBuilder() {}

  /**
   * Builds the upsert statement of a plan.
   *
   * @param databaseMeta the connection, for quoting
   * @param plan the chosen form, which must be supported
   * @param spec what the statement does
   */
  public static DmlStatement upsert(DatabaseMeta databaseMeta, DmlPlan plan, DmlSpec spec)
      throws HopDatabaseException {
    if (!plan.isSupported()) {
      throw new HopDatabaseException(plan.getUnsupportedReason());
    }
    return upsert(databaseMeta, plan.getSyntax(), plan.getUpsert(), spec);
  }

  /**
   * Builds an upsert statement.
   *
   * @param databaseMeta the connection, for quoting
   * @param syntax the dialect's declaration, for the row source and the parameter casts
   * @param upsert the upsert form
   * @param spec what the statement does
   * @throws HopDatabaseException when the form can't write the spec
   */
  public static DmlStatement upsert(
      DatabaseMeta databaseMeta, DmlSyntax syntax, DmlSyntax.Upsert upsert, DmlSpec spec)
      throws HopDatabaseException {
    if (syntax == null || upsert == null) {
      throw new HopDatabaseException("An upsert needs a DML syntax and an upsert form");
    }
    return new Writer(databaseMeta, syntax, spec, 1).upsert(upsert);
  }

  /**
   * Builds the INSERT of a plan for a number of rows.
   *
   * @param databaseMeta the connection, for quoting
   * @param plan the chosen forms, which must be supported
   * @param spec what the statement does: an INSERT
   * @param rows the rows the statement carries; 1 writes the one-row INSERT
   */
  public static DmlStatement insert(DatabaseMeta databaseMeta, DmlPlan plan, DmlSpec spec, int rows)
      throws HopDatabaseException {
    if (!plan.isSupported()) {
      throw new HopDatabaseException(plan.getUnsupportedReason());
    }
    return insert(databaseMeta, plan.getSyntax(), spec, rows);
  }

  /**
   * Builds an INSERT of one row, or of several rows in the declared {@link DmlSyntax.InsertForm}.
   *
   * @param databaseMeta the connection, for quoting
   * @param syntax the dialect's declaration; may be null for one row
   * @param spec what the statement does: an INSERT
   * @param rows the rows the statement carries; 1 writes the one-row INSERT
   * @throws HopDatabaseException when the syntax has no INSERT of several rows
   */
  public static DmlStatement insert(
      DatabaseMeta databaseMeta, DmlSyntax syntax, DmlSpec spec, int rows)
      throws HopDatabaseException {
    if (spec.getOperation() != DmlOperation.INSERT) {
      throw new HopDatabaseException("Not an INSERT: " + spec);
    }
    return build(databaseMeta, syntax, null, spec, rows);
  }

  /**
   * Builds the statement of a plan for a number of rows.
   *
   * @param databaseMeta the connection, for quoting
   * @param plan the chosen forms, which must be supported
   * @param spec what the statement does
   * @param rows the rows the statement carries; 1 writes the one-row form
   */
  public static DmlStatement build(DatabaseMeta databaseMeta, DmlPlan plan, DmlSpec spec, int rows)
      throws HopDatabaseException {
    if (!plan.isSupported()) {
      throw new HopDatabaseException(plan.getUnsupportedReason());
    }
    return build(databaseMeta, plan.getSyntax(), plan.getUpsert(), spec, rows);
  }

  /**
   * Builds a statement.
   *
   * @param databaseMeta the connection, for quoting
   * @param syntax the dialect's declaration; may be null for one row of INSERT, UPDATE or DELETE
   * @param upsert the upsert form, needed for an UPSERT and ignored otherwise
   * @param spec what the statement does
   * @param rows the rows the statement carries; 1 writes the one-row form
   * @throws HopDatabaseException when the syntax has no form for this statement
   */
  public static DmlStatement build(
      DatabaseMeta databaseMeta, DmlSyntax syntax, DmlSyntax.Upsert upsert, DmlSpec spec, int rows)
      throws HopDatabaseException {
    if (rows < 1) {
      throw new HopDatabaseException("A statement carries at least one row, not " + rows);
    }
    if (spec.getOperation() == DmlOperation.UPSERT && (syntax == null || upsert == null)) {
      throw new HopDatabaseException("An upsert needs a DML syntax and an upsert form");
    }
    Writer writer = new Writer(databaseMeta, syntax, spec, rows);
    return switch (spec.getOperation()) {
      case INSERT -> writer.insert();
      case UPDATE -> writer.update();
      case DELETE -> writer.delete();
      case UPSERT -> writer.upsert(upsert);
    };
  }

  /** Writes the statements of one spec for one number of rows. */
  private static final class Writer {
    private final DatabaseMeta databaseMeta;
    private final DmlSyntax syntax;
    private final DmlSpec spec;
    private final int rows;
    private final String table;

    Writer(DatabaseMeta databaseMeta, DmlSyntax syntax, DmlSpec spec, int rows) {
      this.databaseMeta = databaseMeta;
      this.syntax = syntax;
      this.spec = spec;
      this.rows = rows;
      this.table = spec.getQuotedTable();
    }

    // ---------------------------------------------------------------------------------- INSERT

    DmlStatement insert() throws HopDatabaseException {
      List<DmlColumn> columns = spec.getSourceColumns();
      String head = "INSERT INTO " + table + " (" + names(columns) + ") ";
      if (rows == 1) {
        return statement(head + "VALUES " + plainRow(columns), columns);
      }
      DmlSyntax.InsertForm form = syntax == null ? null : syntax.insertForm();
      if (form == null) {
        throw noForm("INSERT");
      }
      StringBuilder sql = new StringBuilder(head).append("VALUES ");
      for (int r = 0; r < rows; r++) {
        sql.append(r == 0 ? "" : ", ").append(plainRow(columns));
      }
      return statement(sql.toString(), columns);
    }

    // ---------------------------------------------------------------------------------- UPDATE

    DmlStatement update() throws HopDatabaseException {
      List<DmlColumn> keys = spec.getKeys();
      List<DmlColumn> set = spec.getSetColumns();
      // The plain UPDATE of one row has no source row to compare with: an update of changed rows
      // only takes the form of several rows for one row too.
      if (rows == 1 && !spec.isUpdateOnlyChanged()) {
        StringBuilder sql = new StringBuilder("UPDATE ").append(table).append(" SET ");
        for (int i = 0; i < set.size(); i++) {
          sql.append(i == 0 ? "" : ", ").append(quote(set.get(i))).append(" = ?");
        }
        sql.append(" WHERE ").append(plainKeyMatch(keys));
        return statement(sql.toString(), concat(set, keys));
      }
      DmlSyntax.UpdateForm form = syntax == null ? null : syntax.updateForm();
      if (form == null) {
        throw noForm("UPDATE");
      }
      List<DmlColumn> columns = concat(keys, set);
      // A statement of several rows on a key that is not unique says which of its rows changed a
      // record by returning their numbers; one row has its update count.
      boolean returning = spec.isReturningRowNumbers() && rows > 1;
      if (returning
          && (form != DmlSyntax.UpdateForm.FROM_SOURCE || !syntax.updateReturnsSource())) {
        throw new HopDatabaseException(
            "The database declares no UPDATE of several rows that returns its rows");
      }
      String source = source(columns, returning);
      // With an update of changed rows only, a matched row whose set columns all hold the new
      // values is left alone, so the update count counts the rows that changed.
      String changed = spec.isUpdateOnlyChanged() ? changedCondition(set, "s") : null;
      StringBuilder sql = new StringBuilder();
      switch (form) {
        case FROM_SOURCE -> {
          sql.append("UPDATE ").append(table).append(" AS t SET ").append(setFrom(set, "", "s"));
          sql.append(" FROM ").append(source).append(" WHERE ").append(keyMatch(keys));
          if (changed != null) {
            sql.append(" AND ").append(changed);
          }
          if (returning) {
            sql.append(" RETURNING s.").append(ROW_NUMBER_COLUMN);
          }
        }
        case FROM_JOIN -> {
          sql.append("UPDATE t SET ").append(setFrom(set, "", "s"));
          sql.append(" FROM ").append(table).append(" AS t INNER JOIN ").append(source);
          sql.append(" ON ").append(keyMatch(keys));
          if (changed != null) {
            sql.append(" WHERE ").append(changed);
          }
        }
        case JOIN_SET -> {
          sql.append("UPDATE ").append(table).append(" AS t INNER JOIN ").append(source);
          sql.append(" ON ").append(keyMatch(keys));
          sql.append(" SET ").append(setFrom(set, "t.", "s"));
          if (changed != null) {
            sql.append(" WHERE ").append(changed);
          }
        }
        case MERGE -> {
          DmlSyntax.Upsert merge = syntax.upsert(UpsertForm.MERGE);
          boolean updateWhere =
              merge != null && merge.changedCondition() == DmlSyntax.ChangedCondition.UPDATE_WHERE;
          sql.append(mergeHead(source, keys)).append(" WHEN MATCHED");
          if (changed != null && !updateWhere) {
            sql.append(" AND ").append(changed);
          }
          sql.append(" THEN UPDATE SET ").append(setFrom(set, "", "s"));
          if (changed != null && updateWhere) {
            sql.append(" WHERE ").append(changed);
          }
          sql.append(mergeTerminator());
        }
      }
      return statement(sql.toString(), columns);
    }

    // ---------------------------------------------------------------------------------- DELETE

    DmlStatement delete() throws HopDatabaseException {
      List<DmlColumn> keys = spec.getKeys();
      if (rows == 1) {
        return statement("DELETE FROM " + table + " WHERE " + plainKeyMatch(keys), keys);
      }
      DmlSyntax.DeleteForm form = syntax == null ? null : syntax.deleteForm();
      if (form == null) {
        throw noForm("DELETE");
      }
      StringBuilder sql = new StringBuilder();
      if (keys.size() == 1) {
        // One key column: an IN list, on every database.
        sql.append("DELETE FROM ").append(table).append(" WHERE ").append(quote(keys.get(0)));
        sql.append(" IN (");
        for (int r = 0; r < rows; r++) {
          sql.append(r == 0 ? "?" : ", ?");
        }
        sql.append(')');
        return statement(sql.toString(), keys);
      }
      switch (form) {
        case OR_OF_ANDS -> {
          sql.append("DELETE FROM ").append(table).append(" WHERE ");
          for (int r = 0; r < rows; r++) {
            sql.append(r == 0 ? "(" : " OR (").append(plainKeyMatch(keys)).append(')');
          }
        }
        case ROW_VALUE_IN -> {
          sql.append("DELETE FROM ").append(table).append(" WHERE (").append(names(keys));
          sql.append(") IN (");
          for (int r = 0; r < rows; r++) {
            sql.append(r == 0 ? "" : ", ").append(uncastRow(keys));
          }
          sql.append(')');
        }
        case USING_SOURCE -> {
          sql.append("DELETE FROM ").append(table).append(" AS t USING ").append(source(keys));
          sql.append(" WHERE ").append(keyMatch(keys));
        }
        case JOIN -> {
          sql.append("DELETE t FROM ").append(table).append(" AS t INNER JOIN ");
          sql.append(source(keys)).append(" ON ").append(keyMatch(keys));
        }
        case MERGE -> {
          sql.append(mergeHead(source(keys), keys)).append(" WHEN MATCHED THEN DELETE");
          sql.append(mergeTerminator());
        }
      }
      return statement(sql.toString(), keys);
    }

    // ---------------------------------------------------------------------------------- UPSERT

    DmlStatement upsert(DmlSyntax.Upsert upsert) throws HopDatabaseException {
      if (rows > 1 && !upsert.multiRow()) {
        throw new HopDatabaseException(
            "The " + upsert.form() + " upsert of this database is declared for one row only");
      }
      return switch (upsert.form()) {
        case MERGE -> merge(upsert);
        case ON_CONFLICT -> onConflict();
        case ON_DUPLICATE_KEY -> onDuplicateKey(upsert.rowAlias());
      };
    }

    private DmlStatement merge(DmlSyntax.Upsert upsert) throws HopDatabaseException {
      List<DmlColumn> keys = spec.getKeys();
      List<DmlColumn> source = spec.getSourceColumns();
      List<DmlColumn> set = spec.getSetColumns();
      StringBuilder sql = new StringBuilder(mergeHead(source(source), keys));
      if (!set.isEmpty()) {
        boolean updateWhere = upsert.changedCondition() == DmlSyntax.ChangedCondition.UPDATE_WHERE;
        String changed = spec.isUpdateOnlyChanged() ? changedCondition(set, "s") : null;
        sql.append(" WHEN MATCHED");
        if (changed != null && !updateWhere) {
          sql.append(" AND ").append(changed);
        }
        sql.append(" THEN UPDATE SET ").append(setFrom(set, "", "s"));
        if (changed != null && updateWhere) {
          sql.append(" WHERE ").append(changed);
        }
      }
      List<DmlColumn> insert = spec.getInsertColumns();
      sql.append(" WHEN NOT MATCHED THEN INSERT (").append(names(insert)).append(") VALUES (");
      for (int i = 0; i < insert.size(); i++) {
        sql.append(i == 0 ? "" : ", ").append("s.").append(quote(insert.get(i)));
      }
      sql.append(')').append(upsert.terminator());
      return statement(sql.toString(), source);
    }

    private DmlStatement onConflict() throws HopDatabaseException {
      checkNoUpdateOnlyColumns(UpsertForm.ON_CONFLICT);
      List<DmlColumn> insert = spec.getInsertColumns();
      List<DmlColumn> set = spec.getSetColumns();
      String changed =
          spec.isUpdateOnlyChanged() && !set.isEmpty() ? changedCondition(set, "EXCLUDED") : null;
      StringBuilder sql = new StringBuilder("INSERT INTO ").append(table);
      // The alias is only needed to compare with the existing row.
      sql.append(changed != null ? " AS t (" : " (").append(names(insert)).append(") VALUES ");
      sql.append(plainRows(insert));
      sql.append(" ON CONFLICT (").append(names(spec.getKeys())).append(") DO ");
      if (set.isEmpty()) {
        sql.append("NOTHING");
      } else {
        sql.append("UPDATE SET ").append(setFrom(set, "", "EXCLUDED"));
        if (changed != null) {
          sql.append(" WHERE ").append(changed);
        }
      }
      return statement(sql.toString(), insert);
    }

    /**
     * {@code INSERT ... ON DUPLICATE KEY UPDATE c = VALUES(c)}, or with a row alias {@code INSERT
     * ... VALUES (...) AS new ON DUPLICATE KEY UPDATE c = new.c}.
     */
    private DmlStatement onDuplicateKey(boolean rowAlias) throws HopDatabaseException {
      checkNoUpdateOnlyColumns(UpsertForm.ON_DUPLICATE_KEY);
      List<DmlColumn> insert = spec.getInsertColumns();
      List<DmlColumn> set = spec.getSetColumns();
      StringBuilder sql = new StringBuilder("INSERT INTO ").append(table);
      sql.append(" (").append(names(insert)).append(") VALUES ").append(plainRows(insert));
      if (rowAlias) {
        sql.append(" AS ").append(ROW_ALIAS);
      }
      sql.append(" ON DUPLICATE KEY UPDATE ");
      if (set.isEmpty()) {
        // Insert-only: an assignment that changes nothing. INSERT IGNORE would also swallow every
        // other error of the row. With a row alias a bare column name is ambiguous ("Column 'ID'
        // in field list is ambiguous"): take the inserted row's key, which is the existing row's.
        String key = quote(spec.getKeys().get(0));
        sql.append(key).append(" = ").append(rowAlias ? ROW_ALIAS + "." + key : key);
      } else {
        // A row whose values don't change is not written: MySQL skips it on its own, which is what
        // "update only changed" asks for.
        for (int i = 0; i < set.size(); i++) {
          String c = quote(set.get(i));
          sql.append(i == 0 ? "" : ", ").append(c).append(" = ");
          if (rowAlias) {
            sql.append(ROW_ALIAS).append('.').append(c);
          } else {
            sql.append("VALUES(").append(c).append(')');
          }
        }
      }
      return statement(sql.toString(), insert);
    }

    private void checkNoUpdateOnlyColumns(UpsertForm form) throws HopDatabaseException {
      List<DmlColumn> updateOnly = spec.getUpdateOnlyColumns();
      if (!updateOnly.isEmpty()) {
        throw new HopDatabaseException(
            "An upsert with "
                + form
                + " can't update column "
                + updateOnly.get(0).column()
                + ", which it doesn't insert");
      }
    }

    // ------------------------------------------------------------------------------- fragments

    /** {@code MERGE INTO target t USING source ON (t.k = s.k AND ...)} */
    private String mergeHead(String source, List<DmlColumn> keys) {
      return "MERGE INTO " + table + " t USING " + source + " ON (" + keyMatch(keys) + ")";
    }

    private String mergeTerminator() {
      DmlSyntax.Upsert merge = syntax.upsert(UpsertForm.MERGE);
      return merge == null ? "" : merge.terminator();
    }

    /**
     * The rows of the statement as a derived table aliased {@code s}, with casts when the syntax
     * asks for them.
     */
    private String source(List<DmlColumn> columns) throws HopDatabaseException {
      return source(columns, false);
    }

    /**
     * @param numbered true to start every row with its number, 1 to the rows of the statement, in
     *     the column {@link #ROW_NUMBER_COLUMN}: only with a {@code VALUES} source
     */
    private String source(List<DmlColumn> columns, boolean numbered) throws HopDatabaseException {
      StringBuilder source = new StringBuilder("(");
      if (numbered) {
        if (syntax.rowSource() != DmlSyntax.RowSource.VALUES) {
          throw new HopDatabaseException("Only a VALUES source numbers its rows");
        }
        for (DmlColumn column : columns) {
          if (ROW_NUMBER_COLUMN.equalsIgnoreCase(column.column())) {
            throw new HopDatabaseException(
                "The column " + column.column() + " has the name of the source's row numbers");
          }
        }
      }
      if (syntax.rowSource() == DmlSyntax.RowSource.VALUES) {
        source.append("VALUES ");
        for (int r = 0; r < rows; r++) {
          source.append(r == 0 ? "(" : ", (");
          if (numbered) {
            source.append(r + 1).append(", ");
          }
          for (int i = 0; i < columns.size(); i++) {
            source.append(i == 0 ? "" : ", ").append(parameter(columns.get(i)));
          }
          source.append(')');
        }
        source.append(") AS s (");
        if (numbered) {
          source.append(ROW_NUMBER_COLUMN).append(", ");
        }
        source.append(names(columns)).append(')');
        return source.toString();
      }
      for (int r = 0; r < rows; r++) {
        source.append(r == 0 ? "" : " UNION ALL ").append(selectRow(columns, r == 0));
      }
      return source.append(") s").toString();
    }

    /** {@code SELECT ?, ? [FROM dual]}, with column aliases when asked for. */
    private String selectRow(List<DmlColumn> columns, boolean aliases) throws HopDatabaseException {
      StringBuilder select = new StringBuilder("SELECT ");
      for (int i = 0; i < columns.size(); i++) {
        DmlColumn column = columns.get(i);
        select.append(i == 0 ? "" : ", ").append(parameter(column));
        if (aliases) {
          select.append(" AS ").append(quote(column));
        }
      }
      if (syntax.rowSource() == DmlSyntax.RowSource.SELECT_FROM_DUAL) {
        select.append(" FROM dual");
      } else if (syntax.rowSource() == DmlSyntax.RowSource.SELECT_FROM_SYSDUMMY1) {
        select.append(" FROM SYSIBM.SYSDUMMY1");
      }
      return select.toString();
    }

    /** {@code (?, ?, ?)}: a row of an IN list, whose types come from the compared columns. */
    private static String uncastRow(List<DmlColumn> columns) {
      StringBuilder row = new StringBuilder("(");
      for (int i = 0; i < columns.size(); i++) {
        row.append(i == 0 ? "?" : ", ?");
      }
      return row.append(')').toString();
    }

    /** {@code (?, ?), (?, ?)}: the rows of the statement as a plain VALUES list. */
    private String plainRows(List<DmlColumn> columns) throws HopDatabaseException {
      StringBuilder list = new StringBuilder();
      for (int r = 0; r < rows; r++) {
        list.append(r == 0 ? "" : ", ").append(plainRow(columns));
      }
      return list.toString();
    }

    /**
     * {@code (?, ?, ?)}: a row of an INSERT, whose types come from the target. Cast only in a
     * {@code VALUES} list of several rows when the syntax asks for it ({@link
     * DmlSyntax#castValuesLists()}), to the type the dialect gives for such a list ({@link
     * org.apache.hop.core.database.IDatabase#getDmlValuesListCastType}).
     */
    private String plainRow(List<DmlColumn> columns) throws HopDatabaseException {
      boolean cast =
          rows > 1 && syntax != null && syntax.castParameters() && syntax.castValuesLists();
      StringBuilder row = new StringBuilder("(");
      for (int i = 0; i < columns.size(); i++) {
        row.append(i == 0 ? "" : ", ");
        if (cast) {
          String type =
              databaseMeta.getIDatabase().getDmlValuesListCastType(castType(columns.get(i)));
          row.append("CAST(? AS ").append(type).append(')');
        } else {
          row.append('?');
        }
      }
      return row.append(')').toString();
    }

    /**
     * A parameter of a derived table, cast when the syntax asks for it, or otherwise when the way
     * it is bound needs it ({@link DmlColumn#boundCastType()}).
     */
    private String parameter(DmlColumn column) throws HopDatabaseException {
      if (syntax == null || !syntax.castParameters()) {
        return column.boundCastType() == null ? "?" : "CAST(? AS " + column.boundCastType() + ")";
      }
      String collation = column.castCollation();
      return collation == null
          ? "CAST(? AS " + castType(column) + ")"
          : "CAST(? COLLATE " + collation + " AS " + castType(column) + ")";
    }

    private static String castType(DmlColumn column) throws HopDatabaseException {
      if (column.nativeType() == null || column.nativeType().isBlank()) {
        throw new HopDatabaseException(
            "The type of column " + column.column() + " is needed to cast its parameter");
      }
      return column.nativeType();
    }

    /** {@code a = ? AND b = ?} */
    private String plainKeyMatch(List<DmlColumn> keys) {
      StringBuilder match = new StringBuilder();
      for (int i = 0; i < keys.size(); i++) {
        match.append(i == 0 ? "" : " AND ").append(quote(keys.get(i))).append(" = ?");
      }
      return match.toString();
    }

    /** {@code t.a = s.a AND t.b = s.b} */
    private String keyMatch(List<DmlColumn> keys) {
      StringBuilder match = new StringBuilder();
      for (int i = 0; i < keys.size(); i++) {
        String c = quote(keys.get(i));
        match.append(i == 0 ? "" : " AND ").append("t.").append(c).append(" = s.").append(c);
      }
      return match.toString();
    }

    /** {@code a = s.a, b = s.b}, with the target columns prefixed as given. */
    private String setFrom(List<DmlColumn> set, String targetPrefix, String sourceAlias) {
      StringBuilder assignments = new StringBuilder();
      for (int i = 0; i < set.size(); i++) {
        String c = quote(set.get(i));
        assignments.append(i == 0 ? "" : ", ").append(targetPrefix).append(c);
        assignments.append(" = ").append(sourceAlias).append('.').append(c);
      }
      return assignments.toString();
    }

    /**
     * Null-safe standard SQL, comparing the target {@code t} with the source: changed when the
     * values differ or exactly one of them is NULL.
     *
     * @return the condition, or null when a column can't be compared ({@link
     *     DmlColumn#comparable()}): whether the row changed can't be told then, so every matched
     *     row is updated
     */
    private String changedCondition(List<DmlColumn> set, String source) {
      if (!spec.getUncomparableSetColumns().isEmpty()) {
        return null;
      }
      StringBuilder condition = new StringBuilder("(");
      for (int i = 0; i < set.size(); i++) {
        String c = quote(set.get(i));
        String t = "t." + c;
        String s = source + "." + c;
        condition.append(i == 0 ? "" : " OR ");
        condition.append('(').append(t).append(" <> ").append(s);
        condition.append(" OR (").append(t).append(" IS NULL AND ").append(s);
        condition.append(" IS NOT NULL) OR (").append(t).append(" IS NOT NULL AND ").append(s);
        condition.append(" IS NULL))");
      }
      return condition.append(')').toString();
    }

    private String names(List<DmlColumn> columns) {
      StringBuilder names = new StringBuilder();
      for (int i = 0; i < columns.size(); i++) {
        names.append(i == 0 ? "" : ", ").append(quote(columns.get(i)));
      }
      return names.toString();
    }

    private String quote(DmlColumn column) {
      return databaseMeta.quoteField(column.column());
    }

    private static List<DmlColumn> concat(List<DmlColumn> first, List<DmlColumn> second) {
      return Stream.concat(first.stream(), second.stream()).toList();
    }

    private HopDatabaseException noForm(String statement) {
      return new HopDatabaseException(
          "This database declares no form for a " + statement + " of several rows");
    }

    private DmlStatement statement(String sql, List<DmlColumn> rowColumns) {
      int[] layout = new int[rowColumns.size()];
      for (int i = 0; i < layout.length; i++) {
        layout[i] = spec.sourceIndex(rowColumns.get(i));
      }
      return new DmlStatement(sql, rows, rowColumns, layout);
    }
  }
}
