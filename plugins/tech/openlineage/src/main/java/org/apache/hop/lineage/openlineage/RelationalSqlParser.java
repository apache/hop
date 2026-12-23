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

package org.apache.hop.lineage.openlineage;

import io.openlineage.sql.ColumnLineage;
import io.openlineage.sql.ColumnMeta;
import io.openlineage.sql.DbTableMeta;
import io.openlineage.sql.OpenLineageSql;
import io.openlineage.sql.SqlMeta;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.SqlScriptParser;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.lineage.model.RelationalTable;

/**
 * Extracts the input and output tables of a SQL statement using the OpenLineage SQL parser ({@code
 * openlineage-sql-java}: a Rust core reached over JNI). Used to recover the source tables of a
 * Table Input {@code SELECT} — which the Hop engine cannot know without parsing — into the neutral
 * {@link RelationalTable} identity the mapper turns into OpenLineage datasets.
 *
 * <p>Strictly best-effort: a disabled parser, a blank statement, an unavailable native library, a
 * statement the parser rejects, or any native error all yield {@link Tables#EMPTY} and never throw.
 * A read whose SQL cannot be parsed therefore produces no relational input lineage rather than
 * failing delivery.
 */
final class RelationalSqlParser {

  private final boolean enabled;
  private final ILogChannel log;

  private RelationalSqlParser(boolean enabled, ILogChannel log) {
    this.enabled = enabled;
    this.log = log;
  }

  /** Creates a parser; when {@code enabled} is false every {@link #parse} returns empty. */
  static RelationalSqlParser create(boolean enabled, ILogChannel log) {
    return new RelationalSqlParser(enabled, log);
  }

  /**
   * The tables a statement reads ({@code inputs}) and writes ({@code outputs}), plus
   * per-output-field {@code columnLineage} when the parser resolved it (e.g. {@code INSERT …
   * SELECT}).
   */
  record Tables(
      List<RelationalTable> inputs, List<RelationalTable> outputs, List<ColumnEdge> columnLineage) {
    static final Tables EMPTY = new Tables(List.of(), List.of(), List.of());

    boolean isEmpty() {
      return inputs.isEmpty() && outputs.isEmpty();
    }
  }

  /** One output field and the input table columns it derives from. */
  record ColumnEdge(String outputField, List<FieldRef> inputs) {}

  /** A reference to a column of a specific relational table. */
  record FieldRef(RelationalTable table, String field) {}

  /**
   * Parses {@code sql} for the given database {@code dialect} (e.g. {@code postgres}, {@code
   * mysql}; may be null for the parser's default). Returns the referenced tables, or {@link
   * Tables#EMPTY} on any failure.
   *
   * <p>A script of several statements is parsed one statement at a time and the tables merged: the
   * parser gives nothing for a script with one statement it can't read, which would hide the tables
   * of all the others.
   */
  Tables parse(String sql, String dialect) {
    if (!enabled || Utils.isEmpty(sql)) {
      return Tables.EMPTY;
    }
    List<String> statements = statements(sql, dialect);
    if (statements.size() <= 1) {
      return parseStatement(sql, dialect);
    }
    Set<RelationalTable> inputs = new LinkedHashSet<>();
    Set<RelationalTable> outputs = new LinkedHashSet<>();
    List<ColumnEdge> columnLineage = new ArrayList<>();
    for (String statement : statements) {
      Tables tables = parseStatement(statement, dialect);
      inputs.addAll(tables.inputs());
      outputs.addAll(tables.outputs());
      columnLineage.addAll(tables.columnLineage());
    }
    return new Tables(List.copyOf(inputs), List.copyOf(outputs), columnLineage);
  }

  /** The statements of a script, split as Hop splits a script it runs. */
  private static List<String> statements(String sql, String dialect) {
    if (sql.indexOf(';') < 0) {
      return List.of(sql);
    }
    List<String> statements = new ArrayList<>();
    for (String statement : new SqlScriptParser("mysql".equals(dialect)).split(sql)) {
      if (!statement.isBlank()) {
        statements.add(statement);
      }
    }
    return statements;
  }

  private Tables parseStatement(String sql, String dialect) {
    Tables tables = parseOnce(sql, dialect);
    if (tables.isEmpty() && sql.indexOf('?') >= 0) {
      // A statement prepared with JDBC parameters (Database join, a Table input that takes its
      // parameters from a transform): the parser takes no ? for a value, but does take NULL.
      String bound = withoutParameters(sql, dialect);
      if (!bound.equals(sql)) {
        tables = parseOnce(bound, dialect);
      }
    }
    return tables;
  }

  /**
   * {@code sql} with each JDBC parameter replaced by {@code NULL}. What counts as a parameter is
   * what Hop counts when it runs the statement ({@link Database#replaceSqlParameters}): not a
   * {@code ?} in a literal, quoted identifier or comment, with the rules of the dialect: SQL
   * Server's {@code [identifiers]}, MySQL's backslash escapes, PostgreSQL's JSONB operators.
   */
  static String withoutParameters(String sql, String dialect) {
    return Database.replaceSqlParameters(sql, sqlSyntax(dialect), "NULL");
  }

  /** The rules {@link Database.SqlSyntax#of} gives the connection of each of these dialects. */
  static Database.SqlSyntax sqlSyntax(String dialect) {
    return switch (dialect == null ? "" : dialect) {
      case "mssql" -> new Database.SqlSyntax(true, false, false);
      case "mysql" -> new Database.SqlSyntax(false, true, false);
      case "postgres" -> new Database.SqlSyntax(false, false, true);
      default -> Database.SqlSyntax.DEFAULT;
    };
  }

  @SuppressWarnings("java:S2789") // defensive, the field and library may give null
  private Tables parseOnce(String sql, String dialect) {
    if (OpenLineageSql.loadError != null && OpenLineageSql.loadError.isPresent()) {
      logDebug(
          "OpenLineage SQL parser native library unavailable: " + OpenLineageSql.loadError.get());
      return Tables.EMPTY;
    }
    try {
      Optional<SqlMeta> parsed = OpenLineageSql.parse(List.of(sql), dialect);
      if (parsed.isEmpty()) {
        return Tables.EMPTY;
      }
      SqlMeta meta = parsed.get();
      if (meta.errors() != null && !meta.errors().isEmpty()) {
        logDebug("OpenLineage SQL parser reported errors: " + meta.errors());
      }
      return new Tables(
          toTables(meta.inTables()),
          toTables(meta.outTables()),
          toColumnEdges(meta.columnLineage(), sql));
    } catch (Throwable t) {
      // Native parse failures can surface as Errors (e.g. UnsatisfiedLinkError), not Exceptions.
      logDebug(
          "OpenLineage SQL parse failed; skipping relational input lineage: " + t.getMessage());
      return Tables.EMPTY;
    }
  }

  private static List<RelationalTable> toTables(List<DbTableMeta> tables) {
    if (tables == null || tables.isEmpty()) {
      return List.of();
    }
    List<RelationalTable> result = new ArrayList<>(tables.size());
    for (DbTableMeta table : tables) {
      if (table != null && !Utils.isEmpty(table.name())) {
        result.add(new RelationalTable(table.database(), table.schema(), table.name()));
      }
    }
    return result;
  }

  /**
   * Converts the parser's per-column lineage to neutral {@link ColumnEdge}s. Only source columns
   * whose origin table the parser resolved are kept (an unresolved origin cannot reference a
   * dataset); edges left with no resolvable source are dropped.
   *
   * <p>For an {@code INSERT INTO t (a, b) SELECT …} the parser names each output field after the
   * SELECT expression. {@link InsertSelectRenames} supplies the target column for that name, so a
   * write to a table with different column names is reported against the columns it actually wrote.
   */
  @SuppressWarnings("java:S2789") // defensive, the field and library may give null
  private static List<ColumnEdge> toColumnEdges(List<ColumnLineage> columnLineage, String sql) {
    if (columnLineage == null || columnLineage.isEmpty()) {
      return List.of();
    }
    Map<String, String> targets = InsertSelectRenames.of(sql);
    List<ColumnEdge> edges = new ArrayList<>(columnLineage.size());
    for (ColumnLineage cl : columnLineage) {
      ColumnMeta descendant = cl.descendant();
      if (descendant == null || Utils.isEmpty(descendant.name())) {
        continue;
      }
      List<FieldRef> refs = new ArrayList<>();
      for (ColumnMeta source : cl.lineage()) {
        if (source == null || source.origin() == null || source.origin().isEmpty()) {
          continue;
        }
        if (Utils.isEmpty(source.name())) {
          continue;
        }
        DbTableMeta origin = source.origin().get();
        refs.add(
            new FieldRef(
                new RelationalTable(origin.database(), origin.schema(), origin.name()),
                source.name()));
      }
      if (!refs.isEmpty()) {
        String outputField = targets.getOrDefault(descendant.name(), descendant.name());
        edges.add(new ColumnEdge(outputField, refs));
      }
    }
    return edges;
  }

  private void logDebug(String message) {
    if (log != null && log.isDebug()) {
      log.logDebug(message);
    }
  }
}
