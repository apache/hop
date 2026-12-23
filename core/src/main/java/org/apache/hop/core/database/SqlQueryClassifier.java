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

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import org.apache.hop.core.Result;
import org.apache.hop.core.util.Utils;

/**
 * Decide whether a SQL statement returns a result set (run with {@code executeQuery}) or is DDL/DML
 * ({@code execute}).
 *
 * <p>{@code WITH} common table expressions are queries when the statement after the CTE list is
 * {@code SELECT} (or {@code VALUES} / {@code TABLE} / {@code SHOW} / {@code EXPLAIN}), and DML when
 * it is {@code INSERT}, {@code UPDATE}, {@code DELETE} or {@code MERGE}.
 */
public final class SqlQueryClassifier {
  private static final String CONST_REPLACE = "REPLACE";
  private static final String CONST_MERGE = "MERGE";
  private static final String CONST_ALTER = "ALTER";

  private static final Set<String> QUERY_STARTERS =
      Set.of("SELECT", "SHOW", "EXPLAIN", "DESCRIBE", "DESC", "VALUES", "TABLE");

  /**
   * Verbs which can change the layout of a table or a view. {@code TRUNCATE} is deliberately
   * absent: it removes rows, not columns.
   */
  private static final Set<String> SCHEMA_CHANGE_VERBS =
      Set.of("CREATE", CONST_ALTER, "DROP", "RENAME");

  /**
   * Keywords which are allowed between the verb and the object type, so that {@code CREATE OR
   * REPLACE VIEW}, {@code CREATE OR ALTER VIEW} and {@code DROP TABLE IF EXISTS} are recognised as
   * well as the plain forms. A modifier may carry a value ({@code ALGORITHM=MERGE}, {@code
   * DEFINER=`root`@`localhost`}). Treating a statement as a schema change when it is not only costs
   * a cache clear, so this list errs on the generous side.
   */
  private static final Set<String> SCHEMA_CHANGE_MODIFIERS =
      Set.of(
          "OR",
          CONST_REPLACE,
          CONST_ALTER,
          "TEMP",
          "TEMPORARY",
          "GLOBAL",
          "LOCAL",
          "UNLOGGED",
          "MATERIALIZED",
          "EXTERNAL",
          "VIRTUAL",
          "FOREIGN",
          "IF",
          "NOT",
          "EXISTS",
          // Oracle: CREATE OR REPLACE FORCE EDITIONABLE VIEW, CREATE PUBLIC SYNONYM
          "FORCE",
          "NOFORCE",
          "EDITIONABLE",
          "NONEDITIONABLE",
          "EDITIONING",
          "PUBLIC",
          // MySQL / MariaDB, as SHOW CREATE VIEW and mysqldump write it:
          // CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW
          "ALGORITHM",
          "UNDEFINED",
          CONST_MERGE,
          "TEMPTABLE",
          "DEFINER",
          "SQL",
          "SECURITY",
          "INVOKER",
          // PostgreSQL: CREATE RECURSIVE VIEW
          "RECURSIVE",
          // Snowflake: CREATE TRANSIENT TABLE, CREATE SECURE VIEW, CREATE DYNAMIC TABLE, ...
          "TRANSIENT",
          "SECURE",
          "DYNAMIC",
          "HYBRID",
          // Teradata: CREATE MULTISET TABLE, CREATE VOLATILE TABLE
          "MULTISET",
          "VOLATILE");

  /** Verbs of statements that insert, update or delete rows. */
  private static final Set<String> ROW_CHANGE_VERBS =
      Set.of("INSERT", "UPDATE", "DELETE", CONST_MERGE, "UPSERT", CONST_REPLACE);

  /** Object types whose layout is reflected in cached row metadata. */
  private static final Set<String> SCHEMA_CHANGE_OBJECTS = Set.of("TABLE", "VIEW", "SYNONYM");

  /**
   * First keywords of a complete statement. Leftover clauses after a semicolon ({@code WHERE},
   * {@code AND}, {@code ORDER}, …) are not in this set.
   */
  private static final Set<String> STATEMENT_STARTERS = statementStarters();

  private SqlQueryClassifier() {}

  /** Which counter of a {@link Result} the update count of a statement belongs to. */
  public enum AffectedRows {
    INSERTED,
    UPDATED,
    DELETED,
    NONE;

    /**
     * Adds an update count to the matching counter. Counts of zero or less are ignored.
     *
     * @param result the result to count in
     * @param count the update count of the statement
     */
    public void addTo(Result result, int count) {
      if (count <= 0) {
        return;
      }
      switch (this) {
        case INSERTED -> result.setNrLinesOutput(count);
        case UPDATED -> result.setNrLinesUpdated(count);
        case DELETED -> result.setNrLinesDeleted(count);
        default -> {
          // Not a statement whose rows are counted.
        }
      }
    }
  }

  /**
   * Which counter a statement's update count goes to: MERGE, UPSERT and REPLACE count as updated
   * rows. Databases that update or delete through another statement, like ClickHouse with ALTER
   * TABLE ... UPDATE / DELETE, are recognised through their dialect.
   *
   * @param sql the statement, comments removed
   * @param databaseMeta the connection the statement runs on
   * @return where its update count belongs, never null
   */
  public static AffectedRows affectedRows(String sql, DatabaseMeta databaseMeta) {
    String verb = statementVerb(sql);
    if (verb == null) {
      return AffectedRows.NONE;
    }
    return switch (verb) {
      case "INSERT" -> AffectedRows.INSERTED;
      case "UPDATE", "MERGE", "UPSERT", "REPLACE" -> AffectedRows.UPDATED;
      case "DELETE" -> AffectedRows.DELETED;
      default -> {
        String upperSql = sql.toUpperCase(Locale.ROOT);
        if (databaseMeta.isSupportsCustomUpdateStmt() && upperSql.contains("UPDATE")) {
          yield AffectedRows.UPDATED;
        } else if (databaseMeta.isSupportsCustomDeleteStmt() && upperSql.contains("DELETE")) {
          yield AffectedRows.DELETED;
        }
        yield AffectedRows.NONE;
      }
    };
  }

  private static Set<String> statementStarters() {
    Set<String> starters = new HashSet<>(QUERY_STARTERS);
    starters.addAll(
        Set.of(
            "WITH",
            "INSERT",
            "UPDATE",
            "DELETE",
            CONST_MERGE,
            "CREATE",
            "DROP",
            CONST_ALTER,
            "TRUNCATE",
            "GRANT",
            "REVOKE",
            "COMMENT",
            "CALL",
            "EXEC",
            "EXECUTE",
            "SET",
            "USE",
            "BEGIN",
            "COMMIT",
            "ROLLBACK",
            "START",
            "SAVEPOINT",
            "RELEASE",
            "DECLARE",
            "PREPARE",
            "DEALLOCATE",
            "ANALYZE",
            "VACUUM",
            "COPY",
            "LOAD",
            "UNLOAD",
            "REFRESH",
            "OPTIMIZE",
            CONST_REPLACE,
            "UPSERT",
            "LOCK",
            "UNLOCK",
            "RENAME",
            "ATTACH",
            "DETACH",
            "PRAGMA",
            "REINDEX",
            "KILL",
            "DO",
            "IF",
            "WHILE",
            "FOR",
            "RETURN",
            "OPEN",
            "CLOSE",
            "FETCH",
            "MOVE"));
    return Set.copyOf(starters);
  }

  /**
   * @param sql one statement, comments allowed
   * @return {@code true} when the statement should be executed as a query
   */
  public static boolean isQuery(String sql) {
    if (Utils.isEmpty(sql)) {
      return false;
    }
    int i = skipTrivia(sql, 0);
    if (i < sql.length() && sql.charAt(i) == '(') {
      return true;
    }
    String first = keywordAt(sql, i);
    if (first == null) {
      return false;
    }
    int selectAt = i;
    if ("WITH".equals(first)) {
      selectAt = indexAfterCteList(sql, i);
      first = keywordAt(sql, selectAt);
      if (first == null) {
        return false;
      }
    }
    if (!QUERY_STARTERS.contains(first)) {
      return false;
    }
    if ("SELECT".equals(first)) {
      return !hasIntoAtDepthZero(sql, skipKeyword(sql, selectAt));
    }
    return true;
  }

  /**
   * @param sql one statement, comments allowed
   * @return the upper-case verb of the main statement, past an optional {@code WITH} clause ({@code
   *     UPDATE} for {@code WITH s AS (...) UPDATE t ...}), or {@code null} when {@code sql} does
   *     not start with a keyword
   */
  public static String statementVerb(String sql) {
    if (Utils.isEmpty(sql)) {
      return null;
    }
    int i = skipTrivia(sql, 0);
    String first = keywordAt(sql, i);
    if ("WITH".equals(first)) {
      first = keywordAt(sql, indexAfterCteList(sql, i));
    }
    return first;
  }

  /**
   * Whether the update count of a statement is a number of rows. Some drivers report a stale count
   * for DDL (sqlite-jdbc repeats the count of the previous INSERT after a {@code CREATE TABLE}), so
   * only these verbs are trusted.
   *
   * @param sql one statement, comments allowed
   * @return {@code true} for {@code INSERT}, {@code UPDATE}, {@code DELETE}, {@code MERGE}, {@code
   *     UPSERT} and {@code REPLACE}, also after a {@code WITH} clause
   */
  public static boolean isRowChange(String sql) {
    String verb = statementVerb(sql);
    return verb != null && ROW_CHANGE_VERBS.contains(verb);
  }

  /**
   * Whether a statement changes the layout of a table or a view, which makes any row metadata
   * cached for that connection unreliable.
   *
   * @param sql one statement, comments allowed
   * @return {@code true} for statements such as {@code ALTER TABLE ...}, {@code DROP TABLE IF
   *     EXISTS ...} or {@code CREATE OR REPLACE VIEW ...}
   */
  public static boolean isSchemaChange(String sql) {
    if (Utils.isEmpty(sql)) {
      return false;
    }
    int i = skipTrivia(sql, 0);
    String keyword = keywordAt(sql, i);
    if (keyword == null || !SCHEMA_CHANGE_VERBS.contains(keyword)) {
      return false;
    }
    i = skipKeyword(sql, i);
    while ((keyword = keywordAt(sql, i)) != null) {
      if (SCHEMA_CHANGE_OBJECTS.contains(keyword)) {
        return true;
      }
      if (!SCHEMA_CHANGE_MODIFIERS.contains(keyword)) {
        return false;
      }
      i = skipOptionValue(sql, skipKeyword(sql, i));
    }
    return false;
  }

  /**
   * Skips the {@code = value} of a modifier such as {@code ALGORITHM=MERGE} or {@code
   * DEFINER=`root`@`localhost`}, if there is one. The value is a keyword, a number or a quoted
   * identifier, optionally followed by {@code @host} (a MySQL account) or {@code ()} ({@code
   * CURRENT_USER()}).
   */
  private static int skipOptionValue(String sql, int i) {
    int j = skipTrivia(sql, i);
    if (j >= sql.length() || sql.charAt(j) != '=') {
      return i;
    }
    j = skipValue(sql, skipTrivia(sql, j + 1));
    int k = skipTrivia(sql, j);
    if (k < sql.length() && sql.charAt(k) == '@') {
      j = skipValue(sql, skipTrivia(sql, k + 1));
      k = skipTrivia(sql, j);
    }
    if (k + 1 < sql.length() && sql.charAt(k) == '(' && sql.charAt(k + 1) == ')') {
      j = k + 2;
    }
    return j;
  }

  private static int skipValue(String sql, int i) {
    if (i >= sql.length()) {
      return i;
    }
    if (isQuote(sql.charAt(i))) {
      return skipQuoted(sql, i);
    }
    while (i < sql.length() && (isIdentPart(sql.charAt(i)) || sql.charAt(i) == '.')) {
      i++;
    }
    return i;
  }

  /**
   * @param sql one statement, comments allowed
   * @return {@code true} when {@code sql} starts with a SQL verb (query, DML or DDL), {@code false}
   *     for leftover clauses such as {@code WHERE} after a semicolon
   */
  public static boolean isExecutableStatement(String sql) {
    if (Utils.isEmpty(sql)) {
      return false;
    }
    int i = skipTrivia(sql, 0);
    if (i < sql.length() && sql.charAt(i) == '(') {
      return true;
    }
    String first = keywordAt(sql, i);
    return first != null && STATEMENT_STARTERS.contains(first);
  }

  /**
   * Skip {@code WITH [RECURSIVE] name AS (...), ...} and return the index of the main statement.
   */
  static int indexAfterCteList(String sql, int withPos) {
    int i = skipKeyword(sql, withPos);
    i = skipTrivia(sql, i);
    if ("RECURSIVE".equals(keywordAt(sql, i))) {
      i = skipKeyword(sql, i);
    }
    while (i < sql.length()) {
      i = skipTrivia(sql, i);
      i = skipIdentifier(sql, i);
      i = skipTrivia(sql, i);
      if (i < sql.length() && sql.charAt(i) == '(') {
        i = skipBalancedParens(sql, i);
        i = skipTrivia(sql, i);
      }
      if ("AS".equals(keywordAt(sql, i))) {
        i = skipKeyword(sql, i);
        i = skipTrivia(sql, i);
      }
      while ("NOT".equals(keywordAt(sql, i)) || "MATERIALIZED".equals(keywordAt(sql, i))) {
        i = skipKeyword(sql, i);
        i = skipTrivia(sql, i);
      }
      if (i < sql.length() && sql.charAt(i) == '(') {
        i = skipBalancedParens(sql, i);
        i = skipTrivia(sql, i);
      }
      if (i < sql.length() && sql.charAt(i) == ',') {
        i++;
        continue;
      }
      break;
    }
    return skipTrivia(sql, i);
  }

  private static boolean hasIntoAtDepthZero(String sql, int from) {
    int i = from;
    int depth = 0;
    while (i < sql.length()) {
      i = skipTrivia(sql, i);
      if (i >= sql.length()) {
        return false;
      }
      char c = sql.charAt(i);
      if (c == '(') {
        depth++;
        i++;
        continue;
      }
      if (c == ')') {
        if (depth > 0) {
          depth--;
        }
        i++;
        continue;
      }
      if (isQuote(c)) {
        i = skipQuoted(sql, i);
        continue;
      }
      if (depth == 0) {
        String keyword = keywordAt(sql, i);
        if ("INTO".equals(keyword)) {
          return true;
        }
        if (keyword != null) {
          i = skipKeyword(sql, i);
          continue;
        }
      }
      i++;
    }
    return false;
  }

  static int skipTrivia(String sql, int i) {
    int n = sql.length();
    while (i < n) {
      char c = sql.charAt(i);
      if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f') {
        i++;
        continue;
      }
      if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
        i += 2;
        while (i < n && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
          i++;
        }
        continue;
      }
      if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
        i += 2;
        while (i + 1 < n && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) {
          i++;
        }
        i = Math.min(n, i + 2);
        continue;
      }
      break;
    }
    return i;
  }

  static String keywordAt(String sql, int i) {
    i = skipTrivia(sql, i);
    if (i >= sql.length() || !isIdentStart(sql.charAt(i))) {
      return null;
    }
    int start = i;
    i++;
    while (i < sql.length() && isIdentPart(sql.charAt(i))) {
      i++;
    }
    return sql.substring(start, i).toUpperCase(Locale.ROOT);
  }

  private static int skipKeyword(String sql, int i) {
    i = skipTrivia(sql, i);
    if (i >= sql.length() || !isIdentStart(sql.charAt(i))) {
      return i;
    }
    i++;
    while (i < sql.length() && isIdentPart(sql.charAt(i))) {
      i++;
    }
    return i;
  }

  private static int skipIdentifier(String sql, int i) {
    i = skipTrivia(sql, i);
    if (i >= sql.length()) {
      return i;
    }
    if (isQuote(sql.charAt(i))) {
      return skipQuoted(sql, i);
    }
    return skipKeyword(sql, i);
  }

  private static int skipBalancedParens(String sql, int i) {
    if (i >= sql.length() || sql.charAt(i) != '(') {
      return i;
    }
    int depth = 0;
    while (i < sql.length()) {
      char c = sql.charAt(i);
      if (isQuote(c)) {
        i = skipQuoted(sql, i);
        continue;
      }
      if (c == '(') {
        depth++;
      } else if (c == ')') {
        depth--;
        i++;
        if (depth == 0) {
          return i;
        }
        continue;
      } else if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
        i = skipTrivia(sql, i);
        continue;
      } else if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
        i = skipTrivia(sql, i);
        continue;
      }
      i++;
    }
    return i;
  }

  private static int skipQuoted(String sql, int i) {
    char q = sql.charAt(i);
    char close = q == '[' ? ']' : q;
    i++;
    while (i < sql.length()) {
      char c = sql.charAt(i);
      if (c == close) {
        if (close != ']' && i + 1 < sql.length() && sql.charAt(i + 1) == close) {
          i += 2;
          continue;
        }
        return i + 1;
      }
      i++;
    }
    return i;
  }

  private static boolean isQuote(char c) {
    return c == '\'' || c == '"' || c == '`' || c == '[';
  }

  private static boolean isIdentStart(char c) {
    return Character.isLetter(c) || c == '_';
  }

  private static boolean isIdentPart(char c) {
    return Character.isLetterOrDigit(c) || c == '_' || c == '$';
  }
}
