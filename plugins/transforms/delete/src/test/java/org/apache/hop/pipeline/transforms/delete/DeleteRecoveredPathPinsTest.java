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

package org.apache.hop.pipeline.transforms.delete;

import static org.apache.hop.pipeline.transforms.delete.DeleteRun.BIND;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.delete.DeleteRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins the recovered batch path of Delete (batch deletes on, a validated batch failure contract)
 * for the keys and conditions a DELETE of several rows has to get right: composite keys, keys that
 * repeat, differ in case only, are NULL or match nothing, keys that can't be bound, and the
 * conditions other than "=", which always delete one row per statement. For each run: the rows on
 * the main output and on the error hop, in order and at the moment they leave, the error codes, the
 * table contents and the counters.
 *
 * <p>On H2 (MARKS_FAILED_ROWS) and DuckDB (LOSES_WHOLE_BATCH), and on H2 declaring a DELETE of
 * several rows, all of them at one row per statement. {@link DeleteMultiRowTest} runs the same
 * scenarios with 100 rows per statement. A row fails when a child row still references the row it
 * deletes.
 */
class DeleteRecoveredPathPinsTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance()
        .registerClassPathPlugin(DeleteMultiRowTest.MultiRowH2DatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** The databases the path is pinned on, with their own batch failure contract. */
  enum Db {
    H2("H2"),
    DUCKDB("DuckDB"),
    /** H2 with a DELETE of several rows, see {@link DeleteMultiRowTest.MultiRowH2DatabaseMeta}. */
    H2_MULTI_ROW(DeleteMultiRowTest.MULTI_ROW_H2);

    final String type;

    Db(String type) {
      this.type = type;
    }
  }

  /** One row per statement: the path as it is without statements of several rows. */
  static final Consumer<DeleteMeta> ONE_ROW = meta -> meta.setRowsPerStatement("1");

  /** Everything observable about a run. */
  record Outcome(
      List<String> table,
      List<String> output,
      List<String> errors,
      List<String> errorCodes,
      List<String> errorKinds,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<Long> counters,
      long errorCount,
      boolean stopped,
      List<String> errorDescriptions,
      int rowsPerStatement,
      String batchClass) {

    /** The outcome without how the rows were written: what two equivalent runs share. */
    Outcome observable() {
      return new Outcome(
          table,
          output,
          errors,
          errorCodes,
          errorKinds,
          outputSizeAtRead,
          errorSizeAtRead,
          counters,
          errorCount,
          stopped,
          errorDescriptions,
          0,
          null);
    }
  }

  static DatabaseMeta database(Db db) {
    return db != Db.DUCKDB
        ? new DatabaseMeta(
            "pins",
            db.type,
            "Native",
            "",
            "mem:pins" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1",
            "",
            "sa",
            "")
        : new DatabaseMeta(
            "pins",
            "DuckDB",
            "Native",
            "",
            folder.resolve(UUID.randomUUID() + ".duckdb").toString(),
            "",
            "",
            "");
  }

  /** Table target (id, name) holding ids 1..10 named x (id 4 has no name), child rows on ids. */
  static DatabaseMeta singleKeyTable(DatabaseMeta databaseMeta, long... referenced)
      throws Exception {
    List<String> statements = new ArrayList<>(DROP_TABLES);
    statements.add("CREATE TABLE target (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(20))");
    statements.add("CREATE TABLE target_child (parent_id BIGINT NOT NULL REFERENCES target (id))");
    for (long id = 1; id <= 10; id++) {
      statements.add(
          "INSERT INTO target (id, name) VALUES (" + id + ", " + (id == 4 ? "NULL" : "'x'") + ")");
    }
    for (long id : referenced) {
      statements.add("INSERT INTO target_child (parent_id) VALUES (" + id + ")");
    }
    DeleteRun.execute(databaseMeta, statements.toArray(new String[0]));
    return databaseMeta;
  }

  static final String SINGLE_KEY_TABLE = "SELECT id, name FROM target ORDER BY id";

  /** For a database that is not new: PostgreSQL in a container. */
  static final List<String> DROP_TABLES =
      List.of("DROP TABLE IF EXISTS target_child", "DROP TABLE IF EXISTS target");

  /**
   * Table target (id, code) with the primary key on both, holding ids 1..6 with codes a and b, and
   * child rows on (3, a) and (5, b).
   */
  static DatabaseMeta compositeKeyTable(DatabaseMeta databaseMeta) throws Exception {
    List<String> statements = new ArrayList<>(DROP_TABLES);
    statements.add(
        "CREATE TABLE target (id BIGINT NOT NULL, code VARCHAR(10) NOT NULL, name VARCHAR(20),"
            + " PRIMARY KEY (id, code))");
    statements.add(
        "CREATE TABLE target_child (parent_id BIGINT NOT NULL, parent_code VARCHAR(10) NOT NULL,"
            + " FOREIGN KEY (parent_id, parent_code) REFERENCES target (id, code))");
    for (long id = 1; id <= 6; id++) {
      statements.add("INSERT INTO target (id, code, name) VALUES (" + id + ", 'a', 'x')");
      statements.add("INSERT INTO target (id, code, name) VALUES (" + id + ", 'b', 'x')");
    }
    statements.add("INSERT INTO target_child (parent_id, parent_code) VALUES (3, 'a')");
    statements.add("INSERT INTO target_child (parent_id, parent_code) VALUES (5, 'b')");
    DeleteRun.execute(databaseMeta, statements.toArray(new String[0]));
    return databaseMeta;
  }

  static final String COMPOSITE_KEY_TABLE = "SELECT id, code FROM target ORDER BY id, code";

  static IRowMeta rowMeta(String... integerThenString) {
    IRowMeta rowMeta = new RowMeta();
    for (String field : integerThenString) {
      String[] parts = field.split(":");
      rowMeta.addValueMeta(
          "s".equals(parts[1]) ? new ValueMetaString(parts[0]) : new ValueMetaInteger(parts[0]));
    }
    return rowMeta;
  }

  static Object[] row(Object... values) {
    return values;
  }

  static Consumer<DeleteMeta> keys(DeleteKeyField... keys) {
    return meta -> {
      meta.getLookup().getFields().clear();
      meta.getLookup().getFields().addAll(Arrays.asList(keys));
    };
  }

  /**
   * Runs Delete with batch deletes and the given error hop and commit size, and collects what it
   * did. Subclasses of the pins (see the multi-row tests) run it with other settings.
   */
  static Outcome run(
      DatabaseMeta databaseMeta,
      String tableQuery,
      boolean errorHop,
      int commitSize,
      Consumer<DeleteMeta> configure,
      IRowMeta rowMeta,
      List<Object[]> input)
      throws Exception {
    Result r =
        DeleteRun.on(databaseMeta)
            .batch(true)
            .errorHop(errorHop)
            .commitSize(commitSize)
            .configure(configure)
            .run(rowMeta, input);
    assertTrue(r.initialized);
    assertTrue(r.recoveredBatches);
    return new Outcome(
        table(databaseMeta, tableQuery),
        r.output.stream().map(DeleteRecoveredPathPinsTest::text).collect(Collectors.toList()),
        r.errors.stream()
            .map(e -> text(Arrays.copyOf(e, rowMeta.size())))
            .collect(Collectors.toList()),
        errorHop
            ? r.errorCodes().stream().map(String::valueOf).collect(Collectors.toList())
            : List.of(),
        errorHop ? r.errorKinds() : List.of(),
        r.outputSizeAtRead,
        r.errorSizeAtRead,
        r.counters(),
        r.errorCount,
        r.stopped,
        errorHop
            ? r.errorField(DeleteRun.ERROR_DESCRIPTIONS).stream()
                .map(String::valueOf)
                .collect(Collectors.toList())
            : List.of(),
        r.rowsPerStatement,
        r.batchClass);
  }

  static String text(Object[] row) {
    return Arrays.stream(row).map(String::valueOf).collect(Collectors.joining("|"));
  }

  static List<String> table(DatabaseMeta databaseMeta, String query) throws Exception {
    try (Database db = new Database(new LoggingObject("check"), new Variables(), databaseMeta)) {
      db.connect();
      List<String> rows = new ArrayList<>();
      for (Object[] row : db.getRows(query, -1)) {
        rows.add(text(Arrays.copyOf(row, db.getReturnRowMeta().size())));
      }
      return rows;
    }
  }

  /** The kind of error each error row of an error-hop run must carry: refused by the database. */
  static void assertRefusedByTheDatabase(Outcome o) {
    for (String kind : o.errorKinds()) {
      assertNotEquals(BIND, kind);
      assertFalse(kind.startsWith("other"), kind);
    }
  }

  // ----------------------------------------------------------------------------------------------
  // The scenarios
  // ----------------------------------------------------------------------------------------------

  /**
   * Two "=" keys: rows that match, a row refused by a child row in each of two batches, a code that
   * differs in case only (no match on a case-sensitive database), the same key twice, and NULL in
   * either key column, which never matches.
   */
  static Outcome compositeKeys(DatabaseMeta db, Consumer<DeleteMeta> extra) throws Exception {
    List<Object[]> input =
        List.of(
            row(1L, "a"),
            row(1L, "b"),
            row(2L, "a"),
            row(3L, "a"),
            row(3L, "b"),
            row(4L, "A"),
            row(4L, "a"),
            row(4L, "a"),
            row(5L, "b"),
            row(null, "a"),
            row(6L, null),
            row(7L, "a"),
            row(6L, "b"));
    return run(
        compositeKeyTable(db),
        COMPOSITE_KEY_TABLE,
        true,
        4,
        keys(
                new DeleteKeyField("id", "=", "id", null),
                new DeleteKeyField("code", "=", "code", null))
            .andThen(extra),
        rowMeta("id:i", "code:s"),
        input);
  }

  static void assertCompositeKeys(Outcome o) {
    assertEquals(List.of("2|b", "3|a", "4|b", "5|a", "5|b", "6|a"), o.table());
    assertEquals(
        List.of("1|a", "1|b", "2|a", "3|b", "4|A", "4|a", "4|a", "null|a", "6|null", "7|a", "6|b"),
        o.output());
    assertEquals(List.of("3|a", "5|b"), o.errors());
    assertEquals(List.of("DEL002", "DEL002"), o.errorCodes());
    assertRefusedByTheDatabase(o);
    assertEquals(List.of(0, 0, 0, 0, 3, 3, 3, 3, 7, 7, 7, 7, 10, 10), o.outputSizeAtRead());
    assertEquals(List.of(0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2), o.errorSizeAtRead());
    assertEquals(DeleteRun.counters(13, 11, 11, 2), o.counters());
    assertEquals(0, o.errorCount());
    assertFalse(o.stopped());
  }

  @ParameterizedTest
  @EnumSource(Db.class)
  void compositeKeys(Db db) throws Exception {
    assertCompositeKeys(compositeKeys(database(db), ONE_ROW));
  }

  /**
   * One "=" key: the same key twice in a row, a NULL key, a key that matches nothing, a refused
   * row, a key that can't be bound (in its place, code DEL001) and the same key twice again.
   */
  static Outcome singleKey(DatabaseMeta db, Consumer<DeleteMeta> extra) throws Exception {
    List<Object[]> input =
        List.of(
            row(1L, "r1"),
            row(1L, "r1 again"),
            row(null, "no key"),
            row(2L, "r2"),
            row(11L, "no such row"),
            row(6L, "referenced"),
            row("no number", "unbound"),
            row(3L, "r3"),
            row(3L, "r3 again"),
            row(4L, "r4"),
            row(5L, "r5"));
    return run(
        singleKeyTable(db, 6),
        SINGLE_KEY_TABLE,
        true,
        4,
        keys(new DeleteKeyField("id", "=", "id", null)).andThen(extra),
        rowMeta("id:i", "name:s"),
        input);
  }

  static void assertSingleKey(Outcome o) {
    assertEquals(List.of("6|x", "7|x", "8|x", "9|x", "10|x"), o.table());
    assertEquals(
        List.of(
            "1|r1",
            "1|r1 again",
            "null|no key",
            "2|r2",
            "11|no such row",
            "3|r3",
            "3|r3 again",
            "4|r4",
            "5|r5"),
        o.output());
    assertEquals(List.of("6|referenced", "no number|unbound"), o.errors());
    assertEquals(List.of("DEL002", "DEL001"), o.errorCodes());
    assertEquals(BIND, o.errorKinds().get(1));
    assertNotEquals(BIND, o.errorKinds().get(0));
    assertEquals(List.of(0, 0, 0, 0, 4, 4, 4, 4, 6, 6, 6, 6), o.outputSizeAtRead());
    assertEquals(List.of(0, 0, 0, 0, 0, 0, 0, 0, 2, 2, 2, 2), o.errorSizeAtRead());
    assertEquals(DeleteRun.counters(11, 9, 9, 2), o.counters());
    assertEquals(0, o.errorCount());
    assertFalse(o.stopped());
  }

  @ParameterizedTest
  @EnumSource(Db.class)
  void singleKey(Db db) throws Exception {
    assertSingleKey(singleKey(database(db), ONE_ROW));
  }

  /**
   * Without an error hop a key that can't be bound stops the transform when it arrives: the batches
   * before it stay deleted and passed on, the rows of its own batch are dropped, and no row after
   * it is read.
   */
  static Outcome unboundKeyWithoutErrorHop(DatabaseMeta db, Consumer<DeleteMeta> extra)
      throws Exception {
    List<Object[]> input = new ArrayList<>();
    for (long id = 1; id <= 10; id++) {
      input.add(id == 6 ? row("no number", "unbound") : row(id, "r" + id));
    }
    return run(
        singleKeyTable(db),
        SINGLE_KEY_TABLE,
        false,
        4,
        keys(new DeleteKeyField("id", "=", "id", null)).andThen(extra),
        rowMeta("id:i", "name:s"),
        input);
  }

  static void assertUnboundKeyWithoutErrorHop(Outcome o) {
    assertEquals(
        List.of("5|x", "6|x", "7|x", "8|x", "9|x", "10|x"), o.table(), "batch of row 5 dropped");
    assertEquals(List.of("1|r1", "2|r2", "3|r3", "4|r4"), o.output());
    assertEquals(List.of(), o.errors());
    assertEquals(List.of(0, 0, 0, 0, 4, 4), o.outputSizeAtRead());
    assertEquals(DeleteRun.counters(6, 4, 4, 0), o.counters());
    assertEquals(1, o.errorCount());
    assertTrue(o.stopped());
  }

  @ParameterizedTest
  @EnumSource(Db.class)
  void unboundKeyWithoutErrorHop(Db db) throws Exception {
    assertUnboundKeyWithoutErrorHop(unboundKeyWithoutErrorHop(database(db), ONE_ROW));
  }

  /** The conditions other than "=", and "=" twice on the same column. */
  enum Condition {
    /** id BETWEEN lo AND hi. */
    BETWEEN,
    /** id &lt; ?: one row deletes several. */
    LESS_THAN,
    /** id = ? AND name IS NOT NULL. */
    IS_NOT_NULL,
    /** id = ? AND name &lt;&gt; ?. */
    NOT_EQUAL,
    /** id = ? AND id = ?. */
    SAME_COLUMN_TWICE
  }

  static Outcome condition(DatabaseMeta db, Condition condition, Consumer<DeleteMeta> extra)
      throws Exception {
    DatabaseMeta databaseMeta = singleKeyTable(db, 6);
    return switch (condition) {
      case BETWEEN ->
          run(
              databaseMeta,
              SINGLE_KEY_TABLE,
              true,
              4,
              keys(new DeleteKeyField("id", "BETWEEN", "lo", "hi")).andThen(extra),
              rowMeta("lo:i", "hi:i"),
              List.of(
                  row(1L, 2L), row(3L, 3L), row(5L, 7L), row(8L, 8L), row(20L, 30L), row(9L, 10L)));
      case LESS_THAN ->
          run(
              databaseMeta,
              SINGLE_KEY_TABLE,
              true,
              4,
              keys(new DeleteKeyField("id", "<", "id", null)).andThen(extra),
              rowMeta("id:i"),
              List.of(row(3L), row(7L), row(5L), row(1L), row(3L)));
      case IS_NOT_NULL ->
          run(
              databaseMeta,
              SINGLE_KEY_TABLE,
              true,
              4,
              keys(
                      new DeleteKeyField("id", "=", "id", null),
                      new DeleteKeyField("name", "IS NOT NULL", null, null))
                  .andThen(extra),
              rowMeta("id:i"),
              List.of(row(1L), row(4L), row(6L), row(7L), row(7L), row(2L)));
      case NOT_EQUAL ->
          run(
              databaseMeta,
              SINGLE_KEY_TABLE,
              true,
              4,
              keys(
                      new DeleteKeyField("id", "=", "id", null),
                      new DeleteKeyField("name", "<>", "name", null))
                  .andThen(extra),
              rowMeta("id:i", "name:s"),
              List.of(row(1L, "x"), row(2L, "y"), row(6L, "y"), row(3L, "y"), row(5L, "x")));
      case SAME_COLUMN_TWICE ->
          run(
              databaseMeta,
              SINGLE_KEY_TABLE,
              true,
              4,
              keys(
                      new DeleteKeyField("id", "=", "id", null),
                      new DeleteKeyField("id", "=", "id2", null))
                  .andThen(extra),
              rowMeta("id:i", "id2:i"),
              List.of(row(1L, 1L), row(2L, 3L), row(6L, 6L), row(4L, 4L), row(7L, 8L)));
    };
  }

  static void assertCondition(Condition condition, Outcome o) {
    switch (condition) {
      case BETWEEN -> {
        assertEquals(List.of("4|null", "5|x", "6|x", "7|x"), o.table());
        assertEquals(List.of("1|2", "3|3", "8|8", "20|30", "9|10"), o.output());
        assertEquals(List.of("5|7"), o.errors());
        assertEquals(List.of(0, 0, 0, 0, 3, 3, 3), o.outputSizeAtRead());
        assertEquals(DeleteRun.counters(6, 5, 5, 1), o.counters());
      }
      case LESS_THAN -> {
        assertEquals(
            List.of("5|x", "6|x", "7|x", "8|x", "9|x", "10|x"), o.table(), "id < 7 hits 6");
        assertEquals(List.of("3", "5", "1", "3"), o.output());
        assertEquals(List.of("7"), o.errors());
        assertEquals(List.of(0, 0, 0, 0, 3, 3), o.outputSizeAtRead());
        assertEquals(DeleteRun.counters(5, 4, 4, 1), o.counters());
      }
      case IS_NOT_NULL -> {
        assertEquals(
            List.of("3|x", "4|null", "5|x", "6|x", "8|x", "9|x", "10|x"), o.table(), "4 unnamed");
        assertEquals(List.of("1", "4", "7", "7", "2"), o.output());
        assertEquals(List.of("6"), o.errors());
        assertEquals(List.of(0, 0, 0, 0, 3, 3, 3), o.outputSizeAtRead());
        assertEquals(DeleteRun.counters(6, 5, 5, 1), o.counters());
      }
      case NOT_EQUAL -> {
        assertEquals(
            List.of("1|x", "4|null", "5|x", "6|x", "7|x", "8|x", "9|x", "10|x"),
            o.table(),
            "name <> 'x' deletes 2 and 3; NULL <> 'y' is not true");
        assertEquals(List.of("1|x", "2|y", "3|y", "5|x"), o.output());
        assertEquals(List.of("6|y"), o.errors());
        assertEquals(List.of(0, 0, 0, 0, 3, 3), o.outputSizeAtRead());
        assertEquals(DeleteRun.counters(5, 4, 4, 1), o.counters());
      }
      case SAME_COLUMN_TWICE -> {
        assertEquals(
            List.of("2|x", "3|x", "5|x", "6|x", "7|x", "8|x", "9|x", "10|x"),
            o.table(),
            "only rows whose two fields agree are deleted");
        assertEquals(List.of("1|1", "2|3", "4|4", "7|8"), o.output());
        assertEquals(List.of("6|6"), o.errors());
        assertEquals(List.of(0, 0, 0, 0, 3, 3), o.outputSizeAtRead());
        assertEquals(DeleteRun.counters(5, 4, 4, 1), o.counters());
      }
    }
    assertEquals(List.of("DEL002"), o.errorCodes());
    assertRefusedByTheDatabase(o);
    assertEquals(0, o.errorCount());
    assertFalse(o.stopped());
  }

  static List<Object[]> dbAndCondition() {
    List<Object[]> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Condition condition : Condition.values()) {
        arguments.add(new Object[] {db, condition});
      }
    }
    return arguments;
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("dbAndCondition")
  void conditionsOtherThanEquals(Db db, Condition condition) throws Exception {
    assertCondition(condition, condition(database(db), condition, ONE_ROW));
  }
}
