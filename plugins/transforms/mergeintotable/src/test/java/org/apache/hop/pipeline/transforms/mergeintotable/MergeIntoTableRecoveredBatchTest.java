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

package org.apache.hop.pipeline.transforms.mergeintotable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Merge into table on the recovered batch path (batch updates on, a validated batch failure
 * contract), with the dialects' own declarations: H2 (the driver marks the failed rows of a batch)
 * and DuckDB with its MERGE and its ON CONFLICT (a failed batch is lost as a whole). Every scenario
 * pins what is observable: the table, the rows on the main output and on the error hop and their
 * order, how many rows had been passed on each time a row was read, the error codes and the
 * counters.
 *
 * <p>Each scenario runs with one row per statement, the path as it was before several rows per
 * statement, and with 100 rows per statement: both must give the same verdicts.
 *
 * <p>A row with a null name is refused by the database (NOT NULL); a row whose amount is a string
 * can't even be bound to the statement.
 */
class MergeIntoTableRecoveredBatchTest {

  static final String CREATE_TARGET =
      "CREATE TABLE target (id BIGINT PRIMARY KEY, name VARCHAR(20) NOT NULL, amount DECIMAL(10,2))";

  @BeforeAll
  static void initHop() throws Exception {
    HopClientEnvironment.init();
    MergeIntoTableH2Harness.registerH2();
    MergeIntoTableH2Harness.registerDuckDb();
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** A database with its own dialect, and the upsert form asked for. */
  enum Db {
    H2(MergeUpsertForm.AUTOMATIC),
    DUCKDB_MERGE(MergeUpsertForm.MERGE),
    DUCKDB_ON_CONFLICT(MergeUpsertForm.ON_CONFLICT);

    final MergeUpsertForm form;

    Db(MergeUpsertForm form) {
      this.form = form;
    }
  }

  /** What the transform is asked to do. */
  enum Scenario {
    /** 23 rows, commit size 10: two full batches and a remainder, three keys already there. */
    CLEAN(10, false, new long[] {3, 8, 17}, numbered(23)),
    /**
     * Refused rows in the middle of the first batch, at its end, at the start of the second and in
     * the remainder; one of them (11) is an update of an existing key.
     */
    ERROR_HOP(10, true, new long[] {3, 11, 17}, numbered(23, 4, 10, 11, 22)),
    /** A key repeated in one batch, around refused rows, also a refused repeat of a key. */
    REPEATED_KEYS(
        10,
        true,
        new long[] {8},
        List.of(
            row(7, "a", "1"),
            row(8, "b", "2"),
            row(7, "c", "3"),
            row(9, null, "4"),
            row(7, "d", "5"),
            row(8, "e", "6"),
            row(10, "f", "7"),
            row(9, "g", "8"),
            row(7, null, "9"),
            row(7, "h", "10"),
            row(8, "i", "11"),
            row(11, "j", "12"))),
    /** A row that can't be bound in the first batch, and a refused row in the second. */
    UNBOUND_WITH_ERROR_HOP(10, true, new long[] {6}, unbound(numbered(15, 12), 6)),
    /** A refused row in the second batch without an error hop stops the transform. */
    FAILURE_WITHOUT_ERROR_HOP(10, false, new long[] {15}, numbered(25, 13)),
    /** A row that can't be bound in the second batch without an error hop. */
    UNBOUND_WITHOUT_ERROR_HOP(10, false, new long[] {2}, unbound(numbered(15), 13)),
    /** Existing rows are left alone; a refused new row goes to the error hop. */
    INSERT_ONLY(4, true, new long[] {2, 5}, numbered(9, 7)),
    /** Only changed rows are updated; the unchanged one and the changed ones all pass on. */
    CHANGED_ONLY(
        4,
        true,
        new long[] {2, 3},
        List.of(
            row(1, "n1", "1"),
            row(2, "old", "2"),
            row(3, "new", "3"),
            row(4, null, "4"),
            row(5, "n5", "5"),
            row(2, "old", "2")));

    final int commitSize;
    final boolean errorHop;
    final long[] seeded;
    final List<Object[]> rows;

    Scenario(int commitSize, boolean errorHop, long[] seeded, List<Object[]> rows) {
      this.commitSize = commitSize;
      this.errorHop = errorHop;
      this.seeded = seeded;
      this.rows = rows;
    }

    void configure(MergeIntoTableMeta meta) {
      if (this == INSERT_ONLY) {
        meta.setUpdateExisting(false);
      }
      if (this == CHANGED_ONLY) {
        meta.setUpdateOnlyChanged(true);
      }
    }
  }

  /** Everything observable about a run, to compare runs with. */
  record Outcome(
      List<String> table,
      List<Long> outputKeys,
      List<Long> errorKeys,
      List<String> errorCodes,
      List<String> errorDescriptions,
      List<Integer> outputSizeAtRead,
      List<Integer> errorSizeAtRead,
      List<Long> counters,
      String batch,
      int rowsPerStatement,
      long statements,
      long fallbackRows) {

    /** The counters in the order of {@link #counters}. */
    static final String COUNTERS = "read, output, rejected, written, updated, errors";
  }

  /** A ClassCastException, and its message up to the end of the line when it has one. */
  private static final Pattern CLASS_CAST =
      Pattern.compile("(java\\.lang\\.ClassCastException)[^\\r\\n]*");

  /**
   * A line that holds only the message of a {@code ClassCastException}, as a {@code
   * HopValueException} adds it under its own message.
   */
  private static final Pattern CLASS_CAST_MESSAGE_LINE =
      Pattern.compile("(?m)^class \\S+ cannot be cast to class \\S+[^\\r\\n]*(\\r?\\n)?");

  /**
   * An error description without the message of a {@code ClassCastException}, which the row that
   * can't be bound fails with. HotSpot drops the message of an exception the JVM throws often in
   * the same place once that code is compiled ({@code -XX:+OmitStackTraceInFastThrow}), so whether
   * the description has it depends on the tests that ran before in the same JVM. The message shows
   * up after the exception's class name or on a line of its own.
   */
  static String stableDescription(String description) {
    if (description == null) {
      return null;
    }
    String withoutMessageLine = CLASS_CAST_MESSAGE_LINE.matcher(description).replaceAll("");
    return CLASS_CAST.matcher(withoutMessageLine).replaceAll("$1");
  }

  static Object[] row(long id, String name, String amount) {
    return new Object[] {id, name, amount == null ? null : new BigDecimal(amount)};
  }

  /** Rows 1..n named n1, n2, ..., with a null name (refused) for the given ids. */
  static List<Object[]> numbered(int n, long... refused) {
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= n; id++) {
      boolean bad = false;
      for (long r : refused) {
        bad |= r == id;
      }
      rows.add(row(id, bad ? null : "n" + id, id + ".25"));
    }
    return rows;
  }

  /** The rows, with an amount that can't be bound (a string in a BigNumber field) for an id. */
  static List<Object[]> unbound(List<Object[]> rows, long id) {
    for (Object[] r : rows) {
      if ((Long) r[0] == id) {
        r[2] = "not a number";
      }
    }
    return rows;
  }

  static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaBigNumber("amount"));
    return rowMeta;
  }

  static MergeIntoTableMeta meta(Db db, Scenario scenario) {
    MergeIntoTableMeta meta = new MergeIntoTableMeta();
    meta.setDefault();
    meta.setTableName("target");
    meta.setCommitSize(Integer.toString(scenario.commitSize));
    meta.setUseBatchUpdate(true);
    meta.setUpsertForm(db.form);
    meta.getKeyFields().add(new MergeKeyField("id", "id"));
    meta.getValueFields().add(new MergeValueField("name", "name", true));
    meta.getValueFields().add(new MergeValueField("amount", "amount", true));
    scenario.configure(meta);
    return meta;
  }

  static DatabaseMeta database(Db db) {
    return db == Db.H2
        ? MergeIntoTableH2Harness.h2()
        : MergeIntoTableH2Harness.duckDb(
            MergeIntoTableH2Harness.scratchFolder()
                .resolve(UUID.randomUUID() + ".duckdb")
                .toString());
  }

  /**
   * Runs a scenario on a fresh database.
   *
   * @param databaseMeta the connection, from {@link #database(Db)}, possibly changed by the caller
   * @param configure changes the metadata after the scenario set it up
   * @param variables set on the transform
   */
  static Outcome run(
      Db db,
      DatabaseMeta databaseMeta,
      Scenario scenario,
      Consumer<MergeIntoTableMeta> configure,
      Map<String, String> variables)
      throws Exception {
    MergeIntoTableH2Harness harness = MergeIntoTableH2Harness.on(databaseMeta);
    harness.execute(CREATE_TARGET);
    for (long id : scenario.seeded) {
      harness.execute("INSERT INTO target VALUES (" + id + ", 'old', " + id + ")");
    }
    harness.variables.putAll(variables);
    MergeIntoTableMeta meta = meta(db, scenario);
    configure.accept(meta);
    List<Object[]> rows = new ArrayList<>();
    for (Object[] r : scenario.rows) {
      rows.add(r.clone());
    }

    MergeIntoTable transform = harness.run(meta, inputRowMeta(), rows, scenario.errorHop);

    List<String> table = new ArrayList<>();
    for (Object[] r :
        harness.query("SELECT id, name, CAST(amount AS VARCHAR(20)) FROM target ORDER BY id")) {
      table.add(r[0] + ":" + r[1] + ":" + amount(r[2]));
    }
    MergeIntoTableData data = transform.getData();
    return new Outcome(
        table,
        harness.output.stream().map(r -> (Long) r[0]).toList(),
        harness.errors.stream().map(e -> (Long) e.row()[0]).toList(),
        harness.errors.stream().map(MergeIntoTableH2Harness.ErrorRow::code).toList(),
        harness.errors.stream()
            .map(MergeIntoTableH2Harness.ErrorRow::description)
            .map(MergeIntoTableRecoveredBatchTest::stableDescription)
            .toList(),
        List.copyOf(harness.outputSizeAtRead),
        List.copyOf(harness.errorSizeAtRead),
        List.of(
            transform.getLinesRead(),
            transform.getLinesOutput(),
            transform.getLinesRejected(),
            transform.getLinesWritten(),
            transform.getLinesUpdated(),
            transform.getErrors()),
        data.batch == null ? "none" : data.batch.getClass().getSimpleName(),
        data.multiRowPlan == null ? 1 : data.multiRowPlan.getRowsPerStatement(),
        data.batch instanceof MultiRowBatch multiRow ? multiRow.getStatements() : 0,
        data.batch instanceof MultiRowBatch multiRow ? multiRow.getFallbackRows() : 0);
  }

  static Outcome run(Db db, Scenario scenario, int rowsPerStatement) throws Exception {
    return run(
        db,
        database(db),
        scenario,
        meta -> meta.setRowsPerStatement(Integer.toString(rowsPerStatement)),
        Map.of());
  }

  /** The batch class of a run at this many rows per statement. */
  static String batchOf(int rowsPerStatement) {
    return rowsPerStatement > 1 ? "MultiRowBatch" : "RecoverableBatch";
  }

  /** DuckDB shows 1.50 as 1.5: amounts are compared by value. */
  private static String amount(Object value) {
    return value == null
        ? "null"
        : new BigDecimal(value.toString()).setScale(2, RoundingMode.UNNECESSARY).toPlainString();
  }

  /** What a run with an error hop must leave: every row on one stream, in input order. */
  record Expected(List<String> table, List<Long> output, List<Long> errors, List<String> codes) {}

  /**
   * The contract of a run with an error hop: a row is refused when its name is null (by the
   * database, MIT002 in a recovered batch) or when it can't be bound (MIT001); every other row is
   * written and passed on, the last row of a key wins (unless existing rows are not updated).
   */
  static Expected expected(Scenario scenario) {
    Map<Long, String> table = new TreeMap<>();
    for (long id : scenario.seeded) {
      table.put(id, id + ":old:" + amount(id));
    }
    List<Long> output = new ArrayList<>();
    List<Long> errors = new ArrayList<>();
    List<String> codes = new ArrayList<>();
    for (Object[] r : scenario.rows) {
      long id = (Long) r[0];
      if (r[2] instanceof String) {
        errors.add(id);
        codes.add("MIT001");
      } else if (r[1] == null) {
        errors.add(id);
        codes.add("MIT002");
      } else {
        output.add(id);
        if (scenario != Scenario.INSERT_ONLY || !table.containsKey(id)) {
          table.put(id, id + ":" + r[1] + ":" + amount(r[2]));
        }
      }
    }
    return new Expected(List.copyOf(table.values()), output, errors, codes);
  }

  /** The output size at each read when every batch of the commit size passes its rows on. */
  private static List<Integer> passedOnPerBatch(Scenario scenario) {
    List<Integer> sizes = new ArrayList<>();
    int n = scenario.rows.size();
    for (int read = 0; read <= n; read++) {
      // Before read k (zero-based), the first floor(k / commit) batches are settled.
      int settledRows = (read / scenario.commitSize) * scenario.commitSize;
      int passed = 0;
      for (int i = 0; i < settledRows; i++) {
        Object[] r = scenario.rows.get(i);
        if (r[1] != null && !(r[2] instanceof String)) {
          passed++;
        }
      }
      sizes.add(passed);
    }
    return sizes;
  }

  static Stream<Arguments> withErrorHop() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        if (scenario.errorHop || scenario == Scenario.CLEAN) {
          for (int rows : ROWS_PER_STATEMENT) {
            arguments.add(Arguments.of(db, scenario, rows));
          }
        }
      }
    }
    return arguments.stream();
  }

  /** One row per statement, and several. */
  static final int[] ROWS_PER_STATEMENT = {1, 100};

  /**
   * Every row reaches exactly one stream, in input order, with the error code of its path; the
   * table holds what the rows passed on wrote; nothing is reported twice.
   */
  @ParameterizedTest(name = "{0} {1} x{2}")
  @MethodSource("withErrorHop")
  void everyRowReachesOneStream(Db db, Scenario scenario, int rowsPerStatement) throws Exception {
    Outcome outcome = run(db, scenario, rowsPerStatement);
    Expected expected = expected(scenario);

    assertEquals(batchOf(rowsPerStatement), outcome.batch());
    assertEquals(expected.table(), outcome.table());
    assertEquals(expected.output(), outcome.outputKeys());
    assertEquals(expected.errors(), outcome.errorKeys());
    assertEquals(expected.codes(), outcome.errorCodes());
    assertTrue(outcome.errorDescriptions().stream().allMatch(d -> d != null && !d.isEmpty()));
    long n = scenario.rows.size();
    assertEquals(
        List.of(n, (long) expected.output().size(), (long) expected.errors().size(), 0L, 0L, 0L),
        outcome.counters(),
        Outcome.COUNTERS);
  }

  static Stream<Arguments> passedOnWhenCommitted() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario :
          new Scenario[] {Scenario.CLEAN, Scenario.ERROR_HOP, Scenario.REPEATED_KEYS}) {
        for (int rows : ROWS_PER_STATEMENT) {
          arguments.add(Arguments.of(db, scenario, rows));
        }
      }
    }
    return arguments.stream();
  }

  /** A row is passed on only when its batch of the commit size is committed. */
  @ParameterizedTest(name = "{0} {1} x{2}")
  @MethodSource("passedOnWhenCommitted")
  void rowsArePassedOnWhenTheirBatchIsCommitted(Db db, Scenario scenario, int rowsPerStatement)
      throws Exception {
    Outcome outcome = run(db, scenario, rowsPerStatement);

    assertEquals(passedOnPerBatch(scenario), outcome.outputSizeAtRead());
  }

  static Stream<Arguments> databases() {
    return Stream.of(Db.values()).map(Arguments::of);
  }

  static Stream<Arguments> databasesAndRows() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (int rows : ROWS_PER_STATEMENT) {
        arguments.add(Arguments.of(db, rows));
      }
    }
    return arguments.stream();
  }

  /**
   * Without an error hop a refused row in the second batch stops the transform: the first batch is
   * committed and passed on, the second is rolled back and none of its rows are passed on.
   */
  @ParameterizedTest(name = "{0} x{1}")
  @MethodSource("databasesAndRows")
  void aFailureWithoutErrorHopRollsBackItsBatch(Db db, int rowsPerStatement) throws Exception {
    Outcome outcome = run(db, Scenario.FAILURE_WITHOUT_ERROR_HOP, rowsPerStatement);

    List<String> table = new ArrayList<>();
    for (long id = 1; id <= 10; id++) {
      table.add(id + ":n" + id + ":" + id + ".25");
    }
    table.add("15:old:15.00");
    assertEquals(table, outcome.table());
    assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L), outcome.outputKeys());
    assertTrue(outcome.errorKeys().isEmpty());
    // The transform stops at the end of the second batch, after reading its last row.
    assertEquals(List.of(20L, 10L, 0L, 0L, 0L, 1L), outcome.counters(), Outcome.COUNTERS);
  }

  /**
   * Without an error hop a row that can't be bound stops the transform when it arrives: the rows
   * before it are run, committed and passed on first; nothing after it is written.
   */
  @ParameterizedTest(name = "{0} x{1}")
  @MethodSource("databasesAndRows")
  void anUnboundRowWithoutErrorHopStopsAfterTheRowsBeforeIt(Db db, int rowsPerStatement)
      throws Exception {
    Outcome outcome = run(db, Scenario.UNBOUND_WITHOUT_ERROR_HOP, rowsPerStatement);

    List<String> table = new ArrayList<>();
    for (long id = 1; id <= 12; id++) {
      table.add(id + ":n" + id + ":" + id + ".25");
    }
    assertEquals(table, outcome.table());
    assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L), outcome.outputKeys());
    assertTrue(outcome.errorKeys().isEmpty());
    assertEquals(List.of(13L, 12L, 0L, 0L, 0L, 1L), outcome.counters(), Outcome.COUNTERS);
  }
}
