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

package org.apache.hop.pipeline.transforms.update;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.IDatabaseFactory;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * "Compare in database" with several rows per statement, on DuckDB: on the primary key the counters
 * come from the update count of each statement and are exact; on a key that is not unique every row
 * gets a statement of its own; a count that can't be the total of a statement's rows makes the
 * transform fall back to one row per statement.
 */
class UpdateCompareMultiRowTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  static DatabaseMeta duckDb() {
    return UpdateRecoveredBatchPinTest.duckDb(folder);
  }

  static void compare(UpdateMeta meta) {
    meta.setCompareInDatabase(true);
  }

  private static Result run(Key key, Scenario scenario, Consumer<UpdateRun> more) throws Exception {
    return run(key, scenario, meta -> {}, more);
  }

  private static Result run(
      Key key, Scenario scenario, Consumer<UpdateMeta> options, Consumer<UpdateRun> more)
      throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(UpdateCompareMultiRowTest::duckDb);
    UpdateRun run =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                key,
                scenario,
                meta -> {
                  compare(meta);
                  options.accept(meta);
                })
            .logLevel(LogLevel.DETAILED);
    more.accept(run);
    Result r = run.run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));
    assertTrue(r.initialized);
    return r;
  }

  /** The primary key: several rows per statement, counted from each statement's update count. */
  @Test
  void onThePrimaryKeySeveralRowsGoInAStatement() throws Exception {
    Result r = run(Key.UNIQUE, Scenario.LOOKUP_IGNORED, run -> {});

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(UpdateComparePins.COMMIT_SIZE, r.rowsPerStatement);
    assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), r.counters());
    assertTrue(
        r.detailedLog.stream().anyMatch(line -> line.contains("IS NOT NULL AND s.")),
        "the statement compares the values: " + r.detailedLog);
  }

  /**
   * A key that is not unique: one statement can change two records per row, and its update count
   * can't say how many rows changed something. Every row gets a statement of its own, and the
   * detailed log says why.
   */
  @Test
  void onAKeyThatIsNotUniqueEveryRowIsAStatementOfItsOwn() throws Exception {
    Result r = run(Key.NON_UNIQUE, Scenario.LOOKUP_IGNORED, run -> {});

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), r.counters());
    assertTrue(
        r.detailedLog.stream()
            .anyMatch(
                line ->
                    line.contains("Updating one row per statement")
                        && line.contains("primary key or a unique index")),
        "the detailed log says why: " + r.detailedLog);
  }

  /** Without the option a key that is not unique still goes several rows per statement. */
  @Test
  void withoutTheOptionAKeyThatIsNotUniqueStaysMultiRow() throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(UpdateCompareMultiRowTest::duckDb);
    Result r =
        UpdateComparePins.run(databaseMeta, Mode.DEFAULT, Key.NON_UNIQUE, Scenario.LOOKUP_IGNORED)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
  }

  /**
   * A bad row in a statement of several rows, with an error hop and "ignore lookup failure": the
   * statement is run again row by row, the bad row goes to the error hop, and every other row is
   * counted once, from its own update count or from its statement's.
   */
  @Test
  void aFailedStatementIsRecoveredWithExactCounters() throws Exception {
    Result r =
        run(
            Key.UNIQUE,
            Scenario.SKIP_LOOKUP_ERROR_HOP,
            meta -> {
              meta.setSkipLookup(false);
              meta.setErrorIgnored(true);
            },
            run -> {});

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(9L), r.errorKeys());
    assertEquals(List.of("UPD002"), r.errorCodes());
    // Changed: 2, 5, 6, 7, 8, 11, 11. Unchanged: 1, 3, 4, 99 (missing), 2 (again), 12, 10.
    assertEquals(List.of(15L, 7L, 7L, 14L, 1L, 0L), r.counters());
  }

  /**
   * A driver that reports SUCCESS_NO_INFO for a statement of several rows, or more records than it
   * has rows: the rows of that flush are written again one row per statement, so are the next rows,
   * and the counters stay exact.
   */
  @ParameterizedTest
  @EnumSource(
      value = SimulatedBatchDriver.Shape.class,
      names = {"MULTI_ROW_NO_INFO", "MULTI_ROW_TOO_MANY"})
  void aCountThatCantBeTheTotalFallsBackToOneRowPerStatement(SimulatedBatchDriver.Shape shape)
      throws Exception {
    Result r = run(Key.UNIQUE, Scenario.LOOKUP_IGNORED, run -> run.driver(shape));

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), r.counters());
    assertTrue(r.logged("written again one row per statement"), r.basicLog.toString());
  }

  /**
   * Many rows with several statements per flush, a remainder and keys that come again within a
   * flush: the table is the one the rows give applied one by one, in order, and every row is
   * counted as updated when it changed its record at that moment, as skipped otherwise. One row per
   * statement gives the same.
   *
   * <p>A lookup per row is no reference here: in batch mode it compares a row with the committed
   * table, not with the rows that wait in the batch, so a key that changes and then comes back to
   * its stored value within one commit keeps the changed value. That is how Update is, before and
   * after this option.
   */
  @ParameterizedTest
  @EnumSource(Key.class)
  void manyRowsCountAsRowByRow(Key key) throws Exception {
    assertManyRowsCountAsRowByRow(
        UpdateCompareMultiRowTest::duckDb,
        key,
        key == Key.UNIQUE
            ? MultiRowBatch.class.getSimpleName()
            : RecoverableBatch.class.getSimpleName());
  }

  /**
   * {@link #manyRowsCountAsRowByRow} on a database: with 8 rows per statement, where the batch is
   * of the class given, and with 1.
   */
  static void assertManyRowsCountAsRowByRow(
      IDatabaseFactory database, Key key, String multiRowBatchClass) throws Exception {
    List<Object[]> rows = randomRows(300, 9842);
    RowByRow expected = rowByRow(rows, key);

    Many multiRow = many(database, rows, "8", key);
    Many oneRow = many(database, rows, "1", key);

    assertEquals(multiRowBatchClass, multiRow.batchClass());
    assertEquals(RecoverableBatch.class.getSimpleName(), oneRow.batchClass());
    assertEquals(expected.table(), multiRow.table());
    assertEquals(multiRow.table(), oneRow.table());
    assertEquals(expected.updated(), multiRow.result().linesUpdated);
    assertEquals(rows.size() - expected.updated(), multiRow.result().linesSkipped);
    assertEquals(oneRow.result().counters(), multiRow.result().counters());
    assertEquals(oneRow.result().outputKeys(), multiRow.result().outputKeys());
    assertFalse(multiRow.result().logged("written again"));
  }

  /** Rows for the seeded table: ids 1 to 14 (13 and 14 not in the table), few distinct values. */
  static List<Object[]> randomRows(int n, long seed) {
    List<Object[]> rows = new ArrayList<>();
    Random random = new Random(seed);
    for (int i = 0; i < n; i++) {
      long id = 1 + random.nextInt(14);
      String name = random.nextInt(4) == 0 ? null : "n" + random.nextInt(3);
      Long amount = random.nextInt(4) == 0 ? null : (long) random.nextInt(3);
      rows.add(new Object[] {id, name, (long) random.nextInt(2), amount});
    }
    return rows;
  }

  /**
   * The table the rows give applied one by one to the seeded table, and how many rows changed a
   * record of it.
   */
  record RowByRow(List<String> table, long updated) {}

  /**
   * On the unique key (id, k2) a row changes its record when it differs; on the key id it changes
   * every record of its id that differs, and counts once when it changed one.
   */
  static RowByRow rowByRow(List<Object[]> rows, Key key) {
    Map<String, String> table = new TreeMap<>(UpdateCompareMultiRowTest::byKey);
    for (String line : UpdateComparePins.seededLines()) {
      table.put(line.substring(0, line.indexOf(':', line.indexOf(':') + 1)), line);
    }
    long updated = 0;
    for (Object[] row : rows) {
      boolean changed = false;
      for (Object k2 : key == Key.UNIQUE ? List.of(row[2]) : List.of(0L, 1L)) {
        String recordKey = row[0] + ":" + k2;
        String line = recordKey + ":" + row[1] + ":" + row[3];
        if (table.containsKey(recordKey) && !table.get(recordKey).equals(line)) {
          table.put(recordKey, line);
          changed = true;
        }
      }
      if (changed) {
        updated++;
      }
    }
    return new RowByRow(new ArrayList<>(table.values()), updated);
  }

  /** Orders "id:k2" keys as the table query does. */
  private static int byKey(String a, String b) {
    String[] x = a.split(":");
    String[] y = b.split(":");
    int c = Long.compare(Long.parseLong(x[0]), Long.parseLong(y[0]));
    return c != 0 ? c : Long.compare(Long.parseLong(x[1]), Long.parseLong(y[1]));
  }

  record Many(Result result, List<String> table, String batchClass) {}

  static Many many(IDatabaseFactory database, List<Object[]> rows, String rowsPerStatement, Key key)
      throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(database);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                key,
                Scenario.LOOKUP_IGNORED,
                meta -> {
                  compare(meta);
                  meta.setRowsPerStatement(rowsPerStatement);
                })
            .commitSize(50)
            .run(UpdateComparePins.inputRowMeta(), rows);
    assertTrue(r.initialized);
    assertEquals(0, r.errorCount);
    return new Many(
        r, UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET), r.batchClass);
  }
}
