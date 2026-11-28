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

package org.apache.hop.pipeline.transforms.synchronizeaftermerge;

import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.assertRecovered;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.createCycleTarget;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycle;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleCounters;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleLabels;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRecoveredBatchH2Test.cycleTable;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.DELETE;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.INSERT;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.TARGET;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.UPDATE;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.labels;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.range;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.rows;
import static org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.update;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.derby.DerbyDatabaseMeta;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SimulatedBatchDriver.Shape;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeRun.Result;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeScenario.Outcome;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Synchronize after merge with several rows per INSERT, UPDATE and DELETE statement, on the
 * recovered batches. Every row must still reach exactly one stream, in input order, once it is
 * committed or refused, with the error codes, the counters and the table of one row per statement.
 *
 * <ul>
 *   <li>H2 declares a multi-row INSERT and validates MARKS_FAILED_ROWS: its UPDATE and DELETE stay
 *       one row per statement.
 *   <li>{@link #H2_MULTI_ROW}: H2 with a multi-row UPDATE (MERGE) and DELETE (OR of ANDs, IN for
 *       one key column) as well, for MARKS_FAILED_ROWS and, through the connection's option and the
 *       simulated drivers, for the other contracts on all three statements.
 *   <li>DuckDB declares all three and validates LOSES_WHOLE_BATCH.
 *   <li>Derby declares only a multi-row INSERT and validates KEEPS_PREFIX.
 * </ul>
 */
class SynchronizeAfterMergeMultiRowTest {

  static final String H2_MULTI_ROW = "H2_SAM_MULTI_ROW";

  /** H2 with a statement of several rows for each of INSERT, UPDATE and DELETE. */
  @DatabaseMetaPlugin(type = H2_MULTI_ROW, typeDescription = "H2, multi-row UPDATE and DELETE")
  public static class H2MultiRowDatabaseMeta extends H2DatabaseMeta {
    @Override
    public DmlSyntax getDmlSyntax() {
      return DmlSyntax.builder()
          .rowSource(DmlSyntax.RowSource.VALUES)
          .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
          .updateForm(DmlSyntax.UpdateForm.MERGE)
          .deleteForm(DmlSyntax.DeleteForm.OR_OF_ANDS)
          .maxParameters(100_000)
          .build();
    }

    @Override
    public BatchFailureContract getBatchFailureContract() {
      return BatchFailureContract.MARKS_FAILED_ROWS;
    }
  }

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(H2MultiRowDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  enum Db {
    H2,
    H2_MULTI_ROW,
    DUCKDB,
    DERBY;

    /** Whether the dialect has a multi-row UPDATE and DELETE besides the INSERT. */
    boolean allStatements() {
      return this == H2_MULTI_ROW || this == DUCKDB;
    }
  }

  static DatabaseMeta database(Db db, String contract) {
    return database(db, contract, folder);
  }

  /** A new database; a DuckDB file goes to the given folder. */
  static DatabaseMeta database(Db db, String contract, Path duckDbFolder) {
    String unique = "sam" + UUID.randomUUID().toString().replace("-", "");
    DatabaseMeta databaseMeta =
        switch (db) {
          case H2 ->
              new DatabaseMeta(
                  "h2", "H2", "Native", "", "mem:" + unique + ";DB_CLOSE_DELAY=-1", "", "sa", "");
          case H2_MULTI_ROW ->
              new DatabaseMeta(
                  "h2",
                  H2_MULTI_ROW,
                  "Native",
                  "",
                  "mem:" + unique + ";DB_CLOSE_DELAY=-1",
                  "",
                  "sa",
                  "");
          case DUCKDB ->
              new DatabaseMeta(
                  "duckdb",
                  "DuckDB",
                  "Native",
                  "",
                  duckDbFolder.resolve(unique + ".duckdb").toString(),
                  "",
                  "",
                  "");
          case DERBY ->
              new DatabaseMeta(
                  "derby", "DERBY", "Native", "", "memory:" + unique + ";create=true", "", "", "");
        };
    if (contract != null) {
      databaseMeta.setBatchFailureContractOverride(contract);
    }
    return databaseMeta;
  }

  static SynchronizeAfterMergeRun rowsPerStatement(SynchronizeAfterMergeRun run, int rows) {
    return run.rowsPerStatement(rows);
  }

  /** The class of the batch of each statement of the target table. */
  static List<String> batchClasses(Result r, String table) {
    List<String> classes = new ArrayList<>();
    for (String statement : new String[] {INSERT, UPDATE, DELETE}) {
      classes.add(r.batchClasses.getOrDefault(table + statement, "-"));
    }
    return classes;
  }

  // ----------------------------------------------------------------------------------------------
  // The pinned runs, at 100 rows per statement
  // ----------------------------------------------------------------------------------------------

  static Stream<Arguments> pinned() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : new Db[] {Db.H2, Db.H2_MULTI_ROW, Db.DUCKDB}) {
      for (SynchronizeAfterMergeScenario scenario : SynchronizeAfterMergeScenario.values()) {
        arguments.add(Arguments.of(db, scenario));
      }
    }
    return arguments.stream();
  }

  /**
   * Every run of SynchronizeAfterMergeOneRowPathTest on the recovered batches gives the same line
   * at 100 rows per statement: the same tables, rows, order, moments, error codes and counters,
   * also for values that can't be bound: every row is bound when it arrives, as with one row per
   * statement.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("pinned")
  void thePinnedRunsGiveTheSameLine(Db db, SynchronizeAfterMergeScenario scenario)
      throws Exception {
    Outcome outcome =
        scenario.outcome(name -> database(db, null), run -> rowsPerStatement(run, 100));

    String pinned =
        SynchronizeAfterMergeOneRowPathTest.EXPECTED.get(
            (db == Db.DUCKDB ? "DUCKDB" : "H2") + " RECOVERED " + scenario);
    assertEquals(pinned, outcome.line());

    Result r = outcome.result();
    if (scenario == SynchronizeAfterMergeScenario.CLEAN) {
      // Nothing fails, so no row is run again on its own
      assertFalse(r.fallbackRows.isEmpty());
      for (Map.Entry<String, Long> fallback : r.fallbackRows.entrySet()) {
        assertEquals(0L, fallback.getValue(), fallback.getKey());
      }
    }
    if (scenario != SynchronizeAfterMergeScenario.NO_BATCH) {
      for (Map.Entry<String, String> batch : r.batchClasses.entrySet()) {
        boolean multiRow = batch.getKey().endsWith(INSERT) || db.allStatements();
        assertEquals(
            multiRow ? "MultiRowBatch" : "RecoverableBatch", batch.getValue(), batch.getKey());
      }
    } else {
      assertTrue(r.batchClasses.isEmpty());
    }
  }

  // ----------------------------------------------------------------------------------------------
  // Every contract
  // ----------------------------------------------------------------------------------------------

  /** A database, a contract on the connection (null: its own) and a simulated driver. */
  record Setup(Db db, String contract, Shape driver) {
    @Override
    public String toString() {
      return db
          + (contract == null ? "" : " " + contract)
          + (driver == null ? "" : " on " + driver.name());
    }
  }

  static Stream<Setup> setups() {
    return Stream.of(
        new Setup(Db.H2, null, null),
        new Setup(Db.H2_MULTI_ROW, null, null),
        new Setup(Db.H2_MULTI_ROW, null, Shape.PREFIX_WITHOUT_COUNTS),
        new Setup(Db.H2_MULTI_ROW, "KEEPS_PREFIX", Shape.KEEPS_PREFIX),
        new Setup(Db.H2_MULTI_ROW, "KEEPS_PREFIX", null),
        new Setup(Db.H2_MULTI_ROW, "LOSES_WHOLE_BATCH", null),
        new Setup(Db.H2_MULTI_ROW, "LOSES_WHOLE_BATCH", Shape.PREFIX_WITHOUT_COUNTS),
        new Setup(Db.DUCKDB, null, null),
        new Setup(Db.DERBY, null, null));
  }

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    setups()
        .forEach(
            setup -> {
              for (int[] sizes : new int[][] {{1, 100}, {5, 2}, {5, 3}, {100, 4}, {100, 100}}) {
                for (long[] bad : SynchronizeAfterMergeRecoveredBatchH2Test.BAD_SETS) {
                  arguments.add(Arguments.of(setup, sizes[0], sizes[1], bad));
                }
              }
            });
    return arguments.stream();
  }

  /**
   * The refused rows of every statement go to the error hop with SUYNC002 and the others are
   * written, in input order, after their commit, whatever the contract, the commit size and the
   * rows per statement.
   */
  @ParameterizedTest(name = "{0}, commit size {1}, {2} rows per statement, bad rows {3}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(
      Setup setup, int commitSize, int rowsPerStatement, long[] bad) throws Exception {
    DatabaseMeta db = database(setup.db(), setup.contract());
    createCycleTarget(db, bad);

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(db)
                    .driver(setup.driver())
                    .batch(true)
                    .errorHop(true)
                    .commitSize(commitSize)
                    .watchCommits(),
                rowsPerStatement)
            .run(cycle(bad));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(cycleLabels(false, bad), r.outputLabels());
    assertEquals(cycleLabels(true, bad), r.errorLabels());
    assertEquals(Collections.nCopies(bad.length, "SUYNC002"), r.errorCodes());
    assertEquals(cycleTable(bad), SynchronizeAfterMergeRun.table(db));
    assertEquals(cycleCounters(bad), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertRecovered(r);
    String multiRow = "MultiRowBatch";
    String oneRow = "RecoverableBatch";
    String statements = setup.db().allStatements() ? multiRow : oneRow;
    assertEquals(List.of(multiRow, statements, statements), batchClasses(r, TARGET));
  }

  /** Without an error hop a failed batch of several rows per statement rolls back and stops. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void withoutAnErrorHopAFailedBatchIsRolledBackAndStops(Setup setup) throws Exception {
    DatabaseMeta db = database(setup.db(), setup.contract());
    SynchronizeAfterMergeRun.createTarget(db, TARGET, range(1, 10));

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(db)
                    .driver(setup.driver())
                    .batch(true)
                    .errorHop(false)
                    .commitSize(4)
                    .watchCommits(),
                100)
            .run(SynchronizeAfterMergeBatchBehaviourH2Test.updates(9));

    assertEquals(labels("u1", "u2", "u3", "u4", "u5", "u6", "u7", "u8"), r.outputLabels());
    assertEquals(
        List.of("1:r1", "2:r2", "3:r3", "4:r4", "5:r5", "6:r6", "7:r7", "8:r8", "9:x", "10:x"),
        SynchronizeAfterMergeRun.table(db));
    assertEquals(1, r.errorCount);
    assertTrue(r.stopped);
    assertEquals(labels(), r.passedOnBeforeTheirCommit());
    assertTrue(r.loggedError("Error running the update batch of table [target]"));
  }

  // ----------------------------------------------------------------------------------------------
  // One key in several rows
  // ----------------------------------------------------------------------------------------------

  static Stream<Arguments> orderCases() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : new Db[] {Db.H2_MULTI_ROW, Db.DUCKDB}) {
      for (boolean errorHop : new boolean[] {true, false}) {
        for (boolean lookup : new boolean[] {false, true}) {
          for (int commitSize : new int[] {100, 2}) {
            for (String name :
                SynchronizeAfterMergeStatementOrderH2Test.CASES.keySet().stream()
                    .sorted()
                    .toList()) {
              arguments.add(Arguments.of(db, errorHop, lookup, commitSize, name));
            }
          }
        }
      }
    }
    return arguments.stream();
  }

  /**
   * The statements of one key end as they would row by row: within a statement a repeated key
   * starts a new statement of the batch, across the statements the batches run first.
   */
  @ParameterizedTest(name = "{0}, error hop {1}, lookup {2}, commit size {3}: {4}")
  @MethodSource("orderCases")
  void operationsOnOneKeyRunInInputOrder(
      Db db, boolean errorHop, boolean lookup, int commitSize, String name) throws Exception {
    DatabaseMeta databaseMeta = database(db, null);
    SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 2);

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(errorHop)
                    .lookup(lookup)
                    .commitSize(commitSize),
                100)
            .run(SynchronizeAfterMergeStatementOrderH2Test.CASES.get(name));

    if (lookup) {
      // A key that isn't there is refused before it reaches a batch: compare with one row per
      // statement.
      DatabaseMeta one = database(db, null);
      SynchronizeAfterMergeRun.createTarget(one, TARGET, 2);
      Result oneRow =
          SynchronizeAfterMergeRun.on(one)
              .batch(true)
              .errorHop(errorHop)
              .lookup(true)
              .commitSize(commitSize)
              .run(SynchronizeAfterMergeStatementOrderH2Test.CASES.get(name));
      assertEquals(
          SynchronizeAfterMergeRun.table(one), SynchronizeAfterMergeRun.table(databaseMeta));
      assertEquals(oneRow.outputLabels(), r.outputLabels());
      assertEquals(oneRow.errorLabels(), r.errorLabels());
      assertEquals(oneRow.errorCodes(), r.errorCodes());
      assertEquals(oneRow.counters(), r.counters());
      return;
    }
    List<String> expected = SynchronizeAfterMergeStatementOrderH2Test.inInputOrder(name, errorHop);
    if (expected == SynchronizeAfterMergeStatementOrderH2Test.FAILS) {
      assertEquals(1, r.errorCount);
      assertEquals(List.of("2:x"), SynchronizeAfterMergeRun.table(databaseMeta));
    } else {
      assertEquals(0, r.errorCount);
      assertEquals(expected, SynchronizeAfterMergeRun.table(databaseMeta));
    }
  }

  /**
   * Updates of one key within one batch: each repeat starts a new statement, so the last one wins,
   * as row by row.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Db.class,
      names = {"H2_MULTI_ROW", "DUCKDB"})
  void aRepeatedKeyStartsANewStatement(Db db) throws Exception {
    DatabaseMeta databaseMeta = database(db, null);
    SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 1, 2, 3);
    List<Object[]> rows = new ArrayList<>();
    for (int round = 0; round < 5; round++) {
      for (long id = 1; id <= 3; id++) {
        rows.add(SynchronizeAfterMergeRun.named(update(id), "n" + id + "-" + round));
      }
    }

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(true)
                    .commitSize(100),
                100)
            .run(rows);

    assertEquals(
        List.of("1:n1-4", "2:n2-4", "3:n3-4"), SynchronizeAfterMergeRun.table(databaseMeta));
    assertEquals(15, r.output.size());
    assertEquals("MultiRowBatch", r.batchClasses.get(TARGET + UPDATE));
    // Five chunks of keys 1, 2 and 3, each sent as a statement of 2 rows and one of 1; none of
    // the rows is run again on its own
    assertEquals(10L, r.statements.get(TARGET + UPDATE));
    assertEquals(0L, r.fallbackRows.get(TARGET + UPDATE));
  }

  // ----------------------------------------------------------------------------------------------
  // What a statement of several rows needs
  // ----------------------------------------------------------------------------------------------

  /**
   * A key condition that is not = keeps the UPDATE and the DELETE at one row per statement, the
   * INSERT not; the detailed log says why. (IS NULL, IS NOT NULL and BETWEEN would do as well, but
   * they fail with one row per statement already: the transform binds the wrong number of key
   * values for them.)
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Db.class,
      names = {"H2_MULTI_ROW", "DUCKDB"})
  void aKeyConditionThatIsNotEqualityWritesOneRow(Db db) throws Exception {
    DatabaseMeta databaseMeta = database(db, null);
    SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 1, 2, 3, 4, 5, 6);
    SynchronizeAfterMergeRun.refer(databaseMeta, TARGET, 5);

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(true)
                    .commitSize(100)
                    .configure(
                        meta -> {
                          // id >= id AND id <= id: an equality, but not written with =
                          meta.getLookup().getKeyConditions().get(0).setCondition(">=");
                          SynchronizeAfterMergeMeta.KeyCondition upTo =
                              new SynchronizeAfterMergeMeta.KeyCondition();
                          upTo.setColumnName("id");
                          upTo.setCondition("<=");
                          upTo.setFieldName("id");
                          upTo.setFieldName2("");
                          meta.getLookup().getKeyConditions().add(upTo);
                        }),
                100)
            .run(SynchronizeAfterMergeBatchBehaviourH2Test.mixedRows());

    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_WRITTEN, r.outputLabels());
    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_FAILED, r.errorLabels());
    assertEquals(
        SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_DONE,
        SynchronizeAfterMergeRun.table(databaseMeta));
    assertEquals(
        List.of("MultiRowBatch", "RecoverableBatch", "RecoverableBatch"), batchClasses(r, TARGET));
    assertTrue(
        r.loggedDetailed(
            "Writing one row per UPDATE statement into table target instead of 100: a key"
                + " condition is >=, not ="),
        String.join("\n", r.detailedLog));
    assertTrue(r.loggedDetailed("Writing up to 100 rows per INSERT statement into table target"));
  }

  /** An UPDATE that sets a key column writes one row per statement; the DELETE doesn't care. */
  @Test
  void anUpdateOfAKeyColumnWritesOneRow() throws Exception {
    DatabaseMeta databaseMeta = database(Db.DUCKDB, null);
    SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 1, 2, 3, 4, 5, 6);
    SynchronizeAfterMergeRun.refer(databaseMeta, TARGET, 5);

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(true)
                    .commitSize(3)
                    .configure(meta -> meta.getLookup().getValueUpdates().get(0).setUpdate(true)),
                100)
            .run(SynchronizeAfterMergeBatchBehaviourH2Test.mixedRows());

    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_WRITTEN, r.outputLabels());
    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_FAILED, r.errorLabels());
    assertEquals(
        SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_DONE,
        SynchronizeAfterMergeRun.table(databaseMeta));
    assertEquals(
        List.of("MultiRowBatch", "RecoverableBatch", "MultiRowBatch"), batchClasses(r, TARGET));
    assertTrue(r.loggedDetailed("the update sets key column id"));
  }

  /** Derby declares a multi-row INSERT only: its UPDATE and DELETE write one row per statement. */
  @Test
  void derbyWritesOneRowPerUpdateAndDelete() throws Exception {
    DatabaseMeta databaseMeta = database(Db.DERBY, null);
    SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 1, 2, 3, 4, 5, 6);
    SynchronizeAfterMergeRun.refer(databaseMeta, TARGET, 5);

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(true)
                    .commitSize(100),
                100)
            .run(SynchronizeAfterMergeBatchBehaviourH2Test.mixedRows());

    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_WRITTEN, r.outputLabels());
    assertEquals(SynchronizeAfterMergeBatchBehaviourH2Test.MIXED_FAILED, r.errorLabels());
    assertEquals(Collections.nCopies(3, "SUYNC002"), r.errorCodes());
    assertEquals(
        List.of("MultiRowBatch", "RecoverableBatch", "RecoverableBatch"), batchClasses(r, TARGET));
    assertEquals(
        Map.of(TARGET + INSERT, 100, TARGET + UPDATE, 1, TARGET + DELETE, 1),
        Map.copyOf(r.rowsPerStatement));
    assertTrue(r.loggedDetailed("Writing one row per UPDATE statement into table target"));
    assertTrue(r.loggedDetailed("Writing one row per DELETE statement into table target"));
  }

  // ----------------------------------------------------------------------------------------------
  // A key of two columns
  // ----------------------------------------------------------------------------------------------

  /** id (Integer), name (String), op (String), part (Integer). */
  static IRowMeta compositeRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaString("op"));
    rowMeta.addValueMeta(new ValueMetaInteger("part"));
    return rowMeta;
  }

  /** Looks rows up by id and part, and inserts part. */
  static void byIdAndPart(SynchronizeAfterMergeMeta meta) {
    SynchronizeAfterMergeMeta.KeyCondition part = new SynchronizeAfterMergeMeta.KeyCondition();
    part.setColumnName("part");
    part.setCondition("=");
    part.setFieldName("part");
    part.setFieldName2("");
    meta.getLookup().getKeyConditions().add(part);
    SynchronizeAfterMergeMeta.ValueUpdate value = new SynchronizeAfterMergeMeta.ValueUpdate();
    value.setColumnName("part");
    value.setFieldName("part");
    value.setUpdate(false);
    meta.getLookup().getValueUpdates().add(value);
  }

  static Object[] composite(Object[] row) {
    return new Object[] {row[0], row[1], row[2], ((Long) row[0]) % 2};
  }

  /**
   * With a key of two columns the DELETE of several rows is an OR of ANDs (H2), a row value IN list
   * (DuckDB); the UPDATE matches both columns.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Db.class,
      names = {"H2_MULTI_ROW", "DUCKDB"})
  void aKeyOfTwoColumns(Db db) throws Exception {
    DatabaseMeta databaseMeta = database(db, null);
    StringBuilder seed = new StringBuilder();
    for (long id = 1; id <= 12; id++) {
      if (!INSERT.equals(SynchronizeAfterMergeRecoveredBatchH2Test.operation(id)) || id == 8) {
        seed.append(seed.isEmpty() ? "" : ", ").append("(").append(id).append(", ");
        seed.append(id % 2).append(", 'x')");
      }
    }
    SynchronizeAfterMergeRun.execute(
        databaseMeta,
        "CREATE TABLE "
            + TARGET
            + " (id BIGINT NOT NULL, part BIGINT NOT NULL, name VARCHAR(20) NOT NULL CHECK (name <>"
            + " 'bad'), PRIMARY KEY (id, part))",
        "INSERT INTO " + TARGET + " (id, part, name) VALUES " + seed);
    List<Object[]> rows = new ArrayList<>();
    for (Object[] row : cycle(12, new long[] {4})) {
      rows.add(composite(row));
    }

    Result r =
        rowsPerStatement(
                SynchronizeAfterMergeRun.on(databaseMeta)
                    .batch(true)
                    .errorHop(true)
                    .commitSize(100)
                    .configure(SynchronizeAfterMergeMultiRowTest::byIdAndPart),
                100)
            .run(compositeRowMeta(), rows);

    // i8 is in the table already, u4 sets the name the table refuses
    assertEquals(labels("u4", "i8"), r.errorLabels());
    assertEquals(
        List.of("1:r1", "2:r2", "4:x", "5:r5", "7:r7", "8:x", "10:r10", "11:r11"),
        SynchronizeAfterMergeRun.table(databaseMeta));
    assertEquals(10, r.output.size());
    assertEquals(
        List.of("MultiRowBatch", "MultiRowBatch", "MultiRowBatch"), batchClasses(r, TARGET));
  }

  // ----------------------------------------------------------------------------------------------
  // Values that can't be bound
  // ----------------------------------------------------------------------------------------------

  /**
   * Without an error hop a value that can't be bound stops the transform when the row arrives, with
   * the same error log as one row per statement.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Db.class,
      names = {"H2_MULTI_ROW", "DUCKDB"})
  void withoutAnErrorHopAValueThatCantBeBoundStops(Db db) throws Exception {
    List<List<String>> errorLogs = new ArrayList<>();
    for (int rowsPerStatement : new int[] {100, 1}) {
      DatabaseMeta databaseMeta = database(db, null);
      SynchronizeAfterMergeRun.createTarget(databaseMeta, TARGET, 1, 2, 3);

      Result r =
          rowsPerStatement(
                  SynchronizeAfterMergeRun.on(databaseMeta)
                      .batch(true)
                      .errorHop(false)
                      .commitSize(100),
                  rowsPerStatement)
              .run(SynchronizeAfterMergeScenario.unbound(rows(update(1), update(2), update(3)), 2));

      assertEquals(1, r.errorCount);
      assertTrue(r.stopped);
      assertEquals(labels(), r.outputLabels());
      assertEquals(List.of("1:x", "2:x", "3:x"), SynchronizeAfterMergeRun.table(databaseMeta));
      // With one row per statement the message is the HopValueException of the value that can't
      // be shown either, as it was
      assertFalse(r.errorLog.isEmpty());
      errorLogs.add(r.errorLog);
    }
    assertEquals(errorLogs.get(1), errorLogs.get(0));
  }
}
