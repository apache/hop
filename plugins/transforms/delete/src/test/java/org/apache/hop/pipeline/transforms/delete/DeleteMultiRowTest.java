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

import static org.apache.hop.pipeline.transforms.delete.DeleteBatchBehaviourH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.delete.DeleteBatchBehaviourH2Test.assertRecovered;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.counters;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.ids;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.idsWithout;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.remaining;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.databases.derby.DerbyDatabaseMeta;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.delete.DeleteRecoveredPathPinsTest.Condition;
import org.apache.hop.pipeline.transforms.delete.DeleteRecoveredPathPinsTest.Db;
import org.apache.hop.pipeline.transforms.delete.DeleteRecoveredPathPinsTest.Outcome;
import org.apache.hop.pipeline.transforms.delete.DeleteRun.Result;
import org.apache.hop.pipeline.transforms.delete.SimulatedBatchDriver.Shape;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Delete with several rows per DELETE statement on the recovered batch path. Every row must still
 * reach exactly one stream, in input order, once its delete is committed or refused; the table must
 * have lost exactly the rows on the main output, and the counters and error codes must be those of
 * one row per statement.
 *
 * <p>On H2 declaring a DELETE of several rows (H2 itself doesn't: it is faster without), with its
 * own contract MARKS_FAILED_ROWS and with the other contracts on the connection and a simulated
 * driver; on DuckDB (LOSES_WHOLE_BATCH, row value IN lists); and on embedded Derby, which declares
 * no DELETE of several rows and so deletes one row per statement.
 */
class DeleteMultiRowTest {

  /** The type of {@link MultiRowH2DatabaseMeta}. */
  static final String MULTI_ROW_H2 = "H2_DELETE_MULTI_ROW";

  /** H2 declaring a DELETE of several rows: one key IN a list, several as row values IN a list. */
  @DatabaseMetaPlugin(type = MULTI_ROW_H2, typeDescription = "H2 with a multi-row DELETE")
  public static class MultiRowH2DatabaseMeta extends H2DatabaseMeta {
    @Override
    public BatchFailureContract getBatchFailureContract() {
      return BatchFailureContract.MARKS_FAILED_ROWS;
    }

    @Override
    public DmlSyntax getDmlSyntax() {
      return DmlSyntax.builder()
          .rowSource(DmlSyntax.RowSource.VALUES)
          .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
          .deleteForm(DmlSyntax.DeleteForm.ROW_VALUE_IN)
          .maxParameters(100_000)
          .build();
    }
  }

  static final Consumer<DeleteMeta> HUNDRED = meta -> meta.setRowsPerStatement("100");

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(MultiRowH2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    // The pins share the folder for their DuckDB files.
    DeleteRecoveredPathPinsTest.folder = folder;
  }

  /** The databases that declare a DELETE of several rows. */
  static Stream<Db> multiRowDbs() {
    return Stream.of(Db.H2_MULTI_ROW, Db.DUCKDB);
  }

  static DatabaseMeta database(Db db) {
    return DeleteRecoveredPathPinsTest.database(db);
  }

  static void assertMultiRow(Outcome o, int rowsPerStatement) {
    assertEquals(MultiRowBatch.class.getSimpleName(), o.batchClass());
    assertEquals(rowsPerStatement, o.rowsPerStatement());
  }

  static void assertOneRow(Outcome o) {
    assertEquals(RecoverableBatch.class.getSimpleName(), o.batchClass());
    assertEquals(1, o.rowsPerStatement());
  }

  // ----------------------------------------------------------------------------------------------
  // The pinned scenarios at 100 rows per statement: the same outcome, row for row
  // ----------------------------------------------------------------------------------------------

  @ParameterizedTest
  @MethodSource("multiRowDbs")
  void compositeKeys(Db db) throws Exception {
    Outcome hundred = DeleteRecoveredPathPinsTest.compositeKeys(database(db), HUNDRED);
    DeleteRecoveredPathPinsTest.assertCompositeKeys(hundred);
    // A flush holds a commit's worth of rows, so no statement carries more.
    assertMultiRow(hundred, 4);
    Outcome one =
        DeleteRecoveredPathPinsTest.compositeKeys(
            database(db), DeleteRecoveredPathPinsTest.ONE_ROW);
    assertEquals(one.observable(), hundred.observable());
  }

  @ParameterizedTest
  @MethodSource("multiRowDbs")
  void singleKey(Db db) throws Exception {
    Outcome hundred = DeleteRecoveredPathPinsTest.singleKey(database(db), HUNDRED);
    DeleteRecoveredPathPinsTest.assertSingleKey(hundred);
    assertMultiRow(hundred, 4);
    Outcome one =
        DeleteRecoveredPathPinsTest.singleKey(database(db), DeleteRecoveredPathPinsTest.ONE_ROW);
    assertEquals(one.observable(), hundred.observable());
  }

  /**
   * A key that can't be bound is still found when its row arrives, also when the statements are
   * only bound when the batch runs: without an error hop the transform stops at that row, as it
   * does with one row per statement.
   */
  @ParameterizedTest
  @MethodSource("multiRowDbs")
  void unboundKeyWithoutErrorHop(Db db) throws Exception {
    Outcome hundred = DeleteRecoveredPathPinsTest.unboundKeyWithoutErrorHop(database(db), HUNDRED);
    DeleteRecoveredPathPinsTest.assertUnboundKeyWithoutErrorHop(hundred);
    assertMultiRow(hundred, 4);
    Outcome one =
        DeleteRecoveredPathPinsTest.unboundKeyWithoutErrorHop(
            database(db), DeleteRecoveredPathPinsTest.ONE_ROW);
    assertEquals(one.observable(), hundred.observable());
  }

  static Stream<Arguments> dbAndCondition() {
    List<Arguments> arguments = new ArrayList<>();
    multiRowDbs()
        .forEach(
            db -> {
              for (Condition condition : Condition.values()) {
                arguments.add(Arguments.of(db, condition));
              }
            });
    return arguments.stream();
  }

  /** A condition other than "=", or "=" twice on one column: one row per statement, as before. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("dbAndCondition")
  void conditionsOtherThanEqualsDeleteOneRowPerStatement(Db db, Condition condition)
      throws Exception {
    Outcome hundred = DeleteRecoveredPathPinsTest.condition(database(db), condition, HUNDRED);
    DeleteRecoveredPathPinsTest.assertCondition(condition, hundred);
    assertOneRow(hundred);
    Outcome one =
        DeleteRecoveredPathPinsTest.condition(
            database(db), condition, DeleteRecoveredPathPinsTest.ONE_ROW);
    assertEquals(one, hundred);
  }

  // ----------------------------------------------------------------------------------------------
  // Every contract
  // ----------------------------------------------------------------------------------------------

  /** A contract on the connection (null: the dialect's own), a simulated driver (null: none). */
  record Setup(Db db, String contract, Shape driver) {
    @Override
    public String toString() {
      return db
          + " "
          + (contract == null ? "own contract" : contract)
          + (driver == null ? "" : " on " + driver.name());
    }
  }

  static Stream<Setup> setups() {
    return Stream.of(
        new Setup(Db.H2_MULTI_ROW, null, null),
        new Setup(Db.H2_MULTI_ROW, null, Shape.PREFIX_WITHOUT_COUNTS),
        new Setup(Db.H2_MULTI_ROW, "KEEPS_PREFIX", Shape.KEEPS_PREFIX),
        new Setup(Db.H2_MULTI_ROW, "KEEPS_PREFIX", null),
        new Setup(Db.H2_MULTI_ROW, "LOSES_WHOLE_BATCH", null),
        new Setup(Db.H2_MULTI_ROW, "LOSES_WHOLE_BATCH", Shape.PREFIX_WITHOUT_COUNTS),
        new Setup(Db.DUCKDB, null, null));
  }

  static DatabaseMeta target(Setup setup, int n, long... referenced) throws Exception {
    DatabaseMeta databaseMeta;
    if (setup.db() == Db.DUCKDB) {
      databaseMeta =
          new DatabaseMeta(
              "duckdb",
              "DuckDB",
              "Native",
              "",
              folder.resolve(UUID.randomUUID() + ".duckdb").toString(),
              "",
              "",
              "");
      DeleteRun.createTarget(databaseMeta, n, referenced);
    } else {
      databaseMeta = DeleteBatchBehaviourH2Test.target(setup.db().type, n, referenced);
    }
    if (setup.contract() != null) {
      databaseMeta.setBatchFailureContractOverride(setup.contract());
    }
    return databaseMeta;
  }

  static DeleteRun recovered(DatabaseMeta db, Setup setup) {
    return DeleteRun.on(db)
        .driver(setup.driver())
        .batch(true)
        .errorHop(true)
        .configure(HUNDRED)
        .watchCommits();
  }

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    long[][] badSets = {
      {}, {1}, {3}, {5}, {6}, {10}, {3, 4}, {2, 7}, {1, 2, 3, 4, 5}, {1, 5, 6, 10}, {4, 5, 6, 7}
    };
    setups()
        .forEach(
            setup -> {
              for (int commitSize : new int[] {2, 5, 10}) {
                for (long[] bad : badSets) {
                  arguments.add(Arguments.of(setup, commitSize, bad));
                }
              }
            });
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0}, commit size {1}, bad rows {2}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(Setup setup, int commitSize, long[] bad)
      throws Exception {
    DatabaseMeta db = target(setup, 10, bad);

    Result r = recovered(db, setup).commitSize(commitSize).run(rows(10));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(idsWithout(10, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(Collections.nCopies(bad.length, "DEL002"), r.errorCodes());
    assertEquals(ids(bad), remaining(db));
    assertEquals(counters(10, 10 - bad.length, 10 - bad.length, bad.length), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertRecovered(r);
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(commitSize, r.rowsPerStatement);
  }

  /**
   * The rows leave a batch at a time, after its commit, as with one row per statement; a batch cut
   * short by the end of the input runs then.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void theRowsOfABatchLeaveTogether(Setup setup) throws Exception {
    DatabaseMeta db = target(setup, 10, 3, 9);

    Result r = recovered(db, setup).commitSize(4).run(rows(10));

    assertEquals(List.of(0, 0, 0, 0, 3, 3, 3, 3, 7, 7, 7), r.outputSizeAtRead);
    assertEquals(List.of(0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1), r.errorSizeAtRead);
    assertEquals(idsWithout(10, 3, 9), r.outputKeys());
    assertEquals(ids(3, 9), r.errorKeys());
    assertEquals(ids(3, 9), remaining(db));
    assertEquals(counters(10, 8, 8, 2), r.counters());
    assertPassedOnAfterTheCommit(r);
  }

  /**
   * Without an error hop a failed statement is rolled back and stops the transform, whatever the
   * contract: only the rows of the batches committed before it were passed on and counted.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void withoutAnErrorHopAFailedBatchIsRolledBackAndStops(Setup setup) throws Exception {
    DatabaseMeta db = target(setup, 10, 7);

    Result r =
        DeleteRun.on(db)
            .driver(setup.driver())
            .batch(true)
            .errorHop(false)
            .configure(HUNDRED)
            .commitSize(4)
            .watchCommits()
            .run(rows(10));

    assertEquals(ids(1, 2, 3, 4), r.outputKeys());
    assertEquals(ids(5, 6, 7, 8, 9, 10), remaining(db));
    assertEquals(1, r.errorCount);
    assertTrue(r.stopped);
    assertEquals(counters(8, 4, 4, 0), r.counters());
    assertEquals(ids(), r.passedOnBeforeTheirCommit());
    assertTrue(
        r.errorLog.stream()
            .anyMatch(line -> line.contains("Error deleting a batch of rows in table")));
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
  }

  /** At the end of a single-threaded iteration a failed batch is recovered like any other. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void batchCompleteRecoversTheBatch(Setup setup) throws Exception {
    DatabaseMeta db = target(setup, 5, 2, 4);
    List<List<Object>> remainingAtBatchComplete = new ArrayList<>();

    Result r =
        recovered(db, setup)
            .commitSize(100)
            .afterRow(
                (processed, transform) -> {
                  if (processed == 3) {
                    transform.batchComplete();
                    remainingAtBatchComplete.add(remaining(db));
                  }
                })
            .run(rows(5));

    assertEquals(List.of(ids(2, 4, 5)), remainingAtBatchComplete);
    assertEquals(List.of(0, 0, 0, 2, 2, 2), r.outputSizeAtRead);
    assertEquals(ids(1, 3, 5), r.outputKeys());
    assertEquals(ids(2, 4), r.errorKeys());
    assertEquals(ids(2, 4), remaining(db));
    assertEquals(counters(5, 3, 3, 2), r.counters());
    assertPassedOnAfterTheCommit(r);
  }

  /** A transform that fails drops the rows of its batch: none of them is deleted. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void aFailedTransformDropsItsBatch(Setup setup) throws Exception {
    DatabaseMeta db = target(setup, 10);

    Result r =
        recovered(db, setup)
            .commitSize(5)
            .afterRow(
                (processed, transform) -> {
                  if (processed == 7) {
                    transform.setErrors(1);
                    transform.stopAll();
                  }
                })
            .run(rows(10));

    assertEquals(idsWithout(5), r.outputKeys());
    assertEquals(ids(6, 7, 8, 9, 10), remaining(db));
    assertEquals(counters(7, 5, 5, 0), r.counters());
    assertTrue(r.errorLog.stream().anyMatch(line -> line.startsWith("2 rows of the batch")));
  }

  /** Many rows: full statements of the commit size, and a rest in smaller ones. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void aLargerRunWithARest(Setup setup) throws Exception {
    long[] bad = {1, 150, 151, 999, 1234, 2500};
    DatabaseMeta db = target(setup, 2500, bad);

    Result r = recovered(db, setup).commitSize(1000).run(rows(2500));

    assertEquals(idsWithout(2500, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(ids(bad), remaining(db));
    assertEquals(counters(2500, 2494, 2494, 6), r.counters());
    assertEquals(100, r.rowsPerStatement);
    assertTrue(r.fallbackRows >= bad.length);
  }

  /** Without failures every statement but the last of a flush carries 100 rows. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("setups")
  void aCleanRunWritesFullStatements(Setup setup) throws Exception {
    DatabaseMeta db = target(setup, 2537);

    Result r = recovered(db, setup).commitSize(1000).run(rows(2537));

    assertEquals(idsWithout(2537), r.outputKeys());
    assertEquals(ids(), remaining(db));
    assertEquals(counters(2537, 2537, 2537, 0), r.counters());
    // 1000 + 1000 + 537 rows: 10 + 10 + 5 statements of 100, then 32 + 4 + 1
    assertEquals(28, r.statements);
    assertEquals(0, r.fallbackRows);
  }

  // ----------------------------------------------------------------------------------------------
  // When one row per statement is used, and the detailed log
  // ----------------------------------------------------------------------------------------------

  private static Result detailedRun(DatabaseMeta db, Consumer<DeleteMeta> configure, int commit)
      throws Exception {
    return DeleteRun.on(db)
        .batch(true)
        .errorHop(true)
        .commitSize(commit)
        .configure(configure)
        .logLevel(LogLevel.DETAILED)
        .run(rows(3));
  }

  private static boolean logged(Result r, String text) {
    return r.detailedLog.stream().anyMatch(line -> line.contains(text));
  }

  @Test
  void theRowsPerStatementAreLogged() throws Exception {
    Result r = detailedRun(target(new Setup(Db.H2_MULTI_ROW, null, null), 3), HUNDRED, 10);

    assertEquals(10, r.rowsPerStatement);
    assertTrue(logged(r, "Deleting up to 10 rows per statement"), r.detailedLog.toString());
    assertTrue(logged(r, "IN ("), r.detailedLog.toString());
  }

  /** H2 itself declares no DELETE of several rows: it is faster with one row per statement. */
  @Test
  void aDialectWithoutAMultiRowDeleteDeletesOneRowPerStatement() throws Exception {
    Result r = detailedRun(DeleteBatchBehaviourH2Test.target("H2", 3), HUNDRED, 10);

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertTrue(
        logged(r, "Deleting one row per statement instead of 100"), r.detailedLog.toString());
    assertEquals(ids(1, 2, 3), r.outputKeys());
  }

  /** Embedded Derby (KEEPS_PREFIX) declares no DELETE of several rows either. */
  @Test
  void derbyDeletesOneRowPerStatement() throws Exception {
    DatabaseMeta db = DeleteRecoveredBatchDerbyTest.target(10, 2, 7);

    Result r =
        DeleteRun.on(db)
            .batch(true)
            .errorHop(true)
            .commitSize(4)
            .configure(HUNDRED)
            .logLevel(LogLevel.DETAILED)
            .watchCommits()
            .run(rows(10));

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertEquals(1, r.rowsPerStatement);
    assertTrue(
        logged(r, "declares no statement of several rows for DELETE"), r.detailedLog.toString());
    assertEquals(idsWithout(10, 2, 7), r.outputKeys());
    assertEquals(ids(2, 7), r.errorKeys());
    assertEquals(ids(2, 7), remaining(db));
    assertPassedOnAfterTheCommit(r);
  }

  static Stream<Arguments> oneRowReasons() {
    return Stream.of(
        Arguments.of(
            "a condition other than =",
            (Consumer<DeleteMeta>)
                meta -> meta.getLookup().getFields().get(0).setKeyCondition(">="),
            10,
            "is matched with \">=\", not \"=\""),
        Arguments.of(
            "the same column twice",
            (Consumer<DeleteMeta>)
                meta -> meta.getLookup().getFields().add(new DeleteKeyField("ID", "=", "id", null)),
            10,
            "column [ID] has more than one key"),
        Arguments.of(
            "a commit size of 1", (Consumer<DeleteMeta>) meta -> {}, 1, "the commit size is 1"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("oneRowReasons")
  void whyOneRowPerStatementIsLogged(
      String name, Consumer<DeleteMeta> configure, int commitSize, String reason) throws Exception {
    Result r =
        detailedRun(
            target(new Setup(Db.H2_MULTI_ROW, null, null), 10),
            HUNDRED.andThen(configure),
            commitSize);

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertTrue(logged(r, reason), r.detailedLog.toString());
  }

  /** One row per statement asked for: nothing to explain. */
  @ParameterizedTest
  @EnumSource(
      value = Db.class,
      names = {"H2_MULTI_ROW", "DUCKDB"})
  void oneRowPerStatementAskedForIsNotLogged(Db db) throws Exception {
    Result r =
        detailedRun(target(new Setup(db, null, null), 3), DeleteRecoveredPathPinsTest.ONE_ROW, 10);

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertFalse(logged(r, "rows per statement"), r.detailedLog.toString());
    assertFalse(logged(r, "one row per statement"), r.detailedLog.toString());
  }

  /** A transform saved before the option existed deletes one row per statement. */
  @Test
  void aTransformWithoutTheOptionDeletesOneRowPerStatement() throws Exception {
    Result r =
        detailedRun(
            target(new Setup(Db.H2_MULTI_ROW, null, null), 3),
            meta -> meta.setRowsPerStatement(null),
            10);

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertEquals(ids(1, 2, 3), r.outputKeys());
  }
}
