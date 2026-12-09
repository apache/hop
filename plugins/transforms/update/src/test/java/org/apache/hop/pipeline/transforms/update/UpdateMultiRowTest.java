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

import static org.apache.hop.pipeline.transforms.update.UpdateRecoveredBatchH2Test.assertRecovered;
import static org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.row;
import static org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.seeded;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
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
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Target;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Update in batch mode with several rows per UPDATE statement, end to end. The scenarios of {@link
 * UpdateRecoveredScenarios} (the pins of the one-row path) run with 1, 2, 5 and 100 rows per
 * statement, with a lookup and with "skip lookup", on each recovered contract a multi-row UPDATE
 * can meet: DuckDB (LOSES_WHOLE_BATCH, UPDATE ... FROM), and H2 updating several rows with a MERGE
 * (MARKS_FAILED_ROWS, and KEEPS_PREFIX and LOSES_WHOLE_BATCH set on the connection). H2 itself and
 * Derby declare no multi-row UPDATE: they keep one row per statement.
 */
class UpdateMultiRowTest {

  @TempDir static Path folder;

  /**
   * H2 updating several rows per statement with a MERGE, which H2 runs but does not declare: on an
   * in-process database one row per statement is faster, see {@link H2DatabaseMeta#getDmlSyntax()}.
   */
  @DatabaseMetaPlugin(type = "UPDATE_MERGING_H2", typeDescription = "H2 updating with MERGE")
  public static class MergingH2DatabaseMeta extends H2DatabaseMeta {
    @Override
    public BatchFailureContract getBatchFailureContract() {
      return BatchFailureContract.MARKS_FAILED_ROWS;
    }

    @Override
    public DmlSyntax getDmlSyntax() {
      return DmlSyntax.builder()
          .rowSource(DmlSyntax.RowSource.VALUES)
          .updateForm(DmlSyntax.UpdateForm.MERGE)
          .maxParameters(100_000)
          .build();
    }
  }

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(MergingH2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** The databases with a multi-row UPDATE; a contract on the connection, or null. */
  enum Db {
    MERGING_H2(null),
    MERGING_H2_KEEPS_PREFIX("KEEPS_PREFIX"),
    MERGING_H2_LOSES_WHOLE_BATCH("LOSES_WHOLE_BATCH"),
    DUCKDB(null);

    final String contract;

    Db(String contract) {
      this.contract = contract;
    }

    DatabaseMeta create() {
      DatabaseMeta databaseMeta;
      if (this == DUCKDB) {
        databaseMeta = UpdateRecoveredBatchPinTest.duckDb(folder);
      } else {
        String name =
            "mem:updatemulti"
                + UUID.randomUUID().toString().replace("-", "")
                + ";DB_CLOSE_DELAY=-1";
        databaseMeta =
            new DatabaseMeta("h2", "UPDATE_MERGING_H2", "Native", "", name, "", "sa", "");
      }
      if (contract != null) {
        databaseMeta.setBatchFailureContractOverride(contract);
      }
      return databaseMeta;
    }
  }

  /** On this database, asking for this many rows per statement. */
  static Target target(Db db, int rowsPerStatement) {
    return new Target(
        db + ", " + rowsPerStatement + " rows per statement",
        db::create,
        meta -> meta.setRowsPerStatement(Integer.toString(rowsPerStatement)),
        r -> {
          assertRecovered(r);
          if (rowsPerStatement > 1) {
            assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
            assertTrue(r.rowsPerStatement > 1 && r.rowsPerStatement <= rowsPerStatement);
          } else {
            assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
          }
        });
  }

  static List<Target> targets() {
    List<Target> targets = new ArrayList<>();
    for (Db db : Db.values()) {
      for (int n : new int[] {1, 2, 5, 100}) {
        targets.add(target(db, n));
      }
    }
    return targets;
  }

  static Stream<Arguments> targetsAndModes() {
    List<Arguments> arguments = new ArrayList<>();
    for (Target target : targets()) {
      for (Mode mode : Mode.values()) {
        arguments.add(Arguments.of(target, mode));
      }
    }
    return arguments.stream();
  }

  static Stream<Arguments> targetsModesAndCommitSizes() {
    List<Arguments> arguments = new ArrayList<>();
    for (Target target : targets()) {
      for (Mode mode : Mode.values()) {
        for (int commitSize : new int[] {2, 7, 100}) {
          arguments.add(Arguments.of(target, mode, commitSize));
        }
      }
    }
    return arguments.stream();
  }

  static Stream<Arguments> targetsAndCommitSizes() {
    List<Arguments> arguments = new ArrayList<>();
    for (Target target : targets()) {
      for (int commitSize : new int[] {2, 100}) {
        arguments.add(Arguments.of(target, commitSize));
      }
    }
    return arguments.stream();
  }

  // ------------------------------------------------------------------------------- the pins

  @ParameterizedTest(name = "{0}, {1}, commit size {2}")
  @MethodSource("targetsModesAndCommitSizes")
  void changedRowsAreUpdated(Target target, Mode mode, int commitSize) throws Exception {
    UpdateRecoveredScenarios.assertChangedRowsAreUpdated(target, mode, commitSize);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("targetsAndModes")
  void theLastUpdateOfAKeyWins(Target target, Mode mode) throws Exception {
    UpdateRecoveredScenarios.assertLastUpdateOfAKeyWins(target, mode);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("targetsAndModes")
  void compositeKeysUpdateExactlyTheirRow(Target target, Mode mode) throws Exception {
    UpdateRecoveredScenarios.assertCompositeKeysUpdateExactlyTheirRow(target, mode);
  }

  @ParameterizedTest(name = "{0}, {1}, commit size {2}")
  @MethodSource("targetsModesAndCommitSizes")
  void onlyTheBadRowsGoToTheErrorHop(Target target, Mode mode, int commitSize) throws Exception {
    UpdateRecoveredScenarios.assertOnlyTheBadRowsGoToTheErrorHop(target, mode, commitSize);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("targetsAndModes")
  void withoutAnErrorHopABadRowStopsTheTransform(Target target, Mode mode) throws Exception {
    UpdateRecoveredScenarios.assertWithoutAnErrorHopABadRowStopsTheTransform(target, mode);
  }

  @ParameterizedTest(name = "{0}, {1}, commit size {2}")
  @MethodSource("targetsModesAndCommitSizes")
  void rowsOutsideTheBatchKeepTheirPlace(Target target, Mode mode, int commitSize)
      throws Exception {
    UpdateRecoveredScenarios.assertRowsOutsideTheBatchKeepTheirPlace(target, mode, commitSize);
  }

  @ParameterizedTest(name = "{0}, commit size {1}")
  @MethodSource("targetsAndCommitSizes")
  void theFlagFieldSaysWhichKeysWereFound(Target target, int commitSize) throws Exception {
    UpdateRecoveredScenarios.assertFlagFieldSaysWhichKeysWereFound(target, commitSize);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("targetsAndModes")
  void batchCompleteFlushesTheWaitingRows(Target target, Mode mode) throws Exception {
    UpdateRecoveredScenarios.assertBatchCompleteFlushesTheWaitingRows(target, mode);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("targetsAndModes")
  void aFailedTransformDropsItsBatch(Target target, Mode mode) throws Exception {
    UpdateRecoveredScenarios.assertFailedTransformDropsItsBatch(target, mode);
  }

  // ------------------------------------------------------------------------------- the plan

  static Stream<Arguments> sizesAndCommitSizes() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : List.of(Db.MERGING_H2, Db.DUCKDB)) {
      arguments.add(Arguments.of(db, 100, 7, 7));
      arguments.add(Arguments.of(db, 5, 100, 5));
      arguments.add(Arguments.of(db, 100, 100, 100));
    }
    return arguments.stream();
  }

  /**
   * A statement carries the rows asked for, but never more than the commit size, and the detailed
   * log shows the statement.
   */
  @ParameterizedTest(name = "{0}, {1} rows per statement, commit size {2}")
  @MethodSource("sizesAndCommitSizes")
  void aStatementCarriesTheRowsAskedForUpToTheCommitSize(
      Db db, int asked, int commitSize, int expected) throws Exception {
    Target target = target(db, asked);
    DatabaseMeta databaseMeta = seeded(target);

    Result r =
        UpdateRecoveredScenarios.run(
            UpdateRecoveredScenarios.run(target, databaseMeta, Mode.LOOKUP, commitSize, false)
                .logLevel(LogLevel.DETAILED),
            target,
            List.<Object[]>of(row(1, "a", 0, 1)));

    assertEquals(expected, r.rowsPerStatement);
    assertTrue(
        r.detailedLog.stream()
            .anyMatch(
                line -> line.startsWith("Updating up to " + expected + " rows per statement")),
        String.join("\n", r.detailedLog));
  }

  // ------------------------------------------------------------------------------- one row

  /** A way to set up the transform that keeps one row per statement, and the reason logged. */
  record OneRow(String name, Consumer<UpdateMeta> options, boolean composite, List<Object[]> rows) {
    @Override
    public String toString() {
      return name;
    }
  }

  static Stream<Arguments> oneRowSetups() {
    List<OneRow> setups =
        List.of(
            new OneRow(
                "a key condition <",
                meta -> meta.getLookupField().getLookupKeys().get(0).setKeyCondition("<"),
                false,
                List.of(row(3, "a", 0, 1), row(5, "b", 0, 2))),
            new OneRow(
                "a key condition = ~NULL",
                meta -> meta.getLookupField().getLookupKeys().get(0).setKeyCondition("= ~NULL"),
                false,
                List.of(row(3, "a", 0, 1), row(5, "b", 0, 2))),
            new OneRow(
                "a key condition BETWEEN",
                meta -> {
                  UpdateKeyField key = meta.getLookupField().getLookupKeys().get(0);
                  key.setKeyCondition("BETWEEN");
                  key.setKeyStream2("amount");
                },
                false,
                List.of(row(3, "a", 0, 5), row(8, "b", 0, 9))),
            new OneRow(
                "a key column twice",
                meta ->
                    meta.getLookupField().getLookupKeys().add(new UpdateKeyField("id", "ID", "=")),
                false,
                List.of(row(3, "a", 0, 1), row(5, "b", 0, 2))),
            new OneRow(
                "an update field that writes a key column",
                meta ->
                    meta.getLookupField().getUpdateFields().add(new UpdateField("k2", "amount")),
                true,
                List.of(row(3, "a", 1, 7), row(5, "b", 0, 8))),
            new OneRow(
                "a column updated twice",
                meta ->
                    meta.getLookupField().getUpdateFields().add(new UpdateField("NAME", "name")),
                false,
                List.of(row(3, "a", 0, 1), row(5, "b", 0, 2))),
            new OneRow(
                "no rows per statement saved",
                meta -> meta.setRowsPerStatement(null),
                false,
                List.of(row(3, "a", 0, 1), row(5, "b", 0, 2))));
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : List.of(Db.MERGING_H2, Db.DUCKDB)) {
      for (OneRow setup : setups) {
        for (Mode mode : Mode.values()) {
          arguments.add(Arguments.of(db, setup, mode));
        }
      }
    }
    return arguments.stream();
  }

  /** Everything a run of the one-row cases shows, to compare two runs with. */
  record Outcome(
      List<String> table,
      List<Object> outputKeys,
      List<Object> errorKeys,
      List<Object> errorCodes,
      List<Long> counters,
      long errors) {}

  private static Outcome outcome(DatabaseMeta databaseMeta, Result r) throws Exception {
    return new Outcome(
        UpdateRecoveredScenarios.table(databaseMeta),
        r.outputKeys(),
        r.errorKeys(),
        r.errorCodes(),
        r.counters(),
        r.errorCount);
  }

  /**
   * Key conditions other than "=" on a column of their own, an update field that writes a key
   * column or a column twice, and a transform saved without the option: one row per statement, with
   * exactly the result of asking for one, and the reason in the detailed log.
   */
  @ParameterizedTest(name = "{0}, {1}, {2}")
  @MethodSource("oneRowSetups")
  void theseKeepOneRowPerStatement(Db db, OneRow setup, Mode mode) throws Exception {
    Outcome[] outcomes = new Outcome[2];
    Result[] results = new Result[2];
    int[] sizes = {100, 1};
    for (int i = 0; i < 2; i++) {
      Target target = oneRowTarget(db, sizes[i], setup);
      DatabaseMeta databaseMeta = seeded(target);
      results[i] =
          UpdateRecoveredScenarios.run(
              UpdateRecoveredScenarios.run(target, databaseMeta, mode, 100, setup.composite())
                  .logLevel(LogLevel.DETAILED),
              target,
              setup.rows());
      outcomes[i] = outcome(databaseMeta, results[i]);
    }

    assertEquals(outcomes[1], outcomes[0]);
    if (results[1].batchClass == null) {
      // H2 and DuckDB refuse to prepare an UPDATE that sets a column twice (MySQL runs it): the
      // transform fails on the first row, before it creates a batch, either way.
      assertEquals(null, results[0].batchClass);
      assertEquals(1, outcomes[0].errors());
      return;
    }
    assertEquals(RecoverableBatch.class.getSimpleName(), results[0].batchClass);
    if (!setup.name().startsWith("no rows")) {
      assertTrue(
          results[0].detailedLog.stream()
              .anyMatch(line -> line.startsWith("Updating one row per statement instead of 100: ")),
          String.join("\n", results[0].detailedLog));
    }
  }

  private static Target oneRowTarget(Db db, int rowsPerStatement, OneRow setup) {
    return new Target(
        db + ", " + setup,
        db::create,
        meta -> {
          meta.setRowsPerStatement(Integer.toString(rowsPerStatement));
          setup.options().accept(meta);
        },
        r -> {});
  }

  /**
   * H2 and Derby declare no multi-row UPDATE: one row per statement, and the detailed log says why.
   */
  @ParameterizedTest
  @ValueSource(strings = {"H2", "DERBY"})
  void aDatabaseWithoutAMultiRowUpdateKeepsOneRowPerStatement(String type) throws Exception {
    Target target =
        new Target(
            type,
            type.equals("H2")
                ? UpdateRecoveredBatchPinTest::h2
                : UpdateRecoveredBatchPinTest::derby,
            meta -> meta.setRowsPerStatement("100"),
            r -> assertRecovered(r));
    DatabaseMeta databaseMeta = seeded(target);

    Result r =
        UpdateRecoveredScenarios.run(
            UpdateRecoveredScenarios.run(target, databaseMeta, Mode.SKIP_LOOKUP, 100, false)
                .logLevel(LogLevel.DETAILED),
            target,
            List.of(row(1, "a", 0, 1), row(2, "b", 0, -1), row(3, "c", 0, 3)));

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertEquals(1, r.rowsPerStatement);
    assertEquals(UpdateRun.ids(1, 3), r.outputKeys());
    assertEquals(UpdateRun.ids(2), r.errorKeys());
    assertTrue(
        r.detailedLog.stream()
            .anyMatch(line -> line.startsWith("Updating one row per statement instead of 100: ")),
        String.join("\n", r.detailedLog));
  }

  // ------------------------------------------------------------------------------- binding

  /**
   * A value that can't be bound: each row is bound when it arrives, also with several rows per
   * statement, so the row goes to the error hop in its place with code UPD001, or stops the
   * transform at that row, exactly as with one row per statement: the same streams, error
   * descriptions, counters (lines input too) and table. Row 5 is bad, with row 4 waiting in the
   * batch (commit size 3); without an error hop that row is dropped with the batch.
   */
  @ParameterizedTest(name = "{0}, error hop {1}")
  @MethodSource("dbsAndErrorHops")
  void aValueThatCantBeBoundIsAnErrorOfItsOwn(Db db, boolean errorHop) throws Exception {
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 6; id++) {
      rows.add(row(id, "u" + id, 0, id * 10 + 1));
    }
    // Not a number: the amount can't be bound as one.
    rows.get(4)[3] = "five";

    Outcome[] outcomes = new Outcome[2];
    Result[] results = new Result[2];
    int[] sizes = {100, 1};
    for (int i = 0; i < 2; i++) {
      Target target = target(db, sizes[i]);
      DatabaseMeta databaseMeta = seeded(target);
      results[i] =
          UpdateRecoveredScenarios.run(
              UpdateRecoveredScenarios.run(target, databaseMeta, Mode.SKIP_LOOKUP, 3, false)
                  .errorHop(errorHop),
              new Target(target.name(), target.database(), target.options(), x -> {}),
              rows);
      outcomes[i] = outcome(databaseMeta, results[i]);
    }

    assertEquals(MultiRowBatch.class.getSimpleName(), results[0].batchClass);
    assertEquals(RecoverableBatch.class.getSimpleName(), results[1].batchClass);
    assertEquals(outcomes[1], outcomes[0]);
    List<String> changed = new ArrayList<>();
    if (errorHop) {
      assertEquals(
          results[1].errorField(UpdateRun.ERROR_DESCRIPTIONS),
          results[0].errorField(UpdateRun.ERROR_DESCRIPTIONS));
      assertEquals(UpdateRecoveredScenarios.range(1, 6, 5), outcomes[0].outputKeys());
      assertEquals(UpdateRun.ids(5), outcomes[0].errorKeys());
      assertEquals(List.of("UPD001"), outcomes[0].errorCodes());
      assertEquals(UpdateRecoveredScenarios.counters(6, 5, 0, 5, 1), outcomes[0].counters());
      for (long id : new long[] {1, 2, 3, 4, 6}) {
        changed.addAll(UpdateRecoveredScenarios.both(id, "u" + id, id * 10 + 1));
      }
    } else {
      assertEquals(UpdateRecoveredScenarios.range(1, 3), outcomes[0].outputKeys());
      assertEquals(UpdateRecoveredScenarios.counters(5, 3, 0, 3, 0), outcomes[0].counters());
      assertEquals(1, outcomes[0].errors());
      for (long id = 1; id <= 3; id++) {
        changed.addAll(UpdateRecoveredScenarios.both(id, "u" + id, id * 10 + 1));
      }
    }
    assertEquals(UpdateRecoveredScenarios.seededWith(changed), outcomes[0].table());
  }

  static Stream<Arguments> dbsAndErrorHops() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : List.of(Db.MERGING_H2, Db.DUCKDB)) {
      arguments.add(Arguments.of(db, true));
      arguments.add(Arguments.of(db, false));
    }
    return arguments.stream();
  }
}
