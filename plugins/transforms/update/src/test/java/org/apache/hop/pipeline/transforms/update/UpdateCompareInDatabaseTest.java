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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * "Compare in database" on H2 (one row per statement) and DuckDB (which declares an UPDATE of
 * several rows), on the runs of {@link UpdateComparePins}: the same table and the same rows passed
 * on as with a lookup per row, with exact counters, and exactly the runs of before wherever the
 * option is not used.
 */
class UpdateCompareInDatabaseTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  static final String NOT_USED = "is not used";

  /** The modes in which the option is used: batch updates on a recovered connection. */
  static final List<Mode> USED =
      List.of(
          Mode.DEFAULT,
          Mode.ONE_ROW_PER_STATEMENT,
          Mode.MULTI_ROW_DISABLED,
          Mode.CONNECTION_ONE_ROW);

  static UpdateComparePins.IDatabaseFactory database(String name) {
    return "H2".equals(name)
        ? UpdateRecoveredBatchPinTest::h2
        : () -> UpdateRecoveredBatchPinTest.duckDb(folder);
  }

  static void compare(UpdateMeta meta) {
    meta.setCompareInDatabase(true);
  }

  /** A field of a pinned line: "table", "out", "err", ... */
  static String field(String line, String name) {
    Matcher matcher = Pattern.compile("(^| )" + Pattern.quote(name) + "=([^ ]*)").matcher(line);
    return matcher.find() ? matcher.group(2) : null;
  }

  static String counters(String line) {
    return field(line, "input/updated/skipped/written/rejected/output");
  }

  static String pinned(String database, Mode mode, Key key, Scenario scenario) throws Exception {
    Map<String, String> expected = UpdateComparePins.expected();
    return expected.get(UpdateComparePins.name(database, mode, key, scenario));
  }

  static Stream<Arguments> usedModes() {
    List<Arguments> arguments = new ArrayList<>();
    for (String database : List.of("H2", "DuckDB")) {
      for (Mode mode : USED) {
        for (Key key : Key.values()) {
          arguments.add(Arguments.of(database, mode, key));
        }
      }
    }
    return arguments.stream();
  }

  // ------------------------------------------------------------------ the option at work

  /**
   * Unchanged rows (NULLs included) are skipped, changed rows updated, in both directions between
   * NULL and a value. The table and the rows passed on are those of a lookup per row. The counters
   * are exact: 8 rows updated, and 7 skipped, the key that is not found (99) among them, which a
   * lookup counts nowhere.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("usedModes")
  void onlyChangedRowsAreUpdated(String database, Mode mode, Key key) throws Exception {
    String lookup = pinned(database, mode, key, Scenario.LOOKUP_IGNORED);

    String line =
        UpdateComparePins.pin(
            database(database),
            mode,
            key,
            Scenario.LOOKUP_IGNORED,
            UpdateCompareInDatabaseTest::compare);

    assertEquals(field(lookup, "table"), field(line, "table"));
    assertEquals(field(lookup, "out"), field(line, "out"));
    assertEquals("", field(line, "err"));
    assertEquals("15,8,6,15,0,0", counters(lookup));
    assertEquals("15,8,7,15,0,0", counters(line));
    assertEquals("0", field(line, "errors"));
    assertEquals(expectedBatch(database, mode, key), field(line, "batch"));
  }

  /**
   * Several rows per statement only on DuckDB, which declares an UPDATE of several rows, with 100
   * rows per statement asked for (4 with the commit size), on the primary key; every way back gives
   * one row per statement, as does a key that is not unique.
   */
  static String expectedBatch(String database, Mode mode, Key key) {
    return "DuckDB".equals(database) && mode == Mode.DEFAULT && key == Key.UNIQUE
        ? "MultiRowBatch/" + UpdateComparePins.COMMIT_SIZE
        : "RecoverableBatch/1";
  }

  /**
   * With "skip lookup" every row was updated; with the option too, only the changed rows are, and
   * the counters say so. A bad row still goes to the error hop on its own.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("usedModes")
  void skipLookupWithTheOptionOnlyUpdatesChangedRows(String database, Mode mode, Key key)
      throws Exception {
    String skip = pinned(database, mode, key, Scenario.SKIP_LOOKUP_ERROR_HOP);

    String line =
        UpdateComparePins.pin(
            database(database),
            mode,
            key,
            Scenario.SKIP_LOOKUP_ERROR_HOP,
            UpdateCompareInDatabaseTest::compare);

    assertEquals(field(skip, "table"), field(line, "table"));
    assertEquals(field(skip, "out"), field(line, "out"));
    assertEquals("9", field(line, "err"));
    assertEquals("UPD002x1", field(line, "codes"));
    assertEquals("15,14,0,14,1,0", counters(skip));
    assertEquals("15,7,7,14,1,0", counters(line));
    assertEquals(expectedBatch(database, mode, key), field(line, "batch"));
  }

  /** A bad row without an error hop stops the transform; what was committed before stays. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("usedModes")
  void aBadRowWithoutAnErrorHopStopsTheTransform(String database, Mode mode, Key key)
      throws Exception {
    String lookup = pinned(database, mode, key, Scenario.BAD_ROW_WITHOUT_ERROR_HOP);

    String line =
        UpdateComparePins.pin(
            database(database),
            mode,
            key,
            Scenario.BAD_ROW_WITHOUT_ERROR_HOP,
            UpdateCompareInDatabaseTest::compare);

    assertEquals(field(lookup, "table"), field(line, "table"));
    // A lookup passes the rows that need no UPDATE (99 and 2) on before the failed batch runs; with
    // the option every row waits in the batch, and is dropped with it.
    assertEquals("1,2,3,4,5,6,7,8,99,2", field(lookup, "out"));
    assertEquals("1,2,3,4,5,6,7,8", field(line, "out"));
    assertEquals("1", field(line, "errors"));
    assertEquals("true", field(line, "stopped"));
  }

  /**
   * H2 counts the rows an UPDATE really runs on: with the option, exactly the rows a lookup per row
   * updates, two per changed key without a unique key.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("keys")
  void theDatabaseOnlyTouchesTheChangedRows(Key key) throws Exception {
    int lookup = triggeredUpdates(key, false);
    int compared = triggeredUpdates(key, true);

    assertEquals(key == Key.UNIQUE ? 8 : 16, lookup);
    assertEquals(lookup, compared);
  }

  static Stream<Key> keys() {
    return Stream.of(Key.values());
  }

  private static int triggeredUpdates(Key key, boolean compare) throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(UpdateRecoveredBatchPinTest::h2);
    UpdateRun.execute(
        databaseMeta,
        "CREATE TRIGGER target_updates AFTER UPDATE ON target FOR EACH ROW CALL '"
            + UpdateCountingTrigger.class.getName()
            + "'");
    UpdateCountingTrigger.UPDATES.set(0);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                key,
                Scenario.LOOKUP_IGNORED,
                meta -> meta.setCompareInDatabase(compare))
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));
    assertTrue(r.initialized);
    assertEquals(0, r.errorCount);
    return UpdateCountingTrigger.UPDATES.get();
  }

  // ------------------------------------------------------------------ the ways back

  static Stream<Arguments> notUsed() {
    List<Arguments> arguments = new ArrayList<>();
    for (String database : List.of("H2", "DuckDB")) {
      for (Mode mode : List.of(Mode.LEGACY, Mode.NO_BATCH)) {
        for (Key key : Key.values()) {
          for (Scenario scenario :
              List.of(
                  Scenario.LOOKUP_IGNORED,
                  Scenario.SKIP_LOOKUP_ERROR_HOP,
                  Scenario.BAD_ROW_WITHOUT_ERROR_HOP)) {
            arguments.add(Arguments.of(database, mode, key, scenario));
          }
        }
      }
    }
    return arguments.stream();
  }

  /**
   * With HOP_DATABASE_BATCH_RECOVERY=LEGACY, or without batch updates, the option is not used: the
   * run is exactly the pinned run without it, and the log says so.
   */
  @ParameterizedTest(name = "{0} {1} {2} {3}")
  @MethodSource("notUsed")
  void withoutRecoveredBatchesTheRowsRunAsBefore(
      String database, Mode mode, Key key, Scenario scenario) throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(database(database));
    Result r =
        UpdateComparePins.run(
                databaseMeta, mode, key, scenario, UpdateCompareInDatabaseTest::compare)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));

    assertTrue(r.initialized);
    assertEquals(
        pinned(database, mode, key, scenario),
        UpdateComparePins.describe(
            UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET), r));
    assertTrue(r.logged(NOT_USED), "the log says the option is not used: " + r.basicLog);
  }

  /** The connection's "As before" (the batch failure contract UNKNOWN) is a way back too. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("asBefore")
  void onAConnectionAsBeforeTheRowsRunAsBefore(String database, Scenario scenario)
      throws Exception {
    String without = asBefore(database, scenario, false);
    String with = asBefore(database, scenario, true);

    assertEquals(without, with);
  }

  static Stream<Arguments> asBefore() {
    List<Arguments> arguments = new ArrayList<>();
    for (String database : List.of("H2", "DuckDB")) {
      for (Scenario scenario :
          List.of(
              Scenario.LOOKUP_IGNORED,
              Scenario.SKIP_LOOKUP_ERROR_HOP,
              Scenario.BAD_ROW_WITHOUT_ERROR_HOP)) {
        arguments.add(Arguments.of(database, scenario));
      }
    }
    return arguments.stream();
  }

  private static String asBefore(String database, Scenario scenario, boolean compare)
      throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(database(database));
    databaseMeta.setBatchFailureContractOverride(BatchFailureContract.UNKNOWN.getCode());
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                scenario,
                meta -> meta.setCompareInDatabase(compare))
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));
    assertTrue(r.initialized);
    assertFalse(r.recoveredBatches);
    assertEquals(compare, r.logged(NOT_USED));
    return UpdateComparePins.describe(
        UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET), r);
  }

  // ------------------------------------------------------------------ refused combinations

  /**
   * The option can't tell a key that is not found from an unchanged row, so it refuses to run where
   * a missing key would be an error (LOOKUP_ERROR_HOP) or would be flagged (LOOKUP_FLAG).
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("refused")
  void refusesToRunWhereAMissingKeyMatters(Scenario scenario, String message) throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(UpdateRecoveredBatchPinTest::h2);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                scenario,
                UpdateCompareInDatabaseTest::compare)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    assertFalse(r.initialized);
    assertEquals(List.of(BaseMessages.getString(UpdateMeta.class, message)), r.errorLog);
  }

  static Stream<Arguments> refused() {
    return Stream.of(
        Arguments.of(
            Scenario.LOOKUP_ERROR_HOP,
            "UpdateMeta.CheckResult.CompareInDatabaseNeedsIgnoredLookupFailure"),
        Arguments.of(
            Scenario.LOOKUP_FLAG, "UpdateMeta.CheckResult.CompareInDatabaseWithoutFlagField"));
  }

  @Test
  void skipLookupCombinesWithEverySetting() {
    UpdateMeta meta = new UpdateMeta();
    meta.setCompareInDatabase(true);
    meta.setSkipLookup(true);
    meta.setErrorIgnored(false);
    meta.setIgnoreFlagField("found");

    assertNull(meta.getCompareInDatabaseConflict(new Variables()));
  }

  @Test
  void theCheckReportsARefusedCombination() {
    UpdateMeta meta = new UpdateMeta();
    meta.setDefault();
    meta.setCompareInDatabase(true);
    meta.setErrorIgnored(false);
    TransformMeta transformMeta = new TransformMeta("update", meta);
    List<ICheckResult> remarks = new ArrayList<>();

    meta.check(
        remarks,
        new PipelineMeta(),
        transformMeta,
        new RowMeta(),
        new String[] {"input"},
        new String[0],
        null,
        new Variables(),
        new MemoryMetadataProvider());

    String expected =
        BaseMessages.getString(
            UpdateMeta.class, "UpdateMeta.CheckResult.CompareInDatabaseNeedsIgnoredLookupFailure");
    assertTrue(
        remarks.stream()
            .anyMatch(
                r -> r.getType() == ICheckResult.TYPE_RESULT_ERROR && r.getText().equals(expected)),
        "check() refuses the combination: " + remarks);
  }

  /** A column the database can't compare with {@code <>} can't be an update field. */
  @Test
  void anUncomparableColumnIsRefused() throws Exception {
    DatabaseMeta databaseMeta = UpdateRecoveredBatchPinTest.h2();
    UpdateRun.execute(
        databaseMeta,
        "CREATE TABLE target (id BIGINT PRIMARY KEY, name VARCHAR(20), notes CLOB)",
        "INSERT INTO target VALUES (1, 'a', 'x')");
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaString("notes"));

    Result r =
        UpdateRun.on(databaseMeta)
            .batch(true)
            .configure(
                meta -> {
                  meta.setCompareInDatabase(true);
                  meta.setErrorIgnored(true);
                  meta.getLookupField().getUpdateFields().add(new UpdateField("notes", "notes"));
                })
            .run(rowMeta, List.<Object[]>of(new Object[] {1L, "b", "y"}));

    assertTrue(r.initialized);
    assertEquals(1, r.errorCount);
    assertTrue(
        r.thrown != null && r.thrown.getMessage().contains("can't compare column [NOTES]"),
        "refused: " + r.thrown);
    assertEquals(List.of("1:a"), UpdateRun.table(databaseMeta));
  }
}
