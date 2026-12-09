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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.DriverDownload;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.plugins.Plugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.junit.batch.DownloadedJdbcDriver;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.IDatabaseFactory;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.params.provider.Arguments;

/**
 * The scenarios of "Compare in database" that every database runs in its own integration test, on
 * the rows of {@link UpdateComparePins}: against a lookup, with every way back, with a refused row,
 * and with many random rows.
 */
final class UpdateCompareScenarios {

  private UpdateCompareScenarios() {}

  /**
   * A database the scenarios run on.
   *
   * @param database a new connection with no table "target"
   * @param expectedBatch the batch, "Class/rowsPerStatement", the transform uses with the option
   *     for a mode of {@link Mode#DEFAULT}, {@link Mode#ONE_ROW_PER_STATEMENT}, {@link
   *     Mode#MULTI_ROW_DISABLED} or {@link Mode#CONNECTION_ONE_ROW}, and a key
   */
  record Target(
      String name, IDatabaseFactory database, BiFunction<Mode, Key, String> expectedBatch) {

    @Override
    public String toString() {
      return name;
    }
  }

  /**
   * Registers a dialect whose driver Hop downloads instead of shipping, with that driver in its
   * class loader, as Hop loads a downloaded driver for its plugin.
   */
  static void registerWithDownloadedDriver(Class<? extends IDatabase> dialectClass)
      throws Exception {
    DatabasePluginType.getInstance().registerClassPathPlugin(dialectClass);
    IDatabase dialect = dialectClass.getDeclaredConstructor().newInstance();
    DriverDownload download = dialect.getDriverDownload();
    Path folder = Path.of("target", "jdbc-drivers");
    DownloadedJdbcDriver.load(download, dialect.getDriverClass(), folder);
    String artifactId = download.getMavenCoordinate().split(":")[1];
    Path jar = folder.resolve(artifactId + "-" + download.getDefaultVersion() + ".jar");
    Plugin plugin =
        (Plugin) PluginRegistry.getInstance().getPlugin(DatabasePluginType.class, dialect);
    plugin.setNativePlugin(false);
    plugin.setLibraries(List.of(jar.toAbsolutePath().toString()));
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  static Stream<Arguments> modesAndKeys() {
    List<Arguments> arguments = new ArrayList<>();
    for (Mode mode : Mode.values()) {
      for (Key key : Key.values()) {
        arguments.add(Arguments.of(mode, key));
      }
    }
    return arguments.stream();
  }

  private static boolean compared(Mode mode) {
    return mode != Mode.LEGACY && mode != Mode.NO_BATCH;
  }

  private static Result lookup(DatabaseMeta databaseMeta, Mode mode, Key key, Scenario scenario)
      throws Exception {
    return UpdateComparePins.run(databaseMeta, mode, key, scenario)
        .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));
  }

  private static Result compare(
      DatabaseMeta databaseMeta, Mode mode, Key key, Scenario scenario, boolean skipLookup)
      throws Exception {
    return UpdateComparePins.run(
            databaseMeta,
            mode,
            key,
            scenario,
            meta -> {
              meta.setCompareInDatabase(true);
              meta.setSkipLookup(skipLookup);
              meta.setErrorIgnored(true);
            })
        .logLevel(LogLevel.DETAILED)
        .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));
  }

  /**
   * Every way back and both keys: the table and the rows passed on are those of a lookup (the
   * option off, today's results). Where the option is used the unchanged rows and the missing key
   * are skipped by their update counts; elsewhere the lookup runs as before and the log says so.
   */
  static void assertOnlyChangedRowsAreUpdated(Target target, Mode mode, Key key) throws Exception {
    DatabaseMeta lookupDb = UpdateComparePins.seeded(target.database());
    Result lookup = lookup(lookupDb, mode, key, Scenario.LOOKUP_IGNORED);
    List<String> lookupTable = UpdateRun.query(lookupDb, UpdateComparePins.SELECT_TARGET);

    DatabaseMeta compareDb = UpdateComparePins.seeded(target.database());
    Result compare = compare(compareDb, mode, key, Scenario.LOOKUP_IGNORED, false);

    String name = target + " " + mode + " " + key;
    assertTrue(compare.initialized, name);
    assertEquals(0, compare.errorCount, name);
    assertEquals(lookupTable, UpdateRun.query(compareDb, UpdateComparePins.SELECT_TARGET), name);
    assertEquals(lookup.outputKeys(), compare.outputKeys(), name);
    if (compared(mode)) {
      // Changed: 2, 5, 6, 7, 8, 9, 11, 11. Skipped: the 6 unchanged rows and the missing key 99.
      assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), compare.counters(), name);
      assertEquals(
          target.expectedBatch().apply(mode, key),
          compare.batchClass + "/" + compare.rowsPerStatement,
          name);
    } else {
      assertEquals(lookup.counters(), compare.counters(), name);
      assertTrue(compare.logged("is not used"), name + ": " + compare.basicLog);
    }
  }

  /**
   * The connection's "As before" (the contract UNKNOWN) is a way back: with the option the rows run
   * as without it, table, streams and counters alike.
   */
  static void assertAsBeforeRunsAsBefore(Target target, Scenario scenario) throws Exception {
    List<String> lines = new ArrayList<>();
    for (boolean option : new boolean[] {false, true}) {
      DatabaseMeta databaseMeta = UpdateComparePins.seeded(target.database());
      databaseMeta.setBatchFailureContractOverride(BatchFailureContract.UNKNOWN.getCode());
      Result r =
          UpdateComparePins.run(
                  databaseMeta,
                  Mode.DEFAULT,
                  Key.UNIQUE,
                  scenario,
                  meta -> meta.setCompareInDatabase(option))
              .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(scenario.badRow));
      lines.add(
          UpdateComparePins.describe(
              UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET), r));
    }
    assertEquals(lines.get(0), lines.get(1), target + " " + scenario);
  }

  /**
   * A row the table refuses, with an error hop: the statement it is in runs again row by row, the
   * row goes to the error hop and the others are counted once.
   */
  static void assertFailedStatementIsRecoveredWithExactCounters(Target target, Key key)
      throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(target.database());
    Result r = compare(databaseMeta, Mode.DEFAULT, key, Scenario.SKIP_LOOKUP_ERROR_HOP, false);

    String name = target + " " + key;
    assertEquals(
        target.expectedBatch().apply(Mode.DEFAULT, key),
        r.batchClass + "/" + r.rowsPerStatement,
        name);
    assertEquals(List.of(9L), r.errorKeys(), name);
    assertEquals(List.of("UPD002"), r.errorCodes(), name);
    // Changed: 2, 5, 6, 7, 8, 11, 11. Unchanged: 1, 3, 4, 99 (missing), 2 (again), 12, 10.
    assertEquals(List.of(15L, 7L, 7L, 14L, 1L, 0L), r.counters(), name);
    List<String> table = UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET);
    assertTrue(table.contains("9:0:n9:90"), name + ": " + table);
  }

  /**
   * A change of case only, on a case-insensitive collation: the database finds the values equal, so
   * the row is skipped and the table keeps its value, where a lookup (Hop compares) writes it.
   */
  static void assertChangeOfCaseOnlyIsNotWritten(Target target, String rowsPerStatement)
      throws Exception {
    // 1: n1 -> N1, case only. 2: n2 -> X2, a change. 4: n4 -> N4, case only, NULL amount.
    List<Object[]> rows =
        List.of(
            UpdateComparePins.row(1, "N1", 10L),
            UpdateComparePins.row(2, "X2", 20L),
            UpdateComparePins.row(4, "N4", null));
    String name = target + " " + rowsPerStatement + " rows per statement";

    DatabaseMeta compareDb = UpdateComparePins.seeded(target.database());
    Result compare =
        UpdateComparePins.run(
                compareDb,
                Mode.DEFAULT,
                Key.UNIQUE,
                Scenario.LOOKUP_IGNORED,
                meta -> {
                  meta.setCompareInDatabase(true);
                  meta.setRowsPerStatement(rowsPerStatement);
                })
            .run(UpdateComparePins.inputRowMeta(), rows);
    List<String> table = UpdateRun.query(compareDb, UpdateComparePins.SELECT_TARGET);
    assertEquals(List.of(3L, 1L, 2L, 3L, 0L, 0L), compare.counters(), name);
    assertTrue(table.contains("1:0:n1:10"), name + ": " + table);
    assertTrue(table.contains("2:0:X2:20"), name + ": " + table);
    assertTrue(table.contains("4:0:n4:null"), name + ": " + table);

    DatabaseMeta lookupDb = UpdateComparePins.seeded(target.database());
    UpdateComparePins.run(lookupDb, Mode.DEFAULT, Key.UNIQUE, Scenario.LOOKUP_IGNORED)
        .run(UpdateComparePins.inputRowMeta(), rows);
    List<String> lookupTable = UpdateRun.query(lookupDb, UpdateComparePins.SELECT_TARGET);
    assertTrue(lookupTable.contains("1:0:N1:10"), name + ": " + lookupTable);
  }

  /**
   * Update on a table of the test's own, with the option, batch updates and an error hop.
   *
   * @param table the table
   * @param keys the key columns, each matched with "=" on the input field of the same name
   * @param values the update fields, each written from the input field of the same name
   */
  static Result run(
      DatabaseMeta databaseMeta,
      String table,
      List<String> keys,
      List<String> values,
      String rowsPerStatement,
      int commitSize,
      IRowMeta inputRowMeta,
      List<Object[]> rows)
      throws Exception {
    Result r =
        UpdateRun.on(databaseMeta)
            .batch(true)
            .errorHop(true)
            .commitSize(commitSize)
            .logLevel(LogLevel.DETAILED)
            .configure(
                meta -> {
                  meta.setCompareInDatabase(true);
                  meta.setErrorIgnored(true);
                  meta.setRowsPerStatement(rowsPerStatement);
                  meta.getLookupField().setTableName(table);
                  meta.getLookupField().getLookupKeys().clear();
                  for (String key : keys) {
                    meta.getLookupField().getLookupKeys().add(new UpdateKeyField(key, key, "="));
                  }
                  meta.getLookupField().getUpdateFields().clear();
                  for (String value : values) {
                    meta.getLookupField().getUpdateFields().add(new UpdateField(value, value));
                  }
                })
            .run(inputRowMeta, rows);
    assertTrue(r.initialized);
    return r;
  }

  /** A row meta of string fields. */
  static IRowMeta strings(String... names) {
    IRowMeta rowMeta = new RowMeta();
    for (String name : names) {
      rowMeta.addValueMeta(new ValueMetaString(name));
    }
    return rowMeta;
  }

  /** A row meta of integer fields. */
  static IRowMeta integers(List<String> names) {
    IRowMeta rowMeta = new RowMeta();
    for (String name : names) {
      rowMeta.addValueMeta(new ValueMetaInteger(name));
    }
    return rowMeta;
  }

  /** Many random rows: as one row at a time would do them, with several rows per statement too. */
  static void assertManyRowsCountAsRowByRow(Target target, Key key) throws Exception {
    String batch = target.expectedBatch().apply(Mode.DEFAULT, key);
    UpdateCompareMultiRowTest.assertManyRowsCountAsRowByRow(
        target.database(), key, batch.substring(0, batch.indexOf('/')));
  }
}
