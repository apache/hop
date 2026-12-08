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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.derby.DerbyDatabaseMeta;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Target;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins the recovered batch path of Update as the transform is set up by default, on the validated
 * contracts of three databases: H2 (MARKS_FAILED_ROWS), DuckDB (LOSES_WHOLE_BATCH) and embedded
 * Derby (KEEPS_PREFIX), each with a lookup per row and with "skip lookup". The scenarios are in
 * {@link UpdateRecoveredScenarios}.
 */
class UpdateRecoveredBatchPinTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  static DatabaseMeta h2() {
    String name =
        "mem:updatepin" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1";
    return new DatabaseMeta("h2", "H2", "Native", "", name, "", "sa", "");
  }

  /** A DuckDB database in a file of this folder. */
  static DatabaseMeta duckDb(Path dir) {
    String file = dir.resolve(UUID.randomUUID() + ".duckdb").toString();
    return new DatabaseMeta("duckdb", "DuckDB", "Native", "", file, "", "", "");
  }

  static DatabaseMeta derby() {
    String name =
        "memory:updatepin" + UUID.randomUUID().toString().replace("-", "") + ";create=true";
    return new DatabaseMeta("derby", "DERBY", "Native", "", name, "", "", "");
  }

  static List<Target> targets() {
    return List.of(
        new Target("H2", UpdateRecoveredBatchPinTest::h2, meta -> {}, r -> assertRecovered(r)),
        new Target("DuckDB", () -> duckDb(folder), meta -> {}, r -> assertRecovered(r)),
        new Target(
            "Derby", UpdateRecoveredBatchPinTest::derby, meta -> {}, r -> assertRecovered(r)));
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
}
