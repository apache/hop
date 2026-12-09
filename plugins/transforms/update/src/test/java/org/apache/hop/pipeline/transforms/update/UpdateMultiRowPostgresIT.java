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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateRecoveredScenarios.Target;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Update with several rows per statement on PostgreSQL, whose contract LOSES_WHOLE_BATCH is
 * validated and whose UPDATE of several rows joins a VALUES list cast to the column types: the
 * scenarios of {@link UpdateRecoveredScenarios} with 1, 5 and 100 rows per statement.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateMultiRowPostgresIT {

  private static PostgreSQLContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container = new PostgreSQLContainer<>("postgres:16-alpine");
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** The connection, with the scenarios' table dropped. */
  static DatabaseMeta postgres() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "pg",
            "POSTGRESQL",
            "Native",
            container.getHost(),
            container.getDatabaseName(),
            Integer.toString(container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)),
            container.getUsername(),
            container.getPassword());
    UpdateRun.execute(databaseMeta, "DROP TABLE IF EXISTS target");
    return databaseMeta;
  }

  static Target target(int rowsPerStatement) {
    return new Target(
        "PostgreSQL, " + rowsPerStatement + " rows per statement",
        UpdateMultiRowPostgresIT::postgres,
        meta -> meta.setRowsPerStatement(Integer.toString(rowsPerStatement)),
        r -> {
          assertRecovered(r);
          assertEquals(
              rowsPerStatement > 1
                  ? MultiRowBatch.class.getSimpleName()
                  : RecoverableBatch.class.getSimpleName(),
              r.batchClass);
        });
  }

  static List<Target> targets() {
    return List.of(target(1), target(5), target(100));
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

  @ParameterizedTest(name = "{0}")
  @MethodSource("targets")
  void theFlagFieldSaysWhichKeysWereFound(Target target) throws Exception {
    UpdateRecoveredScenarios.assertFlagFieldSaysWhichKeysWereFound(target, 2);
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

  /** The statement PostgreSQL runs, as the detailed log shows it. */
  @Test
  void theStatementJoinsAValuesListCastToTheColumnTypes() throws Exception {
    Target target = target(100);
    DatabaseMeta databaseMeta = seeded(target);

    Result r =
        UpdateRecoveredScenarios.run(
            UpdateRecoveredScenarios.run(target, databaseMeta, Mode.SKIP_LOOKUP, 100, false)
                .logLevel(LogLevel.DETAILED),
            target,
            List.of(row(1, "a", 0, 1), row(2, "b", 0, 2)));

    assertEquals(100, r.rowsPerStatement);
    String line =
        r.detailedLog.stream()
            .filter(l -> l.startsWith("Updating up to 100 rows per statement"))
            .findFirst()
            .orElseThrow();
    assertTrue(line.contains("FROM"), line);
    assertTrue(line.contains("CAST(? AS"), line);
    assertEquals(UpdateRun.ids(1, 2), r.outputKeys());
  }
}
