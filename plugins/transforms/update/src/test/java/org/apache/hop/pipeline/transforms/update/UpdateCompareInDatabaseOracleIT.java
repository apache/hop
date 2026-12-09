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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.databases.oracle.OracleDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
import org.apache.hop.pipeline.transforms.update.UpdateCompareScenarios.Target;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * "Compare in database" on Oracle (failed batches recovered, KEEPS_PREFIX), which declares no
 * UPDATE of several rows, so every row is a statement of its own: the scenarios of {@link
 * UpdateCompareScenarios}, and an empty string, which Oracle stores as NULL. The driver is
 * downloaded, as Hop does.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateCompareInDatabaseOracleIT {

  private static final String PASSWORD = "HopCompare2026";
  private static GenericContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    UpdateCompareScenarios.registerWithDownloadedDriver(OracleDatabaseMeta.class);
    container =
        new GenericContainer<>("gvenzl/oracle-free:23-slim-faststart")
            .withEnv("ORACLE_PASSWORD", PASSWORD)
            .withEnv("APP_USER", "hop")
            .withEnv("APP_USER_PASSWORD", PASSWORD)
            .withExposedPorts(1521)
            .waitingFor(
                Wait.forLogMessage(".*DATABASE IS READY TO USE!.*\\n", 1)
                    .withStartupTimeout(Duration.ofMinutes(8)));
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** The connection, with the scenarios' table dropped. */
  static DatabaseMeta oracle() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "oracle",
            "ORACLE",
            "Native",
            container.getHost(),
            "/FREEPDB1",
            Integer.toString(container.getMappedPort(1521)),
            "hop",
            PASSWORD);
    UpdateRun.execute(databaseMeta, "DROP TABLE IF EXISTS target");
    return databaseMeta;
  }

  /** One row per statement everywhere: Oracle declares no UPDATE of several rows. */
  static final Target ORACLE =
      new Target(
          "Oracle",
          UpdateCompareInDatabaseOracleIT::oracle,
          (mode, key) -> RecoverableBatch.class.getSimpleName() + "/1");

  static Stream<Arguments> modesAndKeys() {
    return UpdateCompareScenarios.modesAndKeys();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modesAndKeys")
  void onlyChangedRowsAreUpdated(Mode mode, Key key) throws Exception {
    UpdateCompareScenarios.assertOnlyChangedRowsAreUpdated(ORACLE, mode, key);
  }

  @ParameterizedTest
  @EnumSource(
      value = Scenario.class,
      names = {"LOOKUP_IGNORED", "SKIP_LOOKUP_ERROR_HOP", "BAD_ROW_WITHOUT_ERROR_HOP"})
  void asBeforeRunsAsBefore(Scenario scenario) throws Exception {
    UpdateCompareScenarios.assertAsBeforeRunsAsBefore(ORACLE, scenario);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void aFailedStatementIsRecoveredWithExactCounters(Key key) throws Exception {
    UpdateCompareScenarios.assertFailedStatementIsRecoveredWithExactCounters(ORACLE, key);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void manyRowsCountAsRowByRow(Key key) throws Exception {
    UpdateCompareScenarios.assertManyRowsCountAsRowByRow(ORACLE, key);
  }

  /**
   * Oracle stores an empty string as NULL: an empty name where the table holds NULL is unchanged,
   * where it holds a value it sets NULL.
   */
  @Test
  void anEmptyStringIsNull() throws Exception {
    DatabaseMeta databaseMeta = UpdateComparePins.seeded(UpdateCompareInDatabaseOracleIT::oracle);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                Scenario.LOOKUP_IGNORED,
                meta -> meta.setCompareInDatabase(true))
            .run(
                UpdateComparePins.inputRowMeta(),
                List.of(
                    // 3 holds a NULL name, 1 the name n1, 4 a NULL amount.
                    UpdateComparePins.row(3, "", 30L),
                    UpdateComparePins.row(1, "", 10L),
                    UpdateComparePins.row(4, "n4", null)));

    assertEquals(0, r.errorCount, r.basicLog.toString());
    assertEquals(List.of(3L, 1L, 2L, 3L, 0L, 0L), r.counters());
    List<String> table = UpdateRun.query(databaseMeta, UpdateComparePins.SELECT_TARGET);
    assertTrue(table.contains("1:0:null:10"), table.toString());
    assertTrue(table.contains("3:0:null:30"), table.toString());
    assertTrue(table.contains("4:0:n4:null"), table.toString());
  }
}
