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
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.databases.mssqlnative.MsSqlServerNativeDatabaseMeta;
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
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * "Compare in database" on SQL Server with the native driver (failed batches recovered,
 * MARKS_FAILED_ROWS), whose UPDATE of several rows joins a VALUES list cast to the column types and
 * collations (FROM_JOIN): the scenarios of {@link UpdateCompareScenarios}, a change of case only on
 * the default case-insensitive collation, a case-sensitive key and a Greek case-sensitive update
 * field, and the limit of 2,098 parameters per statement. The image is amd64 only, so it runs
 * emulated on ARM.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateCompareInDatabaseMsSqlIT {

  private static final String PASSWORD = "Hop_Compare_2026!";
  private static GenericContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(MsSqlServerNativeDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container =
        new GenericContainer<>("mcr.microsoft.com/mssql/server:2022-latest")
            .withCreateContainerCmdModifier(cmd -> cmd.withPlatform("linux/amd64"))
            .withEnv("ACCEPT_EULA", "Y")
            .withEnv("MSSQL_SA_PASSWORD", PASSWORD)
            .withExposedPorts(1433)
            .waitingFor(
                Wait.forLogMessage(".*SQL Server is now ready for client connections.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(5)));
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** The connection, with the scenarios' table dropped. */
  static DatabaseMeta mssql() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "mssql",
            "MSSQLNATIVE",
            "Native",
            container.getHost(),
            "master",
            Integer.toString(container.getMappedPort(1433)),
            "sa",
            PASSWORD);
    databaseMeta.addExtraOption("MSSQLNATIVE", "encrypt", "false");
    databaseMeta.addExtraOption("MSSQLNATIVE", "trustServerCertificate", "true");
    // The server logs "ready" a moment before it accepts logins.
    for (int attempt = 0; ; attempt++) {
      try {
        UpdateRun.execute(databaseMeta, "DROP TABLE IF EXISTS target");
        return databaseMeta;
      } catch (Exception e) {
        if (attempt > 30) {
          throw e;
        }
        Thread.sleep(1000);
      }
    }
  }

  /** Several rows per statement on the primary key; one row per statement otherwise. */
  static String expectedBatch(Mode mode, Key key) {
    return mode == Mode.DEFAULT && key == Key.UNIQUE
        ? MultiRowBatch.class.getSimpleName() + "/" + UpdateComparePins.COMMIT_SIZE
        : RecoverableBatch.class.getSimpleName() + "/1";
  }

  static final Target MSSQL =
      new Target(
          "SQL Server", UpdateCompareInDatabaseMsSqlIT::mssql, (m, k) -> expectedBatch(m, k));

  static Stream<Arguments> modesAndKeys() {
    return UpdateCompareScenarios.modesAndKeys();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modesAndKeys")
  void onlyChangedRowsAreUpdated(Mode mode, Key key) throws Exception {
    UpdateCompareScenarios.assertOnlyChangedRowsAreUpdated(MSSQL, mode, key);
  }

  @ParameterizedTest
  @EnumSource(
      value = Scenario.class,
      names = {"LOOKUP_IGNORED", "SKIP_LOOKUP_ERROR_HOP", "BAD_ROW_WITHOUT_ERROR_HOP"})
  void asBeforeRunsAsBefore(Scenario scenario) throws Exception {
    UpdateCompareScenarios.assertAsBeforeRunsAsBefore(MSSQL, scenario);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void aFailedStatementIsRecoveredWithExactCounters(Key key) throws Exception {
    UpdateCompareScenarios.assertFailedStatementIsRecoveredWithExactCounters(MSSQL, key);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void manyRowsCountAsRowByRow(Key key) throws Exception {
    UpdateCompareScenarios.assertManyRowsCountAsRowByRow(MSSQL, key);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "100"})
  void aChangeOfCaseOnlyIsNotWritten(String rowsPerStatement) throws Exception {
    UpdateCompareScenarios.assertChangeOfCaseOnlyIsNotWritten(MSSQL, rowsPerStatement);
  }

  /**
   * A case-sensitive key and a Greek case-sensitive update field: the parameters are cast with the
   * columns' collations, so the rows seek their own key ('a' is not 'A') and a change of case
   * counts, in Greek too, one row and several rows per statement alike.
   */
  @ParameterizedTest
  @ValueSource(strings = {"1", "100"})
  void columnsWithAnotherCollationCompareInTheirOwn(String rowsPerStatement) throws Exception {
    String lower = "αβγ";
    String upper = "ΑΒΓ";
    DatabaseMeta databaseMeta = mssql();
    UpdateRun.execute(
        databaseMeta,
        "DROP TABLE IF EXISTS coll_target",
        "CREATE TABLE coll_target (code VARCHAR(10) COLLATE Latin1_General_CS_AS NOT NULL"
            + " PRIMARY KEY, name VARCHAR(20) COLLATE Greek_CS_AS)",
        "INSERT INTO coll_target VALUES ('a', N'"
            + lower
            + "'), ('A', N'"
            + lower
            + "'), ('e', 'abc')");

    Result r =
        UpdateCompareScenarios.run(
            databaseMeta,
            "coll_target",
            List.of("code"),
            List.of("name"),
            rowsPerStatement,
            10,
            UpdateCompareScenarios.strings("code", "name"),
            List.of(
                new Object[] {"a", upper},
                new Object[] {"A", lower},
                new Object[] {"e", "ABC"},
                new Object[] {"b", "x"}));

    assertEquals(0, r.errorCount, r.basicLog.toString());
    boolean multiRow = !"1".equals(rowsPerStatement);
    assertEquals(
        multiRow ? MultiRowBatch.class.getSimpleName() : RecoverableBatch.class.getSimpleName(),
        r.batchClass);
    if (multiRow) {
      assertTrue(
          r.detailedLog.stream()
              .anyMatch(
                  l -> l.contains("COLLATE Greek_CS_AS") && l.contains("Latin1_General_CS_AS")),
          r.detailedLog.toString());
    }
    // a and e change in a case-sensitive collation; A is unchanged and b is not in the table.
    assertEquals(List.of(4L, 2L, 2L, 4L, 0L, 0L), r.counters());
    assertEquals(
        List.of("A:" + lower, "a:" + upper, "e:ABC"),
        UpdateRun.query(
            databaseMeta,
            "SELECT code, name FROM coll_target ORDER BY code COLLATE Latin1_General_BIN"));
  }

  /**
   * Two keys and 70 update fields take 72 parameters a row, so 2,098 parameters hold 29 rows: the
   * statements carry 29 rows, the detailed log says why, and the results and counters are exact.
   */
  @Test
  void theParameterLimitLowersTheRowsPerStatement() throws Exception {
    int columns = 70;
    List<String> values = new ArrayList<>();
    for (int c = 1; c <= columns; c++) {
      values.add("c" + c);
    }
    StringBuilder create =
        new StringBuilder("CREATE TABLE wide_target (k1 INT NOT NULL, k2 INT NOT NULL");
    for (String value : values) {
      create.append(", ").append(value).append(" INT");
    }
    create.append(", PRIMARY KEY (k1, k2))");
    StringBuilder insert = new StringBuilder("INSERT INTO wide_target VALUES ");
    List<Object[]> rows = new ArrayList<>();
    for (long i = 1; i <= 120; i++) {
      insert.append(i == 1 ? "" : ", ").append('(').append(i).append(", 0");
      Object[] row = new Object[2 + columns];
      row[0] = i;
      row[1] = 0L;
      for (int c = 1; c <= columns; c++) {
        insert.append(", ").append(i);
        // Every third row changes c35.
        row[1 + c] = c == 35 && i % 3 == 0 ? i + 1000 : i;
      }
      insert.append(')');
      rows.add(row);
    }
    DatabaseMeta databaseMeta = mssql();
    UpdateRun.execute(
        databaseMeta, "DROP TABLE IF EXISTS wide_target", create.toString(), insert.toString());
    List<String> fields = new ArrayList<>(List.of("k1", "k2"));
    fields.addAll(values);

    Result r =
        UpdateCompareScenarios.run(
            databaseMeta,
            "wide_target",
            List.of("k1", "k2"),
            values,
            "100",
            100,
            UpdateCompareScenarios.integers(fields),
            rows);

    assertEquals(0, r.errorCount, r.basicLog.toString());
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(29, r.rowsPerStatement);
    assertTrue(
        r.detailedLog.stream().anyMatch(l -> l.contains("2098") && l.contains("29")),
        r.detailedLog.toString());
    assertEquals(List.of(120L, 40L, 80L, 120L, 0L, 0L), r.counters());
    assertEquals(
        List.of("40"),
        UpdateRun.query(databaseMeta, "SELECT COUNT(*) FROM wide_target WHERE c35 = k1 + 1000"));
  }
}
