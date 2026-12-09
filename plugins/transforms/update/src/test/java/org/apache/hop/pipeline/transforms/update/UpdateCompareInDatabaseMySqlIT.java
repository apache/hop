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

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.mysql.MySqlDatabaseMeta;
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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * "Compare in database" on MySQL with Connector/J at its default batch options (failed batches
 * recovered, MARKS_FAILED_ROWS), whose UPDATE of several rows joins a derived table (JOIN_SET): the
 * scenarios of {@link UpdateCompareScenarios}, a change of case only on the default
 * case-insensitive collation, columns with another collation than the connection's, and statements
 * cut by bytes under a low maxAllowedPacket. The driver is downloaded, as Hop does.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateCompareInDatabaseMySqlIT {

  private static final String PASSWORD = "hop-compare";
  private static GenericContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    UpdateCompareScenarios.registerWithDownloadedDriver(MySqlDatabaseMeta.class);
    container =
        new GenericContainer<>("mysql:9")
            .withEnv("MYSQL_ROOT_PASSWORD", PASSWORD)
            .withEnv("MYSQL_DATABASE", "hop")
            .withExposedPorts(3306)
            .waitingFor(Wait.forLogMessage(".*ready for connections.*port: 3306.*\\n", 1));
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** The connection, with the scenarios' table dropped. */
  static DatabaseMeta mysql() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "mysql",
            "MYSQL",
            "Native",
            container.getHost(),
            "hop",
            Integer.toString(container.getMappedPort(3306)),
            "root",
            PASSWORD);
    databaseMeta.addExtraOption("MYSQL", "allowPublicKeyRetrieval", "true");
    databaseMeta.addExtraOption("MYSQL", "useSSL", "false");
    UpdateRun.execute(databaseMeta, "DROP TABLE IF EXISTS target");
    return databaseMeta;
  }

  /** Several rows per statement on the primary key; one row per statement otherwise. */
  static String expectedBatch(Mode mode, Key key) {
    return mode == Mode.DEFAULT && key == Key.UNIQUE
        ? MultiRowBatch.class.getSimpleName() + "/" + UpdateComparePins.COMMIT_SIZE
        : RecoverableBatch.class.getSimpleName() + "/1";
  }

  static final Target MYSQL =
      new Target("MySQL", UpdateCompareInDatabaseMySqlIT::mysql, (m, k) -> expectedBatch(m, k));

  static Stream<Arguments> modesAndKeys() {
    return UpdateCompareScenarios.modesAndKeys();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modesAndKeys")
  void onlyChangedRowsAreUpdated(Mode mode, Key key) throws Exception {
    UpdateCompareScenarios.assertOnlyChangedRowsAreUpdated(MYSQL, mode, key);
  }

  @ParameterizedTest
  @EnumSource(
      value = Scenario.class,
      names = {"LOOKUP_IGNORED", "SKIP_LOOKUP_ERROR_HOP", "BAD_ROW_WITHOUT_ERROR_HOP"})
  void asBeforeRunsAsBefore(Scenario scenario) throws Exception {
    UpdateCompareScenarios.assertAsBeforeRunsAsBefore(MYSQL, scenario);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void aFailedStatementIsRecoveredWithExactCounters(Key key) throws Exception {
    UpdateCompareScenarios.assertFailedStatementIsRecoveredWithExactCounters(MYSQL, key);
  }

  @ParameterizedTest
  @EnumSource(Key.class)
  void manyRowsCountAsRowByRow(Key key) throws Exception {
    UpdateCompareScenarios.assertManyRowsCountAsRowByRow(MYSQL, key);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "100"})
  void aChangeOfCaseOnlyIsNotWritten(String rowsPerStatement) throws Exception {
    UpdateCompareScenarios.assertChangeOfCaseOnlyIsNotWritten(MYSQL, rowsPerStatement);
  }

  /**
   * A key and an update field with other collations than the connection's (utf8mb4_bin and a
   * case-sensitive latin1 one): the values of the derived table compare and seek in the columns'
   * collations, one row and several rows per statement alike, with client-side prepared statements
   * (the default, values sent as literals) and server-side ones. No "Illegal mix of collations": a
   * parameter yields to the column's collation.
   */
  @ParameterizedTest(name = "{0} rows per statement, server-side prepared statements {1}")
  @CsvSource({"1, false", "100, false", "1, true", "100, true"})
  void columnsWithAnotherCollationCompareInTheirOwn(
      String rowsPerStatement, boolean serverPreparedStatements) throws Exception {
    DatabaseMeta databaseMeta = mysql();
    if (serverPreparedStatements) {
      databaseMeta.addExtraOption("MYSQL", "useServerPrepStmts", "true");
    }
    UpdateRun.execute(
        databaseMeta,
        "DROP TABLE IF EXISTS coll_target",
        "CREATE TABLE coll_target (code VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT"
            + " NULL PRIMARY KEY, name VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_general_cs)",
        "INSERT INTO coll_target VALUES ('a', 'abc'), ('A', 'abc'), ('e', 'café')");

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
                new Object[] {"a", "ABC"},
                new Object[] {"A", "abc"},
                new Object[] {"e", "CAFÉ"},
                new Object[] {"b", "x"}));

    assertEquals(0, r.errorCount, r.basicLog.toString());
    assertEquals(
        "1".equals(rowsPerStatement)
            ? RecoverableBatch.class.getSimpleName()
            : MultiRowBatch.class.getSimpleName(),
        r.batchClass);
    // a and e change in a case-sensitive collation; A is unchanged and b is not in the table.
    assertEquals(List.of(4L, 2L, 2L, 4L, 0L, 0L), r.counters());
    if (!"1".equals(rowsPerStatement)) {
      assertTrue(
          r.detailedLog.stream().anyMatch(l -> l.contains("INNER JOIN") && l.contains("s.name")),
          r.detailedLog.toString());
    }
    assertEquals(
        List.of("A:abc", "a:ABC", "e:CAFÉ"),
        UpdateRun.query(databaseMeta, "SELECT code, name FROM coll_target ORDER BY code"));
  }

  /**
   * Rows of 5,000 characters under a maxAllowedPacket of 64 KB: the statements of several rows are
   * cut by bytes, so every statement fits in a packet, all rows are written and the counters stay
   * exact.
   */
  @Test
  void statementsAreCutByBytes() throws Exception {
    DatabaseMeta databaseMeta = mysql();
    databaseMeta.addExtraOption("MYSQL", "maxAllowedPacket", "65536");
    UpdateRun.execute(
        databaseMeta,
        "DROP TABLE IF EXISTS wide_target",
        "CREATE TABLE wide_target (id BIGINT NOT NULL PRIMARY KEY, payload VARCHAR(6000))",
        "INSERT INTO wide_target WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n"
            + " WHERE i < 200) SELECT i, REPEAT('x', 5000) FROM n");
    List<Object[]> rows = new ArrayList<>();
    for (long id = 1; id <= 200; id++) {
      // Even ids change their last character.
      rows.add(new Object[] {id, "x".repeat(4999) + (id % 2 == 0 ? "y" : "x")});
    }
    IRowMeta rowMeta = UpdateCompareScenarios.integers(List.of("id"));
    rowMeta.addValueMeta(new ValueMetaString("payload"));

    Result r =
        UpdateCompareScenarios.run(
            databaseMeta,
            "wide_target",
            List.of("id"),
            List.of("payload"),
            "100",
            100,
            rowMeta,
            rows);

    assertEquals(0, r.errorCount, r.basicLog.toString());
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    // The packet, less what the statement takes besides the rows' values.
    assertTrue(
        r.maxStatementBytes > 0 && r.maxStatementBytes <= 65536, "bytes: " + r.maxStatementBytes);
    // 200 rows of 5,000 bytes are at least 16 statements of 64 KB.
    assertTrue(r.statements >= 16, "statements: " + r.statements);
    assertEquals(List.of(200L, 100L, 100L, 200L, 0L, 0L), r.counters());
    assertEquals(
        List.of("100"),
        UpdateRun.query(
            databaseMeta,
            "SELECT COUNT(*) FROM wide_target WHERE payload LIKE '%y' AND id % 2 = 0"));
  }
}
