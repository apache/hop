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

package org.apache.hop.databases.oracle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.junit.batch.DownloadedJdbcDriver;
import org.apache.hop.junit.dml.RealDriverDmlScenario;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Runs the multi-row UPDATE, DELETE and MERGE statements the Oracle dialect declares against Oracle
 * Database 23 Free through a multi-row batch, also at the limits, and checks the limits themselves,
 * with the ojdbc driver Hop downloads (it is not shipped, and not a build dependency). Needs
 * Docker; runs with {@code -Dhop.it.dml=true}.
 */
@EnabledIfSystemProperty(named = "hop.it.dml", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class OracleDmlIT {

  private static final String PASSWORD = "HopMerge2026";
  private static GenericContainer<?> container;
  private static DownloadedJdbcDriver driver;

  @BeforeAll
  static void startContainer() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    container =
        new GenericContainer<>("gvenzl/oracle-free:23-slim-faststart")
            .withEnv("ORACLE_PASSWORD", PASSWORD)
            .withExposedPorts(1521)
            .waitingFor(
                Wait.forLogMessage(".*DATABASE IS READY TO USE!.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(8)));
    container.start();
    OracleDatabaseMeta dialect = new OracleDatabaseMeta();
    driver =
        DownloadedJdbcDriver.load(
            dialect.getDriverDownload(),
            dialect.getDriverClass(),
            Path.of("target", "jdbc-drivers"));
  }

  @AfterAll
  static void stopContainer() {
    if (container != null) {
      container.stop();
    }
  }

  private static Connection connect() throws Exception {
    return driver.connect(
        "jdbc:oracle:thin:@"
            + container.getHost()
            + ":"
            + container.getMappedPort(1521)
            + "/FREEPDB1",
        "system",
        PASSWORD);
  }

  private static DatabaseMeta databaseMeta() {
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new OracleDatabaseMeta());
    return databaseMeta;
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void theDeclaredStatementsWork(int rowsPerStatement) throws Exception {
    try (Connection connection = connect()) {
      String server = "oracle x" + rowsPerStatement;
      System.out.println(server + ": " + connection.getMetaData().getDatabaseProductVersion());
      RealDriverDmlScenario.assertDeclaredStatements(
              connection, databaseMeta(), "DML_TEST", rowsPerStatement)
          .forEach(sql -> System.out.println(server + ": " + sql));
    }
  }

  @Test
  void statementsAtTheLimitsWork() throws Exception {
    try (Connection connection = connect()) {
      RealDriverDmlScenario.assertLimitsHold(connection, databaseMeta(), "DML_LIMIT", 100_000)
          .forEach(line -> System.out.println("oracle: " + line));
    }
  }

  /**
   * The limits: an IN list of one column takes 1000 values (ORA-01795 before 23.26); a statement
   * takes 65535 binds, not 65536 (a list of pairs has no 1000 limit).
   */
  @Test
  void theLimitsAreReal() throws Exception {
    try (Connection connection = connect()) {
      for (int values : new int[] {1000, 1001}) {
        String sql = "SELECT 1 FROM dual WHERE 1 IN (" + list("?", values) + ")";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
          for (int i = 1; i <= values; i++) {
            statement.setInt(i, i);
          }
          if (values == 1000) {
            statement.executeQuery().close();
          } else {
            // ORA-01795 up to 23ai; 23.26 ("26ai") takes it. The dialect keeps the old limit.
            try {
              statement.executeQuery().close();
              System.out.println("Oracle IN list of " + values + ": ok");
            } catch (SQLException e) {
              System.out.println("Oracle IN list of " + values + ": " + e.getMessage());
            }
          }
        }
      }
      for (int binds : new int[] {65535, 65536}) {
        // A list of pairs has no 1000 limit: (1, ?) IN ((1, ?), (1, ?), ...).
        String sql = "SELECT 1 FROM dual WHERE (1, ?) IN (" + list("(1, ?)", binds - 1) + ")";
        int count = binds;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
          for (int i = 1; i <= count; i++) {
            statement.setInt(i, i);
          }
          if (count <= 65535) {
            statement.executeQuery().close();
            System.out.println("Oracle with " + count + " binds: ok");
          } else {
            SQLException e = assertThrows(SQLException.class, statement::executeQuery);
            System.out.println("Oracle with " + count + " binds: " + e.getMessage());
          }
        }
      }
    }
  }

  /**
   * Oracle 23ai has a VALUES list of several rows in an INSERT; older versions don't. The dialect
   * writes neither: an INSERT stays one row per statement. The rows of a UNION ALL source, as in
   * the multi-row MERGE, must agree in type: a NULL bound as VARCHAR next to a number is refused,
   * which is why Hop binds a NULL with the type of its value.
   */
  @Test
  void insertForms() throws Exception {
    try (Connection connection = connect()) {
      try (Statement statement = connection.createStatement()) {
        statement.execute("CREATE TABLE DML_FORMS (ID NUMBER(10), N NUMBER(10,2))");
      }
      try {
        try (PreparedStatement statement =
            connection.prepareStatement("INSERT INTO DML_FORMS (ID, N) VALUES (?, ?), (?, ?)")) {
          statement.setInt(1, 1);
          statement.setBigDecimal(2, new BigDecimal("1.25"));
          statement.setInt(3, 2);
          statement.setNull(4, Types.DECIMAL);
          assertEquals(2, statement.executeUpdate());
          System.out.println("Oracle 23 INSERT VALUES list of two rows: ok");
        }
        try (PreparedStatement statement =
            connection.prepareStatement(
                "INSERT INTO DML_FORMS (ID, N) SELECT ?, ? FROM dual UNION ALL SELECT ?, ? FROM"
                    + " dual")) {
          statement.setInt(1, 3);
          statement.setNull(2, Types.VARCHAR);
          statement.setInt(3, 4);
          statement.setBigDecimal(4, new BigDecimal("4.25"));
          SQLException e = assertThrows(SQLException.class, statement::executeUpdate);
          System.out.println(
              "Oracle UNION ALL, NULL as VARCHAR next to a number: " + e.getMessage());
        }
      } finally {
        try (Statement statement = connection.createStatement()) {
          statement.execute("DROP TABLE DML_FORMS");
        }
      }
    }
  }

  /** Times 100,000 rows of every operation. Run with {@code -Dhop.dml.benchmark=true}. */
  @Test
  @EnabledIfSystemProperty(named = "hop.dml.benchmark", matches = "true")
  void measure() throws Exception {
    try (Connection connection = connect()) {
      RealDriverDmlScenario.assertWrittenAndTime(
              connection, databaseMeta(), "DML_BENCH", 100_000, 100, 1000)
          .forEach(line -> System.out.println("oracle BENCH " + line));
    }
  }

  private static String list(String item, int count) {
    StringBuilder list = new StringBuilder();
    for (int i = 0; i < count; i++) {
      list.append(i == 0 ? "" : ", ").append(item);
    }
    return list.toString();
  }
}
