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

package org.apache.hop.pipeline.transforms.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.engines.local.transaction.SharedConnectionRun;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Mode;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Scenario;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Sql;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Pins {@link ExecSqlRowWindowPins} on PostgreSQL, where a failed statement really aborts the
 * transaction: the lines are the ones pinned on H2 by {@link ExecSqlRowWindowPinTest}.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class ExecSqlRowWindowPinPostgresIT {

  private static PostgreSQLContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    SharedConnectionRun.registerConnectionGroupExtensionPoint();
    container = new PostgreSQLContainer<>("postgres:16-alpine");
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** A connection of its own for every run, with an empty table {@code target}. */
  static DatabaseMeta database(PostgreSQLContainer<?> container) throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "pin",
            "POSTGRESQL",
            "Native",
            container.getHost(),
            container.getDatabaseName(),
            Integer.toString(container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)),
            container.getUsername(),
            container.getPassword());
    ExecSqlRun.execute(
        databaseMeta, "DROP TABLE IF EXISTS target", ExecSqlRowWindowPins.CREATE_TARGET);
    return databaseMeta;
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins#runs")
  void runsAsPinned(Sql sql, Mode mode, Scenario scenario) throws Exception {
    String key = sql + " " + mode + " " + scenario;
    String outcome = ExecSqlRowWindowPins.run(() -> database(container), sql, mode, scenario);
    assertEquals(ExecSqlRowWindowPins.EXPECTED.get(key), outcome, key);
  }
}
