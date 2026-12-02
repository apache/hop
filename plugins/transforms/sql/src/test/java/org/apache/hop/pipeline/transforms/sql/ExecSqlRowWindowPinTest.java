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

import java.util.UUID;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.pipeline.engines.local.transaction.SharedConnectionRun;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Mode;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Scenario;
import org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins.Sql;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins {@link ExecSqlRowWindowPins} on H2 that aborts a transaction on a failed statement, as
 * PostgreSQL does. The same lines are pinned on PostgreSQL by {@code
 * ExecSqlRowWindowPinPostgresIT}.
 */
class ExecSqlRowWindowPinTest {

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(AbortingH2DatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    SharedConnectionRun.registerConnectionGroupExtensionPoint();
  }

  static DatabaseMeta database() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            "pin",
            "H2_ABORTING",
            "Native",
            "",
            "mem:pin" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1",
            "",
            "sa",
            "");
    ExecSqlRun.execute(databaseMeta, ExecSqlRowWindowPins.CREATE_TARGET);
    return databaseMeta;
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("org.apache.hop.pipeline.transforms.sql.ExecSqlRowWindowPins#runs")
  void runsAsPinned(Sql sql, Mode mode, Scenario scenario) throws Exception {
    String key = sql + " " + mode + " " + scenario;
    String outcome =
        ExecSqlRowWindowPins.run(ExecSqlRowWindowPinTest::database, sql, mode, scenario);
    assertEquals(ExecSqlRowWindowPins.EXPECTED.get(key), outcome, key);
  }
}
