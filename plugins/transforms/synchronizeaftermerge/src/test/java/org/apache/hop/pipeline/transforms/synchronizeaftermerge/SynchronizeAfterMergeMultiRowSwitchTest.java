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

package org.apache.hop.pipeline.transforms.synchronizeaftermerge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeMultiRowTest.Db;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeMultiRowTest.H2MultiRowDatabaseMeta;
import org.apache.hop.pipeline.transforms.synchronizeaftermerge.SynchronizeAfterMergeScenario.Outcome;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches that turn statements of several rows off: the variable HOP_DATABASE_MULTI_ROW_DML,
 * the connection option "Write one row per statement", and HOP_DATABASE_BATCH_RECOVERY=LEGACY.
 *
 * <p>With a switch on, a Synchronize after merge that asks for 100 rows per statement must do
 * exactly what one that asks for 1 does: the same tables, the same rows on the main output and the
 * error hop, in the same order and at the same moments, the same error codes and the same counters,
 * with the same batches. Each run is compared with its twin, so this pins the one-row path as it
 * is, without restating it.
 */
class SynchronizeAfterMergeMultiRowSwitchTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(H2MultiRowDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** How statements of several rows are switched off, or not. */
  enum Switch {
    NONE,
    VARIABLE,
    CONNECTION,
    LEGACY
  }

  /** The line of a run and its batches. */
  record Twin(String line, Map<String, String> batchClasses, Map<String, Integer> rows) {}

  private static Twin run(
      Db db, SynchronizeAfterMergeScenario scenario, Switch off, int rowsPerStatement)
      throws Exception {
    Outcome outcome =
        scenario.outcome(
            name -> {
              DatabaseMeta databaseMeta =
                  SynchronizeAfterMergeMultiRowTest.database(db, null, folder);
              databaseMeta.setMultiRowDmlDisabled(off == Switch.CONNECTION);
              return databaseMeta;
            },
            run -> {
              run.rowsPerStatement(rowsPerStatement)
                  .recovery(off == Switch.LEGACY ? "LEGACY" : null);
              if (off == Switch.VARIABLE) {
                run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
              }
              return run;
            });
    return new Twin(
        outcome.line(), outcome.result().batchClasses, outcome.result().rowsPerStatement);
  }

  static final Db[] DATABASES = {Db.H2, Db.H2_MULTI_ROW, Db.DUCKDB};

  static Stream<Arguments> switchedOff() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : DATABASES) {
      for (SynchronizeAfterMergeScenario scenario : SynchronizeAfterMergeScenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION, Switch.LEGACY}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchedOff")
  void aHundredRowsPerStatementSwitchedOffRunsAsOne(
      Db db, SynchronizeAfterMergeScenario scenario, Switch off) throws Exception {
    Twin hundred = run(db, scenario, off, 100);
    Twin one = run(db, scenario, off, 1);

    assertFalse(hundred.batchClasses().containsValue("MultiRowBatch"));
    assertTrue(hundred.rows().values().stream().allMatch(rows -> rows == 1));
    assertEquals(one, hundred);
  }

  static Stream<Arguments> switchesOfThisOption() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : DATABASES) {
      for (SynchronizeAfterMergeScenario scenario : SynchronizeAfterMergeScenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  /** A switch on its own changes nothing at one row per statement. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchesOfThisOption")
  void theSwitchChangesNothingAtOneRowPerStatement(
      Db db, SynchronizeAfterMergeScenario scenario, Switch off) throws Exception {
    assertEquals(run(db, scenario, Switch.NONE, 1), run(db, scenario, off, 1));
  }

  static Stream<Arguments> batchedScenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : DATABASES) {
      for (SynchronizeAfterMergeScenario scenario : SynchronizeAfterMergeScenario.values()) {
        if (scenario != SynchronizeAfterMergeScenario.NO_BATCH) {
          arguments.add(Arguments.of(db, scenario));
        }
      }
    }
    return arguments.stream();
  }

  /**
   * Without a switch the same runs do write several rows per statement: the tests above can fail.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("batchedScenarios")
  void withoutASwitchSeveralRowsPerStatementAreWritten(
      Db db, SynchronizeAfterMergeScenario scenario) throws Exception {
    Twin hundred = run(db, scenario, Switch.NONE, 100);
    Twin one = run(db, scenario, Switch.NONE, 1);

    assertTrue(hundred.batchClasses().containsValue("MultiRowBatch"));
    assertTrue(hundred.rows().values().stream().anyMatch(rows -> rows > 1));
    assertNotEquals(one, hundred);
  }
}
