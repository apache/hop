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

package org.apache.hop.pipeline.transforms.mergeintotable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.BatchSupport;
import org.apache.hop.core.database.dml.DmlSupport;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Db;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Outcome;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Scenario;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The switches that turn upsert statements of several rows off: the variable
 * HOP_DATABASE_MULTI_ROW_DML, the connection option "Write one row per statement", and
 * HOP_DATABASE_BATCH_RECOVERY=LEGACY.
 *
 * <p>With a switch on, a Merge into table that asks for 100 rows per statement must do exactly what
 * one that asks for 1 does: the same table, the same rows on the main output and the error hop, in
 * the same order and at the same moments, the same error fields and the same counters. A switch on
 * its own must not change a run of one row per statement either. Each run is compared with its
 * twin, so this pins the one-row path as it is, without restating it.
 */
class MergeIntoTableMultiRowSwitchTest {

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    MergeIntoTableH2Harness.registerH2();
    MergeIntoTableH2Harness.registerDuckDb();
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** How statements of several rows are switched off, or not. */
  enum Switch {
    NONE,
    VARIABLE,
    CONNECTION,
    LEGACY
  }

  private static Outcome run(Db db, Scenario scenario, Switch off, int rowsPerStatement)
      throws Exception {
    DatabaseMeta databaseMeta = MergeIntoTableRecoveredBatchTest.database(db);
    databaseMeta.setMultiRowDmlDisabled(off == Switch.CONNECTION);
    Map<String, String> variables =
        switch (off) {
          case VARIABLE -> Map.of(Const.HOP_DATABASE_MULTI_ROW_DML, DmlSupport.MULTI_ROW_DISABLED);
          case LEGACY -> Map.of(Const.HOP_DATABASE_BATCH_RECOVERY, BatchSupport.RECOVERY_LEGACY);
          default -> Map.of();
        };
    return MergeIntoTableRecoveredBatchTest.run(
        db,
        databaseMeta,
        scenario,
        meta -> meta.setRowsPerStatement(Integer.toString(rowsPerStatement)),
        variables);
  }

  static Stream<Arguments> switchedOff() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION, Switch.LEGACY}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchedOff")
  void aHundredRowsPerStatementSwitchedOffRunsAsOne(Db db, Scenario scenario, Switch off)
      throws Exception {
    Outcome hundred = run(db, scenario, off, 100);
    Outcome one = run(db, scenario, off, 1);

    assertEquals(1, hundred.rowsPerStatement());
    assertNotEquals("MultiRowBatch", hundred.batch());
    assertEquals(off == Switch.LEGACY ? "none" : "RecoverableBatch", hundred.batch());
    assertEquals(one, hundred);
  }

  static Stream<Arguments> switchesOfThisOption() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        for (Switch off : new Switch[] {Switch.VARIABLE, Switch.CONNECTION}) {
          arguments.add(Arguments.of(db, scenario, off));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("switchesOfThisOption")
  void theSwitchChangesNothingAtOneRowPerStatement(Db db, Scenario scenario, Switch off)
      throws Exception {
    assertEquals(run(db, scenario, Switch.NONE, 1), run(db, scenario, off, 1));
  }

  static Stream<Arguments> scenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario : Scenario.values()) {
        arguments.add(Arguments.of(db, scenario));
      }
    }
    return arguments.stream();
  }

  /**
   * Without a switch the same runs do write several rows per statement: the tests above can fail.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("scenarios")
  void withoutASwitchSeveralRowsPerStatementAreWritten(Db db, Scenario scenario) throws Exception {
    Outcome hundred = run(db, scenario, Switch.NONE, 100);
    Outcome one = run(db, scenario, Switch.NONE, 1);

    assertTrue(hundred.rowsPerStatement() > 1);
    assertEquals("MultiRowBatch", hundred.batch());
    assertNotEquals(one, hundred);
    // The rows themselves end up the same, a value that can't be bound included.
    assertEquals(one.table(), hundred.table());
    assertEquals(one.outputKeys(), hundred.outputKeys());
    assertEquals(one.errorKeys(), hundred.errorKeys());
    assertEquals(one.errorCodes(), hundred.errorCodes());
    assertEquals(one.counters(), hundred.counters());
  }
}
