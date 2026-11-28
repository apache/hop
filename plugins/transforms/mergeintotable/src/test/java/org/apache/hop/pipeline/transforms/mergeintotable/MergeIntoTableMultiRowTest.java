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

import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.database;
import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.expected;
import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.inputRowMeta;
import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.meta;
import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.row;
import static org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.run;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.database.dml.UpsertForm;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Db;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Expected;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Outcome;
import org.apache.hop.pipeline.transforms.mergeintotable.MergeIntoTableRecoveredBatchTest.Scenario;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Merge into table with several rows per upsert statement. The verdicts of every scenario are
 * pinned for one and for 100 rows per statement by {@link MergeIntoTableRecoveredBatchTest}; this
 * class checks what is particular to several rows: that statements do carry several rows, how a
 * commit is cut into statements, every batch failure contract (on H2 with a test dialect that
 * claims it), a dialect that declares the upsert for one row only, a value that can't be bound
 * (bound on arrival, as with one row per statement), batchComplete and a stopped transform.
 */
class MergeIntoTableMultiRowTest {

  @BeforeAll
  static void initHop() throws Exception {
    HopClientEnvironment.init();
    MergeIntoTableH2Harness.registerH2();
    MergeIntoTableH2Harness.registerDuckDb();
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** H2's own multi-row MERGE, on the H2 test dialect whose contract a test chooses. */
  private static final DmlSyntax MULTI_ROW_MERGE =
      DmlSyntax.builder()
          .rowSource(DmlSyntax.RowSource.VALUES)
          .upsert(DmlSyntax.Upsert.of(UpsertForm.MERGE).withMultiRow(true))
          .build();

  /** H2 on a test dialect with the given syntax and batch failure contract. */
  private static DatabaseMeta h2(DmlSyntax syntax, BatchFailureContract contract) {
    DatabaseMeta databaseMeta = MergeIntoTableH2Harness.h2();
    MergeTestH2Database dialect =
        (MergeTestH2Database) MergeIntoTableH2Harness.dialect(databaseMeta.getIDatabase(), syntax);
    dialect.setContract(contract);
    databaseMeta.setIDatabase(dialect);
    return databaseMeta;
  }

  private static void assertVerdicts(Scenario scenario, Outcome outcome) {
    Expected expected = expected(scenario);
    assertEquals(expected.table(), outcome.table());
    assertEquals(expected.output(), outcome.outputKeys());
    assertEquals(expected.errors(), outcome.errorKeys());
    assertEquals(expected.codes(), outcome.errorCodes());
    long n = scenario.rows.size();
    assertEquals(
        List.of(n, (long) expected.output().size(), (long) expected.errors().size(), 0L, 0L, 0L),
        outcome.counters(),
        Outcome.COUNTERS);
  }

  /** 23 rows at commit size 10: each batch of 10 is one statement of 8 rows and one of 2. */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void aCommitIsWrittenWithFewStatements(Db db) throws Exception {
    Outcome outcome = run(db, Scenario.CLEAN, 100);

    assertEquals("MultiRowBatch", outcome.batch());
    assertEquals(100, outcome.rowsPerStatement());
    // 10 = 8 + 2, 10 = 8 + 2 and the remainder 3 = 2 + 1.
    assertEquals(6, outcome.statements());
    assertVerdicts(Scenario.CLEAN, outcome);
  }

  /** Three rows per statement: a batch of 10 is 3 + 3 + 3 + 1, the remainder of 3 one statement. */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void theRowsPerStatementCutEveryBatch(Db db) throws Exception {
    Outcome outcome = run(db, Scenario.CLEAN, 3);

    assertEquals(3, outcome.rowsPerStatement());
    assertEquals(4 + 4 + 1, outcome.statements());
    assertVerdicts(Scenario.CLEAN, outcome);
  }

  static Stream<Arguments> contractsAndScenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (BatchFailureContract contract :
        new BatchFailureContract[] {
          BatchFailureContract.MARKS_FAILED_ROWS,
          BatchFailureContract.KEEPS_PREFIX,
          BatchFailureContract.LOSES_WHOLE_BATCH
        }) {
      for (Scenario scenario :
          new Scenario[] {
            Scenario.ERROR_HOP,
            Scenario.REPEATED_KEYS,
            Scenario.UNBOUND_WITH_ERROR_HOP,
            Scenario.CHANGED_ONLY
          }) {
        arguments.add(Arguments.of(contract, scenario));
      }
    }
    return arguments.stream();
  }

  /**
   * Under every recovered contract a failed statement of several rows is worked out: exactly the
   * bad rows reach the error hop, in input order, and every other row is written once.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("contractsAndScenarios")
  void everyContractGivesEveryRowOneVerdict(BatchFailureContract contract, Scenario scenario)
      throws Exception {
    Outcome outcome =
        run(
            Db.H2,
            h2(MULTI_ROW_MERGE, contract),
            scenario,
            meta -> meta.setRowsPerStatement("100"),
            Map.of());

    assertEquals("MultiRowBatch", outcome.batch());
    assertTrue(outcome.statements() < scenario.rows.size(), "statements of several rows");
    // A refused row made its statement fail: its rows were run again one by one.
    assertTrue(outcome.fallbackRows() > 0);
    assertVerdicts(scenario, outcome);
  }

  /**
   * A dialect that declares its MERGE for one row only keeps the one-row batch, and runs exactly as
   * with one row per statement.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(
      value = Scenario.class,
      names = {"CLEAN", "ERROR_HOP", "UNBOUND_WITHOUT_ERROR_HOP"})
  void anUpsertDeclaredForOneRowStaysOneRowPerStatement(Scenario scenario) throws Exception {
    DmlSyntax oneRow = DmlSyntax.STANDARD_MERGE;
    Outcome hundred =
        run(
            Db.H2,
            h2(oneRow, BatchFailureContract.MARKS_FAILED_ROWS),
            scenario,
            meta -> meta.setRowsPerStatement("100"),
            Map.of());
    Outcome one =
        run(
            Db.H2,
            h2(oneRow, BatchFailureContract.MARKS_FAILED_ROWS),
            scenario,
            meta -> meta.setRowsPerStatement("1"),
            Map.of());

    assertEquals("RecoverableBatch", hundred.batch());
    assertEquals(1, hundred.rowsPerStatement());
    assertEquals(withoutDescriptions(one), withoutDescriptions(hundred));
  }

  /** The database's own messages name the statement's parameters, which differ per statement. */
  static Outcome withoutDescriptions(Outcome outcome) {
    return new Outcome(
        outcome.table(),
        outcome.outputKeys(),
        outcome.errorKeys(),
        outcome.errorCodes(),
        List.of(),
        outcome.outputSizeAtRead(),
        outcome.errorSizeAtRead(),
        outcome.counters(),
        outcome.batch(),
        outcome.rowsPerStatement(),
        outcome.statements(),
        outcome.fallbackRows());
  }

  /**
   * Every row is bound to the one-row statement when it arrives, so a value that can't be bound
   * behaves as with one row per statement: the same rows written, passed on and refused, at the
   * same moments, with the same error fields and counters, with an error hop and without.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("unboundScenarios")
  void anUnboundRowBehavesAsWithOneRowPerStatement(Db db, Scenario scenario) throws Exception {
    Outcome hundred = run(db, scenario, 100);
    Outcome one = run(db, scenario, 1);

    assertEquals("MultiRowBatch", hundred.batch());
    assertEquals(sameAsOneRow(one), sameAsOneRow(hundred));
  }

  static Stream<Arguments> unboundScenarios() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : Db.values()) {
      for (Scenario scenario :
          new Scenario[] {Scenario.UNBOUND_WITH_ERROR_HOP, Scenario.UNBOUND_WITHOUT_ERROR_HOP}) {
        arguments.add(Arguments.of(db, scenario));
      }
    }
    return arguments.stream();
  }

  /**
   * What a run shows outside of the batch: the batch class and its statements are left out, and so
   * are the descriptions of rows the database refused (they quote the statement).
   */
  static Outcome sameAsOneRow(Outcome outcome) {
    List<String> descriptions = new ArrayList<>();
    for (int i = 0; i < outcome.errorCodes().size(); i++) {
      descriptions.add(
          "MIT001".equals(outcome.errorCodes().get(i))
              ? outcome.errorDescriptions().get(i)
              : "refused by the database");
    }
    return new Outcome(
        outcome.table(),
        outcome.outputKeys(),
        outcome.errorKeys(),
        outcome.errorCodes(),
        descriptions,
        outcome.outputSizeAtRead(),
        outcome.errorSizeAtRead(),
        outcome.counters(),
        "",
        0,
        0,
        0);
  }

  /** With an error hop the row that can't be bound goes there with MIT001, in its turn. */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void anUnboundRowWithAnErrorHopKeepsItsPlace(Db db) throws Exception {
    Outcome outcome = run(db, Scenario.UNBOUND_WITH_ERROR_HOP, 100);

    assertEquals(List.of(6L, 12L), outcome.errorKeys());
    assertEquals(List.of("MIT001", "MIT002"), outcome.errorCodes());
    assertTrue(outcome.errorDescriptions().get(0).contains("BigNumber"));
    assertVerdicts(Scenario.UNBOUND_WITH_ERROR_HOP, outcome);
  }

  private static MergeIntoTableH2Harness h2Harness() throws Exception {
    MergeIntoTableH2Harness harness = MergeIntoTableH2Harness.on(database(Db.H2));
    harness.execute(MergeIntoTableRecoveredBatchTest.CREATE_TARGET);
    return harness;
  }

  private static MergeIntoTableMeta hundredRowsPerStatement() {
    MergeIntoTableMeta meta = meta(Db.H2, Scenario.CLEAN);
    meta.setCommitSize("100");
    return meta;
  }

  @Test
  void batchCompleteRunsAndCommitsThePendingStatements() throws Exception {
    MergeIntoTableH2Harness h2 = h2Harness();
    h2.input.add(row(1, "a", "1"));
    h2.input.add(row(2, "b", "2"));
    MergeIntoTable transform = h2.create(hundredRowsPerStatement(), inputRowMeta(), false);
    assertTrue(transform.init());
    try {
      assertTrue(transform.processRow());
      assertTrue(transform.processRow());
      assertInstanceOf(MultiRowBatch.class, transform.getData().batch);
      assertTrue(h2.output.isEmpty(), "rows wait in the batch until it is committed");
      assertTrue(h2.query("SELECT id FROM target").isEmpty());

      transform.batchComplete();

      assertEquals(2, h2.output.size());
      assertEquals(2, h2.query("SELECT id FROM target").size());
      assertFalse(transform.processRow());
    } finally {
      transform.dispose();
    }
    assertEquals(2, h2.output.size());
    assertEquals(0, transform.getErrors());
  }

  @Test
  void disposeAfterStopDiscardsThePendingStatements() throws Exception {
    MergeIntoTableH2Harness h2 = h2Harness();
    h2.input.add(row(1, "a", "1"));
    h2.input.add(row(2, "b", "2"));
    MergeIntoTable transform = h2.create(hundredRowsPerStatement(), inputRowMeta(), false);
    assertTrue(transform.init());
    assertTrue(transform.processRow());
    assertTrue(transform.processRow());
    assertInstanceOf(MultiRowBatch.class, transform.getData().batch);

    transform.setStopped(true);
    transform.dispose();

    assertTrue(h2.output.isEmpty());
    assertTrue(h2.query("SELECT id FROM target").isEmpty());
  }

  /** The one-row statement stays open: every row is bound to it when it arrives. */
  @Test
  void theOneRowStatementBindsEveryRowOnArrival() throws Exception {
    MergeIntoTableH2Harness h2 = h2Harness();
    h2.input.add(row(1, "a", "1"));
    MergeIntoTable transform = h2.create(hundredRowsPerStatement(), inputRowMeta(), false);
    assertTrue(transform.init());
    try {
      assertTrue(transform.processRow());
      assertInstanceOf(MultiRowBatch.class, transform.getData().batch);
      assertNotNull(transform.getData().prepStatement);
      assertFalse(transform.getData().prepStatement.isClosed());
      assertFalse(transform.processRow());
    } finally {
      transform.dispose();
    }
    assertEquals(1, h2.output.size());
  }

  /** One row per statement asked for keeps the recoverable batch of the one-row statement. */
  @Test
  void oneRowPerStatementKeepsTheRecoverableBatch() throws Exception {
    MergeIntoTableH2Harness h2 = h2Harness();
    h2.input.add(row(1, "a", "1"));
    MergeIntoTableMeta meta = hundredRowsPerStatement();
    meta.setRowsPerStatement("1");
    MergeIntoTable transform = h2.create(meta, inputRowMeta(), false);
    assertTrue(transform.init());
    try {
      assertTrue(transform.processRow());
      assertInstanceOf(RecoverableBatch.class, transform.getData().batch);
      assertNull(transform.getData().multiRowPlan);
      assertFalse(transform.processRow());
    } finally {
      transform.dispose();
    }
  }

  /**
   * Two value fields that write the same column, and a value field that writes the key column: the
   * statement of several rows binds each column once, as the one-row statement does, keys first.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void aColumnWrittenTwiceIsBoundOnce(Db db) throws Exception {
    List<Outcome> outcomes = new ArrayList<>();
    for (int rows : new int[] {1, 100}) {
      outcomes.add(
          run(
              db,
              database(db),
              Scenario.ERROR_HOP,
              meta -> {
                meta.setRowsPerStatement(Integer.toString(rows));
                meta.getValueFields().add(new MergeValueField("name", "name", true));
                meta.getValueFields().add(new MergeValueField("id", "id", true));
              },
              Map.of()));
    }
    assertEquals("MultiRowBatch", outcomes.get(1).batch());
    assertVerdicts(Scenario.ERROR_HOP, outcomes.get(1));
    assertEquals(outcomes.get(0).table(), outcomes.get(1).table());
  }
}
