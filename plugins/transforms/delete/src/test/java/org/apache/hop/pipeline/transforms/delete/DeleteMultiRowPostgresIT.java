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

package org.apache.hop.pipeline.transforms.delete;

import static org.apache.hop.pipeline.transforms.delete.DeleteBatchBehaviourH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.delete.DeleteBatchBehaviourH2Test.assertRecovered;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.counters;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.ids;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.idsWithout;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.remaining;
import static org.apache.hop.pipeline.transforms.delete.DeleteRun.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.delete.DeleteRecoveredPathPinsTest.Condition;
import org.apache.hop.pipeline.transforms.delete.DeleteRecoveredPathPinsTest.Outcome;
import org.apache.hop.pipeline.transforms.delete.DeleteRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Delete with several rows per DELETE statement on PostgreSQL (LOSES_WHOLE_BATCH; a failed
 * statement aborts the transaction): one key column as an IN list, several as {@code DELETE ...
 * USING} a derived table of cast parameters. Every row must reach exactly one stream, in input
 * order, after its commit, with the error codes and counters of one row per statement.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class DeleteMultiRowPostgresIT {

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

  private static DatabaseMeta postgres() {
    return new DatabaseMeta(
        "pg",
        "POSTGRESQL",
        "Native",
        container.getHost(),
        container.getDatabaseName(),
        Integer.toString(container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)),
        container.getUsername(),
        container.getPassword());
  }

  private static DatabaseMeta target(int n, long... referenced) throws Exception {
    return DeleteRecoveredBatchPostgresIT.target(container, "POSTGRESQL", null, n, referenced);
  }

  // ----------------------------------------------------------------------------------------------
  // The pinned scenarios: the same outcome at 100 rows per statement as at 1
  // ----------------------------------------------------------------------------------------------

  @Test
  void compositeKeys() throws Exception {
    Outcome hundred =
        DeleteRecoveredPathPinsTest.compositeKeys(postgres(), DeleteMultiRowTest.HUNDRED);
    DeleteRecoveredPathPinsTest.assertCompositeKeys(hundred);
    DeleteMultiRowTest.assertMultiRow(hundred, 4);
    Outcome one =
        DeleteRecoveredPathPinsTest.compositeKeys(postgres(), DeleteRecoveredPathPinsTest.ONE_ROW);
    DeleteRecoveredPathPinsTest.assertCompositeKeys(one);
    assertEquals(one.observable(), hundred.observable());
  }

  @Test
  void singleKey() throws Exception {
    Outcome hundred = DeleteRecoveredPathPinsTest.singleKey(postgres(), DeleteMultiRowTest.HUNDRED);
    DeleteRecoveredPathPinsTest.assertSingleKey(hundred);
    DeleteMultiRowTest.assertMultiRow(hundred, 4);
    Outcome one =
        DeleteRecoveredPathPinsTest.singleKey(postgres(), DeleteRecoveredPathPinsTest.ONE_ROW);
    DeleteRecoveredPathPinsTest.assertSingleKey(one);
    assertEquals(one.observable(), hundred.observable());
  }

  @Test
  void unboundKeyWithoutErrorHop() throws Exception {
    Outcome hundred =
        DeleteRecoveredPathPinsTest.unboundKeyWithoutErrorHop(
            postgres(), DeleteMultiRowTest.HUNDRED);
    DeleteRecoveredPathPinsTest.assertUnboundKeyWithoutErrorHop(hundred);
    DeleteMultiRowTest.assertMultiRow(hundred, 4);
  }

  @ParameterizedTest
  @EnumSource(Condition.class)
  void conditionsOtherThanEqualsDeleteOneRowPerStatement(Condition condition) throws Exception {
    Outcome hundred =
        DeleteRecoveredPathPinsTest.condition(postgres(), condition, DeleteMultiRowTest.HUNDRED);
    DeleteRecoveredPathPinsTest.assertCondition(condition, hundred);
    DeleteMultiRowTest.assertOneRow(hundred);
  }

  // ----------------------------------------------------------------------------------------------
  // Failed statements
  // ----------------------------------------------------------------------------------------------

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    long[][] badSets = {
      {}, {1}, {3}, {5}, {6}, {10}, {3, 4}, {2, 7}, {1, 2, 3, 4, 5}, {1, 5, 6, 10}, {4, 5, 6, 7}
    };
    for (int commitSize : new int[] {2, 5, 10}) {
      for (long[] bad : badSets) {
        arguments.add(Arguments.of(commitSize, bad));
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest(name = "commit size {0}, bad rows {1}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(int commitSize, long[] bad) throws Exception {
    DatabaseMeta db = target(10, bad);

    Result r =
        DeleteRun.on(db)
            .batch(true)
            .errorHop(true)
            .configure(DeleteMultiRowTest.HUNDRED)
            .commitSize(commitSize)
            .watchCommits()
            .run(rows(10));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(idsWithout(10, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(Collections.nCopies(bad.length, "DEL002"), r.errorCodes());
    assertTrue(
        r.errorField(DeleteRun.ERROR_DESCRIPTIONS).stream()
            .allMatch(d -> ((String) d).contains("violates foreign key constraint")),
        r.errorField(DeleteRun.ERROR_DESCRIPTIONS).toString());
    assertEquals(ids(bad), remaining(db));
    assertEquals(counters(10, 10 - bad.length, 10 - bad.length, bad.length), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertRecovered(r);
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(commitSize, r.rowsPerStatement);
  }

  @Test
  void withoutAnErrorHopAFailedStatementIsRolledBackAndStops() throws Exception {
    DatabaseMeta db = target(10, 7);

    Result r =
        DeleteRun.on(db)
            .batch(true)
            .errorHop(false)
            .configure(DeleteMultiRowTest.HUNDRED)
            .commitSize(4)
            .watchCommits()
            .run(rows(10));

    assertEquals(ids(1, 2, 3, 4), r.outputKeys());
    assertEquals(ids(5, 6, 7, 8, 9, 10), remaining(db));
    assertEquals(1, r.errorCount);
    assertTrue(r.stopped);
    assertEquals(counters(8, 4, 4, 0), r.counters());
    assertEquals(ids(), r.passedOnBeforeTheirCommit());
    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
  }

  /** Many rows, a few refused: full statements of 100 rows and a rest. */
  @Test
  void aLargerRunWithARest() throws Exception {
    long[] bad = {1, 150, 151, 999, 1234, 2500};
    DatabaseMeta db = target(2500, bad);

    Result r =
        DeleteRun.on(db)
            .batch(true)
            .errorHop(true)
            .configure(DeleteMultiRowTest.HUNDRED)
            .commitSize(1000)
            .run(rows(2500));

    assertEquals(idsWithout(2500, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(ids(bad), remaining(db));
    assertEquals(counters(2500, 2494, 2494, 6), r.counters());
    assertEquals(100, r.rowsPerStatement);
  }

  /** The detailed log names the statement of several rows. */
  @Test
  void theStatementsAreLogged() throws Exception {
    DatabaseMeta single = target(3);
    Result in =
        DeleteRun.on(single)
            .batch(true)
            .errorHop(true)
            .configure(DeleteMultiRowTest.HUNDRED)
            .commitSize(10)
            .logLevel(LogLevel.DETAILED)
            .run(rows(3));
    assertTrue(
        in.detailedLog.stream().anyMatch(l -> l.contains("Deleting up to 10 rows per statement")),
        in.detailedLog.toString());
    assertTrue(
        in.detailedLog.stream().anyMatch(l -> l.contains("IN (?, ?")), in.detailedLog.toString());

    DatabaseMeta composite = DeleteRecoveredPathPinsTest.compositeKeyTable(postgres());
    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("code"));
    Result using =
        DeleteRun.on(composite)
            .batch(true)
            .errorHop(true)
            .configure(
                DeleteMultiRowTest.HUNDRED.andThen(
                    DeleteRecoveredPathPinsTest.keys(
                        new DeleteKeyField("id", "=", "id", null),
                        new DeleteKeyField("code", "=", "code", null))))
            .commitSize(10)
            .logLevel(LogLevel.DETAILED)
            .run(rowMeta, List.of(new Object[] {1L, "a"}, new Object[] {2L, "b"}));
    assertTrue(
        using.detailedLog.stream().anyMatch(l -> l.contains(" USING ") && l.contains("CAST(")),
        using.detailedLog.toString());
    assertEquals(
        List.of("1|b", "2|a", "3|a", "3|b", "4|a", "4|b", "5|a", "5|b", "6|a", "6|b"),
        DeleteRecoveredPathPinsTest.table(
            composite, DeleteRecoveredPathPinsTest.COMPOSITE_KEY_TABLE));
  }

  /** The connection option "Write one row per statement" turns it off. */
  @Test
  void theConnectionOptionDeletesOneRowPerStatement() throws Exception {
    DatabaseMeta db = target(10, 4);
    db.setMultiRowDmlDisabled(true);

    Result r =
        DeleteRun.on(db)
            .batch(true)
            .errorHop(true)
            .configure(DeleteMultiRowTest.HUNDRED)
            .commitSize(5)
            .run(rows(10));

    assertEquals(RecoverableBatch.class.getSimpleName(), r.batchClass);
    assertEquals(idsWithout(10, 4), r.outputKeys());
    assertEquals(ids(4), r.errorKeys());
    assertEquals(ids(4), remaining(db));
  }
}
