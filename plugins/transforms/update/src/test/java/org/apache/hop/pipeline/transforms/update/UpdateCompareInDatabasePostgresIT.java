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
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateCompareBenchmarkPostgresIT.Timed;
import org.apache.hop.pipeline.transforms.update.UpdateCompareBenchmarkPostgresIT.Way;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Key;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Mode;
import org.apache.hop.pipeline.transforms.update.UpdateComparePins.Scenario;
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
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * "Compare in database" on PostgreSQL, whose UPDATE of several rows joins a VALUES list cast to the
 * column types: the rows of {@link UpdateComparePins} give the table a lookup gives, every row is
 * passed on, and the counters come from the update counts, exact with several rows per statement on
 * the primary key or a unique index.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateCompareInDatabasePostgresIT {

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

  /** The connection, with the table dropped. */
  static DatabaseMeta postgres() throws Exception {
    DatabaseMeta databaseMeta = UpdateCompareBenchmarkPostgresIT.connection(container);
    UpdateRun.execute(databaseMeta, "DROP TABLE IF EXISTS target");
    return databaseMeta;
  }

  static Stream<Arguments> modesAndKeys() {
    List<Arguments> arguments = new ArrayList<>();
    for (Mode mode : Mode.values()) {
      for (Key key : Key.values()) {
        arguments.add(Arguments.of(mode, key));
      }
    }
    return arguments.stream();
  }

  private static boolean recovered(Mode mode) {
    return mode != Mode.LEGACY && mode != Mode.NO_BATCH;
  }

  /**
   * Several rows per statement on both keys, with nothing that turns it off: on the key that is not
   * unique each statement returns its changed rows.
   */
  private static String expectedBatch(Mode mode, Key key) {
    return mode == Mode.DEFAULT
        ? MultiRowBatch.class.getSimpleName() + "/" + UpdateComparePins.COMMIT_SIZE
        : RecoverableBatch.class.getSimpleName() + "/1";
  }

  /**
   * Every way back and both keys: the table and the rows passed on are those of a lookup; with
   * recovered batches the unchanged rows and the missing key are counted as skipped from the update
   * counts, elsewhere the lookup runs as before.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modesAndKeys")
  void onlyChangedRowsAreUpdated(Mode mode, Key key) throws Exception {
    DatabaseMeta lookupDb = UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    Result lookup =
        UpdateComparePins.run(lookupDb, mode, key, Scenario.LOOKUP_IGNORED)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));
    List<String> lookupTable = UpdateRun.query(lookupDb, UpdateComparePins.SELECT_TARGET);

    DatabaseMeta compareDb = UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    Result compare =
        UpdateComparePins.run(
                compareDb, mode, key, Scenario.LOOKUP_IGNORED, UpdateCompareMultiRowTest::compare)
            .logLevel(LogLevel.DETAILED)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    assertTrue(compare.initialized);
    assertEquals(lookupTable, UpdateRun.query(compareDb, UpdateComparePins.SELECT_TARGET));
    assertEquals(lookup.outputKeys(), compare.outputKeys());
    if (recovered(mode)) {
      // Changed: 2, 5, 6, 7, 8, 9, 11, 11. Skipped: the 6 unchanged rows and the missing key 99.
      assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), compare.counters());
      assertEquals(expectedBatch(mode, key), compare.batchClass + "/" + compare.rowsPerStatement);
    } else {
      assertEquals(lookup.counters(), compare.counters());
      assertTrue(compare.logged("is not used"), compare.basicLog.toString());
    }
  }

  /** The statement of several rows compares every update field with the row's value. */
  @Test
  void theStatementComparesTheValues() throws Exception {
    DatabaseMeta databaseMeta =
        UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                Scenario.LOOKUP_IGNORED,
                UpdateCompareMultiRowTest::compare)
            .logLevel(LogLevel.DETAILED)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    String line =
        r.detailedLog.stream()
            .filter(l -> l.startsWith("Updating up to"))
            .findFirst()
            .orElseThrow(() -> new AssertionError(r.detailedLog.toString()));
    assertTrue(line.contains("FROM"), line);
    assertTrue(line.contains("CAST(? AS"), line);
    assertTrue(line.contains("IS NOT NULL AND s."), line);
  }

  /** A unique index on the key columns, in another order than the key fields, counts too. */
  @Test
  void aUniqueIndexIsAsGoodAsThePrimaryKey() throws Exception {
    DatabaseMeta databaseMeta =
        UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    UpdateRun.execute(
        databaseMeta,
        "ALTER TABLE target DROP CONSTRAINT target_pkey",
        "CREATE UNIQUE INDEX target_k2_id ON target (k2, id)");

    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                Scenario.LOOKUP_IGNORED,
                UpdateCompareMultiRowTest::compare)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), r.counters());
  }

  /**
   * Without a primary key or unique index each statement of several rows returns the rows that
   * changed a record.
   */
  @Test
  void withoutAUniqueKeyEveryStatementReturnsItsChangedRows() throws Exception {
    DatabaseMeta databaseMeta =
        UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    UpdateRun.execute(databaseMeta, "ALTER TABLE target DROP CONSTRAINT target_pkey");

    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                Key.UNIQUE,
                Scenario.LOOKUP_IGNORED,
                UpdateCompareMultiRowTest::compare)
            .logLevel(LogLevel.DETAILED)
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(false));

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(15L, 8L, 7L, 15L, 0L, 0L), r.counters());
    assertTrue(
        r.detailedLog.stream()
            .anyMatch(l -> l.contains("primary key or a unique index") && l.contains("RETURNING")),
        r.detailedLog.toString());
    assertTrue(
        r.detailedLog.stream().anyMatch(l -> l.endsWith("RETURNING s.hop_row_number")),
        r.detailedLog.toString());
  }

  /**
   * A row the table refuses, with an error hop: its statement is run again row by row, the row goes
   * to the error hop and the others are counted once, on both keys.
   */
  @ParameterizedTest
  @EnumSource(Key.class)
  void aFailedStatementIsRecoveredWithExactCounters(Key key) throws Exception {
    DatabaseMeta databaseMeta =
        UpdateComparePins.seeded(UpdateCompareInDatabasePostgresIT::postgres);
    Result r =
        UpdateComparePins.run(
                databaseMeta,
                Mode.DEFAULT,
                key,
                Scenario.SKIP_LOOKUP_ERROR_HOP,
                meta -> {
                  UpdateCompareMultiRowTest.compare(meta);
                  meta.setSkipLookup(false);
                  meta.setErrorIgnored(true);
                })
            .run(UpdateComparePins.inputRowMeta(), UpdateComparePins.rows(true));

    assertEquals(MultiRowBatch.class.getSimpleName(), r.batchClass);
    assertEquals(List.of(9L), r.errorKeys());
    assertEquals(List.of("UPD002"), r.errorCodes());
    assertEquals(List.of(15L, 7L, 7L, 14L, 1L, 0L), r.counters());
  }

  /**
   * Many rows, keys repeated within a statement's flush: as one row at a time would do, on the
   * primary key and on a key that matches two records per row.
   */
  @ParameterizedTest
  @EnumSource(Key.class)
  void manyRowsCountAsRowByRow(Key key) throws Exception {
    UpdateCompareMultiRowTest.assertManyRowsCountAsRowByRow(
        UpdateCompareInDatabasePostgresIT::postgres, key, MultiRowBatch.class.getSimpleName());
  }

  /**
   * A varchar, an integer and a timestamp, a tenth of the rows changed: exact counters and table
   * for every way of the benchmark.
   */
  @ParameterizedTest
  @EnumSource(Way.class)
  void threeTypesOfFields(Way way) throws Exception {
    Timed timed = UpdateCompareBenchmarkPostgresIT.run(postgres(), way, 2_000, 10_000, 10);
    assertTrue(timed.result().linesUpdated > 0);
  }
}
