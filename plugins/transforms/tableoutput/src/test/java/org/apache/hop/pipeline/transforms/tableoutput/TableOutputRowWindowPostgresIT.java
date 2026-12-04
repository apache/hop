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

package org.apache.hop.pipeline.transforms.tableoutput;

import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRowMeta;
import static org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.idNameRows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.engines.local.transaction.SharedConnectionRun;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Table output row by row with an error hop on PostgreSQL, where a failed statement aborts the
 * transaction: with the row window (the default), with {@code HOP_DATABASE_BATCH_RECOVERY=LEGACY}
 * (a savepoint per row) and in a transactional pipeline (a savepoint per row on the shared
 * connection). All three must write the same rows and send the same rows to the error hop.
 */
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class TableOutputRowWindowPostgresIT {

  private static final int ROWS = 2_000;
  private static final int COMMIT_SIZE = 100;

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

  /** An empty table {@code target}, seeded with every bad id: inserting those fails. */
  private static DatabaseMeta target(List<Long> bad) throws Exception {
    DatabaseMeta databaseMeta = TableOutputRowWindowPinPostgresIT.database(container);
    for (long id : bad) {
      TableOutputRun.execute(databaseMeta, "INSERT INTO target VALUES (" + id + ", 'seed')");
    }
    return databaseMeta;
  }

  /** Every 97th row, the first and the last. */
  private static List<Long> bad() {
    List<Long> bad = new ArrayList<>();
    bad.add(1L);
    for (long id = 97; id < ROWS; id += 97) {
      bad.add(id);
    }
    bad.add((long) ROWS);
    return bad;
  }

  private static List<Object> good(List<Long> bad) {
    List<Object> good = new ArrayList<>();
    for (long id = 1; id <= ROWS; id++) {
      if (!bad.contains(id)) {
        good.add(id);
      }
    }
    return good;
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"window", "LEGACY", "transactional"})
  void everyRowOnExactlyOneStream(String mode) throws Exception {
    List<Long> bad = bad();
    DatabaseMeta databaseMeta = target(bad);
    TableOutputRun run =
        TableOutputRun.on(databaseMeta)
            .recovery("LEGACY".equals(mode) ? "LEGACY" : null)
            .batch(false)
            .errorHop(true)
            .commitSize(COMMIT_SIZE);
    if ("transactional".equals(mode)) {
      run.connectionGroup("table-output-window-" + UUID.randomUUID());
    }
    Result r = run.run(idNameRowMeta(), idNameRows(ROWS));

    assertEquals("window".equals(mode), r.window);
    assertEquals(!"window".equals(mode), r.useSafePoints);
    assertEquals(good(bad), r.outputKeys());
    assertEquals(new ArrayList<Object>(bad), r.errorKeys());
    for (String code : r.errorCodes()) {
      assertEquals("TOP001", code);
    }
    assertEquals(new ArrayList<>(bad), r.errorMessageKeys(), "each message names its own key");
    assertEquals(ROWS - bad.size(), r.linesOutput);
    assertEquals(bad.size(), r.linesRejected);
    assertEquals(0, r.errorCount);
    assertEquals(
        ROWS,
        TableOutputRun.query(databaseMeta, TableOutputRowWindowPins.SELECT_TARGET).size(),
        "the good rows and the seeds");
    assertEquals(
        bad.size(),
        TableOutputRun.query(databaseMeta, "SELECT id FROM target WHERE name = 'seed'").size());
  }

  /**
   * On PostgreSQL a TRUNCATE is part of the transaction. A failing row in the first window rolls
   * the window back, but not the truncate before it.
   */
  @ParameterizedTest(name = "recovery {0}")
  @ValueSource(strings = {"", "LEGACY"})
  void theTruncateStaysWhenTheFirstWindowIsReplayed(String recovery) throws Exception {
    DatabaseMeta databaseMeta = target(List.of());
    TableOutputRun.execute(
        databaseMeta,
        "INSERT INTO target VALUES (100, 'old')",
        "INSERT INTO target VALUES (101, 'old')");
    List<Object[]> input = idNameRows(6);
    input.get(2)[1] = "x".repeat(30);
    Result r =
        TableOutputRun.on(databaseMeta)
            .recovery(recovery.isEmpty() ? null : recovery)
            .batch(false)
            .errorHop(true)
            .commitSize(5)
            .configure(meta -> meta.setTruncateTable(true))
            .run(idNameRowMeta(), input);

    assertEquals(recovery.isEmpty(), r.window);
    assertEquals(List.of(3L), r.errorKeys());
    assertEquals(List.of(1L, 2L, 4L, 5L, 6L), r.outputKeys());
    assertEquals(
        List.of("1:r1", "2:r2", "4:r4", "5:r5", "6:r6"),
        TableOutputRun.query(databaseMeta, TableOutputRowWindowPins.SELECT_TARGET));
  }

  /**
   * A stopped transform rolls back its open window and doesn't pass on its rows: row 1 was
   * committed by the replay when row 2 failed, rows 3 and 4 were still in the window.
   */
  @Test
  void aStoppedTransformDoesNotPassOnTheRowsItsWindowDidNotCommit() throws Exception {
    DatabaseMeta databaseMeta = target(List.of(2L));
    Result r =
        TableOutputRun.on(databaseMeta)
            .recovery(null)
            .batch(false)
            .errorHop(true)
            .commitSize(3)
            .afterRow(
                (processed, transform) -> {
                  if (processed == 4) {
                    transform.stopAll();
                  }
                })
            .run(idNameRowMeta(), idNameRows(10));

    assertTrue(r.window);
    assertTrue(r.stopped);
    assertEquals(List.of(1L), r.outputKeys());
    assertEquals(List.of(2L), r.errorKeys());
    assertEquals(
        List.of("1:r1", "2:seed"),
        TableOutputRun.query(databaseMeta, TableOutputRowWindowPins.SELECT_TARGET));
  }
}
