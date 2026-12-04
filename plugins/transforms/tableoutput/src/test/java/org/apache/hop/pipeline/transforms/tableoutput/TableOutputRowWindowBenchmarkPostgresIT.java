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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.tableoutput.TableOutputRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Table output row by row with an error hop on PostgreSQL, timed: 100,000 rows at commit size 1,000
 * with a few rows whose key is already in the table, once with the row window (the default) and
 * once with a savepoint per row (HOP_DATABASE_BATCH_RECOVERY=LEGACY, as before). Both must route
 * the rows the same; the times are printed.
 *
 * <p>Not part of a normal build: run it with {@code -Dhop.batch.benchmark=true}, for example {@code
 * ./mvnw -o -pl .,core,plugins/transforms/tableoutput verify -Dhop.batch.benchmark=true
 * -Dit.test=TableOutputRowWindowBenchmarkPostgresIT}. {@code -Dhop.batch.benchmark.rows=5000} runs
 * fewer rows.
 */
@EnabledIfSystemProperty(named = "hop.batch.benchmark", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class TableOutputRowWindowBenchmarkPostgresIT {

  private static final int ROWS = Integer.getInteger("hop.batch.benchmark.rows", 100_000);
  private static final int COMMIT_SIZE = 1_000;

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

  /** A few keys spread over the input, the first and the last among them. */
  static List<Long> bad(int rows) {
    List<Long> bad = new ArrayList<>();
    for (long id : new long[] {1, 17, 1_000, 12_345, 33_333, 50_001, 77_777, 99_999}) {
      if (id < rows) {
        bad.add(id);
      }
    }
    bad.add((long) rows);
    return bad;
  }

  /** One timed run: a fresh table, then the transform, with the given recovery setting. */
  private static long run(String recovery, int rows) throws Exception {
    List<Long> bad = bad(rows);
    DatabaseMeta databaseMeta = TableOutputRowWindowPinPostgresIT.database(container);
    StringBuilder seeds = new StringBuilder();
    for (long id : bad) {
      seeds.append(seeds.length() == 0 ? "" : ", ").append('(').append(id).append(", 'seed')");
    }
    TableOutputRun.execute(databaseMeta, "INSERT INTO target VALUES " + seeds);
    List<Object[]> input = idNameRows(rows);

    long start = System.nanoTime();
    Result r =
        TableOutputRun.on(databaseMeta)
            .recovery(recovery)
            .batch(false)
            .errorHop(true)
            .commitSize(COMMIT_SIZE)
            .run(idNameRowMeta(), input);
    long millis = (System.nanoTime() - start) / 1_000_000;

    assertEquals(recovery == null, r.window);
    assertEquals(rows - bad.size(), r.output.size());
    assertEquals(new ArrayList<Object>(bad), r.errorKeys());
    assertEquals(
        rows,
        TableOutputRun.query(databaseMeta, "SELECT count(*) FROM target").stream()
            .mapToLong(Long::parseLong)
            .sum());
    return millis;
  }

  @Test
  void rowWindowAgainstASavepointPerRow() throws Exception {
    // Warm up the JVM, the driver and the server on both paths
    int warmUp = Math.min(ROWS, 10_000);
    run(null, warmUp);
    run("LEGACY", warmUp);

    List<String> lines = new ArrayList<>();
    for (int round = 1; round <= 2; round++) {
      long window = run(null, ROWS);
      long savepoints = run("LEGACY", ROWS);
      lines.add(
          String.format(
              Locale.ROOT,
              "round %d: row window %,d ms (%,.0f rows/s), savepoint per row %,d ms"
                  + " (%,.0f rows/s), %.1fx",
              round,
              window,
              ROWS * 1000.0 / window,
              savepoints,
              ROWS * 1000.0 / savepoints,
              (double) savepoints / window));
    }
    System.out.println(
        "Table output row by row on PostgreSQL with an error hop, "
            + ROWS
            + " rows, commit size "
            + COMMIT_SIZE
            + ", "
            + bad(ROWS).size()
            + " refused rows");
    lines.forEach(System.out::println);
  }
}
