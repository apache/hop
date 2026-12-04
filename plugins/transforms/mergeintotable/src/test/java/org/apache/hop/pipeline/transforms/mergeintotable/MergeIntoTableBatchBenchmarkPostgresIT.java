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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Merge into table with an error hop on PostgreSQL, timed: 100,000 rows at commit size 1,000, half
 * of them updates of existing keys and a few with a name too long for its column, once with one row
 * per statement and once with 100. Both must route the rows the same; the times are printed.
 *
 * <p>Not part of a normal build: run it with {@code -Dhop.batch.benchmark=true}, for example {@code
 * ./mvnw -o -pl plugins/transforms/mergeintotable verify -Dhop.batch.benchmark=true
 * -Dit.test=MergeIntoTableBatchBenchmarkPostgresIT}. {@code -Dhop.batch.benchmark.rows=2000} runs
 * it with fewer rows.
 */
@EnabledIfSystemProperty(named = "hop.batch.benchmark", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class MergeIntoTableBatchBenchmarkPostgresIT {

  private static final int ROWS = Integer.getInteger("hop.batch.benchmark.rows", 100_000);
  private static final int COMMIT_SIZE = 1_000;

  private static PostgreSQLContainer<?> container;

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container = new PostgreSQLContainer<>("postgres:18");
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  /** Refused rows: the first, a few in between, the last. */
  private static List<Long> bad(int n) {
    List<Long> bad = new ArrayList<>();
    for (long id : new long[] {1, 1_000, 12_345, 33_333, 50_001, 77_777, 99_999}) {
      if (id < n) {
        bad.add(id);
      }
    }
    bad.add((long) n);
    return bad;
  }

  /** One timed run: a fresh table holding the even keys, then the transform. */
  private static long run(int rowsPerStatement, int n) throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            MergeIntoTableH2Harness.CONNECTION,
            "POSTGRESQL",
            "Native",
            container.getHost(),
            container.getDatabaseName(),
            Integer.toString(container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)),
            container.getUsername(),
            container.getPassword());
    MergeIntoTableH2Harness harness = MergeIntoTableH2Harness.on(databaseMeta);
    harness.execute(
        "DROP TABLE IF EXISTS merge_benchmark",
        "CREATE TABLE merge_benchmark (id BIGINT PRIMARY KEY, name VARCHAR(10))",
        "INSERT INTO merge_benchmark SELECT g, 'old' FROM generate_series(2, " + n + ", 2) g");
    List<Long> bad = bad(n);
    List<Object[]> rows = new ArrayList<>(n);
    for (long id = 1; id <= n; id++) {
      rows.add(new Object[] {id, bad.contains(id) ? "far too long" : "n" + id});
    }
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    MergeIntoTableMeta meta = new MergeIntoTableMeta();
    meta.setDefault();
    meta.setTableName("merge_benchmark");
    meta.setCommitSize(Integer.toString(COMMIT_SIZE));
    meta.setRowsPerStatement(Integer.toString(rowsPerStatement));
    meta.getKeyFields().add(new MergeKeyField("id", "id"));
    meta.getValueFields().add(new MergeValueField("name", "name", true));

    long start = System.nanoTime();
    MergeIntoTable transform = harness.run(meta, rowMeta, rows, true);
    long millis = (System.nanoTime() - start) / 1_000_000;

    assertEquals(bad, harness.errors.stream().map(e -> (Long) e.row()[0]).toList());
    assertEquals(n - bad.size(), harness.output.size());
    assertEquals(n - bad.size(), transform.getLinesOutput());
    assertEquals(bad.size(), transform.getLinesRejected());
    assertEquals(
        List.of((long) (n - bad.size())),
        harness.query("SELECT COUNT(*) FROM merge_benchmark WHERE name LIKE 'n%'").stream()
            .map(r -> (Long) r[0])
            .toList());
    return millis;
  }

  @Test
  void oneAgainstAHundredRowsPerStatement() throws Exception {
    // Warm up the JVM, the driver and the server on both paths.
    int warmUp = Math.min(ROWS, 10_000);
    run(1, warmUp);
    run(100, warmUp);

    List<String> lines = new ArrayList<>();
    for (int round = 1; round <= 2; round++) {
      long one = run(1, ROWS);
      long hundred = run(100, ROWS);
      lines.add(
          String.format(
              Locale.ROOT,
              "round %d: 1 row per statement %,d ms (%,.0f rows/s), 100 rows per statement %,d ms"
                  + " (%,.0f rows/s), %.1fx",
              round,
              one,
              ROWS * 1000.0 / one,
              hundred,
              ROWS * 1000.0 / hundred,
              (double) one / hundred));
    }
    System.out.println(
        "Merge into table on PostgreSQL with an error hop, "
            + ROWS
            + " rows, commit size "
            + COMMIT_SIZE
            + ", "
            + bad(ROWS).size()
            + " refused rows");
    lines.forEach(System.out::println);
  }
}
