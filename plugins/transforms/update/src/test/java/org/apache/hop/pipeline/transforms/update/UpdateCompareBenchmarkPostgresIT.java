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

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.MultiRowBatch;
import org.apache.hop.core.database.batch.RecoverableBatch;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.databases.postgresql.PostgreSqlDatabaseMeta;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * "Compare in database" against a lookup per row and "skip lookup", on PostgreSQL, timed: a table
 * of 500,000 rows, 100,000 input rows at commit size 1,000 with three update fields (a varchar, an
 * integer and a timestamp), 0%, 10% and 100% of them changed. Every mode is warmed up once and
 * timed three times; the times and the counters are printed.
 *
 * <p>Not part of a normal build: run it with {@code -Dhop.batch.benchmark=true}, for example {@code
 * ./mvnw -o -pl .,core,plugins/transforms/update verify -Dhop.batch.benchmark=true
 * -Dit.test=UpdateCompareBenchmarkPostgresIT}. {@code -Dhop.batch.benchmark.rows=5000} runs fewer
 * input rows, {@code -Dhop.batch.benchmark.table=50000} a smaller table and {@code
 * -Dhop.batch.benchmark.image=postgres:16-alpine} another server.
 */
@EnabledIfSystemProperty(named = "hop.batch.benchmark", matches = "true")
@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")
class UpdateCompareBenchmarkPostgresIT {

  private static final int ROWS = Integer.getInteger("hop.batch.benchmark.rows", 100_000);
  private static final int TABLE = Integer.getInteger("hop.batch.benchmark.table", 500_000);
  private static final String IMAGE =
      System.getProperty("hop.batch.benchmark.image", "postgres:18-alpine");
  private static final int COMMIT_SIZE = 1_000;
  private static final int RUNS = 3;

  /** The first timestamp of the table; a row's timestamp is this plus its id in seconds. */
  static final LocalDateTime EPOCH = LocalDateTime.of(2026, 1, 1, 0, 0);

  private static PostgreSQLContainer<?> container;

  /** How the transform finds the rows to update. */
  enum Way {
    /** A lookup per row (the default), 100 rows per statement. */
    LOOKUP("100", false, false, true),
    /** No lookup, every row updated, 100 rows per statement. */
    SKIP_LOOKUP("100", true, false, true),
    /** Compare in database, one row per statement. */
    COMPARE_ONE_ROW("1", false, true, true),
    /** Compare in database on the primary key, 100 rows per statement. */
    COMPARE_MULTI_ROW("100", false, true, true),
    /** Compare in database on a key that is not unique, one row per statement. */
    COMPARE_NOT_UNIQUE_ONE_ROW("1", false, true, false),
    /**
     * Compare in database on a key that is not unique, 100 rows per statement, each statement
     * returning its changed rows.
     */
    COMPARE_RETURNING("100", false, true, false);

    final String rowsPerStatement;
    final boolean skipLookup;
    final boolean compare;
    final boolean primaryKey;

    Way(String rowsPerStatement, boolean skipLookup, boolean compare, boolean primaryKey) {
      this.rowsPerStatement = rowsPerStatement;
      this.skipLookup = skipLookup;
      this.compare = compare;
      this.primaryKey = primaryKey;
    }

    boolean multiRow() {
      return !"1".equals(rowsPerStatement);
    }

    void configure(UpdateMeta meta) {
      meta.setRowsPerStatement(rowsPerStatement);
      meta.setSkipLookup(skipLookup);
      meta.setErrorIgnored(true);
      meta.setCompareInDatabase(compare);
      meta.getLookupField().getUpdateFields().clear();
      meta.getLookupField().getUpdateFields().add(new UpdateField("name", "name"));
      meta.getLookupField().getUpdateFields().add(new UpdateField("qty", "qty"));
      meta.getLookupField().getUpdateFields().add(new UpdateField("changed_at", "changed_at"));
    }
  }

  @BeforeAll
  static void setUpOnce() throws Exception {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(PostgreSqlDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
    container = new PostgreSQLContainer<>(IMAGE);
    container.start();
  }

  @AfterAll
  static void tearDownOnce() {
    if (container != null) {
      container.stop();
    }
  }

  static DatabaseMeta connection(PostgreSQLContainer<?> container) {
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

  /**
   * A new table "target" of ids 1 to n with name "n" + id, qty id % 1000 and a timestamp of {@link
   * #EPOCH} plus id seconds; keyed on its primary key, or with a plain index on id only.
   */
  static void createTable(DatabaseMeta databaseMeta, int n, boolean primaryKey) throws Exception {
    UpdateRun.execute(
        databaseMeta,
        "DROP TABLE IF EXISTS target",
        "CREATE TABLE target (id BIGINT NOT NULL"
            + (primaryKey ? " PRIMARY KEY" : "")
            + ", name VARCHAR(50), qty INTEGER, changed_at TIMESTAMP)",
        "INSERT INTO target SELECT g, 'n' || g, g % 1000,"
            + " TIMESTAMP '2026-01-01 00:00:00' + g * INTERVAL '1 second'"
            + " FROM generate_series(1, "
            + n
            + ") g",
        primaryKey ? "SELECT 1" : "CREATE INDEX target_id ON target (id)",
        "ANALYZE target");
  }

  static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaInteger("qty"));
    rowMeta.addValueMeta(new ValueMetaTimestamp("changed_at"));
    return rowMeta;
  }

  /** Whether input row i (1-based) of {@link #rows} changes its record. */
  static boolean changes(int i, int percentChanged) {
    return i % 100 < percentChanged;
  }

  /**
   * n rows for ids 5, 10, 15, ... spread over a table of 5 * n rows; a row that {@link #changes}
   * gets name "c" + id, qty + 1 and its timestamp a second later in all three fields, the others
   * the values the table holds.
   */
  static List<Object[]> rows(int n, int table, int percentChanged) {
    int step = Math.max(1, table / n);
    List<Object[]> rows = new ArrayList<>(n);
    for (int i = 1; i <= n; i++) {
      long id = (long) i * step;
      boolean changed = changes(i, percentChanged);
      rows.add(
          new Object[] {
            id,
            (changed ? "c" : "n") + id,
            id % 1000 + (changed ? 1 : 0),
            Timestamp.valueOf(EPOCH.plusSeconds(id + (changed ? 1 : 0)))
          });
    }
    return rows;
  }

  static long changedRows(int n, int percentChanged) {
    long changed = 0;
    for (int i = 1; i <= n; i++) {
      if (changes(i, percentChanged)) {
        changed++;
      }
    }
    return changed;
  }

  /** A run and the time of the transform alone, without creating the table and the rows. */
  record Timed(Result result, long millis) {}

  /**
   * One run on a fresh table: the rows are all passed on, the table holds exactly the changed
   * values, and the counters are exact for the way.
   */
  static Timed run(DatabaseMeta databaseMeta, Way way, int n, int table, int percentChanged)
      throws Exception {
    createTable(databaseMeta, table, way.primaryKey);
    List<Object[]> rows = rows(n, table, percentChanged);
    UpdateRun update =
        UpdateRun.on(databaseMeta).batch(true).commitSize(COMMIT_SIZE).configure(way::configure);
    long start = System.nanoTime();
    Result r = update.run(inputRowMeta(), rows);
    long millis = (System.nanoTime() - start) / 1_000_000;

    long changed = changedRows(n, percentChanged);
    assertTrue(r.initialized);
    assertEquals(0, r.errorCount, way.name());
    assertEquals(n, r.output.size(), way.name());
    assertEquals(
        way.multiRow()
            ? MultiRowBatch.class.getSimpleName()
            : RecoverableBatch.class.getSimpleName(),
        r.batchClass,
        way.name());
    assertEquals(way.skipLookup ? n : changed, r.linesUpdated, way.name());
    assertEquals(way.skipLookup ? 0 : n - changed, r.linesSkipped, way.name());
    assertEquals(
        List.of(Long.toString(changed)),
        UpdateRun.query(
            databaseMeta,
            "SELECT count(*) FROM target WHERE name LIKE 'c%'"
                + " AND qty = id % 1000 + 1"
                + " AND changed_at = TIMESTAMP '2026-01-01 00:00:01' + id * INTERVAL '1 second'"),
        way.name());
    return new Timed(r, millis);
  }

  @Test
  void compareInDatabaseAgainstALookup() throws Exception {
    DatabaseMeta databaseMeta = connection(container);
    int warmUp = Math.min(ROWS, 10_000);
    for (Way way : Way.values()) {
      run(databaseMeta, way, warmUp, Math.min(TABLE, warmUp * 5), 10);
    }

    List<String> lines = new ArrayList<>();
    for (int percent : new int[] {0, 10, 100}) {
      for (Way way : Way.values()) {
        long[] millis = new long[RUNS];
        Result r = null;
        for (int run = 0; run < RUNS; run++) {
          Timed timed = run(databaseMeta, way, ROWS, TABLE, percent);
          r = timed.result();
          millis[run] = timed.millis();
        }
        lines.add(
            String.format(
                Locale.ROOT,
                "%3d%% changed  %-26s %,7d %,7d %,7d ms  updated %,d skipped %,d (%s/%d)",
                percent,
                way,
                millis[0],
                millis[1],
                millis[2],
                r.linesUpdated,
                r.linesSkipped,
                r.batchClass,
                r.rowsPerStatement));
      }
    }
    System.out.println(
        "Update on "
            + IMAGE
            + ", table "
            + TABLE
            + " rows, "
            + ROWS
            + " input rows, commit size "
            + COMMIT_SIZE
            + ", times of the transform alone");
    lines.forEach(System.out::println);
  }
}
