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

package org.apache.hop.pipeline.transforms.insertupdate;

import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.BAD;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.DRIVER;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.SEED;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.row;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.databases.derby.DerbyDatabaseMeta;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.Result;
import org.apache.hop.pipeline.transforms.insertupdate.SimulatedBatchDriver.Shape;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Pins the recovered batches of Insert/Update ("Use batch updates") on runs of a few hundred rows:
 * inserts, updates, rows that need no change and refused rows mixed, keys that come back while they
 * still wait in a batch, on every batch failure contract. Each run is compared with a model of what
 * the transform does row by row and when it writes its batches:
 *
 * <ul>
 *   <li>a row is looked up; a missing key is inserted, a found key with another value updated, a
 *       found key with the same value skipped;
 *   <li>a row whose key waits in a batch first writes the batches;
 *   <li>the batches are written once as many rows wait as the commit size, and at the end;
 *   <li>a written window passes its rows on in input order, the refused ones to the error hop with
 *       ISU002;
 *   <li>without an error hop, a failed INSERT batch passes nothing of its window on, a failed
 *       UPDATE batch only the inserts of its window, and the transform stops.
 * </ul>
 *
 * <p>The model gives the rows on both streams, their order and the moment they leave, what another
 * connection sees committed for each of them at that moment, the table, the counters and the error
 * codes. These pins hold whatever the number of rows per statement: each run is made with one row
 * per statement, with 3 (many chunks, remainders, a failed chunk among good ones) and with 100.
 */
class InsertUpdateRecoveredBatchPinTest {

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** A database and the batch failure contract it is run with. */
  enum Target {
    /** H2's own contract, MARKS_FAILED_ROWS. */
    H2(null, null),
    /** H2's contract with a driver that stops at the failed row and gives no counts. */
    H2_PREFIX_WITHOUT_COUNTS(null, Shape.PREFIX_WITHOUT_COUNTS),
    /** KEEPS_PREFIX on a driver that does keep the prefix. */
    H2_KEEPS_PREFIX("KEEPS_PREFIX", Shape.KEEPS_PREFIX),
    /** LOSES_WHOLE_BATCH set on the connection. */
    H2_LOSES_WHOLE_BATCH("LOSES_WHOLE_BATCH", null),
    /** DuckDB's own contract, LOSES_WHOLE_BATCH; it closes a statement that failed. */
    DUCKDB(null, null),
    /** Embedded Derby's own contract, KEEPS_PREFIX. */
    DERBY(null, null);

    final String contract;
    final Shape driver;

    Target(String contract, Shape driver) {
      this.contract = contract;
      this.driver = driver;
    }

    DatabaseMeta database() {
      String id = UUID.randomUUID().toString().replace("-", "");
      DatabaseMeta databaseMeta =
          switch (this) {
            case DUCKDB ->
                new DatabaseMeta(
                    "duckdb",
                    "DuckDB",
                    "Native",
                    "",
                    folder.resolve(id + ".duckdb").toString(),
                    "",
                    "",
                    "");
            case DERBY ->
                new DatabaseMeta(
                    "derby", "DERBY", "Native", "", "memory:pin" + id + ";create=true", "", "", "");
            default ->
                new DatabaseMeta(
                    "h2", "H2", "Native", "", "mem:pin" + id + ";DB_CLOSE_DELAY=-1", "", "sa", "");
          };
      if (contract != null) {
        databaseMeta.setBatchFailureContractOverride(contract);
      }
      return databaseMeta;
    }
  }

  /** What the transform is asked to do: the input, the table it starts with and its options. */
  enum Scenario {
    /** Ids 1..230 once each, the odd ones in the table: inserts and updates in turn. */
    DISTINCT_KEYS(true, false, false),
    /** 600 rows over ids 1..250: many keys come back while they wait in a batch. */
    REPEATED_KEYS(true, false, false),
    /** The same with "Don't perform any updates": a found key is skipped. */
    UPDATES_BYPASSED(true, true, false),
    /** The UPDATE also writes the key column, from the key field itself. */
    KEY_COLUMN_UPDATED(true, false, true),
    /** Ids 1..230, an insert refused at id 160, no error hop. */
    NO_ERROR_HOP_INSERT_FAILS(false, false, false),
    /** Ids 1..230, an update refused at id 161, no error hop. */
    NO_ERROR_HOP_UPDATE_FAILS(false, false, false);

    final boolean errorHop;
    final boolean updatesBypassed;
    final boolean keyColumnUpdated;

    Scenario(boolean errorHop, boolean updatesBypassed, boolean keyColumnUpdated) {
      this.errorHop = errorHop;
      this.updatesBypassed = updatesBypassed;
      this.keyColumnUpdated = keyColumnUpdated;
    }

    /** The largest id: the table starts with the odd ids up to it. */
    int maxId() {
      return this == DISTINCT_KEYS || name().startsWith("NO_ERROR_HOP") ? 230 : 250;
    }

    List<Object[]> input() {
      return switch (this) {
        case DISTINCT_KEYS -> distinct(230, 1, 2, 7, 8, 50, 63, 64, 99, 100, 101, 150, 229, 230);
        case NO_ERROR_HOP_INSERT_FAILS -> distinct(230, 160);
        case NO_ERROR_HOP_UPDATE_FAILS -> distinct(230, 161);
        case REPEATED_KEYS -> random(9782L, 600, 250);
        case UPDATES_BYPASSED -> random(1L, 400, 250);
        case KEY_COLUMN_UPDATED -> random(2L, 400, 250);
      };
    }

    Consumer<InsertUpdateMeta> options() {
      return meta -> {
        meta.setUpdateBypassed(updatesBypassed);
        if (keyColumnUpdated) {
          meta.getInsertUpdateLookupField().getValueFields().get(0).setUpdate(true);
        }
      };
    }
  }

  /** Ids 1..n once each, named rN, the given ones refused. */
  static List<Object[]> distinct(int n, long... bad) {
    return InsertUpdateRun.rows(n, bad);
  }

  /**
   * Rows over ids 1..maxId: about 7% refused, 18% named as the table names a row it did not write,
   * 15% with a name that only depends on the id (found again, nothing to change), the others with a
   * name of their own.
   */
  static List<Object[]> random(long seed, int n, int maxId) {
    Random random = new Random(seed);
    List<Object[]> rows = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      long id = 1L + random.nextInt(maxId);
      int p = random.nextInt(100);
      String name;
      if (p < 7) {
        name = BAD;
      } else if (p < 25) {
        name = SEED;
      } else if (p < 40) {
        name = "s" + id;
      } else {
        name = "n" + i;
      }
      rows.add(row(id, name));
    }
    return rows;
  }

  /** What a run is expected to give, worked out row by row. */
  static final class Model {
    final List<String> output = new ArrayList<>();
    final List<String> errors = new ArrayList<>();
    final List<String> committedAtOutput = new ArrayList<>();
    final List<Integer> outputSizeAtRead = new ArrayList<>();
    final List<Integer> errorSizeAtRead = new ArrayList<>();
    final TreeMap<Long, String> table = new TreeMap<>();
    long input;
    long inserted;
    long updated;
    long skipped;
    boolean failed;

    /** The log line of the failed batch, without an error hop. */
    String failure;

    /** A row that waits for the batches. */
    private record Pending(long id, String name, char kind, boolean bad) {}

    private final List<Pending> pending = new ArrayList<>();
    private final Set<Long> pendingKeys = new HashSet<>();
    private Map<Long, String> windowStart;

    static Model of(Scenario scenario, int commitSize) {
      Model model = new Model();
      for (long id = 1; id <= scenario.maxId(); id += 2) {
        model.table.put(id, SEED);
      }
      model.run(scenario, commitSize);
      return model;
    }

    private void run(Scenario scenario, int commitSize) {
      for (Object[] row : scenario.input()) {
        outputSizeAtRead.add(output.size());
        errorSizeAtRead.add(errors.size());
        long id = (Long) row[0];
        String name = (String) row[1];
        if (!pending.isEmpty() && pendingKeys.contains(id) && !flush(scenario)) {
          return;
        }
        if (pending.isEmpty()) {
          windowStart = new TreeMap<>(table);
        }
        input++;
        String stored = table.get(id);
        boolean bad = BAD.equals(name);
        if (stored == null) {
          batch(new Pending(id, name, 'I', bad));
        } else if (!scenario.updatesBypassed && !stored.equals(name)) {
          batch(new Pending(id, name, 'U', bad));
        } else {
          skipped++;
          if (pending.isEmpty()) {
            output.add(id + ":" + name);
            committedAtOutput.add(table.get(id));
          } else {
            pending.add(new Pending(id, name, 'N', false));
          }
        }
        if (pending.size() >= commitSize && !flush(scenario)) {
          return;
        }
      }
      outputSizeAtRead.add(output.size());
      errorSizeAtRead.add(errors.size());
      flush(scenario);
    }

    private void batch(Pending row) {
      pending.add(row);
      pendingKeys.add(row.id());
      if (!row.bad()) {
        table.put(row.id(), row.name());
      }
    }

    /**
     * Writes the batches and passes the rows on.
     *
     * @return false when the transform stopped
     */
    private boolean flush(Scenario scenario) {
      boolean insertFails = pending.stream().anyMatch(r -> r.bad() && r.kind() == 'I');
      boolean updateFails = pending.stream().anyMatch(r -> r.bad() && r.kind() == 'U');
      if (!scenario.errorHop && (insertFails || updateFails)) {
        // The failed batch is rolled back; the inserts committed before a failed UPDATE batch stay
        table.clear();
        table.putAll(windowStart);
        if (!insertFails) {
          for (Pending row : pending) {
            if (row.kind() == 'I') {
              table.put(row.id(), row.name());
            }
          }
          for (Pending row : pending) {
            if (row.kind() == 'I') {
              release(row);
            }
          }
        }
        failure =
            insertFails
                ? "Error inserting a batch of rows into table"
                : "Error updating a batch of rows in table";
        failed = true;
        pending.clear();
        pendingKeys.clear();
        return false;
      }
      for (Pending row : pending) {
        release(row);
      }
      pending.clear();
      pendingKeys.clear();
      return true;
    }

    private void release(Pending row) {
      if (row.bad()) {
        errors.add(row.id() + ":" + row.name());
        return;
      }
      output.add(row.id() + ":" + row.name());
      committedAtOutput.add(table.get(row.id()));
      if (row.kind() == 'I') {
        inserted++;
      } else if (row.kind() == 'U') {
        updated++;
      }
    }

    List<Long> counters() {
      return List.of(input, inserted, updated, skipped, (long) output.size(), (long) errors.size());
    }

    List<String> tableLines() {
      List<String> lines = new ArrayList<>();
      table.forEach((id, name) -> lines.add(id + ":" + name));
      return lines;
    }
  }

  static Stream<Arguments> runs() {
    List<Arguments> arguments = new ArrayList<>();
    for (Target target : Target.values()) {
      for (Scenario scenario : Scenario.values()) {
        for (int commitSize : new int[] {7, 64, 1000}) {
          for (int rowsPerStatement : new int[] {1, 3, 100}) {
            arguments.add(Arguments.of(target, scenario, commitSize, rowsPerStatement));
          }
        }
      }
    }
    return arguments.stream();
  }

  static Result run(Target target, Scenario scenario, int commitSize, InsertUpdateRun run)
      throws Exception {
    return run.driver(target.driver)
        .batch(true)
        .errorHop(scenario.errorHop)
        .commitSize(commitSize)
        .watchCommits()
        .configure(scenario.options())
        .run(scenario.input());
  }

  static DatabaseMeta table(Target target, Scenario scenario) throws Exception {
    DatabaseMeta db = target.database();
    InsertUpdateRun.createTarget(db, scenario.maxId());
    return db;
  }

  static List<String> lines(List<Object[]> rows) {
    List<String> lines = new ArrayList<>();
    for (Object[] row : rows) {
      lines.add(row[0] + ":" + row[1]);
    }
    return lines;
  }

  /** The run does what the model says, to the row and to the moment the rows leave. */
  static void assertAsModelled(Model model, Result r, DatabaseMeta db, Scenario scenario)
      throws Exception {
    assertTrue(r.recoveredBatches);
    assertEquals(model.output, lines(r.output), "main output");
    assertEquals(model.errors, lines(r.errors), "error hop");
    assertEquals(model.committedAtOutput, r.committedAtOutput, "committed at output");
    assertEquals(model.tableLines(), InsertUpdateRun.table(db), "table");
    assertEquals(model.counters(), r.counters(), "counters");
    assertEquals(model.outputSizeAtRead, r.outputSizeAtRead, "main output at each read");
    assertEquals(model.errorSizeAtRead, r.errorSizeAtRead, "error hop at each read");
    if (scenario.errorHop) {
      assertEquals(0, r.errorCount);
      assertEquals(Collections.nCopies(model.errors.size(), "ISU002"), r.errorCodes());
      assertEquals(Collections.nCopies(model.errors.size(), DRIVER), r.errorKinds());
      InsertUpdateBatchBehaviourH2Test.assertNoErrorFields(r);
    } else {
      assertTrue(model.failed);
      assertEquals(1, r.errorCount);
      assertTrue(r.stopped);
      assertTrue(
          r.errorLog.stream().anyMatch(line -> line.contains(model.failure)),
          r.errorLog.toString());
    }
  }

  @ParameterizedTest(name = "{0}, {1}, commit size {2}, {3} rows per statement")
  @MethodSource("runs")
  void everyRowAsRowByRowInItsWindow(
      Target target, Scenario scenario, int commitSize, int rowsPerStatement) throws Exception {
    DatabaseMeta db = table(target, scenario);

    Result r =
        run(
            target,
            scenario,
            commitSize,
            InsertUpdateRun.on(db).rowsPerStatement(rowsPerStatement));

    assertAsModelled(Model.of(scenario, commitSize), r, db, scenario);
    // Every database here has a multi-row INSERT; only DuckDB has a multi-row UPDATE
    boolean multiRow = rowsPerStatement > 1;
    assertEquals(multiRow ? "MultiRowBatch" : "RecoverableBatch", r.insertBatchClass);
    assertEquals(multiRow ? rowsPerStatement : 1, r.insertRowsPerStatement);
    if (scenario.updatesBypassed) {
      assertNull(r.updateBatchClass);
    } else {
      boolean multiRowUpdate = multiRow && target == Target.DUCKDB;
      assertEquals(multiRowUpdate ? "MultiRowBatch" : "RecoverableBatch", r.updateBatchClass);
      assertEquals(multiRowUpdate ? rowsPerStatement : 1, r.updateRowsPerStatement);
    }
  }
}
