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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.transforms.update.UpdateRun.Result;

/**
 * Runs of Update that "Compare in database" must leave exactly as they are: every way the transform
 * runs today, with the option off. Each run is described in one line with everything that can be
 * observed: the table, the rows on the main output and on the error hop in their order, the flag
 * field, the error codes and kinds, how many rows had left on each stream every time a row was
 * read, the counters, the errors, whether the transform stopped and which batch it used.
 *
 * <p>The lines in {@code update-compare-pins.txt} were written by running these runs on the code
 * before the option existed (see {@link UpdateComparePinTest}).
 *
 * <p>The table holds ids 1 to 12, each with k2 0 and 1, named "n" + id with an amount of id * 10,
 * except that ids 3 and 7 have no name and ids 4 and 8 no amount. A negative amount breaks a CHECK
 * constraint. The transform updates name and amount, by (id, k2), the primary key, or by id alone,
 * which matches two rows. The input changes values, NULLs to values and back, leaves rows as they
 * are, names a key that is not in the table and updates one key twice.
 */
final class UpdateComparePins {

  private UpdateComparePins() {}

  static final String CREATE_TARGET =
      "CREATE TABLE target (id BIGINT NOT NULL, name VARCHAR(20), k2 BIGINT NOT NULL,"
          + " amount BIGINT CHECK (amount >= 0), PRIMARY KEY (id, k2))";

  static final String SELECT_TARGET = "SELECT id, k2, name, amount FROM target ORDER BY id, k2";

  /** The commit size of every run: four flushes and a remainder. */
  static final int COMMIT_SIZE = 4;

  /** How the transform is set up around the scenario. */
  enum Mode {
    /** Batch updates with 100 rows per statement, as a new transform asks. */
    DEFAULT,
    /** Batch updates with one row per statement. */
    ONE_ROW_PER_STATEMENT,
    /** HOP_DATABASE_MULTI_ROW_DML=DISABLED. */
    MULTI_ROW_DISABLED,
    /** The connection's "Write one row per statement". */
    CONNECTION_ONE_ROW,
    /** HOP_DATABASE_BATCH_RECOVERY=LEGACY: the batches of before the recovered batches. */
    LEGACY,
    /** Batch updates off: one row at a time. */
    NO_BATCH
  }

  /** Which key the transform matches the rows on. */
  enum Key {
    /** (id, k2): the primary key. */
    UNIQUE,
    /** id alone: each key matches two rows. */
    NON_UNIQUE
  }

  /** What the transform is asked to do with the rows. */
  enum Scenario {
    /** A key that is not found is passed on. */
    LOOKUP_IGNORED(true, false, false, false, false),
    /** A key that is not found and a bad row go to the error hop. */
    LOOKUP_ERROR_HOP(false, false, true, true, false),
    /** The flag field says whether the key was found. */
    LOOKUP_FLAG(true, false, false, false, true),
    /** "Skip lookup", a bad row to the error hop. */
    SKIP_LOOKUP_ERROR_HOP(false, true, true, true, false),
    /** A bad row without an error hop stops the transform. */
    BAD_ROW_WITHOUT_ERROR_HOP(true, false, false, true, false);

    final boolean errorIgnored;
    final boolean skipLookup;
    final boolean errorHop;
    final boolean badRow;
    final boolean flagField;

    Scenario(
        boolean errorIgnored,
        boolean skipLookup,
        boolean errorHop,
        boolean badRow,
        boolean flagField) {
      this.errorIgnored = errorIgnored;
      this.skipLookup = skipLookup;
      this.errorHop = errorHop;
      this.badRow = badRow;
      this.flagField = flagField;
    }
  }

  /** Creates the connection of a new, empty database. */
  @FunctionalInterface
  interface IDatabaseFactory {
    DatabaseMeta create() throws Exception;
  }

  /** id, name, k2, amount: the name second, as {@link UpdateRun} reads it. */
  static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    rowMeta.addValueMeta(new ValueMetaInteger("k2"));
    rowMeta.addValueMeta(new ValueMetaInteger("amount"));
    return rowMeta;
  }

  static Object[] row(long id, String name, Long amount) {
    return new Object[] {id, name, 0L, amount};
  }

  /** The input of every run; row 11 is bad in the scenarios with a bad row. */
  static List<Object[]> rows(boolean badRow) {
    List<Object[]> rows = new ArrayList<>();
    rows.add(row(1, "n1", 10L)); // unchanged
    rows.add(row(2, "m2", 20L)); // name changed
    rows.add(row(3, null, 30L)); // unchanged, NULL name
    rows.add(row(4, "n4", null)); // unchanged, NULL amount
    rows.add(row(5, null, 50L)); // name to NULL
    rows.add(row(6, "n6", null)); // amount to NULL
    rows.add(row(7, "m7", 70L)); // NULL name to a value
    rows.add(row(8, "n8", 81L)); // NULL amount to a value
    rows.add(row(99, "x", 1L)); // key not in the table
    rows.add(row(2, "m2", 20L)); // the same update again: unchanged by now
    rows.add(row(9, "m9", badRow ? -1L : 91L)); // bad, or changed
    rows.add(row(11, "a11", 110L)); // changed
    rows.add(row(11, "b11", 110L)); // the same key again, changed again
    rows.add(row(12, "n12", 120L)); // unchanged
    rows.add(row(10, "n10", 100L)); // unchanged
    return rows;
  }

  /** The seeded table as {@link #SELECT_TARGET} gives it, "id:k2:name:amount". */
  static List<String> seededLines() {
    List<String> lines = new ArrayList<>();
    for (int id = 1; id <= 12; id++) {
      for (int k2 = 0; k2 <= 1; k2++) {
        String name = id == 3 || id == 7 ? "null" : "n" + id;
        String amount = id == 4 || id == 8 ? "null" : Integer.toString(id * 10);
        lines.add(id + ":" + k2 + ":" + name + ":" + amount);
      }
    }
    return lines;
  }

  /** {@link #CREATE_TARGET} for the database: Oracle has no BIGINT. */
  static String createTarget(DatabaseMeta databaseMeta) {
    return "ORACLE".equals(databaseMeta.getPluginId())
        ? CREATE_TARGET.replace("BIGINT", "NUMBER(18)")
        : CREATE_TARGET;
  }

  /** A new database with the seeded table. */
  static DatabaseMeta seeded(IDatabaseFactory database) throws Exception {
    DatabaseMeta databaseMeta = database.create();
    StringBuilder insert = new StringBuilder("INSERT INTO target (id, name, k2, amount) VALUES ");
    for (int id = 1; id <= 12; id++) {
      for (int k2 = 0; k2 <= 1; k2++) {
        if (id > 1 || k2 > 0) {
          insert.append(", ");
        }
        String name = id == 3 || id == 7 ? "NULL" : "'n" + id + "'";
        String amount = id == 4 || id == 8 ? "NULL" : Integer.toString(id * 10);
        insert.append("(" + id + ", " + name + ", " + k2 + ", " + amount + ")");
      }
    }
    UpdateRun.execute(databaseMeta, createTarget(databaseMeta), insert.toString());
    return databaseMeta;
  }

  /** The run of a mode, key and scenario on a seeded database. */
  static UpdateRun run(DatabaseMeta databaseMeta, Mode mode, Key key, Scenario scenario) {
    return run(databaseMeta, mode, key, scenario, meta -> {});
  }

  /** The same, with more options set on the transform after those of the run. */
  static UpdateRun run(
      DatabaseMeta databaseMeta,
      Mode mode,
      Key key,
      Scenario scenario,
      Consumer<UpdateMeta> options) {
    databaseMeta.setMultiRowDmlDisabled(mode == Mode.CONNECTION_ONE_ROW);
    UpdateRun run =
        UpdateRun.on(databaseMeta)
            .batch(mode != Mode.NO_BATCH)
            .errorHop(scenario.errorHop)
            .commitSize(COMMIT_SIZE)
            .recovery(mode == Mode.LEGACY ? "LEGACY" : null)
            .configure(
                meta -> {
                  meta.setRowsPerStatement(mode == Mode.ONE_ROW_PER_STATEMENT ? "1" : "100");
                  meta.setSkipLookup(scenario.skipLookup);
                  meta.setErrorIgnored(scenario.errorIgnored);
                  meta.setIgnoreFlagField(scenario.flagField ? "found" : null);
                  meta.getLookupField().getLookupKeys().clear();
                  meta.getLookupField().getLookupKeys().add(new UpdateKeyField("id", "id", "="));
                  if (key == Key.UNIQUE) {
                    meta.getLookupField().getLookupKeys().add(new UpdateKeyField("k2", "k2", "="));
                  }
                  meta.getLookupField().getUpdateFields().clear();
                  meta.getLookupField().getUpdateFields().add(new UpdateField("name", "name"));
                  meta.getLookupField().getUpdateFields().add(new UpdateField("amount", "amount"));
                  options.accept(meta);
                });
    if (mode == Mode.MULTI_ROW_DISABLED) {
      run.variable(Const.HOP_DATABASE_MULTI_ROW_DML, "DISABLED");
    }
    return run;
  }

  /** Runs one pin on a new database and describes it. */
  static String pin(IDatabaseFactory database, Mode mode, Key key, Scenario scenario)
      throws Exception {
    return pin(database, mode, key, scenario, meta -> {});
  }

  /** The same, with more options set on the transform. */
  static String pin(
      IDatabaseFactory database,
      Mode mode,
      Key key,
      Scenario scenario,
      Consumer<UpdateMeta> options)
      throws Exception {
    DatabaseMeta databaseMeta = seeded(database);
    Result r =
        run(databaseMeta, mode, key, scenario, options).run(inputRowMeta(), rows(scenario.badRow));
    assertTrue(r.initialized, "initialized");
    return describe(UpdateRun.query(databaseMeta, SELECT_TARGET), r);
  }

  /** One line with everything observable about a run. */
  static String describe(List<String> table, Result r) {
    List<Object> flags = new ArrayList<>();
    if (r.outputRowMeta != null && r.outputRowMeta.indexOfValue("found") >= 0) {
      int index = r.outputRowMeta.indexOfValue("found");
      for (Object[] row : r.output) {
        flags.add(row[index]);
      }
    }
    return "table="
        + String.join(",", table)
        + " out="
        + join(r.outputKeys())
        + " flags="
        + join(flags)
        + " err="
        + join(r.errorKeys())
        + " codes="
        + runLengths(r.errorRowMeta != null ? r.errorCodes() : List.of())
        + " kinds="
        + runLengths(r.errorRowMeta != null ? oneLine(r.errorKinds()) : List.of())
        + " outAtRead="
        + runLengths(r.outputSizeAtRead)
        + " errAtRead="
        + runLengths(r.errorSizeAtRead)
        + " input/updated/skipped/written/rejected/output="
        + join(r.counters())
        + " errors="
        + r.errorCount
        + " stopped="
        + r.stopped
        + " batch="
        + r.batchClass
        + "/"
        + r.rowsPerStatement;
  }

  /** The values with every run of white space, line breaks included, as one space. */
  private static List<String> oneLine(List<String> values) {
    return values.stream().map(v -> v == null ? null : v.replaceAll("\\s+", " ").trim()).toList();
  }

  private static String join(List<?> values) {
    StringBuilder text = new StringBuilder();
    for (Object value : values) {
      text.append(text.length() == 0 ? "" : ",").append(value);
    }
    return text.toString();
  }

  /** Values in order with their repeat counts: 0x11,10x10,20x3. */
  static String runLengths(List<?> values) {
    StringBuilder text = new StringBuilder();
    int i = 0;
    while (i < values.size()) {
      Object value = values.get(i);
      int j = i + 1;
      while (j < values.size() && String.valueOf(values.get(j)).equals(String.valueOf(value))) {
        j++;
      }
      text.append(text.length() == 0 ? "" : ",").append(value).append('x').append(j - i);
      i = j;
    }
    return text.toString();
  }

  /** The name of a pin in {@code update-compare-pins.txt}. */
  static String name(String database, Mode mode, Key key, Scenario scenario) {
    return database + " " + mode + " " + key + " " + scenario;
  }

  /** The pinned lines by name, read from {@code update-compare-pins.txt}. */
  static Map<String, String> expected() throws IOException {
    Map<String, String> expected = new LinkedHashMap<>();
    try (InputStream in = UpdateComparePins.class.getResourceAsStream("update-compare-pins.txt")) {
      if (in == null) {
        return expected;
      }
      String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      for (String line : text.split("\n")) {
        if (line.isBlank() || line.startsWith("#")) {
          continue;
        }
        int separator = line.indexOf(" => ");
        expected.put(line.substring(0, separator), line.substring(separator + 4));
      }
    }
    return expected;
  }
}
