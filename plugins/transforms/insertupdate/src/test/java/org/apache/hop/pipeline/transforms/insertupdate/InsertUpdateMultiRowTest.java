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

import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchH2Test.assertPassedOnAfterTheCommit;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRecoveredBatchH2Test.countersFor;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.ids;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.idsWithout;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.row;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.rows;
import static org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.tableWrittenExcept;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabaseMetaPlugin;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.batch.BatchFailureContract;
import org.apache.hop.core.database.dml.DmlSyntax;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.databases.derby.DerbyDatabaseMeta;
import org.apache.hop.databases.duckdb.DuckDBDatabaseMeta;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateMultiRowSwitchTest.Outcome;
import org.apache.hop.pipeline.transforms.insertupdate.InsertUpdateRun.Result;
import org.apache.hop.pipeline.transforms.insertupdate.SimulatedBatchDriver.Shape;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Insert/Update with "Use batch updates" and several rows per INSERT and UPDATE statement, on each
 * batch failure contract: a statement of several rows that fails is run again row by row, so the
 * error hop still gets exactly the refused rows, each once, in input order, after the commit of the
 * rows before it. And the conditions under which a statement stays at one row.
 *
 * <p>H2 itself declares a multi-row INSERT only; a dialect on H2 that also declares the MERGE form
 * of a multi-row UPDATE gives both statements on MARKS_FAILED_ROWS. DuckDB (LOSES_WHOLE_BATCH)
 * declares both, embedded Derby (KEEPS_PREFIX) the INSERT only.
 */
class InsertUpdateMultiRowTest {

  /** H2 with a multi-row UPDATE written as a MERGE, H2's MARKS_FAILED_ROWS declared. */
  @DatabaseMetaPlugin(type = "H2_INSUPD_MERGE_UPDATE", typeDescription = "H2, MERGE update")
  public static class MergeUpdateH2DatabaseMeta extends H2DatabaseMeta {
    @Override
    public DmlSyntax getDmlSyntax() {
      return DmlSyntax.builder()
          .rowSource(DmlSyntax.RowSource.VALUES)
          .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
          .updateForm(DmlSyntax.UpdateForm.MERGE)
          .maxParameters(100_000)
          .build();
    }

    @Override
    public BatchFailureContract getBatchFailureContract() {
      return BatchFailureContract.MARKS_FAILED_ROWS;
    }
  }

  @TempDir static Path folder;

  @BeforeAll
  static void setUpOnce() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(MergeUpdateH2DatabaseMeta.class);
    DatabasePluginType.getInstance()
        .registerClassPathPlugin(InsertUpdateRecoveredBatchH2Test.UnvalidatedH2DatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DuckDBDatabaseMeta.class);
    DatabasePluginType.getInstance().registerClassPathPlugin(DerbyDatabaseMeta.class);
    DatabaseMeta.clearDatabaseInterfacesMap();
  }

  /** A database with both statements of several rows, and the contract it runs with. */
  enum Db {
    /** MARKS_FAILED_ROWS. */
    H2_MERGE_UPDATE(null, null),
    /** KEEPS_PREFIX, on a driver that keeps the prefix of a failed batch. */
    H2_MERGE_UPDATE_KEEPS_PREFIX("KEEPS_PREFIX", Shape.KEEPS_PREFIX),
    /** LOSES_WHOLE_BATCH, on a driver that stops at the failed row and gives no counts. */
    H2_MERGE_UPDATE_LOSES_WHOLE_BATCH("LOSES_WHOLE_BATCH", Shape.PREFIX_WITHOUT_COUNTS),
    /** LOSES_WHOLE_BATCH, DuckDB's own. */
    DUCKDB(null, null),
    /** KEEPS_PREFIX, Derby's own; Derby has a multi-row INSERT only. */
    DERBY(null, null);

    final String contract;
    final Shape driver;

    Db(String contract, Shape driver) {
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
                    "derby", "DERBY", "Native", "", "memory:mr" + id + ";create=true", "", "", "");
            default ->
                new DatabaseMeta(
                    "h2",
                    "H2_INSUPD_MERGE_UPDATE",
                    "Native",
                    "",
                    "mem:mr" + id + ";DB_CLOSE_DELAY=-1",
                    "",
                    "sa",
                    "");
          };
      if (contract != null) {
        databaseMeta.setBatchFailureContractOverride(contract);
      }
      return databaseMeta;
    }

    boolean multiRowUpdate() {
      return this != DERBY;
    }
  }

  static DatabaseMeta target(Db db, int n) throws Exception {
    DatabaseMeta databaseMeta = db.database();
    InsertUpdateRun.createTarget(databaseMeta, n);
    return databaseMeta;
  }

  static InsertUpdateRun recovered(Db db, DatabaseMeta databaseMeta, int rowsPerStatement) {
    return InsertUpdateRun.on(databaseMeta)
        .driver(db.driver)
        .batch(true)
        .errorHop(true)
        .rowsPerStatement(rowsPerStatement)
        .watchCommits();
  }

  static Stream<Arguments> failures() {
    List<Arguments> arguments = new ArrayList<>();
    long[][] badSets = {
      {}, {1}, {2}, {19}, {20}, {21}, {40}, {3, 4}, {1, 2, 3, 4, 5}, {2, 7, 8, 33}, {9, 10, 11, 12}
    };
    for (Db db : Db.values()) {
      for (int rowsPerStatement : new int[] {2, 3, 100}) {
        for (long[] bad : badSets) {
          arguments.add(Arguments.of(db, rowsPerStatement, bad));
        }
      }
    }
    return arguments.stream();
  }

  /**
   * 40 rows, odd ids updated and even ones inserted, in windows of 20: a statement with a refused
   * row is run again row by row, and only the refused rows go to the error hop.
   */
  @ParameterizedTest(name = "{0} x{1}, bad rows {2}")
  @MethodSource("failures")
  void everyRowReachesOneStreamInInputOrder(Db db, int rowsPerStatement, long[] bad)
      throws Exception {
    DatabaseMeta databaseMeta = target(db, 40);

    Result r = recovered(db, databaseMeta, rowsPerStatement).commitSize(20).run(rows(40, bad));

    assertFalse(r.stopped);
    assertEquals(0, r.errorCount);
    assertEquals(idsWithout(40, bad), r.outputKeys());
    assertEquals(ids(bad), r.errorKeys());
    assertEquals(Collections.nCopies(bad.length, "ISU002"), r.errorCodes());
    InsertUpdateBatchBehaviourH2Test.assertNoErrorFields(r);
    assertEquals(tableWrittenExcept(40, bad), InsertUpdateRun.table(databaseMeta));
    assertEquals(countersFor(40, bad), r.counters());
    assertPassedOnAfterTheCommit(r);
    assertEquals("MultiRowBatch", r.insertBatchClass);
    assertEquals(rowsPerStatement, r.insertRowsPerStatement);
    assertEquals(db.multiRowUpdate() ? "MultiRowBatch" : "RecoverableBatch", r.updateBatchClass);
  }

  /**
   * 200 rows, 100 inserts and 100 updates in one window: one statement for each at 100 rows per
   * statement; at 7, fourteen full statements and one of the remaining two rows.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void theRowsGoOutInStatementsOfSeveralRows(Db db) throws Exception {
    for (int rowsPerStatement : new int[] {100, 7}) {
      DatabaseMeta databaseMeta = target(db, 200);

      Result r = recovered(db, databaseMeta, rowsPerStatement).commitSize(1000).run(rows(200));

      long statements = rowsPerStatement == 100 ? 1 : 15;
      assertEquals(statements, r.insertStatements);
      assertEquals(db.multiRowUpdate() ? statements : -1, r.updateStatements);
      assertEquals(tableWrittenExcept(200), InsertUpdateRun.table(databaseMeta));
      assertEquals(countersFor(200), r.counters());
      assertTrue(r.loggedDetailed("Writing up to " + rowsPerStatement + " rows per INSERT"));
      if (db.multiRowUpdate()) {
        assertTrue(r.loggedDetailed("Writing up to " + rowsPerStatement + " rows per UPDATE"));
      } else {
        assertTrue(
            r.loggedDetailed("Writing one row per UPDATE statement instead of " + rowsPerStatement),
            r.detailedLog.toString());
        assertTrue(r.loggedDetailed("declares no statement of several rows for UPDATE"));
      }
    }
  }

  /**
   * Keys that come back while they wait in a batch write the batches first, as with one row per
   * statement: the same rows, at the same moments, the same table and counters.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(Db.class)
  void repeatedKeysRunAsWithOneRowPerStatement(Db db) throws Exception {
    List<Object[]> input = InsertUpdateRecoveredBatchPinTest.random(5L, 300, 60);
    DatabaseMeta one = target(db, 60);
    DatabaseMeta many = target(db, 60);

    Outcome atOne = Outcome.of(recovered(db, one, 1).commitSize(50).run(input), one);
    Outcome atMany = Outcome.of(recovered(db, many, 4).commitSize(50).run(input), many);

    assertEquals(atOne.rows(), atMany.rows());
    assertEquals("MultiRowBatch", atMany.insertBatchClass());
  }

  // ----------------------------------------------------------------------------------------------
  // An UPDATE that stays at one row per statement
  // ----------------------------------------------------------------------------------------------

  /** A configuration of the keys and the update fields, on table (id, name). */
  enum UpdateShape {
    /** = ~NULL binds the key twice, and matches NULL with NULL. */
    NULL_EQUALITY(
        "the key condition on column id is '= ~NULL'",
        meta -> keys(meta).get(0).setKeyCondition("= ~NULL")),
    /** A second condition without a value. */
    IS_NOT_NULL(
        "the key condition on column name is 'IS NOT NULL'",
        meta -> keys(meta).add(new InsertUpdateKeyField("name", "name", "IS NOT NULL"))),
    /** The key column compared twice. */
    KEY_COMPARED_TWICE(
        "key column id is compared more than once",
        meta -> keys(meta).add(new InsertUpdateKeyField("id", "id", "="))),
    /** The key column set from another field than the key field. */
    KEY_SET_FROM_ANOTHER_FIELD(
        "also sets key column id from field other_id",
        meta -> {
          valueFields(meta).get(0).setUpdateStream("other_id");
          valueFields(meta).get(0).setUpdate(true);
        }),
    /** The key column the only one set. */
    ONLY_THE_KEY_SET(
        "the UPDATE sets no column apart from the key columns",
        meta -> {
          valueFields(meta).get(0).setUpdate(true);
          valueFields(meta).get(1).setUpdate(false);
        });

    final String reason;
    final Consumer<InsertUpdateMeta> configure;

    UpdateShape(String reason, Consumer<InsertUpdateMeta> configure) {
      this.reason = reason;
      this.configure = configure;
    }
  }

  static List<InsertUpdateKeyField> keys(InsertUpdateMeta meta) {
    return meta.getInsertUpdateLookupField().getLookupKeys();
  }

  static List<InsertUpdateValue> valueFields(InsertUpdateMeta meta) {
    return meta.getInsertUpdateLookupField().getValueFields();
  }

  /** id, name, other_id (= id). */
  static IRowMeta idNameOtherRowMeta() {
    IRowMeta rowMeta = InsertUpdateRun.idNameRowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("other_id"));
    return rowMeta;
  }

  static List<Object[]> withOtherId(List<Object[]> rows) {
    List<Object[]> result = new ArrayList<>();
    for (Object[] row : rows) {
      result.add(new Object[] {row[0], row[1], row[0]});
    }
    return result;
  }

  /**
   * The INSERT still carries several rows, the UPDATE one, the detailed log says why, and the run
   * gives what it gives at one row per statement.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(UpdateShape.class)
  void anUpdateThatDoesNotFitSeveralRowsKeepsOneRowPerStatement(UpdateShape shape)
      throws Exception {
    List<Object[]> input = withOtherId(rows(30, 4, 7, 22));
    DatabaseMeta one = target(Db.DUCKDB, 30);
    DatabaseMeta many = target(Db.DUCKDB, 30);

    Result atOne =
        recovered(Db.DUCKDB, one, 1)
            .commitSize(10)
            .configure(shape.configure)
            .run(idNameOtherRowMeta(), input);
    Result atMany =
        recovered(Db.DUCKDB, many, 100)
            .commitSize(10)
            .configure(shape.configure)
            .run(idNameOtherRowMeta(), input);

    assertTrue(atMany.recoveredBatches, atMany.basicLog.toString());
    assertEquals("MultiRowBatch", atMany.insertBatchClass);
    assertEquals("RecoverableBatch", atMany.updateBatchClass);
    assertTrue(
        atMany.loggedDetailed("Writing one row per UPDATE statement instead of 100: "),
        atMany.detailedLog.toString());
    assertTrue(atMany.loggedDetailed(shape.reason), atMany.detailedLog.toString());
    assertEquals(Outcome.of(atOne, one).rows(), Outcome.of(atMany, many).rows());
  }

  /**
   * A text key column that the UPDATE also sets, from the key field itself, can still change: a
   * case-insensitive or blank-padding comparison matches a value that differs from the stored one.
   * So that UPDATE stays at one row per statement; a numeric key column set from its own field
   * keeps its value and does not.
   */
  @ParameterizedTest(name = "text key {0}")
  @ValueSource(booleans = {true, false})
  void aKeyColumnSetFromItsOwnFieldOnlyStaysAtOneRowWhenItIsText(boolean textKey) throws Exception {
    DatabaseMeta databaseMeta = Db.DUCKDB.database();
    InsertUpdateRun.execute(
        databaseMeta,
        "CREATE TABLE target (id "
            + (textKey ? "VARCHAR(10)" : "BIGINT")
            + " NOT NULL PRIMARY KEY, name VARCHAR(20) NOT NULL)",
        "INSERT INTO target VALUES (" + (textKey ? "'1'" : "1") + ", 'x')");
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(textKey ? new ValueMetaString("id") : new ValueMetaInteger("id"));
    rowMeta.addValueMeta(new ValueMetaString("name"));
    Object one = textKey ? "1" : (Object) 1L;
    Object two = textKey ? "2" : (Object) 2L;

    Result r =
        recovered(Db.DUCKDB, databaseMeta, 100)
            .commitSize(10)
            .configure(meta -> valueFields(meta).get(0).setUpdate(true))
            .run(rowMeta, List.of(new Object[] {one, "r1"}, new Object[] {two, "r2"}));

    assertEquals(List.of("1:r1", "2:r2"), InsertUpdateRun.table(databaseMeta));
    assertEquals(textKey ? "RecoverableBatch" : "MultiRowBatch", r.updateBatchClass);
    assertEquals(
        textKey,
        r.loggedDetailed("also sets key column id from field id"),
        r.detailedLog.toString());
  }

  /** "Don't perform any updates": no UPDATE batch, the INSERT carries several rows. */
  @Test
  void updatesBypassedHaveAnInsertBatchOnly() throws Exception {
    DatabaseMeta databaseMeta = target(Db.DUCKDB, 10);

    Result r =
        recovered(Db.DUCKDB, databaseMeta, 100)
            .commitSize(100)
            .configure(meta -> meta.setUpdateBypassed(true))
            .run(rows(10, 6));

    assertEquals("MultiRowBatch", r.insertBatchClass);
    assertEquals(null, r.updateBatchClass);
    assertEquals(ids(1, 2, 3, 4, 5, 7, 8, 9, 10), r.outputKeys());
    assertEquals(ids(6), r.errorKeys());
  }

  // ----------------------------------------------------------------------------------------------
  // A value that can't be bound
  // ----------------------------------------------------------------------------------------------

  /** id, name, amount: amount is an Integer field, and the bad row holds text in it. */
  static IRowMeta amountRowMeta() {
    IRowMeta rowMeta = InsertUpdateRun.idNameRowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("amount"));
    return rowMeta;
  }

  static Stream<Arguments> unbound() {
    List<Arguments> arguments = new ArrayList<>();
    for (Db db : new Db[] {Db.H2_MERGE_UPDATE, Db.DUCKDB}) {
      for (boolean errorHop : new boolean[] {true, false}) {
        arguments.add(Arguments.of(db, errorHop));
      }
    }
    return arguments.stream();
  }

  /**
   * A value of an insert that can't be bound fails as it does with one row per statement: the row
   * goes to the error hop with ISU001 in its place, or stops the transform before its window is
   * written.
   */
  @ParameterizedTest(name = "{0}, error hop {1}")
  @MethodSource("unbound")
  void aValueThatCantBeBoundFailsAsWithOneRowPerStatement(Db db, boolean errorHop)
      throws Exception {
    List<Object[]> input = new ArrayList<>();
    for (long id = 1; id <= 25; id++) {
      input.add(new Object[] {id, "r" + id, id == 14 ? "not a number" : (Object) id});
    }
    List<Outcome> outcomes = new ArrayList<>();
    for (int rowsPerStatement : new int[] {1, 100}) {
      DatabaseMeta databaseMeta = db.database();
      InsertUpdateRun.execute(
          databaseMeta,
          "CREATE TABLE target (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(20), amount BIGINT)",
          "INSERT INTO target VALUES (1, 'x', 1)",
          "INSERT INTO target VALUES (3, 'x', 3)");
      Result r =
          recovered(db, databaseMeta, rowsPerStatement)
              .errorHop(errorHop)
              .commitSize(10)
              .configure(
                  meta -> valueFields(meta).add(new InsertUpdateValue("amount", "amount", true)))
              .run(amountRowMeta(), input);
      if (errorHop) {
        assertEquals(ids(14), r.errorKeys());
        assertEquals(List.of("ISU001"), r.errorCodes());
      } else {
        assertEquals(1, r.errorCount);
        assertEquals(ids(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), r.outputKeys());
      }
      outcomes.add(Outcome.of(r, databaseMeta));
    }
    assertEquals("MultiRowBatch", outcomes.get(1).insertBatchClass());
    assertEquals(outcomes.get(0).rows(), outcomes.get(1).rows());
    // The same error, from the same binding; the JVM may leave out the message of the cast that
    // failed once that code is compiled, so only the lines up to the conversion are compared
    assertEquals(
        conversionErrors(outcomes.get(0).errorDescriptions()),
        conversionErrors(outcomes.get(1).errorDescriptions()));
  }

  private static List<String> conversionErrors(List<Object> descriptions) {
    List<String> errors = new ArrayList<>();
    for (Object description : descriptions) {
      String text = (String) description;
      int end = text.indexOf("to an Integer");
      assertTrue(end > 0, text);
      errors.add(text.substring(0, end));
    }
    return errors;
  }

  // ----------------------------------------------------------------------------------------------
  // Where several rows per statement are not used at all
  // ----------------------------------------------------------------------------------------------

  /** One row per statement asked for: both batches are the one-row batches, nothing is logged. */
  @Test
  void oneRowPerStatementKeepsTheOneRowBatches() throws Exception {
    DatabaseMeta databaseMeta = target(Db.DUCKDB, 10);

    Result r = recovered(Db.DUCKDB, databaseMeta, 1).commitSize(5).run(rows(10, 3));

    assertEquals("RecoverableBatch", r.insertBatchClass);
    assertEquals("RecoverableBatch", r.updateBatchClass);
    assertFalse(r.loggedDetailed("rows per INSERT"));
    assertFalse(r.loggedDetailed("one row per INSERT"));
  }

  /** A dialect that declares no multi-row statement: both batches are one-row batches. */
  @Test
  void aDialectWithoutMultiRowStatementsKeepsTheOneRowBatches() throws Exception {
    DatabaseMeta databaseMeta =
        InsertUpdateRecoveredBatchH2Test.target("H2_INSUPD_UNVALIDATED", "MARKS_FAILED_ROWS", 10);

    Result r =
        InsertUpdateRun.on(databaseMeta)
            .batch(true)
            .errorHop(true)
            .rowsPerStatement(100)
            .commitSize(5)
            .run(rows(10, 3, 4));

    assertTrue(r.recoveredBatches);
    assertEquals("RecoverableBatch", r.insertBatchClass);
    assertEquals("RecoverableBatch", r.updateBatchClass);
    assertTrue(r.loggedDetailed("Writing one row per INSERT statement instead of 100"));
    assertEquals(ids(3, 4), r.errorKeys());
  }

  /** Without "Use batch updates" the rows per statement change nothing: row by row as before. */
  @Test
  void withoutBatchUpdatesTheRowsPerStatementDoNothing() throws Exception {
    DatabaseMeta databaseMeta = target(Db.DUCKDB, 10);

    Result r =
        InsertUpdateRun.on(databaseMeta)
            .batch(false)
            .errorHop(true)
            .rowsPerStatement(100)
            .commitSize(5)
            .run(List.of(row(1, "a"), row(2, "b")));

    assertFalse(r.recoveredBatches);
    assertEquals(null, r.insertBatchClass);
    assertEquals(null, r.updateBatchClass);
    assertEquals(
        List.of("1:a", "2:b", "3:x", "5:x", "7:x", "9:x"), InsertUpdateRun.table(databaseMeta));
  }
}
