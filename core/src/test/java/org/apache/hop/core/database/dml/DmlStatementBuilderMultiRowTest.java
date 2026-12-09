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

package org.apache.hop.core.database.dml;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.ConcreteBaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Golden SQL and bind layouts of the statements of several rows the DML builder writes, and of the
 * one-row INSERT, UPDATE and DELETE; {@link DmlStatementBuilderTest} covers the one-row upserts.
 */
class DmlStatementBuilderMultiRowTest {

  /** A dialect with a couple of reserved words, quoting with double quotes. */
  static class TestDialect extends ConcreteBaseDatabaseMeta {
    @Override
    public String[] getReservedWords() {
      return new String[] {"ORDER", "VALUE"};
    }
  }

  private static final DmlColumn ID = new DmlColumn("ID", "INTEGER");
  private static final DmlColumn REGION = new DmlColumn("REGION", "VARCHAR(10)");
  private static final DmlColumn NAME = new DmlColumn("NAME", "VARCHAR(50)");
  private static final DmlColumn AMOUNT = new DmlColumn("AMOUNT", "NUMERIC(10,2)");

  private static final DmlSyntax.Upsert MERGE = DmlSyntax.Upsert.of(UpsertForm.MERGE);
  private static final DmlSyntax.Upsert MERGE_MULTI = MERGE.withMultiRow(true);

  @BeforeAll
  static void setUpOnce() throws HopException {
    DatabasePluginType.getInstance().searchPlugins();
    HopClientEnvironment.init();
  }

  private DatabaseMeta databaseMeta;

  @BeforeEach
  void setUp() {
    databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(new TestDialect());
  }

  private static String repeat(String part, int times, String separator) {
    StringBuilder result = new StringBuilder();
    for (int i = 0; i < times; i++) {
      result.append(i == 0 ? "" : separator).append(part);
    }
    return result.toString();
  }

  private DmlStatement build(DmlSyntax syntax, DmlSyntax.Upsert upsert, DmlSpec spec, int rows)
      throws HopDatabaseException {
    return DmlStatementBuilder.build(databaseMeta, syntax, upsert, spec, rows);
  }

  private static DmlSpec upsertSpec() throws HopDatabaseException {
    return DmlSpec.upsert("TGT", List.of(ID), List.of(NAME, AMOUNT), List.of(NAME, AMOUNT), false);
  }

  // ------------------------------------------------------------------------------ MERGE

  private DmlStatement upsert(DmlSyntax syntax) throws HopDatabaseException {
    return build(syntax, syntax.upserts().get(0), upsertSpec(), 1);
  }

  private static DmlSyntax merge(DmlSyntax.RowSource rowSource, boolean cast, String terminator) {
    return DmlSyntax.builder()
        .rowSource(rowSource)
        .castParameters(cast)
        .upsert(MERGE.withTerminator(terminator))
        .build();
  }

  private static final String ON_UPDATE_INSERT =
      " ON (t.ID = s.ID)"
          + " WHEN MATCHED THEN UPDATE SET NAME = s.NAME, AMOUNT = s.AMOUNT"
          + " WHEN NOT MATCHED THEN INSERT (ID, NAME, AMOUNT) VALUES (s.ID, s.NAME, s.AMOUNT)";

  @Test
  void selectFromSysdummy1Source() throws Exception {
    assertEquals(
        "MERGE INTO TGT t USING (SELECT ? AS ID, ? AS NAME, ? AS AMOUNT FROM SYSIBM.SYSDUMMY1) s"
            + ON_UPDATE_INSERT,
        upsert(merge(DmlSyntax.RowSource.SELECT_FROM_SYSDUMMY1, false, "")).getSql());
  }

  @Test
  void anUpdateNeedsAColumnThatIsNotAKey() {
    assertThrows(HopDatabaseException.class, () -> DmlSpec.update("TGT", List.of(ID), List.of(ID)));
  }

  // ------------------------------------------------------------------------------ multi-row MERGE

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void mergeWithSeveralValuesRows(int rows) throws Exception {
    DmlSyntax syntax = DmlSyntax.builder().upsert(MERGE_MULTI).build();
    DmlStatement statement = build(syntax, MERGE_MULTI, upsertSpec(), rows);
    assertEquals(
        "MERGE INTO TGT t USING (VALUES "
            + repeat("(?, ?, ?)", rows, ", ")
            + ") AS s (ID, NAME, AMOUNT)"
            + ON_UPDATE_INSERT,
        statement.getSql());
    assertEquals(rows * 3, statement.getParameterCount());
    assertArrayEquals(new int[] {0, 1, 2}, statement.getLayout());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void mergeWithSeveralSelectRowsFromDual(int rows) throws Exception {
    DmlSyntax syntax =
        DmlSyntax.builder()
            .rowSource(DmlSyntax.RowSource.SELECT_FROM_DUAL)
            .castParameters(true)
            .upsert(MERGE_MULTI)
            .build();
    String row =
        "SELECT CAST(? AS INTEGER), CAST(? AS VARCHAR(50)), CAST(? AS NUMERIC(10,2)) FROM dual";
    assertEquals(
        "MERGE INTO TGT t USING (SELECT CAST(? AS INTEGER) AS ID, CAST(? AS VARCHAR(50)) AS NAME,"
            + " CAST(? AS NUMERIC(10,2)) AS AMOUNT FROM dual"
            + repeat(" UNION ALL " + row, rows - 1, "")
            + ") s"
            + ON_UPDATE_INSERT,
        build(syntax, MERGE_MULTI, upsertSpec(), rows).getSql());
  }

  @Test
  void aSingleRowUpsertRefusesSeveralRows() throws Exception {
    DmlSpec spec = upsertSpec();
    HopDatabaseException e =
        assertThrows(
            HopDatabaseException.class, () -> build(DmlSyntax.STANDARD_MERGE, MERGE, spec, 2));
    assertTrue(e.getMessage().contains("one row"), e.getMessage());
  }

  // ------------------------------------------------------------------------------ ON CONFLICT

  private static final DmlSyntax.Upsert ON_CONFLICT =
      DmlSyntax.Upsert.of(UpsertForm.ON_CONFLICT).withMultiRow(true);

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void onConflictUpdates(int rows) throws Exception {
    DmlSyntax syntax = DmlSyntax.builder().upsert(ON_CONFLICT).build();
    DmlStatement statement = build(syntax, ON_CONFLICT, upsertSpec(), rows);
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES "
            + repeat("(?, ?, ?)", rows, ", ")
            + " ON CONFLICT (ID) DO UPDATE SET NAME = EXCLUDED.NAME, AMOUNT = EXCLUDED.AMOUNT",
        statement.getSql());
    assertArrayEquals(new int[] {0, 1, 2}, statement.getLayout());
  }

  // ------------------------------------------------------------------------------ ON DUPLICATE KEY

  private static final DmlSyntax.Upsert ON_DUPLICATE_KEY =
      DmlSyntax.Upsert.of(UpsertForm.ON_DUPLICATE_KEY).withMultiRow(true);

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void onDuplicateKeyUpdates(int rows) throws Exception {
    DmlSyntax syntax = DmlSyntax.builder().upsert(ON_DUPLICATE_KEY).build();
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES "
            + repeat("(?, ?, ?)", rows, ", ")
            + " ON DUPLICATE KEY UPDATE NAME = VALUES(NAME), AMOUNT = VALUES(AMOUNT)",
        build(syntax, ON_DUPLICATE_KEY, upsertSpec(), rows).getSql());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void onDuplicateKeyWithARowAliasNamesTheInsertedRow(int rows) throws Exception {
    DmlSyntax.Upsert alias = ON_DUPLICATE_KEY.withRowAlias(true);
    DmlSyntax syntax = DmlSyntax.builder().upsert(alias).build();
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES "
            + repeat("(?, ?, ?)", rows, ", ")
            + " AS new ON DUPLICATE KEY UPDATE NAME = new.NAME, AMOUNT = new.AMOUNT",
        build(syntax, alias, upsertSpec(), rows).getSql());
    DmlSpec insertOnly = DmlSpec.upsert("TGT", List.of(ID), List.of(NAME), List.of(), false);
    assertEquals(
        "INSERT INTO TGT (ID, NAME) VALUES (?, ?) AS new ON DUPLICATE KEY UPDATE ID = new.ID",
        build(syntax, alias, insertOnly, 1).getSql());
  }

  // ------------------------------------------------------------------------------ INSERT

  private static DmlSpec insertSpec() throws HopDatabaseException {
    return DmlSpec.insert("TGT", List.of(ID, NAME, AMOUNT));
  }

  @Test
  void oneRowInsertNeedsNoSyntax() throws Exception {
    DmlStatement statement = build(null, null, insertSpec(), 1);
    assertEquals("INSERT INTO TGT (ID, NAME, AMOUNT) VALUES (?, ?, ?)", statement.getSql());
    assertArrayEquals(new int[] {0, 1, 2}, statement.getLayout());
  }

  @Test
  void aValuesListOfSeveralRowsIsCastWhenAsked() throws Exception {
    DmlSyntax syntax =
        DmlSyntax.builder()
            .castParameters(true)
            .castValuesLists(true)
            .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
            .deleteForm(DmlSyntax.DeleteForm.ROW_VALUE_IN)
            .build();
    String row = "(CAST(? AS INTEGER), CAST(? AS VARCHAR(50)), CAST(? AS NUMERIC(10,2)))";
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES " + row + ", " + row,
        build(syntax, null, insertSpec(), 2).getSql());
    // One row is assigned to the columns directly.
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES (?, ?, ?)",
        build(syntax, null, insertSpec(), 1).getSql());
    // Without castValuesLists, or without castParameters, nothing is cast.
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES (?, ?, ?), (?, ?, ?)",
        build(syntax.withCastValuesLists(false), null, insertSpec(), 2).getSql());
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES (?, ?, ?), (?, ?, ?)",
        build(syntax.withCastParameters(false), null, insertSpec(), 2).getSql());
    // An IN list is compared, not assigned: never cast.
    assertEquals(
        "DELETE FROM TGT WHERE (REGION, ID) IN ((?, ?), (?, ?))",
        build(syntax, null, DmlSpec.delete("TGT", List.of(REGION, ID)), 2).getSql());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void insertValuesList(int rows) throws Exception {
    DmlSyntax syntax = DmlSyntax.builder().insertForm(DmlSyntax.InsertForm.VALUES_LIST).build();
    DmlStatement statement = build(syntax, null, insertSpec(), rows);
    assertEquals(
        "INSERT INTO TGT (ID, NAME, AMOUNT) VALUES " + repeat("(?, ?, ?)", rows, ", "),
        statement.getSql());
    assertEquals(rows, statement.getRows());
    assertEquals(4, statement.parameterIndex(1, 0));
    assertEquals(rows * 3, statement.parameterIndex(rows - 1, 2));
  }

  @Test
  void severalRowsNeedADeclaredForm() throws Exception {
    DmlSyntax none = DmlSyntax.builder().build();
    DmlSpec insert = insertSpec();
    DmlSpec update = updateSpec();
    DmlSpec delete = deleteSpec(ID);
    for (DmlSyntax syntax : new DmlSyntax[] {null, none}) {
      assertThrows(HopDatabaseException.class, () -> build(syntax, null, insert, 2));
      assertThrows(HopDatabaseException.class, () -> build(syntax, null, update, 2));
      assertThrows(HopDatabaseException.class, () -> build(syntax, null, delete, 2));
    }
    assertThrows(HopDatabaseException.class, () -> build(none, null, insert, 0));
  }

  // ------------------------------------------------------------------------------ UPDATE

  private static DmlSpec updateSpec() throws HopDatabaseException {
    return DmlSpec.update("TGT", List.of(ID, REGION), List.of(NAME, ID, AMOUNT));
  }

  private static DmlSyntax update(DmlSyntax.UpdateForm form, DmlSyntax.RowSource rowSource) {
    return DmlSyntax.builder()
        .rowSource(rowSource)
        .updateForm(form)
        .upsert(MERGE.withTerminator(";"))
        .build();
  }

  @Test
  void oneRowUpdateBindsTheSetListFirst() throws Exception {
    DmlStatement statement = build(null, null, updateSpec(), 1);
    assertEquals(
        "UPDATE TGT SET NAME = ?, AMOUNT = ? WHERE ID = ? AND REGION = ?", statement.getSql());
    // The source columns are ID, REGION, NAME, AMOUNT.
    assertArrayEquals(new int[] {2, 3, 0, 1}, statement.getLayout());
  }

  private static final String VALUES_SOURCE_4 = "AS s (ID, REGION, NAME, AMOUNT)";

  @ParameterizedTest
  @ValueSource(ints = {2, 5})
  void updateFromSource(int rows) throws Exception {
    DmlStatement statement =
        build(
            update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.VALUES),
            null,
            updateSpec(),
            rows);
    assertEquals(
        "UPDATE TGT AS t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM (VALUES "
            + repeat("(?, ?, ?, ?)", rows, ", ")
            + ") "
            + VALUES_SOURCE_4
            + " WHERE t.ID = s.ID AND t.REGION = s.REGION",
        statement.getSql());
    assertArrayEquals(new int[] {0, 1, 2, 3}, statement.getLayout());
  }

  @Test
  void updateFromSelectSource() throws Exception {
    assertEquals(
        "UPDATE TGT AS t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM (SELECT ? AS ID, ? AS REGION,"
            + " ? AS NAME, ? AS AMOUNT UNION ALL SELECT ?, ?, ?, ?) s"
            + " WHERE t.ID = s.ID AND t.REGION = s.REGION",
        build(
                update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.SELECT),
                null,
                updateSpec(),
                2)
            .getSql());
  }

  @Test
  void updateFromJoin() throws Exception {
    assertEquals(
        "UPDATE t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM TGT AS t INNER JOIN (VALUES (?, ?, ?,"
            + " ?), (?, ?, ?, ?)) "
            + VALUES_SOURCE_4
            + " ON t.ID = s.ID AND t.REGION = s.REGION",
        build(
                update(DmlSyntax.UpdateForm.FROM_JOIN, DmlSyntax.RowSource.VALUES),
                null,
                updateSpec(),
                2)
            .getSql());
  }

  @Test
  void updateJoinSet() throws Exception {
    assertEquals(
        "UPDATE TGT AS t INNER JOIN (SELECT ? AS ID, ? AS REGION, ? AS NAME, ? AS AMOUNT UNION ALL"
            + " SELECT ?, ?, ?, ?) s ON t.ID = s.ID AND t.REGION = s.REGION"
            + " SET t.NAME = s.NAME, t.AMOUNT = s.AMOUNT",
        build(
                update(DmlSyntax.UpdateForm.JOIN_SET, DmlSyntax.RowSource.SELECT),
                null,
                updateSpec(),
                2)
            .getSql());
  }

  @Test
  void updateWithMergeUsesTheMergeTerminator() throws Exception {
    assertEquals(
        "MERGE INTO TGT t USING (VALUES (?, ?, ?, ?), (?, ?, ?, ?)) "
            + VALUES_SOURCE_4
            + " ON (t.ID = s.ID AND t.REGION = s.REGION)"
            + " WHEN MATCHED THEN UPDATE SET NAME = s.NAME, AMOUNT = s.AMOUNT;",
        build(update(DmlSyntax.UpdateForm.MERGE, DmlSyntax.RowSource.VALUES), null, updateSpec(), 2)
            .getSql());
  }

  // ---------------------------------------------------------- UPDATE of changed rows only

  private static DmlSpec changedSpec() throws HopDatabaseException {
    return DmlSpec.update("TGT", List.of(ID, REGION), List.of(NAME, ID, AMOUNT), true);
  }

  /** NULL-safe "differs" of NAME and AMOUNT, between the target t and the source s. */
  private static final String CHANGED =
      "((t.NAME <> s.NAME OR (t.NAME IS NULL AND s.NAME IS NOT NULL)"
          + " OR (t.NAME IS NOT NULL AND s.NAME IS NULL))"
          + " OR (t.AMOUNT <> s.AMOUNT OR (t.AMOUNT IS NULL AND s.AMOUNT IS NOT NULL)"
          + " OR (t.AMOUNT IS NOT NULL AND s.AMOUNT IS NULL)))";

  /** The one-row statement has the same form, so that it compares the same way. */
  @ParameterizedTest
  @ValueSource(ints = {1, 3})
  void changedRowsOnlyFromSource(int rows) throws Exception {
    DmlStatement statement =
        build(
            update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.VALUES),
            null,
            changedSpec(),
            rows);
    assertEquals(
        "UPDATE TGT AS t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM (VALUES "
            + repeat("(?, ?, ?, ?)", rows, ", ")
            + ") "
            + VALUES_SOURCE_4
            + " WHERE t.ID = s.ID AND t.REGION = s.REGION AND "
            + CHANGED,
        statement.getSql());
    assertArrayEquals(new int[] {0, 1, 2, 3}, statement.getLayout());
  }

  @Test
  void changedRowsOnlyFromJoin() throws Exception {
    assertEquals(
        "UPDATE t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM TGT AS t INNER JOIN (VALUES (?, ?, ?,"
            + " ?), (?, ?, ?, ?)) "
            + VALUES_SOURCE_4
            + " ON t.ID = s.ID AND t.REGION = s.REGION WHERE "
            + CHANGED,
        build(
                update(DmlSyntax.UpdateForm.FROM_JOIN, DmlSyntax.RowSource.VALUES),
                null,
                changedSpec(),
                2)
            .getSql());
  }

  @Test
  void changedRowsOnlyJoinSet() throws Exception {
    assertEquals(
        "UPDATE TGT AS t INNER JOIN (SELECT ? AS ID, ? AS REGION, ? AS NAME, ? AS AMOUNT UNION ALL"
            + " SELECT ?, ?, ?, ?) s ON t.ID = s.ID AND t.REGION = s.REGION"
            + " SET t.NAME = s.NAME, t.AMOUNT = s.AMOUNT WHERE "
            + CHANGED,
        build(
                update(DmlSyntax.UpdateForm.JOIN_SET, DmlSyntax.RowSource.SELECT),
                null,
                changedSpec(),
                2)
            .getSql());
  }

  @Test
  void changedRowsOnlyMerge() throws Exception {
    assertEquals(
        "MERGE INTO TGT t USING (VALUES (?, ?, ?, ?), (?, ?, ?, ?)) "
            + VALUES_SOURCE_4
            + " ON (t.ID = s.ID AND t.REGION = s.REGION)"
            + " WHEN MATCHED AND "
            + CHANGED
            + " THEN UPDATE SET NAME = s.NAME, AMOUNT = s.AMOUNT;",
        build(
                update(DmlSyntax.UpdateForm.MERGE, DmlSyntax.RowSource.VALUES),
                null,
                changedSpec(),
                2)
            .getSql());
  }

  @Test
  void changedRowsOnlyMergeWithTheConditionInTheUpdate() throws Exception {
    DmlSyntax syntax =
        DmlSyntax.builder()
            .rowSource(DmlSyntax.RowSource.SELECT_FROM_DUAL)
            .updateForm(DmlSyntax.UpdateForm.MERGE)
            .upsert(MERGE.withChangedCondition(DmlSyntax.ChangedCondition.UPDATE_WHERE))
            .build();
    assertEquals(
        "MERGE INTO TGT t USING (SELECT ? AS ID, ? AS REGION, ? AS NAME, ? AS AMOUNT FROM dual)"
            + " s ON (t.ID = s.ID AND t.REGION = s.REGION)"
            + " WHEN MATCHED THEN UPDATE SET NAME = s.NAME, AMOUNT = s.AMOUNT WHERE "
            + CHANGED,
        build(syntax, null, changedSpec(), 1).getSql());
  }

  @Test
  void changedRowsOnlyNeedAnUpdateForm() throws Exception {
    DmlSpec spec = changedSpec();
    assertThrows(HopDatabaseException.class, () -> build(null, null, spec, 1));
  }

  private static DmlSyntax returning() {
    return update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.VALUES)
        .withUpdateReturnsSource(true);
  }

  /** Rows numbered in the source, and the numbers of the rows that changed a record returned. */
  @Test
  void changedRowsReturnTheirNumbers() throws Exception {
    DmlStatement statement = build(returning(), null, changedSpec().withRowNumbersReturned(), 3);
    assertEquals(
        "UPDATE TGT AS t SET NAME = s.NAME, AMOUNT = s.AMOUNT FROM (VALUES (1, ?, ?, ?, ?), (2, ?,"
            + " ?, ?, ?), (3, ?, ?, ?, ?)) AS s (hop_row_number, ID, REGION, NAME, AMOUNT)"
            + " WHERE t.ID = s.ID AND t.REGION = s.REGION AND "
            + CHANGED
            + " RETURNING s.hop_row_number",
        statement.getSql());
    // The numbers are no parameters.
    assertArrayEquals(new int[] {0, 1, 2, 3}, statement.getLayout());
  }

  /** A statement of one row has its update count, and returns nothing. */
  @Test
  void oneChangedRowReturnsNothing() throws Exception {
    assertEquals(
        build(returning(), null, changedSpec(), 1).getSql(),
        build(returning(), null, changedSpec().withRowNumbersReturned(), 1).getSql());
  }

  /** Only a syntax that declares it returns the rows of an UPDATE. */
  @Test
  void returnedRowsNeedTheirDeclaration() throws Exception {
    DmlSpec spec = changedSpec().withRowNumbersReturned();
    assertThrows(
        HopDatabaseException.class,
        () ->
            build(
                update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.VALUES),
                null,
                spec,
                2));
    assertThrows(
        HopDatabaseException.class,
        () ->
            build(
                update(DmlSyntax.UpdateForm.FROM_JOIN, DmlSyntax.RowSource.VALUES)
                    .withUpdateReturnsSource(true),
                null,
                spec,
                2));
    DmlSpec plainUpdate = DmlSpec.update("TGT", List.of(ID), List.of(NAME));
    assertThrows(HopDatabaseException.class, plainUpdate::withRowNumbersReturned);
  }

  /** A column with the name of the row numbers would make the source ambiguous. */
  @Test
  void aColumnNamedAsTheRowNumbersIsRefused() throws Exception {
    DmlSpec spec =
        DmlSpec.update("TGT", List.of(ID), List.of(DmlColumn.of("HOP_ROW_NUMBER")), true)
            .withRowNumbersReturned();
    assertThrows(HopDatabaseException.class, () -> build(returning(), null, spec, 2));
  }

  /** A column that can't be compared: every matched row is updated, as an upsert does. */
  @Test
  void anUncomparableColumnUpdatesEveryMatchedRow() throws Exception {
    DmlSpec spec =
        DmlSpec.update(
            "TGT", List.of(ID), List.of(NAME, new DmlColumn("NOTES", "CLOB", false)), true);
    assertEquals(
        "UPDATE TGT AS t SET NAME = s.NAME, NOTES = s.NOTES FROM (VALUES (?, ?, ?), (?, ?, ?))"
            + " AS s (ID, NAME, NOTES) WHERE t.ID = s.ID",
        build(update(DmlSyntax.UpdateForm.FROM_SOURCE, DmlSyntax.RowSource.VALUES), null, spec, 2)
            .getSql());
  }

  // ------------------------------------------------------------------------------ DELETE

  private static DmlSpec deleteSpec(DmlColumn... keys) throws HopDatabaseException {
    return DmlSpec.delete("TGT", List.of(keys));
  }

  private static DmlSyntax delete(DmlSyntax.DeleteForm form) {
    return DmlSyntax.builder().deleteForm(form).upsert(MERGE.withTerminator(";")).build();
  }

  @Test
  void oneRowDelete() throws Exception {
    assertEquals(
        "DELETE FROM TGT WHERE ID = ? AND REGION = ?",
        build(null, null, deleteSpec(ID, REGION), 1).getSql());
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 5})
  void oneKeyColumnIsAnInListWhateverTheForm(int rows) throws Exception {
    for (DmlSyntax.DeleteForm form : DmlSyntax.DeleteForm.values()) {
      DmlStatement statement = build(delete(form), null, deleteSpec(ID), rows);
      assertEquals(
          "DELETE FROM TGT WHERE ID IN (" + repeat("?", rows, ", ") + ")", statement.getSql());
      assertEquals(1, statement.getParametersPerRow());
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 5})
  void deleteOrOfAnds(int rows) throws Exception {
    assertEquals(
        "DELETE FROM TGT WHERE " + repeat("(ID = ? AND REGION = ?)", rows, " OR "),
        build(delete(DmlSyntax.DeleteForm.OR_OF_ANDS), null, deleteSpec(ID, REGION), rows)
            .getSql());
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 5})
  void deleteRowValueIn(int rows) throws Exception {
    assertEquals(
        "DELETE FROM TGT WHERE (ID, REGION) IN (" + repeat("(?, ?)", rows, ", ") + ")",
        build(delete(DmlSyntax.DeleteForm.ROW_VALUE_IN), null, deleteSpec(ID, REGION), rows)
            .getSql());
  }

  @Test
  void deleteUsingSourceJoinAndMerge() throws Exception {
    String source = "(VALUES (?, ?), (?, ?)) AS s (ID, REGION)";
    assertEquals(
        "DELETE FROM TGT AS t USING " + source + " WHERE t.ID = s.ID AND t.REGION = s.REGION",
        build(delete(DmlSyntax.DeleteForm.USING_SOURCE), null, deleteSpec(ID, REGION), 2).getSql());
    assertEquals(
        "DELETE t FROM TGT AS t INNER JOIN " + source + " ON t.ID = s.ID AND t.REGION = s.REGION",
        build(delete(DmlSyntax.DeleteForm.JOIN), null, deleteSpec(ID, REGION), 2).getSql());
    assertEquals(
        "MERGE INTO TGT t USING "
            + source
            + " ON (t.ID = s.ID AND t.REGION = s.REGION) WHEN MATCHED THEN DELETE;",
        build(delete(DmlSyntax.DeleteForm.MERGE), null, deleteSpec(ID, REGION), 2).getSql());
  }

  // ------------------------------------------------------------------------------ syntax

  @Test
  void syntaxDefaults() {
    DmlSyntax syntax = DmlSyntax.builder().build();
    assertEquals(DmlSyntax.RowSource.VALUES, syntax.rowSource());
    assertTrue(syntax.upserts().isEmpty());
    assertEquals(0, syntax.maxParameters());
    for (DmlOperation operation : DmlOperation.values()) {
      assertEquals(false, syntax.hasMultiRow(operation));
    }
    assertEquals(
        "3.24", MERGE.withMinimumMajorVersion(3).withMinimumMinorVersion(24).minimumVersion());
    assertEquals("15", MERGE.withMinimumMajorVersion(15).minimumVersion());
  }

  @Test
  void enumsHaveDescriptions() {
    for (DmlOperation operation : DmlOperation.values()) {
      assertTrue(!operation.getDescription().startsWith("!"), operation.getDescription());
      assertEquals(operation.name(), operation.getCode());
    }
    for (UpsertForm form : UpsertForm.values()) {
      assertTrue(!form.getDescription().startsWith("!"), form.getDescription());
      assertEquals(form, UpsertForm.lookupCode(form.getCode().toLowerCase()));
    }
    assertEquals(null, UpsertForm.lookupCode(" "));
  }

  private DmlStatement insert(DmlSyntax syntax, DmlSpec spec, int rows)
      throws HopDatabaseException {
    return DmlStatementBuilder.insert(databaseMeta, syntax, spec, rows);
  }

  @Test
  void aCastNeedsTheColumnType() throws Exception {
    DmlSyntax syntax =
        DmlSyntax.builder()
            .castParameters(true)
            .castValuesLists(true)
            .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
            .build();
    DmlSpec untyped = DmlSpec.insert("TGT", List.of(DmlColumn.of("ID")));
    assertEquals("INSERT INTO TGT (ID) VALUES (?)", insert(syntax, untyped, 1).getSql());
    assertThrows(HopDatabaseException.class, () -> insert(syntax, untyped, 2));
  }

  @Test
  void aPlanThatIsNotSupportedIsRefused() throws Exception {
    DmlPlan plan = DmlPlan.unsupported(DmlOperation.INSERT, null, "no connection");
    DmlSpec spec = insertSpec();
    HopDatabaseException e =
        assertThrows(
            HopDatabaseException.class,
            () -> DmlStatementBuilder.insert(databaseMeta, plan, spec, 2));
    assertEquals("no connection", e.getMessage().trim());
  }

  @Test
  void anInsertNeedsAColumn() {
    assertThrows(HopDatabaseException.class, () -> DmlSpec.insert("TGT", List.of()));
  }

  @Test
  void reservedWordsAreQuoted() throws Exception {
    DmlSpec spec = DmlSpec.insert("TGT", List.of(DmlColumn.of("ORDER"), DmlColumn.of("VALUE"), ID));
    DmlSyntax syntax = DmlSyntax.builder().insertForm(DmlSyntax.InsertForm.VALUES_LIST).build();
    assertEquals(
        "INSERT INTO TGT (\"ORDER\", \"VALUE\", ID) VALUES (?, ?, ?), (?, ?, ?)",
        insert(syntax, spec, 2).getSql());
  }
}
