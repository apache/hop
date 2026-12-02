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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.database.ConcreteBaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The rows-per-statement rules of {@link DmlSupport}, and plain statements on any dialect. */
class DmlSupportMultiRowTest {

  private static final DmlSyntax.Upsert MERGE = DmlSyntax.Upsert.of(UpsertForm.MERGE);

  private static final DmlSyntax VALUES_LIST =
      DmlSyntax.builder().insertForm(DmlSyntax.InsertForm.VALUES_LIST).build();

  @BeforeAll
  static void setUpOnce() throws HopException {
    DatabasePluginType.getInstance().searchPlugins();
    HopClientEnvironment.init();
  }

  private static DatabaseMeta connection(DmlSyntax syntax) {
    return connection(syntax, null, 0);
  }

  /** A connection whose dialect declares the syntax, and refuses as given on an open session. */
  private static DatabaseMeta connection(DmlSyntax syntax, String sessionRefusal) {
    return connection(syntax, sessionRefusal, 0);
  }

  /**
   * A connection whose dialect declares the syntax, refuses as given and has a statement size limit
   * on an open session; the refusal names the table it was asked about.
   */
  private static DatabaseMeta connection(
      DmlSyntax syntax, String sessionRefusal, long maxStatementBytes) {
    ConcreteBaseDatabaseMeta dialect =
        new ConcreteBaseDatabaseMeta() {
          @Override
          public DmlSyntax getDmlSyntax() {
            return syntax;
          }

          @Override
          public String getMultiRowDmlRefusal(Connection connection, DmlSpec spec) {
            return sessionRefusal == null ? null : sessionRefusal + " on " + spec.getQuotedTable();
          }

          @Override
          public long getMaxDmlStatementBytes(Connection connection) {
            return maxStatementBytes;
          }
        };
    dialect.setPluginName("TestDB");
    DatabaseMeta databaseMeta = new DatabaseMeta();
    databaseMeta.setIDatabase(dialect);
    return databaseMeta;
  }

  private static DmlSpec upsert(String key) throws Exception {
    return DmlSpec.upsert(
        "T",
        List.of(DmlColumn.of(key)),
        List.of(DmlColumn.of("NAME")),
        List.of(DmlColumn.of("NAME")),
        false);
  }

  private static DmlSpec insert() throws HopDatabaseException {
    return DmlSpec.insert("T", List.of(DmlColumn.of("ID"), DmlColumn.of("NAME")));
  }

  private static DmlPlan plan(DmlSyntax syntax, DmlSpec spec, int rows) throws Exception {
    return DmlSupport.planStatements(
        connection(syntax), null, spec, null, "T", new DmlSupport.Options(null, rows, false));
  }

  @Test
  void noConnection() throws Exception {
    assertNotNull(DmlSupport.unsupportedReason(null, DmlOperation.UPSERT, UpsertForm.MERGE));
    assertNotNull(DmlSupport.unsupportedReason(null, DmlOperation.INSERT, null));
    DmlSpec insert = DmlSpec.insert("T", List.of(DmlColumn.of("ID")));
    DmlPlan plan =
        DmlSupport.planStatements(
            null, null, insert, null, "T", new DmlSupport.Options(null, 10, false));
    assertNotNull(plan.getUnsupportedReason());
  }

  @Test
  void plainStatementsAreAlwaysSupported() throws Exception {
    for (DmlOperation operation :
        new DmlOperation[] {DmlOperation.INSERT, DmlOperation.UPDATE, DmlOperation.DELETE}) {
      assertNull(DmlSupport.unsupportedReason(connection(null), operation, null));
    }
    DmlPlan plan = plan(null, DmlSpec.delete("T", List.of(DmlColumn.of("ID"))), 1);
    assertTrue(plan.isSupported());
    assertEquals(DmlOperation.DELETE, plan.getOperation());
    assertEquals(1, plan.getRowsPerStatement());
    assertNull(plan.getNote());
  }

  @Test
  void anUpsertIsPlannedAsTheOneRowPlanDoes() throws Exception {
    DmlPlan plan = plan(DmlSyntax.STANDARD_MERGE, upsert("ID"), 1);
    assertTrue(plan.isSupported());
    assertEquals(UpsertForm.MERGE, plan.getUpsert().form());
    assertNotNull(plan(null, upsert("ID"), 1).getUnsupportedReason());
  }

  @Test
  void rowsPerStatementNeedADeclaredForm() throws Exception {
    DmlSpec insert = DmlSpec.insert("T", List.of(DmlColumn.of("ID"), DmlColumn.of("NAME")));
    DmlPlan plan = plan(null, insert, 100);
    assertTrue(plan.isSupported());
    assertEquals(1, plan.getRowsPerStatement());
    assertNotNull(plan.getNote());

    DmlSyntax values = DmlSyntax.builder().insertForm(DmlSyntax.InsertForm.VALUES_LIST).build();
    plan = plan(values, insert, 100);
    assertEquals(100, plan.getRowsPerStatement());
    assertNull(plan.getNote());
    assertEquals(1, plan(values, insert, 0).getRowsPerStatement());

    // A one-row MERGE stays one row.
    plan = plan(DmlSyntax.STANDARD_MERGE, upsert("ID"), 100);
    assertEquals(1, plan.getRowsPerStatement());
    assertNotNull(plan.getNote());
    DmlSyntax multi = DmlSyntax.builder().upsert(MERGE.withMultiRow(true)).build();
    assertEquals(100, plan(multi, upsert("ID"), 100).getRowsPerStatement());
  }

  @Test
  void perRowCountsKeepOneRowExceptForAnInsert() throws Exception {
    DmlSyntax syntax =
        DmlSyntax.builder()
            .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
            .updateForm(DmlSyntax.UpdateForm.FROM_SOURCE)
            .build();
    DmlSpec insert = DmlSpec.insert("T", List.of(DmlColumn.of("ID")));
    DmlSpec update =
        DmlSpec.update("T", List.of(DmlColumn.of("ID")), List.of(DmlColumn.of("NAME")));
    DmlSupport.Options counts = new DmlSupport.Options(null, 50, true);
    assertEquals(
        50,
        DmlSupport.planStatements(connection(syntax), null, insert, null, "T", counts)
            .getRowsPerStatement());
    DmlPlan plan = DmlSupport.planStatements(connection(syntax), null, update, null, "T", counts);
    assertEquals(1, plan.getRowsPerStatement());
    assertTrue(plan.getNote().contains("UPDATE"), plan.getNote());
  }

  @Test
  void limitsCapTheRows() throws Exception {
    DmlSpec insert =
        DmlSpec.insert("T", List.of(DmlColumn.of("A"), DmlColumn.of("B"), DmlColumn.of("C")));
    DmlSyntax syntax =
        DmlSyntax.builder()
            .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
            .maxRowsPerStatement(40)
            .maxParameters(100)
            .build();
    DmlPlan plan = plan(syntax, insert, 1000);
    // 40 rows of 3 parameters is 120: 33 rows fit in 100 parameters.
    assertEquals(33, plan.getRowsPerStatement());
    assertTrue(plan.getNote().contains("100"), plan.getNote());
    assertEquals(20, plan(syntax, insert, 20).getRowsPerStatement());
    plan = plan(syntax.withMaxParameters(0), insert, 1000);
    assertEquals(40, plan.getRowsPerStatement());
    assertTrue(plan.getNote().contains("40"), plan.getNote());
    // A row wider than the limit still goes, one per statement.
    assertEquals(1, plan(syntax.withMaxParameters(2), insert, 10).getRowsPerStatement());
  }

  @Test
  void theSessionCanRuleOutSeveralRows() throws Exception {
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    when(metaData.getConnection()).thenReturn(mock(Connection.class));
    DmlPlan plan =
        DmlSupport.planStatements(
            connection(VALUES_LIST, "strict mode is off"), metaData, insert(), 100);
    assertEquals(1, plan.getRowsPerStatement());
    assertTrue(plan.getNote().contains("strict mode is off on T"), plan.getNote());

    // Without an open connection only the dialect is checked.
    assertEquals(
        100,
        DmlSupport.planStatements(
                connection(VALUES_LIST, "strict mode is off"), null, insert(), 100)
            .getRowsPerStatement());
    // A session that doesn't refuse.
    assertEquals(
        100,
        DmlSupport.planStatements(connection(VALUES_LIST), metaData, insert(), 100)
            .getRowsPerStatement());
  }

  @Test
  void theConnectionLimitsTheBytesOfAStatement() throws Exception {
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    when(metaData.getConnection()).thenReturn(mock(Connection.class));

    DmlPlan plan =
        DmlSupport.planStatements(
            connection(VALUES_LIST, null, 4_194_304), metaData, insert(), 100);
    assertEquals(100, plan.getRowsPerStatement());
    assertEquals(4_194_304, plan.getMaxStatementBytes());
    assertNull(plan.getNote());

    // Without an open connection there is no limit to read, and without one the plan has none.
    assertEquals(
        0,
        DmlSupport.planStatements(connection(VALUES_LIST, null, 4_194_304), null, insert(), 100)
            .getMaxStatementBytes());
    assertEquals(
        0,
        DmlSupport.planStatements(connection(VALUES_LIST), metaData, insert(), 100)
            .getMaxStatementBytes());
  }

  private static final DmlSyntax MULTI_ROW =
      DmlSyntax.builder()
          .insertForm(DmlSyntax.InsertForm.VALUES_LIST)
          .updateForm(DmlSyntax.UpdateForm.FROM_SOURCE)
          .deleteForm(DmlSyntax.DeleteForm.OR_OF_ANDS)
          .upsert(MERGE.withMultiRow(true))
          .build();

  private static Variables variable(String value) {
    Variables variables = new Variables();
    variables.setVariable(Const.HOP_DATABASE_MULTI_ROW_DML, value);
    return variables;
  }

  private static List<DmlSpec> everyOperation() throws Exception {
    return List.of(
        DmlSpec.insert("T", List.of(DmlColumn.of("ID"), DmlColumn.of("NAME"))),
        DmlSpec.update("T", List.of(DmlColumn.of("ID")), List.of(DmlColumn.of("NAME"))),
        DmlSpec.delete("T", List.of(DmlColumn.of("ID"))),
        upsert("ID"));
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"DISABLED", "disabled", " Disabled "})
  void theVariableWritesOneRowPerStatementForEveryOperation(String value) throws Exception {
    for (DmlSpec spec : everyOperation()) {
      DmlPlan allowed =
          DmlSupport.planStatements(
              connection(MULTI_ROW),
              null,
              spec,
              null,
              "T",
              new DmlSupport.Options(null, 100, false),
              new Variables());
      assertEquals(100, allowed.getRowsPerStatement(), spec.getOperation().name());

      DmlPlan plan =
          DmlSupport.planStatements(
              connection(MULTI_ROW),
              null,
              spec,
              null,
              "T",
              new DmlSupport.Options(null, 100, false),
              variable(value));
      assertTrue(plan.isSupported(), spec.getOperation().name());
      assertEquals(1, plan.getRowsPerStatement(), spec.getOperation().name());
      assertTrue(plan.getNote().contains(Const.HOP_DATABASE_MULTI_ROW_DML), plan.getNote());
      assertEquals(
          allowed.getUpsert() == null ? null : allowed.getUpsert().form(),
          plan.getUpsert() == null ? null : plan.getUpsert().form(),
          "the upsert form is chosen as before");
    }
  }

  @ParameterizedTest(name = "[{0}]")
  @ValueSource(strings = {"", "ENABLED", "N", "LEGACY"})
  void anyOtherValueOfTheVariableChangesNothing(String value) throws Exception {
    DmlSpec insert = everyOperation().get(0);
    DmlPlan plan =
        DmlSupport.planStatements(
            connection(MULTI_ROW),
            null,
            insert,
            null,
            "T",
            new DmlSupport.Options(null, 100, false),
            variable(value));
    assertEquals(100, plan.getRowsPerStatement());
    assertNull(plan.getNote());
  }

  @Test
  void theConnectionOptionWritesOneRowPerStatement() throws Exception {
    DatabaseMeta databaseMeta = connection(MULTI_ROW);
    databaseMeta.setName("warehouse");
    assertFalse(databaseMeta.isMultiRowDmlDisabled());
    databaseMeta.setMultiRowDmlDisabled(true);
    assertTrue(databaseMeta.isMultiRowDmlDisabled());
    assertEquals(
        "Y", databaseMeta.getAttributes().get(DmlSupport.ATTRIBUTE_MULTI_ROW_DML_DISABLED));

    for (DmlSpec spec : everyOperation()) {
      // Without variables too: the option is the connection's own.
      DmlPlan plan =
          DmlSupport.planStatements(
              databaseMeta, null, spec, null, "T", new DmlSupport.Options(null, 100, false));
      assertEquals(1, plan.getRowsPerStatement(), spec.getOperation().name());
      assertTrue(plan.getNote().contains("warehouse"), plan.getNote());
    }

    databaseMeta.setMultiRowDmlDisabled(false);
    assertFalse(
        databaseMeta.getAttributes().containsKey(DmlSupport.ATTRIBUTE_MULTI_ROW_DML_DISABLED));
    assertEquals(
        100,
        DmlSupport.planStatements(
                databaseMeta,
                null,
                everyOperation().get(0),
                null,
                "T",
                new DmlSupport.Options(null, 100, false))
            .getRowsPerStatement());
  }

  @Test
  void oneRowAskedForHasNoNoteWhateverTheSwitch() throws Exception {
    DatabaseMeta databaseMeta = connection(MULTI_ROW);
    databaseMeta.setMultiRowDmlDisabled(true);
    DmlPlan plan =
        DmlSupport.planStatements(
            databaseMeta,
            null,
            everyOperation().get(0),
            null,
            "T",
            new DmlSupport.Options(null, 1, false),
            variable("DISABLED"));
    assertEquals(1, plan.getRowsPerStatement());
    assertNull(plan.getNote());
  }

  @Test
  void theConnectionOptionSurvivesSerialization() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta("warehouse", "NONE", "Native", "", "x", "", "", "");
    databaseMeta.setMultiRowDmlDisabled(true);
    JsonMetadataParser<DatabaseMeta> parser =
        new JsonMetadataParser<>(DatabaseMeta.class, new MemoryMetadataProvider());
    String json = parser.getJsonObject(databaseMeta).toJSONString();
    assertTrue(json.contains(DmlSupport.ATTRIBUTE_MULTI_ROW_DML_DISABLED), json);

    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      DatabaseMeta loaded = parser.loadJsonObject(DatabaseMeta.class, jsonParser);
      assertTrue(loaded.isMultiRowDmlDisabled(), json);
    }
  }
}
