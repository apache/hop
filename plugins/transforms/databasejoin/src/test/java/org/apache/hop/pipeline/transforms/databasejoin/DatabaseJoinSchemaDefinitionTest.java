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

package org.apache.hop.pipeline.transforms.databasejoin;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.datacatalog.DatasetRef;
import org.apache.hop.datacatalog.PipelineDatasets;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;
import org.apache.hop.lineage.LineageSqlTables;
import org.apache.hop.lineage.model.RelationalTable;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.staticschema.metadata.SchemaDefinition;
import org.apache.hop.staticschema.metadata.SchemaFieldDefinition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Database join with a schema definition of the fields its query returns. */
class DatabaseJoinSchemaDefinitionTest {

  private static final String CONNECTION_NAME = "h2";
  private static final String DEFINITION_NAME = "customers";

  private MemoryMetadataProvider metadataProvider;
  private Variables variables;
  private Database setupDb;
  private SchemaDefinition definition;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    DatabasePluginType.getInstance().registerClassPathPlugin(H2DatabaseMeta.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(
            CONNECTION_NAME,
            "H2",
            "Native",
            "",
            "mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1",
            "",
            "",
            "");
    variables = new Variables();
    setupDb =
        new Database(
            new LoggingObject("DatabaseJoinSchemaDefinitionTest"), variables, databaseMeta);
    setupDb.connect();
    setupDb.execStatement("CREATE TABLE CUSTOMERS (ID INT, NAME VARCHAR(50), EMAIL VARCHAR(50))");
    setupDb.execStatement("INSERT INTO CUSTOMERS VALUES (1, 'Ann', 'ann@example.com')");
    setupDb.execStatement("INSERT INTO CUSTOMERS VALUES (2, 'Bob', NULL)");
    setupDb.commit(true);

    metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta);
    definition = definition(new SchemaFieldDefinition("NAME", "String"));
  }

  @AfterEach
  void tearDown() throws Exception {
    setupDb.execStatement("DROP ALL OBJECTS");
    setupDb.disconnect();
  }

  private SchemaDefinition definition(SchemaFieldDefinition... fields) throws Exception {
    SchemaDefinition schemaDefinition =
        new SchemaDefinition(
            DEFINITION_NAME, null, new ArrayList<>(Arrays.asList(fields)), null, null);
    metadataProvider.getSerializer(SchemaDefinition.class).save(schemaDefinition);
    return schemaDefinition;
  }

  private static DatabaseJoinMeta metaWithDefinition() {
    DatabaseJoinMeta meta = new DatabaseJoinMeta();
    meta.setConnection(CONNECTION_NAME);
    meta.setSql("SELECT ID, NAME, EMAIL FROM CUSTOMERS WHERE ID = ?");
    ParameterField parameter = new ParameterField();
    parameter.setName("CUSTOMER_ID");
    parameter.setType(IValueMeta.TYPE_INTEGER);
    meta.getParameters().add(parameter);
    meta.setOuterJoin(true);
    meta.setSchemaDefinition(DEFINITION_NAME);
    return meta;
  }

  private static IRowMeta inputRowMeta() {
    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("CUSTOMER_ID"));
    return rowMeta;
  }

  private PipelineMeta pipelineMeta(DatabaseJoinMeta meta, String transformName) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(new TransformMeta(transformName, meta));
    return pipelineMeta;
  }

  /** Runs the transform over the input rows and returns its output rows. */
  private List<Object[]> run(DatabaseJoinMeta meta, List<Object[]> rows, long expectedErrors)
      throws Exception {
    PipelineMeta pipelineMeta = pipelineMeta(meta, "Database join");
    TransformMeta transformMeta = pipelineMeta.findTransform("Database join");
    IRowMeta inputRowMeta = inputRowMeta();
    Deque<Object[]> input = new ArrayDeque<>(rows);
    List<Object[]> output = new ArrayList<>();
    DatabaseJoin join =
        new DatabaseJoin(
            transformMeta,
            meta,
            new DatabaseJoinData(),
            0,
            pipelineMeta,
            new LocalPipelineEngine()) {
          @Override
          public IRowMeta getInputRowMeta() {
            return inputRowMeta;
          }

          @Override
          public Object[] getRow() {
            return input.poll();
          }

          @Override
          public void putRow(IRowMeta rowMeta, Object[] row) {
            output.add(Arrays.copyOf(row, rowMeta.size()));
          }
        };
    join.setMetadataProvider(metadataProvider);
    assertTrue(join.init());
    try {
      while (join.processRow()) {
        // keep going
      }
    } finally {
      join.dispose();
    }
    assertEquals(expectedErrors, join.getErrors());
    return output;
  }

  @Test
  void theFieldsComeFromTheSchemaDefinitionWithoutAConnection() throws Exception {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setConnection("not-in-the-project");
    pipelineMeta(meta, "Database join");

    IRowMeta row = inputRowMeta();
    meta.getFields(row, "Database join", null, null, variables, metadataProvider);

    assertEquals(List.of("CUSTOMER_ID", "NAME"), List.of(row.getFieldNames()));
    assertEquals(IValueMeta.TYPE_STRING, row.getValueMeta(1).getType());
    assertEquals("Database join", row.getValueMeta(1).getOrigin());
  }

  @Test
  void theTableFieldsComeFromTheSchemaDefinitionWithoutAConnection() {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setConnection("not-in-the-project");
    pipelineMeta(meta, "Database join");

    assertEquals(List.of("NAME"), List.of(meta.getTableFields(variables).getFieldNames()));
  }

  @Test
  void aValueThatCanNotBeConvertedStopsTheTransformWithoutOutput() throws Exception {
    // Two customers with id 1 and 2: the second can't be converted, the first must not go out
    setupDb.execStatement("UPDATE CUSTOMERS SET NAME = '12' WHERE ID = 1");
    setupDb.execStatement("UPDATE CUSTOMERS SET ID = 1 WHERE ID = 2");
    setupDb.commit(true);
    definition(new SchemaFieldDefinition("NAME", "Integer"));

    List<Object[]> output = run(metaWithDefinition(), List.<Object[]>of(new Object[] {1L}), 1);

    assertTrue(output.isEmpty());
  }

  @Test
  void theQueryColumnsArePutInTheOrderAndTypesOfTheSchemaDefinition() throws Exception {
    definition(
        new SchemaFieldDefinition("NAME", "String"), new SchemaFieldDefinition("ID", "Number"));

    List<Object[]> output =
        run(metaWithDefinition(), List.of(new Object[] {1L}, new Object[] {3L}), 0);

    assertEquals(2, output.size());
    assertArrayEquals(new Object[] {1L, "Ann", 1.0}, output.get(0));
    // The outer join puts out a row with nulls for the fields of the schema definition
    assertArrayEquals(new Object[] {3L, null, null}, output.get(1));
  }

  @Test
  void aFieldTheQueryDoesNotReturnStopsTheTransform() throws Exception {
    definition(new SchemaFieldDefinition("PHONE", "String"));

    List<Object[]> output = run(metaWithDefinition(), List.<Object[]>of(new Object[] {1L}), 1);

    assertTrue(output.isEmpty());
  }

  @Test
  void withoutASchemaDefinitionTheQueryColumnsAreAddedAsBefore() throws Exception {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    List<Object[]> output = run(meta, List.<Object[]>of(new Object[] {2L}), 0);

    assertEquals(1, output.size());
    assertArrayEquals(new Object[] {2L, 2L, "Bob", null}, output.get(0));
  }

  private List<ICheckResult> check(DatabaseJoinMeta meta) {
    PipelineMeta pipelineMeta = pipelineMeta(meta, "Database join");
    TransformMeta transformMeta = pipelineMeta.findTransform("Database join");
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        transformMeta,
        inputRowMeta(),
        new String[] {"Input"},
        new String[0],
        null,
        variables,
        metadataProvider);
    return remarks.stream().filter(r -> r.getText().contains(DEFINITION_NAME)).toList();
  }

  @Test
  void checkComparesTheSchemaDefinitionWithTheQueryColumns() throws Exception {
    definition(
        new SchemaFieldDefinition("ID", "String"),
        new SchemaFieldDefinition("NAME", "String"),
        new SchemaFieldDefinition("PHONE", "String"));

    List<ICheckResult> remarks = check(metaWithDefinition());

    assertEquals(3, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("PHONE"), remarks.get(0).getText());
    assertTrue(remarks.get(0).getText().contains("the query"), remarks.get(0).getText());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(1).getType());
    assertTrue(
        remarks.get(1).getText().contains("ID: String declared, Integer found"),
        remarks.get(1).getText());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(2).getType());
    assertTrue(remarks.get(2).getText().contains("EMAIL"), remarks.get(2).getText());
  }

  @Test
  void withoutASchemaDefinitionTheCheckIsUnchanged() {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    assertTrue(check(meta).isEmpty());
  }

  @Test
  void anUnsetSchemaDefinitionAddsNothingToTheXml() throws Exception {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);
    assertFalse(XmlMetadataUtil.serializeObjectToXml(meta).contains("schema_definition"));

    String xml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + XmlMetadataUtil.serializeObjectToXml(metaWithDefinition())
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    DatabaseJoinMeta copy = new DatabaseJoinMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG),
        DatabaseJoinMeta.class,
        copy,
        metadataProvider);
    assertEquals(DEFINITION_NAME, copy.getSchemaDefinition());
  }

  /**
   * A connection with a host and a database, as lineage and a data catalog name tables by them, and
   * a schema definition made from its table public.orders. Nothing connects to it.
   */
  private DatabaseMeta warehouseWithOrdersDefinition() throws Exception {
    DatabaseMeta warehouse =
        new DatabaseMeta("warehouse", "H2", "Native", "db.example.com", "sales", "9092", "", "");
    metadataProvider.getSerializer(DatabaseMeta.class).save(warehouse);
    SchemaDefinition orders =
        new SchemaDefinition(
            "orders",
            null,
            new ArrayList<>(
                List.of(
                    new SchemaFieldDefinition("ID", "Integer"),
                    new SchemaFieldDefinition("AMOUNT", "Number"))),
            null,
            null);
    orders.setConnection("warehouse");
    orders.setSchemaName("public");
    orders.setTableName("orders");
    metadataProvider.getSerializer(SchemaDefinition.class).save(orders);
    return warehouse;
  }

  private PipelineMeta pipelineWith(String transformName, ITransformMeta meta) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(new TransformMeta(transformName, meta));
    return pipelineMeta;
  }

  private List<DeclaredDataset> declared(String transformName, ITransformMeta meta) {
    PipelineMeta pipelineMeta = pipelineWith(transformName, meta);
    return PipelineDatasets.declaredBy(
        pipelineMeta, pipelineMeta.findTransform(transformName), variables);
  }

  private static void assertComparedWith(
      DatabaseMeta warehouse, String table, boolean read, List<DeclaredDataset> declared)
      throws Exception {
    assertEquals(1, declared.size(), declared.toString());
    DeclaredDataset dataset = declared.get(0);
    assertEquals(
        DatasetRef.ofTable(warehouse, new Variables(), "public", table), dataset.dataset());
    assertEquals(read, dataset.read());
    assertTrue(dataset.wholeLayout());
    assertEquals(List.of("ID", "AMOUNT"), List.of(dataset.fields().getFieldNames()));
    assertEquals(IValueMeta.TYPE_INTEGER, dataset.fields().getValueMeta(0).getType());
  }

  /**
   * The datasets a Database join with the schema definition orders declares for a query. Hop
   * doesn't parse SQL itself (the OpenLineage plugin registers the parser), so a parser that finds
   * the schema.table names after FROM and JOIN stands in for it.
   */
  private List<DeclaredDataset> declaredForQuery(String sql) {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setConnection("warehouse");
    meta.setSql(sql);
    meta.setSchemaDefinition("orders");
    LineageSqlTables.register(
        (statement, namespace) -> {
          List<RelationalTable> tables = new ArrayList<>();
          Matcher matcher = Pattern.compile("(?:FROM|JOIN)\\s+(\\w+)\\.(\\w+)").matcher(statement);
          while (matcher.find()) {
            tables.add(new RelationalTable(null, matcher.group(1), matcher.group(2)));
          }
          return new LineageSqlTables.Tables(tables, List.of());
        });
    try {
      return declared("Database join", meta);
    } finally {
      LineageSqlTables.register(null);
    }
  }

  @Test
  void theDataCatalogCheckComparesTheFieldsOfTheSchemaDefinitionWithTheTableASelectAllReads()
      throws Exception {
    DatabaseMeta warehouse = warehouseWithOrdersDefinition();

    assertComparedWith(
        warehouse, "orders", true, declaredForQuery("SELECT * FROM public.orders WHERE ID = ?"));
  }

  @Test
  void aQueryThatNamesItsColumnsOrReadsSeveralTablesIsNotCompared() throws Exception {
    warehouseWithOrdersDefinition();

    for (String sql :
        List.of(
            "SELECT ID, AMOUNT * 1.21 AS GROSS FROM public.orders WHERE ID = ?",
            "SELECT * FROM (SELECT ID AS ORDER_ID FROM public.orders) o WHERE ORDER_ID = ?",
            "SELECT * FROM public.orders o JOIN public.customers c ON c.ID = o.ID WHERE o.ID = ?")) {
      for (DeclaredDataset dataset : declaredForQuery(sql)) {
        assertNull(dataset.fields(), sql);
      }
    }
  }

  @Test
  void withoutASchemaDefinitionNothingIsDeclared() {
    DatabaseJoinMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    assertNull(meta.declaredFields(pipelineWith("Database join", meta), variables));
  }
}
