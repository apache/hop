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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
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
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.datacatalog.DatasetRef;
import org.apache.hop.datacatalog.PipelineDatasets;
import org.apache.hop.datacatalog.PipelineDatasets.DeclaredDataset;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.staticschema.metadata.SchemaDefinition;
import org.apache.hop.staticschema.metadata.SchemaFieldDefinition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Insert/Update with a schema definition of its target table. */
class InsertUpdateSchemaDefinitionTest {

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
            new LoggingObject("InsertUpdateSchemaDefinitionTest"), variables, databaseMeta);
    setupDb.connect();
    setupDb.execStatement("CREATE TABLE CUSTOMERS (ID INT, NAME VARCHAR(50))");

    metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta);
    definition =
        new SchemaDefinition(
            DEFINITION_NAME,
            null,
            new ArrayList<>(
                List.of(
                    new SchemaFieldDefinition("ID", "Integer"),
                    new SchemaFieldDefinition("NAME", "String"))),
            null,
            null);
    definition.setConnection(CONNECTION_NAME);
    definition.setTableName("CUSTOMERS");
    metadataProvider.getSerializer(SchemaDefinition.class).save(definition);
  }

  @AfterEach
  void tearDown() throws Exception {
    setupDb.execStatement("DROP ALL OBJECTS");
    setupDb.disconnect();
  }

  private static InsertUpdateMeta metaWithDefinition() {
    InsertUpdateMeta meta = new InsertUpdateMeta();
    meta.setDefault();
    meta.setConnection(CONNECTION_NAME);
    meta.getInsertUpdateLookupField().setTableName("CUSTOMERS");
    meta.getInsertUpdateLookupField()
        .getLookupKeys()
        .add(new InsertUpdateKeyField("ID", "ID", "=", null));
    meta.getInsertUpdateLookupField().getValueFields().add(new InsertUpdateValue("NAME", "NAME"));
    meta.setSchemaDefinition(DEFINITION_NAME);
    return meta;
  }

  private List<ICheckResult> check(InsertUpdateMeta meta) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Insert / update", meta);
    pipelineMeta.addTransform(transformMeta);
    IRowMeta prev = new RowMeta();
    prev.addValueMeta(new ValueMetaInteger("ID"));
    prev.addValueMeta(new ValueMetaString("NAME"));
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        transformMeta,
        prev,
        new String[] {"Input"},
        new String[0],
        null,
        variables,
        metadataProvider);
    return remarks.stream().filter(r -> r.getText().contains(DEFINITION_NAME)).toList();
  }

  @Test
  void theTableFieldsComeFromTheSchemaDefinitionWithoutAConnection() throws Exception {
    InsertUpdateMeta meta = metaWithDefinition();
    meta.setConnection("not-in-the-project");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(new TransformMeta("Insert / update", meta));

    IRowMeta required = meta.getRequiredFields(variables);

    assertEquals(List.of("ID", "NAME"), List.of(required.getFieldNames()));
  }

  @Test
  void checkReportsAMatchingTable() {
    List<ICheckResult> remarks = check(metaWithDefinition());

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_OK, remarks.get(0).getType());
  }

  @Test
  void checkReportsAChangedTable() throws Exception {
    setupDb.execStatement("ALTER TABLE CUSTOMERS ALTER COLUMN ID VARCHAR(10)");
    setupDb.execStatement("ALTER TABLE CUSTOMERS ADD COLUMN EMAIL VARCHAR(50)");

    List<ICheckResult> remarks = check(metaWithDefinition());

    assertEquals(2, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(
        remarks.get(0).getText().contains("ID: Integer declared, String found"),
        remarks.get(0).getText());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(1).getType());
    assertTrue(remarks.get(1).getText().contains("EMAIL"), remarks.get(1).getText());
  }

  @Test
  void anEmptySchemaDefinitionIsAnError() throws Exception {
    definition.getFieldDefinitions().clear();
    metadataProvider.getSerializer(SchemaDefinition.class).save(definition);

    List<ICheckResult> remarks = check(metaWithDefinition());

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("has no fields"), remarks.get(0).getText());
  }

  @Test
  void withoutASchemaDefinitionTheCheckIsUnchanged() {
    InsertUpdateMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    assertTrue(check(meta).isEmpty());
  }

  @Test
  void anUnsetSchemaDefinitionAddsNothingToTheXml() throws Exception {
    InsertUpdateMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);
    assertFalse(XmlMetadataUtil.serializeObjectToXml(meta).contains("schema_definition"));

    String xml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + XmlMetadataUtil.serializeObjectToXml(metaWithDefinition())
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    InsertUpdateMeta copy = new InsertUpdateMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG),
        InsertUpdateMeta.class,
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

  @Test
  void theDataCatalogCheckComparesTheFieldsOfTheSchemaDefinitionWithTheTargetTable()
      throws Exception {
    DatabaseMeta warehouse = warehouseWithOrdersDefinition();
    // The schema definition was made from orders; the transform writes orders_staging
    InsertUpdateMeta meta = metaWithDefinition();
    meta.setConnection("warehouse");
    meta.getInsertUpdateLookupField().setSchemaName("public");
    meta.getInsertUpdateLookupField().setTableName("orders_staging");
    meta.setSchemaDefinition("orders");

    assertComparedWith(warehouse, "orders_staging", false, declared("Insert / update", meta));
  }

  @Test
  void withoutASchemaDefinitionNothingIsDeclared() {
    InsertUpdateMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    assertNull(meta.declaredFields(pipelineWith("Insert / update", meta), variables));
  }
}
