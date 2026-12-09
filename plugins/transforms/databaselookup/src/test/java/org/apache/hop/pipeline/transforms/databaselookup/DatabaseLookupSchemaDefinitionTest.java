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

package org.apache.hop.pipeline.transforms.databaselookup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.databases.h2.H2DatabaseMeta;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.staticschema.metadata.SchemaDefinition;
import org.apache.hop.staticschema.metadata.SchemaFieldDefinition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Database lookup with a schema definition of its lookup table. */
class DatabaseLookupSchemaDefinitionTest {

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
            new LoggingObject("DatabaseLookupSchemaDefinitionTest"), variables, databaseMeta);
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

  private static DatabaseLookupMeta metaWithDefinition() {
    DatabaseLookupMeta meta = new DatabaseLookupMeta();
    meta.setConnection(CONNECTION_NAME);
    meta.getLookup().setTableName("CUSTOMERS");
    meta.getLookup().getKeyFields().add(new KeyField("CUSTOMER_ID", null, "=", "ID"));
    ReturnValue name = new ReturnValue();
    name.setTableField("NAME");
    name.setNewName("CUSTOMER_NAME");
    meta.getLookup().getReturnValues().add(name);
    meta.setSchemaDefinition(DEFINITION_NAME);
    return meta;
  }

  private List<ICheckResult> check(DatabaseLookupMeta meta) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Database lookup", meta);
    pipelineMeta.addTransform(transformMeta);
    IRowMeta prev = new RowMeta();
    prev.addValueMeta(new ValueMetaInteger("CUSTOMER_ID"));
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
  void theReturnedFieldsGetTheirTypeFromTheSchemaDefinitionWithoutAConnection() throws Exception {
    DatabaseLookupMeta meta = metaWithDefinition();
    meta.setConnection("not-in-the-project");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setMetadataProvider(metadataProvider);
    pipelineMeta.addTransform(new TransformMeta("Database lookup", meta));

    IRowMeta row = new RowMeta();
    row.addValueMeta(new ValueMetaInteger("CUSTOMER_ID"));
    meta.getFields(row, "Database lookup", null, null, variables, metadataProvider);

    assertEquals(List.of("CUSTOMER_ID", "CUSTOMER_NAME"), List.of(row.getFieldNames()));
    assertEquals(IValueMeta.TYPE_STRING, row.getValueMeta(1).getType());
    assertEquals(List.of("ID", "NAME"), List.of(meta.getTableFields(variables).getFieldNames()));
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
  void withoutASchemaDefinitionTheCheckIsUnchanged() {
    DatabaseLookupMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);

    assertTrue(check(meta).isEmpty());
  }

  @Test
  void anUnsetSchemaDefinitionAddsNothingToTheXml() throws Exception {
    DatabaseLookupMeta meta = metaWithDefinition();
    meta.setSchemaDefinition(null);
    assertFalse(XmlMetadataUtil.serializeObjectToXml(meta).contains("schema_definition"));

    String xml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + XmlMetadataUtil.serializeObjectToXml(metaWithDefinition())
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    DatabaseLookupMeta copy = new DatabaseLookupMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG),
        DatabaseLookupMeta.class,
        copy,
        metadataProvider);
    assertEquals(DEFINITION_NAME, copy.getSchemaDefinition());
  }
}
