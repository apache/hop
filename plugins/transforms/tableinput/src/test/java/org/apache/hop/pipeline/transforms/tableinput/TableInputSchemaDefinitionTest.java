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

package org.apache.hop.pipeline.transforms.tableinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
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

/** Table input taking its specified fields from a schema definition. */
class TableInputSchemaDefinitionTest {

  private static final String CONNECTION_NAME = "h2";
  private static final String DEFINITION_NAME = "customers";

  private MemoryMetadataProvider metadataProvider;
  private Variables variables;
  private Database setupDb;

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
        new Database(new LoggingObject("TableInputSchemaDefinitionTest"), variables, databaseMeta);
    setupDb.connect();
    setupDb.execStatement("CREATE TABLE CUSTOMERS (ID INT, NAME VARCHAR(50))");

    metadataProvider = new MemoryMetadataProvider();
    metadataProvider.getSerializer(DatabaseMeta.class).save(databaseMeta);
    SchemaDefinition definition =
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

  private static TableInputMeta metaWithDefinition() {
    TableInputMeta meta = new TableInputMeta();
    meta.setDefault();
    meta.setConnection(CONNECTION_NAME);
    meta.setSql("SELECT ID, NAME FROM CUSTOMERS");
    meta.setSpecifyFields(true);
    meta.setSchemaDefinition(DEFINITION_NAME);
    return meta;
  }

  private List<ICheckResult> check(TableInputMeta meta) {
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Table input", meta);
    pipelineMeta.addTransform(transformMeta);
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        transformMeta,
        new RowMeta(),
        new String[0],
        new String[0],
        null,
        variables,
        metadataProvider);
    return remarks.stream().filter(r -> r.getText().contains(DEFINITION_NAME)).toList();
  }

  @Test
  void fieldsComeFromTheSchemaDefinitionWithoutAConnection() throws Exception {
    TableInputMeta meta = metaWithDefinition();
    meta.setConnection("not-in-the-project");

    IRowMeta row = new RowMeta();
    meta.getFields(row, "Table input", null, null, variables, metadataProvider);

    assertEquals(2, row.size());
    assertEquals("ID", row.getValueMeta(0).getName());
    assertEquals(IValueMeta.TYPE_INTEGER, row.getValueMeta(0).getType());
    assertEquals("Table input", row.getValueMeta(0).getOrigin());
    assertEquals("NAME", row.getValueMeta(1).getName());
  }

  @Test
  void theSchemaDefinitionReplacesTheFieldList() throws Exception {
    TableInputMeta meta = metaWithDefinition();
    TableInputField own = new TableInputField();
    own.setName("OWN");
    own.setType(IValueMeta.TYPE_STRING);
    meta.getFields().add(own);

    IRowMeta specified = meta.createSpecifiedRowMeta("Table input", variables, metadataProvider);

    assertEquals(List.of("ID", "NAME"), List.of(specified.getFieldNames()));
  }

  @Test
  void checkReportsAMatchingQuery() {
    List<ICheckResult> remarks = check(metaWithDefinition());

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_OK, remarks.get(0).getType());
  }

  @Test
  void checkReportsAChangedTable() throws Exception {
    setupDb.execStatement("ALTER TABLE CUSTOMERS DROP COLUMN NAME");
    setupDb.execStatement("ALTER TABLE CUSTOMERS ALTER COLUMN ID VARCHAR(10)");
    setupDb.execStatement("ALTER TABLE CUSTOMERS ADD COLUMN EMAIL VARCHAR(50)");
    TableInputMeta meta = metaWithDefinition();
    meta.setSql("SELECT * FROM CUSTOMERS");

    List<ICheckResult> remarks = check(meta);

    assertEquals(3, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType());
    assertTrue(remarks.get(0).getText().contains("NAME"), remarks.get(0).getText());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(1).getType());
    assertTrue(remarks.get(1).getText().contains("ID"), remarks.get(1).getText());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(2).getType());
    assertTrue(remarks.get(2).getText().contains("EMAIL"), remarks.get(2).getText());
  }

  @Test
  void checkReportsAQueryThatNamesADroppedColumnAsAnError() throws Exception {
    setupDb.execStatement("ALTER TABLE CUSTOMERS DROP COLUMN NAME");
    TableInputMeta meta = metaWithDefinition();
    meta.setSql("SELECT ID, NAME FROM CUSTOMERS");

    List<ICheckResult> remarks = check(meta);

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, remarks.get(0).getType(), remarks.toString());
    assertTrue(remarks.get(0).getText().contains("NAME"), remarks.get(0).getText());
  }

  @Test
  void checkOnlyWarnsWhenTheQueryNeedsParameterValues() throws Exception {
    setupDb.execStatement("ALTER TABLE CUSTOMERS DROP COLUMN NAME");
    TableInputMeta meta = metaWithDefinition();
    meta.setSql("SELECT ID, NAME FROM CUSTOMERS WHERE ID = ?");
    meta.setExecuteEachInputRow(true);

    List<ICheckResult> remarks = check(meta);

    assertEquals(1, remarks.size(), remarks.toString());
    assertEquals(ICheckResult.TYPE_RESULT_WARNING, remarks.get(0).getType());
  }

  @Test
  void checkReportsAMissingSchemaDefinition() {
    TableInputMeta meta = metaWithDefinition();
    meta.setSchemaDefinition("not-there");
    PipelineMeta pipelineMeta = new PipelineMeta();
    TransformMeta transformMeta = new TransformMeta("Table input", meta);
    List<ICheckResult> remarks = new ArrayList<>();
    meta.check(
        remarks,
        pipelineMeta,
        transformMeta,
        new RowMeta(),
        new String[0],
        new String[0],
        null,
        variables,
        metadataProvider);

    assertTrue(
        remarks.stream()
            .anyMatch(
                r ->
                    r.getType() == ICheckResult.TYPE_RESULT_ERROR
                        && r.getText().contains("not-there")),
        remarks.toString());
  }

  @Test
  void theSchemaDefinitionIsSavedAndATransformWithoutOneLoadsAsBefore() throws Exception {
    Path path = Paths.get(Objects.requireNonNull(getClass().getResource("/transform.xml")).toURI());
    TableInputMeta old = new TableInputMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(Files.readString(path), TransformMeta.XML_TAG),
        TableInputMeta.class,
        old,
        metadataProvider);
    assertNull(old.getSchemaDefinition());
    assertEquals(2, old.getFields().size());
    // An unset schema definition adds nothing to the XML
    String oldXml = XmlMetadataUtil.serializeObjectToXml(old);
    assertTrue(!oldXml.contains("schema_definition"), oldXml);

    String xml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + XmlMetadataUtil.serializeObjectToXml(metaWithDefinition())
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    assertTrue(xml.contains("<schema_definition>customers</schema_definition>"), xml);
    TableInputMeta copy = new TableInputMeta();
    XmlMetadataUtil.deSerializeFromXml(
        XmlHandler.loadXmlString(xml, TransformMeta.XML_TAG),
        TableInputMeta.class,
        copy,
        metadataProvider);
    assertEquals(DEFINITION_NAME, copy.getSchemaDefinition());
  }
}
