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

package org.apache.hop.staticschema.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.json.simple.JSONObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SchemaDefinitionSerializationTest {

  /** A schema definition saved before it could describe a database table. */
  private static final String FILE_DEFINITION =
      "{\"name\":\"people\",\"description\":\"A file\",\"separator\":\";\",\"enclosure\":\"\\\"\","
          + "\"fieldDefinitions\":[{\"name\":\"id\",\"hopType\":\"Integer\",\"length\":9,"
          + "\"precision\":0,\"trimType\":0}]}";

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  private static SchemaDefinition load(String json) throws Exception {
    JsonMetadataParser<SchemaDefinition> parser =
        new JsonMetadataParser<>(SchemaDefinition.class, new MemoryMetadataProvider());
    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      return parser.loadJsonObject(SchemaDefinition.class, jsonParser);
    }
  }

  private static JSONObject save(SchemaDefinition definition) throws Exception {
    return new JsonMetadataParser<>(SchemaDefinition.class, new MemoryMetadataProvider())
        .getJsonObject(definition);
  }

  @Test
  void aFileDefinitionLoadsAndSavesAsBefore() throws Exception {
    SchemaDefinition definition = load(FILE_DEFINITION);

    assertEquals("people", definition.getName());
    assertEquals(";", definition.getSeparator());
    assertEquals(1, definition.getFieldDefinitions().size());
    assertNull(definition.getConnection());
    assertNull(definition.getSchemaName());
    assertNull(definition.getTableName());

    // Saved like the other empty properties: null, which older versions read as nothing
    JSONObject saved = save(definition);
    assertNull(saved.get("connection"), saved.toJSONString());
    assertNull(saved.get("schemaName"), saved.toJSONString());
    assertNull(saved.get("tableName"), saved.toJSONString());
    assertEquals(";", saved.get("separator"));
  }

  @Test
  void aTableDefinitionKeepsItsTable() throws Exception {
    SchemaDefinition definition =
        new SchemaDefinition(
            "customers", null, List.of(new SchemaFieldDefinition("ID", "Integer")), null, null);
    definition.setConnection("${DWH}");
    definition.setSchemaName("sales");
    definition.setTableName("CUSTOMERS");

    SchemaDefinition copy = load(save(definition).toJSONString());

    assertEquals("${DWH}", copy.getConnection());
    assertEquals("sales", copy.getSchemaName());
    assertEquals("CUSTOMERS", copy.getTableName());
    assertEquals("ID", copy.getFieldDefinitions().get(0).getName());
  }
}
