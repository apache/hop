/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.yamlinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.FileWriter;
import java.nio.file.Path;
import java.util.Date;
import java.util.List;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** Unit test for {@link YamlReader} */
@ExtendWith(RestoreHopEnvironmentExtension.class)
class YamlReaderTests {
  private YamlReader reader;

  @BeforeEach
  void setUp() {
    reader = new YamlReader();
  }

  @BeforeAll
  static void init() {
    try {
      HopEnvironment.init();
    } catch (HopException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void testLoadString_MapStructure() {
    String yaml =
        """
				name: John
				age: 30
				active: true
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    assertEquals(3, rowMeta.size());

    Object[] row = reader.getRow(rowMeta);

    assertNotNull(row);
    assertEquals("John", row[0]);
    // Integer -> Long
    assertEquals(30L, row[1]);
    assertEquals(true, row[2]);
  }

  @Test
  void testLoadString_ListOfMap() {
    String yaml =
        """
				- name: Alice
				  age: 25
				  createTime: 2026-03-04 12:03:01
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    Object[] row = reader.getRow(rowMeta);

    assertNotNull(row);
    assertEquals("Alice", row[0]);
    assertEquals(25L, row[1]);
    assertInstanceOf(Date.class, row[2]);
  }

  @Test
  void aQuotedDateBecomesTheDateItsFieldDeclares() {
    String yaml =
        """
				order_id: 1
				order_date: '2020-02-28'
				shipped: 'Y'
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("order_id"));
    ValueMetaDate date = new ValueMetaDate("order_date");
    date.setConversionMask("yyyy-MM-dd");
    rowMeta.addValueMeta(date);
    rowMeta.addValueMeta(new ValueMetaBoolean("shipped"));
    Object[] row = reader.getRow(rowMeta);

    assertEquals(1L, row[0]);
    assertInstanceOf(Date.class, row[1]);
    assertEquals(true, row[2]);
  }

  @Test
  void testLoadString_ListMultipleValues() {
    String yaml =
        """
				- 1
				- 2
				- 3
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    // DEFAULT_LIST_VALUE_NAME
    assertEquals(1, rowMeta.size());

    Object[] row1 = reader.getRow(rowMeta);
    Object[] row2 = reader.getRow(rowMeta);
    Object[] row3 = reader.getRow(rowMeta);

    assertEquals(1L, row1[0]);
    assertEquals(2L, row2[0]);
    assertEquals(3L, row3[0]);
  }

  @Test
  void testMultipleDocuments() {
    String yaml =
        """
				---
				name: A
				---
				name: B
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    Object[] row1 = reader.getRow(rowMeta);
    Object[] row2 = reader.getRow(rowMeta);

    assertEquals("A", row1[0]);
    assertEquals("B", row2[0]);
  }

  @Test
  void testTypeConversion_Number() {
    String yaml =
        """
				value: 12.5
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    Object[] row = reader.getRow(rowMeta);

    assertInstanceOf(Double.class, row[0]);
    assertEquals(12.5, (Double) row[0]);
  }

  @Test
  void testNestedMapToString() throws HopPluginException {
    String yaml =
        """
				person:
				  name: Tom
				  age: 20
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = new RowMeta();
    reader.setFieldPaths(new String[] {"person"});
    rowMeta.addValueMeta(ValueMetaFactory.createValueMeta("person", IValueMeta.TYPE_STRING));

    Object[] row = reader.getRow(rowMeta);

    assertNotNull(row[0]);
    assertTrue(row[0].toString().contains("name"));
    assertTrue(row[0].toString().contains("age"));
  }

  @Test
  void testJsonPath_nestedObjectFields() throws Exception {
    String yaml =
        """
				table:
				  name: t_user
				  startId: 1000
				""";

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"table_name", "start_id"},
            new String[] {"$.table.name", "$.table.startId"},
            new int[] {IValueMeta.TYPE_STRING, IValueMeta.TYPE_INTEGER});

    Object[] row = reader.getRow(rowMeta);

    assertEquals("t_user", row[0]);
    assertEquals(1000L, row[1]);
  }

  @Test
  void testJsonPath_legacyFlatKeyBackwardCompatible() throws Exception {
    String yaml =
        """
				key1: alpha
				key2: 42
				""";

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"field1", "field2"},
            new String[] {"key1", "key2"},
            new int[] {IValueMeta.TYPE_STRING, IValueMeta.TYPE_INTEGER});

    Object[] row = reader.getRow(rowMeta);

    assertEquals("alpha", row[0]);
    assertEquals(42L, row[1]);
  }

  @Test
  void testJsonPath_arrayIndex() throws Exception {
    String yaml =
        """
				tables:
				  - name: t_user
				  - name: t_order
				""";

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"first_table", "second_table"},
            new String[] {"$.tables[0].name", "$.tables[1].name"},
            new int[] {IValueMeta.TYPE_STRING, IValueMeta.TYPE_STRING});

    Object[] row = reader.getRow(rowMeta);

    assertEquals("t_user", row[0]);
    assertEquals("t_order", row[1]);
  }

  @Test
  void testJsonPath_wildcardProducesMultipleRows() throws Exception {
    String yaml =
        """
				tables:
				  - name: t_user
				  - name: t_order
				""";

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"name"},
            new String[] {"$.tables[*].name"},
            new int[] {IValueMeta.TYPE_STRING});

    Object[] row1 = reader.getRow(rowMeta);
    Object[] row2 = reader.getRow(rowMeta);

    assertEquals("t_user", row1[0]);
    assertEquals("t_order", row2[0]);
  }

  @Test
  void testListOfMaps_readsEveryElement() throws Exception {
    String yaml =
        """
        - id: 1
          name: Anna
        - id: 2
          name: Ben
        - id: 3
          name: Chris
        """;

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"id", "name"},
            new String[] {"$.id", "$.name"},
            new int[] {IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_STRING});

    Object[] row1 = reader.getRow(rowMeta);
    Object[] row2 = reader.getRow(rowMeta);
    Object[] row3 = reader.getRow(rowMeta);
    Object[] done = reader.getRow(rowMeta);

    assertEquals(1L, row1[0]);
    assertEquals("Anna", row1[1]);
    assertEquals(2L, row2[0]);
    assertEquals("Ben", row2[1]);
    assertEquals(3L, row3[0]);
    assertEquals("Chris", row3[1]);
    assertEquals(0, done.length);
  }

  @Test
  void testListOfMaps_readsEveryDocument() throws Exception {
    String yaml =
        """
        - id: 1
          name: Anna
        - id: 2
          name: Ben
        ---
        - id: 3
          name: Chris
        - id: 4
          name: Dana
        """;

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"id", "name"},
            new String[] {"$.id", "$.name"},
            new int[] {IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_STRING});

    Object[] row1 = reader.getRow(rowMeta);
    Object[] row2 = reader.getRow(rowMeta);
    Object[] row3 = reader.getRow(rowMeta);
    Object[] row4 = reader.getRow(rowMeta);
    Object[] done = reader.getRow(rowMeta);

    assertEquals(1L, row1[0]);
    assertEquals("Anna", row1[1]);
    assertEquals(2L, row2[0]);
    assertEquals("Ben", row2[1]);
    assertEquals(3L, row3[0]);
    assertEquals("Chris", row3[1]);
    assertEquals(4L, row4[0]);
    assertEquals("Dana", row4[1]);
    assertEquals(0, done.length);
  }

  @Test
  void testListOfMaps_wildcardPathReadsEveryElement() throws Exception {
    String yaml =
        """
        - id: 1
          name: Anna
        - id: 2
          name: Ben
        """;

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"id", "name"},
            new String[] {"$[*].id", "$[*].name"},
            new int[] {IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_STRING});

    assertEquals("Anna", reader.getRow(rowMeta)[1]);
    assertEquals("Ben", reader.getRow(rowMeta)[1]);
    assertEquals(0, reader.getRow(rowMeta).length);
  }

  @Test
  void testMissingPath_returnsNullInsteadOfFailing() throws Exception {
    String yaml =
        """
        id: 1
        name: Anna
        """;

    reader.loadString(yaml);

    RowMeta rowMeta =
        buildRowMeta(
            new String[] {"id", "missing"},
            new String[] {"$.id", "$.nope"},
            new int[] {IValueMeta.TYPE_INTEGER, IValueMeta.TYPE_STRING});

    Object[] row = reader.getRow(rowMeta);

    assertEquals(1L, row[0]);
    assertNull(row[1]);
    assertEquals(0, reader.getRow(rowMeta).length);
  }

  @Test
  void testGetFieldsAndGetRow_listOfMap() {
    String yaml =
        """
				- name: Alice
				  age: 25
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    assertEquals(List.of("$[*].name", "$[*].age"), reader.getDiscoveredPaths());

    Object[] row = reader.getRow(rowMeta);

    assertEquals("Alice", row[0]);
    assertEquals(25L, row[1]);
  }

  @Test
  void testGetDiscoveredPaths_nestedStructure() {
    String yaml =
        """
				table:
				  name: t_user
				  startId: 1000
				""";

    reader.loadString(yaml);

    assertEquals(List.of("$.table.name", "$.table.startId"), reader.getDiscoveredPaths());
  }

  @Test
  void testGetDiscoveredPaths_keysNeedingBrackets() {
    String yaml =
        """
				my field: Alice
				server:
				  host.name: db1
				""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    assertEquals(List.of("$['my field']", "$.server['host.name']"), reader.getDiscoveredPaths());

    Object[] row = reader.getRow(rowMeta);

    assertEquals("Alice", row[0]);
    assertEquals("db1", row[1]);
  }

  @Test
  void testFieldNameFromPath() {
    assertEquals("name", YamlReader.fieldNameFromPath("$.table.name"));
    assertEquals("name", YamlReader.fieldNameFromPath("$.tables[0].name"));
    assertEquals("name", YamlReader.fieldNameFromPath("$.tables[*].name"));
    assertEquals("name", YamlReader.fieldNameFromPath("$[*].name"));
    assertEquals("Value", YamlReader.fieldNameFromPath("$[*]"));
    assertEquals("my field", YamlReader.fieldNameFromPath("$['my field'].value"));
  }

  private RowMeta buildRowMeta(String[] names, String[] paths, int[] types) throws Exception {
    reader.setFieldPaths(paths);
    RowMeta rowMeta = new RowMeta();
    for (int i = 0; i < names.length; i++) {
      rowMeta.addValueMeta(ValueMetaFactory.createValueMeta(names[i], types[i]));
    }
    return rowMeta;
  }

  @Test
  void testEmptyYaml() {
    reader.loadString("");

    RowMeta rowMeta = reader.getFields();
    Object[] row = reader.getRow(rowMeta);

    assertEquals(0, row.length);
  }

  @Test
  void testGetFields_TypeInference() {
    String yaml =
        """
						- intField: 1
						  longField: 2
						  doubleField: 1.5
						  boolField: true
						  bigIntField: 99999999999999999999
						  bigDecField: 9999999999999999999999999.55
						  byteField: 1
						  dateField: 2026-03-04T12:03:01
						""";

    reader.loadString(yaml);

    RowMeta rowMeta = reader.getFields();
    assertEquals(IValueMeta.TYPE_INTEGER, rowMeta.getValueMeta(0).getType());
    assertEquals(IValueMeta.TYPE_INTEGER, rowMeta.getValueMeta(1).getType());
    assertEquals(IValueMeta.TYPE_NUMBER, rowMeta.getValueMeta(2).getType());
    assertEquals(IValueMeta.TYPE_BOOLEAN, rowMeta.getValueMeta(3).getType());
    assertEquals(IValueMeta.TYPE_BIGNUMBER, rowMeta.getValueMeta(4).getType());
    assertEquals(IValueMeta.TYPE_NUMBER, rowMeta.getValueMeta(5).getType());
    assertEquals(IValueMeta.TYPE_INTEGER, rowMeta.getValueMeta(6).getType());
    assertEquals(IValueMeta.TYPE_DATE, rowMeta.getValueMeta(7).getType());
  }

  @Test
  void testLoadFile_singleDocument_map(@TempDir Path tempDir) throws Exception {
    Path tempFile = tempDir.resolve("test.yaml");
    try (FileWriter writer = new FileWriter(tempFile.toFile())) {
      writer.write(
          """
					name: Alice
					age: 30
					""");
    }

    FileObject fileObject = HopVfs.getFileObject(tempFile.toString());
    reader.loadFile(fileObject);

    assertNotNull(reader.getYaml());
    assertTrue(reader.isMapUsed());

    RowMeta rowMeta = reader.getFields();
    assertEquals(2, rowMeta.size());
    assertTrue(reader.getBytesReadFromFile() > 0);
  }

  /** Without fields a list of scalar values has no column to go in: it gives no rows. */
  @Test
  void aListOfScalarsWithoutFieldsGivesNoRows() {
    reader.loadString(
        """
        - one
        - two
        """);

    Object[] row = reader.getRow(new RowMeta());

    assertNotNull(row);
    assertEquals(0, row.length);
  }
}
