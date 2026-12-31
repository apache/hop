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

package org.apache.hop.core.edit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * List properties set from a JSON array: the array is read as the XML of the property in a file,
 * and replaces the whole list.
 */
class MetadataPropertyListsTest {

  public enum Format implements IEnumHasCode {
    CSV("csv"),
    JSON("json");

    private final String code;

    Format(String code) {
      this.code = code;
    }

    @Override
    public String getCode() {
      return code;
    }
  }

  public enum Mode {
    FAST,
    SAFE
  }

  /** An item of a list, with the kinds of properties the items of transforms have. */
  @Getter
  @Setter
  public static class Column {
    @HopMetadataProperty private String name;

    @HopMetadataProperty(intCodeConverter = ValueMetaBase.ValueTypeCodeConverter.class)
    private int type;

    @HopMetadataProperty private int length = -1;

    @HopMetadataProperty private boolean trim;

    @HopMetadataProperty(defaultBoolean = true)
    private boolean nullable;

    @HopMetadataProperty(storeWithCode = true)
    private Format format;

    @HopMetadataProperty private Mode mode;

    @HopMetadataProperty(password = true)
    private String password;

    @HopMetadataProperty(groupKey = "aliases", key = "alias")
    private List<String> aliases;

    /** Not in the XML of a file. */
    @HopMetadataProperty private transient String cached;

    public Column() {}

    public Column(String name) {
      this.name = name;
    }
  }

  @Getter
  @Setter
  public static class Target {
    @HopMetadataProperty private String schema;

    @HopMetadataProperty(groupKey = "partitions", key = "partition")
    private List<String> partitions;
  }

  /** A transform with lists of objects and of values, a list in a nested object and a map. */
  @Getter
  @Setter
  public static class Table {
    @HopMetadataProperty private String table;

    @HopMetadataProperty private boolean truncate;

    @HopMetadataProperty(groupKey = "columns", key = "column")
    private List<Column> columns = new ArrayList<>();

    @HopMetadataProperty private List<String> keys;

    @HopMetadataProperty private Target target;

    @HopMetadataProperty private Map<String, String> options;

    @HopMetadataProperty(groupKey = "sorts", key = "sort")
    private List<String> sortOrder;
  }

  /** A list of maps: the XML of a file can't hold one, so nothing of this class is read. */
  @Getter
  @Setter
  public static class WithMaps {
    @HopMetadataProperty private List<String> names;

    @HopMetadataProperty(groupKey = "maps", key = "map")
    private List<Map<String, String>> maps;
  }

  /** A list that leaves a property of its items out of the XML of a file. */
  @Getter
  @Setter
  public static class WithLeftOut {
    @HopMetadataProperty(groupKey = "columns", key = "column", childKeysToIgnore = "alias")
    private List<Column> columns;
  }

  @BeforeAll
  static void beforeAll() throws Exception {
    HopClientEnvironment.init();
  }

  private static List<String> names(Table table) {
    return table.getColumns().stream().map(Column::getName).toList();
  }

  @Test
  void aListOfObjectsIsSetAsTheXmlOfAFileIsRead() throws Exception {
    Table table = new Table();

    List<String> notSet =
        MetadataPropertySetter.set(
            table,
            Map.of(
                "columns",
                """
                [{"name": "id", "type": "Integer", "length": 9, "trim": true, "nullable": false,
                  "format": "csv", "mode": "SAFE", "aliases": ["key", "pk"]},
                 {"name": "label", "length": "20"}]
                """));

    assertEquals(List.of(), notSet);
    assertEquals(List.of("id", "label"), names(table));
    Column id = table.getColumns().get(0);
    assertEquals(IValueMeta.TYPE_INTEGER, id.getType(), "a data type by its name, as in XML");
    assertEquals(9, id.getLength());
    assertTrue(id.isTrim());
    assertFalse(id.isNullable());
    assertEquals(Format.CSV, id.getFormat(), "an enum stored with its code, by its code");
    assertEquals(Mode.SAFE, id.getMode(), "another enum by its name");
    assertEquals(List.of("key", "pk"), id.getAliases());
    Column label = table.getColumns().get(1);
    assertEquals(20, label.getLength(), "a number may be a text");
    assertEquals(IValueMeta.TYPE_NONE, label.getType());
    assertFalse(label.isTrim());
    assertTrue(label.isNullable(), "a boolean left out has its default, as in XML");
    assertEquals(List.of(), label.getAliases(), "a list left out is empty, as in XML");
  }

  @Test
  void theArrayReplacesTheWholeListAndLeavesTheRestAlone() throws Exception {
    Table table = new Table();
    table.setTable("orders");
    table.setTruncate(true);
    table.getColumns().add(new Column("a"));
    table.getColumns().add(new Column("b"));

    assertEquals(
        List.of(), MetadataPropertySetter.set(table, Map.of("columns", "[{\"name\": \"c\"}]")));
    assertEquals(List.of("c"), names(table));
    assertEquals("orders", table.getTable());
    assertTrue(table.isTruncate(), "the other properties are not read again");

    assertEquals(List.of(), MetadataPropertySetter.set(table, Map.of("columns", " [ ] ")));
    assertEquals(List.of(), names(table), "an empty array empties the list");
  }

  @Test
  void aListOfValuesAndAListInANestedObjectAreSet() throws Exception {
    Table table = new Table();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("keys", "[\"id\", 7, true]");
    properties.put("target.partitions", "[\"2026\", \"2027\"]");

    assertEquals(List.of(), MetadataPropertySetter.set(table, properties));
    assertEquals(List.of("id", "7", "true"), table.getKeys());
    assertEquals(List.of("2026", "2027"), table.getTarget().getPartitions());
  }

  @Test
  void aListIsFoundByItsGroupKeyTheKeyOfItsItemsOrItsFieldName() throws Exception {
    for (String key : List.of("sorts", "sort", "sortOrder", "SORTS")) {
      Table table = new Table();
      assertEquals(List.of(), MetadataPropertySetter.set(table, Map.of(key, "[\"a\"]")), key);
      assertEquals(List.of("a"), table.getSortOrder(), key);
    }
  }

  @Test
  void textIsKeptAsItIsGiven() throws Exception {
    Table table = new Table();

    MetadataPropertySetter.set(
        table,
        Map.of(
            "columns", "[{\"name\": \"a<b & 'c'\"}, {\"name\": \"${COLUMN}\"}, {\"name\": null}]"));

    assertEquals("a<b & 'c'", table.getColumns().get(0).getName());
    assertEquals("${COLUMN}", table.getColumns().get(1).getName());
    assertNull(table.getColumns().get(2).getName(), "a null value is left out");
  }

  @Test
  void aPasswordIsTakenPlainOrEncrypted() throws Exception {
    Table table = new Table();
    String encrypted = Encr.encryptPasswordIfNotUsingVariables("secret");

    MetadataPropertySetter.set(
        table,
        Map.of("columns", "[{\"password\": \"secret\"}, {\"password\": \"" + encrypted + "\"}]"));

    assertEquals("secret", table.getColumns().get(0).getPassword());
    assertEquals("secret", table.getColumns().get(1).getPassword());
  }

  @Test
  void aValueThatDoesNotFitIsNotSetAndTheListIsLeftAlone() throws Exception {
    for (String value :
        List.of(
            "[",
            "{\"name\": \"id\"}",
            "\"id\"",
            "[{\"nme\": \"id\"}]",
            "[\"id\"]",
            "[null]",
            "[[{\"name\": \"id\"}]]",
            "[{\"aliases\": {\"a\": \"b\"}}]",
            "[{\"aliases\": [{\"a\": \"b\"}]}]",
            "[{\"name\": {\"first\": \"id\"}}]",
            "[{\"type\": \"NoSuchType\"}]",
            "[{\"format\": \"CSV\"}]",
            "[{\"mode\": \"safe\"}]",
            "[{\"cached\": \"x\"}]",
            "[{\"length\": \"long\"}]",
            "[{\"length\": 1.5}]",
            "[{\"trim\": \"maybe\"}]",
            "[{\"length\": \"\"}]")) {
      Table table = new Table();
      List<Column> columns = table.getColumns();
      columns.add(new Column("a"));

      assertEquals(
          List.of("columns"), MetadataPropertySetter.set(table, Map.of("columns", value)), value);
      assertSame(columns, table.getColumns(), value);
      assertEquals(List.of("a"), names(table), value);
    }
  }

  @Test
  void whatAListLeavesOutOfItsItemsIsNotSet() throws Exception {
    WithLeftOut target = new WithLeftOut();

    assertEquals(
        List.of("columns"),
        MetadataPropertySetter.set(
            target, Map.of("columns", "[{\"name\": \"id\", \"aliases\": [\"key\"]}]")));
    assertNull(target.getColumns());
    assertEquals(
        List.of(), MetadataPropertySetter.set(target, Map.of("columns", "[{\"name\": \"id\"}]")));
  }

  @Test
  void aListOfValuesTakesNoObjectsAndMapsAreNotSet() throws Exception {
    Table table = new Table();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("keys", "[{\"name\": \"id\"}]");
    properties.put("options", "{\"a\": \"b\"}");

    assertEquals(List.of("keys", "options"), MetadataPropertySetter.set(table, properties));
    assertNull(table.getKeys());
    assertNull(table.getOptions());

    WithMaps withMaps = new WithMaps();
    Map<String, String> lists = new LinkedHashMap<>();
    lists.put("maps", "[{\"a\": \"b\"}]");
    lists.put("names", "[\"a\"]");
    assertEquals(List.of("maps", "names"), MetadataPropertySetter.set(withMaps, lists));
    assertNull(withMaps.getMaps());
    assertNull(withMaps.getNames(), "the XML of the class can't be read");
  }
}
