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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.junit.jupiter.api.Test;

class MetadataPropertySetterTest {

  @Getter
  @Setter
  public static class Settings {
    @HopMetadataProperty private String sql;

    @HopMetadataProperty(key = "connection")
    private String connectionName;

    @HopMetadataProperty private boolean header;

    @HopMetadataProperty private int limit;

    @HopMetadataProperty private Long size;

    @HopMetadataProperty private FileSettings file;

    @HopMetadataProperty private Format format;

    @HopMetadataProperty private Mode mode;

    @HopMetadataProperty private Double ratio;

    /** Not metadata: never set. */
    private String internal;
  }

  /** Stored by code, shown by description. */
  public enum Format implements IEnumHasCodeAndDescription {
    CSV("csv", "Comma separated"),
    JSON("json", "JSON lines");

    private final String code;
    private final String description;

    Format(String code, String description) {
      this.code = code;
      this.description = description;
    }

    @Override
    public String getCode() {
      return code;
    }

    @Override
    public String getDescription() {
      return description;
    }
  }

  /** A plain enum: set by constant name. */
  public enum Mode {
    FAST,
    SAFE
  }

  @Getter
  @Setter
  public static class FileSettings {
    @HopMetadataProperty private String name;

    @HopMetadataProperty(key = "sheetname")
    private String sheet;
  }

  @Test
  void setsPropertiesByKeyFieldNameAndNestedPath() throws Exception {
    Settings settings = new Settings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("sql", "SELECT 1");
    properties.put("connection", "warehouse");
    properties.put("header", "Y");
    properties.put("limit", " 42 ");
    properties.put("size", "123456789012");
    properties.put("file.name", "${INPUT}/orders.xlsx");
    properties.put("file.SHEETNAME", "Orders");

    List<String> notSet = MetadataPropertySetter.set(settings, properties);

    assertTrue(notSet.isEmpty(), notSet.toString());
    assertEquals("SELECT 1", settings.getSql());
    assertEquals("warehouse", settings.getConnectionName());
    assertTrue(settings.isHeader());
    assertEquals(42, settings.getLimit());
    assertEquals(123456789012L, settings.getSize());
    assertNotNull(settings.getFile(), "the nested object is created when it is missing");
    assertEquals("${INPUT}/orders.xlsx", settings.getFile().getName());
    assertEquals("Orders", settings.getFile().getSheet());
  }

  @Test
  void returnsTheKeysItCouldNotSet() throws Exception {
    Settings settings = new Settings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("noSuchProperty", "x");
    properties.put("internal", "x");
    properties.put("limit", "many");
    properties.put("file.noSuchProperty", "x");
    properties.put("sql", "");

    List<String> notSet = MetadataPropertySetter.set(settings, properties);

    assertEquals(List.of("noSuchProperty", "internal", "limit", "file.noSuchProperty"), notSet);
    assertNull(settings.getInternal());
    assertEquals(0, settings.getLimit());
    assertNull(settings.getSql(), "an empty value is skipped, not set");
  }

  @Test
  void booleansAcceptYesTrueAndOneOrTheirOpposites() {
    for (String value : List.of("Y", "yes", "TRUE", "1", " y ")) {
      assertEquals(Boolean.TRUE, MetadataPropertySetter.parseBoolean(value), value);
    }
    for (String value : List.of("N", "no", "false", "0", " n ")) {
      assertEquals(Boolean.FALSE, MetadataPropertySetter.parseBoolean(value), value);
    }
    for (String value : List.of("", "maybe", "2")) {
      assertNull(MetadataPropertySetter.parseBoolean(value), value);
    }
  }

  @Test
  void aValueThatIsNotABooleanIsNotSet() throws Exception {
    Settings settings = new Settings();
    settings.setHeader(true);

    List<String> notSet = MetadataPropertySetter.set(settings, Map.of("header", "maybe"));

    assertEquals(List.of("header"), notSet);
    assertTrue(settings.isHeader(), "the property keeps its value");
  }

  @Test
  void enumsAreSetByCodeDescriptionOrName() throws Exception {
    for (String value : List.of("csv", "Comma separated", "CSV", " comma SEPARATED ")) {
      Settings settings = new Settings();
      assertTrue(MetadataPropertySetter.set(settings, Map.of("format", value)).isEmpty(), value);
      assertEquals(Format.CSV, settings.getFormat(), value);
    }
    Settings settings = new Settings();
    assertTrue(MetadataPropertySetter.set(settings, Map.of("mode", "fast")).isEmpty());
    assertEquals(Mode.FAST, settings.getMode());

    assertEquals(
        List.of("format", "mode"),
        MetadataPropertySetter.set(
            new Settings(), new TreeMap<>(Map.of("format", "xml", "mode", "slow"))));
  }

  @Test
  void doublesAreSet() throws Exception {
    Settings settings = new Settings();

    assertTrue(MetadataPropertySetter.set(settings, Map.of("ratio", " 0.75 ")).isEmpty());
    assertEquals(0.75, settings.getRatio());

    assertEquals(List.of("ratio"), MetadataPropertySetter.set(settings, Map.of("ratio", "NaN")));
    assertEquals(List.of("ratio"), MetadataPropertySetter.set(settings, Map.of("ratio", "a lot")));
    assertEquals(0.75, settings.getRatio());
  }

  @Test
  void keysWithValueAreTheKeysTheSetterTries() {
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("sql", "SELECT 1");
    properties.put("limit", "");
    properties.put("", "x");
    properties.put("header", null);

    assertEquals(List.of("sql"), MetadataPropertySetter.keysWithValue(properties));
    assertEquals(List.of(), MetadataPropertySetter.keysWithValue(null));
  }

  @Test
  void aPropertyKeyWinsOverAFieldName() {
    assertEquals(
        "connectionName",
        MetadataPropertySetter.findPropertyField(Settings.class, "connection").getName());
    assertEquals(
        "connectionName",
        MetadataPropertySetter.findPropertyField(Settings.class, "connectionName").getName());
    assertNull(MetadataPropertySetter.findPropertyField(Settings.class, "internal"));
  }

  /** More kinds of properties: wrappers, a list, types the setter leaves alone, inheritance. */
  @Getter
  @Setter
  public static class MoreSettings extends Settings {
    @HopMetadataProperty private Integer count;

    @HopMetadataProperty private Boolean enabled;

    @HopMetadataProperty private List<String> fields;

    @HopMetadataProperty private float factor;

    @HopMetadataProperty private char separator;

    @HopMetadataProperty private Date since;

    @HopMetadataProperty private Fixed fixed;
  }

  /** A nested type the setter can't create: it has no constructor without arguments. */
  @Getter
  @Setter
  public static class Fixed {
    @HopMetadataProperty private String name;

    public Fixed(String name) {
      this.name = name;
    }
  }

  @Test
  void nothingIsSetWithoutATargetOrProperties() throws Exception {
    assertEquals(List.of(), MetadataPropertySetter.set(null, Map.of("sql", "x")));
    assertEquals(List.of(), MetadataPropertySetter.set(new Settings(), null));
    assertEquals(List.of(), MetadataPropertySetter.keysWithValue(null));
    assertNull(MetadataPropertySetter.findPropertyField(null, "sql"));
    assertNull(MetadataPropertySetter.findPropertyField(Settings.class, ""));
  }

  @Test
  void aKeyIsTrimmedAndReportedAsItWasGiven() throws Exception {
    Settings settings = new Settings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put(" sql ", "SELECT 1");
    properties.put(" nope ", "x");

    assertEquals(List.of(" nope "), MetadataPropertySetter.set(settings, properties));
    assertEquals("SELECT 1", settings.getSql());
  }

  @Test
  void aDottedKeyThatDoesNotLeadToAPropertyIsNotSet() throws Exception {
    Settings settings = new Settings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("nope.name", "x");
    properties.put("internal.name", "x");

    assertEquals(
        List.of("nope.name", "internal.name"), MetadataPropertySetter.set(settings, properties));
    assertNull(settings.getInternal());
  }

  @Test
  void aNestedObjectThatIsThereIsChangedNotReplaced() throws Exception {
    Settings settings = new Settings();
    FileSettings file = new FileSettings();
    file.setSheet("Orders");
    settings.setFile(file);

    assertEquals(List.of(), MetadataPropertySetter.set(settings, Map.of("file.name", "a.xlsx")));
    assertSame(file, settings.getFile());
    assertEquals("a.xlsx", file.getName());
    assertEquals("Orders", file.getSheet());
  }

  @Test
  void aNestedObjectThatCantBeCreatedIsNotSet() throws Exception {
    MoreSettings settings = new MoreSettings();

    assertEquals(
        List.of("fixed.name"), MetadataPropertySetter.set(settings, Map.of("fixed.name", "x")));
    assertNull(settings.getFixed());
  }

  @Test
  void wrapperTypesAndInheritedPropertiesAreSet() throws Exception {
    MoreSettings settings = new MoreSettings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("count", "7");
    properties.put("enabled", "yes");
    properties.put("sql", "SELECT 2");
    properties.put("connection", "warehouse");

    assertEquals(List.of(), MetadataPropertySetter.set(settings, properties));
    assertEquals(7, settings.getCount());
    assertEquals(Boolean.TRUE, settings.getEnabled());
    assertEquals("SELECT 2", settings.getSql());
    assertEquals("warehouse", settings.getConnectionName());
  }

  @Test
  void aListAndTypesTheSetterDoesNotKnowAreNotSet() throws Exception {
    MoreSettings settings = new MoreSettings();
    Map<String, String> properties = new LinkedHashMap<>();
    // Text that is not a JSON array: the fields stay as they are
    properties.put("fields", "id, name");
    properties.put("factor", "1.5");
    properties.put("separator", ";");
    properties.put("since", "2026-01-01");

    assertEquals(
        List.of("fields", "factor", "separator", "since"),
        MetadataPropertySetter.set(settings, properties));
    assertNull(settings.getFields());
    assertEquals(0f, settings.getFactor());
    assertEquals('\u0000', settings.getSeparator());
    assertNull(settings.getSince());
  }

  @Test
  void aListThatIsThereIsLeftAloneByAValueThatIsNotAJsonArray() throws Exception {
    MoreSettings settings = new MoreSettings();
    List<String> fields = new ArrayList<>(List.of("id"));
    settings.setFields(fields);

    assertEquals(List.of("fields"), MetadataPropertySetter.set(settings, Map.of("fields", "x")));
    assertSame(fields, settings.getFields());
    assertEquals(List.of("id"), settings.getFields());
  }

  @Test
  void numbersThatDontFitTheirTypeAreNotSet() throws Exception {
    for (Map.Entry<String, String> entry :
        List.of(
            Map.entry("limit", "3000000000"),
            Map.entry("limit", "4.5"),
            Map.entry("size", "12.5"),
            Map.entry("count", "x"),
            Map.entry("ratio", "NaN"),
            Map.entry("ratio", "Infinity"),
            Map.entry("ratio", "-Infinity"))) {
      MoreSettings settings = new MoreSettings();

      assertEquals(
          List.of(entry.getKey()),
          MetadataPropertySetter.set(settings, Map.of(entry.getKey(), entry.getValue())),
          entry.toString());
      assertEquals(0, settings.getLimit());
      assertNull(settings.getSize());
      assertNull(settings.getCount());
      assertNull(settings.getRatio());
    }
  }

  @Test
  void anEnumValueThatMatchesNoConstantIsNotSet() throws Exception {
    Settings settings = new Settings();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("format", "xml");
    properties.put("mode", "slow");

    assertEquals(List.of("format", "mode"), MetadataPropertySetter.set(settings, properties));
    assertNull(settings.getFormat());
    assertNull(settings.getMode());
  }

  @Test
  void anIntegerTheFileHoldsAsACodeIsSetByItsCodeOrNumber() throws Exception {
    MetadataPropertyKeysTest.Described settings = new MetadataPropertyKeysTest.Described();

    assertEquals(List.of(), MetadataPropertySetter.set(settings, Map.of("scope", "OneLevel")));
    assertEquals(1, settings.getScope());
    assertEquals(List.of(), MetadataPropertySetter.set(settings, Map.of("scope", " 2 ")));
    assertEquals(2, settings.getScope());
    for (String unknown : List.of("everything", "7", "-1")) {
      assertEquals(
          List.of("scope"), MetadataPropertySetter.set(settings, Map.of("scope", unknown)));
      assertEquals(2, settings.getScope(), unknown);
    }
  }

  @Test
  void aPropertyTheFileLeavesOutIsNotSet() throws Exception {
    MetadataPropertyKeysTest.Described settings = new MetadataPropertyKeysTest.Described();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("cached", "x");
    properties.put("file.name", "a.csv");
    properties.put("file.sheetname", "Orders");
    properties.put("other_file.sheetname", "Orders");

    assertEquals(
        List.of("cached", "file.sheetname", "other_file.sheetname"),
        MetadataPropertySetter.set(settings, properties));
    assertNull(settings.getCached());
    assertEquals("a.csv", settings.getFile().getName());
    assertNull(settings.getFile().getSheet());
  }

  /** Takes the operations it knows and keeps what it had for any other, as Zip file does. */
  public static class Picky {
    @HopMetadataProperty private String operation = "move";

    /** The key of older files: passes its value on, as that of the number of packets of Ping. */
    @HopMetadataProperty(key = "old_operation")
    private String oldOperation;

    public String getOldOperation() {
      return oldOperation;
    }

    public void setOldOperation(String oldOperation) {
      setOperation(oldOperation);
    }

    public String getOperation() {
      return operation;
    }

    public void setOperation(String operation) {
      if (List.of("move", "delete").contains(operation)) {
        this.operation = operation;
      }
    }
  }

  @Test
  void aValueThePluginDoesNotTakeIsReported() throws Exception {
    Picky picky = new Picky();

    assertEquals(
        List.of("operation"), MetadataPropertySetter.set(picky, Map.of("operation", "copy")));
    assertEquals("move", picky.getOperation());
    assertEquals(List.of(), MetadataPropertySetter.set(picky, Map.of("operation", "move")));
    assertEquals(List.of(), MetadataPropertySetter.set(picky, Map.of("operation", "delete")));
    assertEquals("delete", picky.getOperation());
    assertEquals(List.of(), MetadataPropertySetter.set(picky, Map.of("old_operation", "move")));
    assertEquals("move", picky.getOperation());
  }
}
