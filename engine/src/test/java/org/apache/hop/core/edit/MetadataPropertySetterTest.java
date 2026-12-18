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
import static org.junit.jupiter.api.Assertions.assertTrue;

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
}
