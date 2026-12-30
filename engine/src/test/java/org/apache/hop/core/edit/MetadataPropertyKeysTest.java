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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.edit.MetadataPropertyKeys.Items;
import org.apache.hop.core.edit.MetadataPropertyKeys.Keys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class MetadataPropertyKeysTest {

  @BeforeAll
  static void beforeAll() throws Exception {
    // Reading the XML of a list decrypts its passwords
    HopClientEnvironment.init();
  }

  @Getter
  @Setter
  public static class Settings {
    @HopMetadataProperty private String sql;

    @HopMetadataProperty(key = "connection")
    private String connectionName;

    @HopMetadataProperty private boolean header;

    @HopMetadataProperty private int limit;

    @HopMetadataProperty private Long size;

    @HopMetadataProperty private Double ratio;

    @HopMetadataProperty private Format format;

    @HopMetadataProperty(password = true)
    private String password;

    @HopMetadataProperty private FileSettings file;

    @HopMetadataProperty private List<String> fields = new ArrayList<>();

    @HopMetadataProperty private Map<String, String> options;

    @HopMetadataProperty private float factor;

    /** Not metadata: never listed. */
    private String internal;
  }

  public enum Format implements IEnumHasCode {
    /** An empty code, as some enums have for none: not a value to give. */
    NONE(""),
    CSV("csv");

    private final String code;

    Format(String code) {
      this.code = code;
    }

    @Override
    public String getCode() {
      return code;
    }
  }

  @Getter
  @Setter
  public static class FileSettings {
    @HopMetadataProperty private String name;

    @HopMetadataProperty(key = "sheetname")
    private String sheet;

    @HopMetadataProperty private List<String> sheets;
  }

  /** Has no settable properties at all. */
  @Getter
  @Setter
  public static class OnlyLists {
    @HopMetadataProperty private List<String> values;
  }

  /** Can't be created without arguments. */
  @Getter
  @Setter
  public static class Fixed {
    @HopMetadataProperty private String value;

    public Fixed(String value) {
      this.value = value;
    }
  }

  public interface Part {}

  @Getter
  @Setter
  public static class NamedPart implements Part {
    @HopMetadataProperty private String label;
  }

  @Getter
  @Setter
  public static class Tree {
    @HopMetadataProperty private String name;

    @HopMetadataProperty private Tree child;
  }

  @Getter
  @Setter
  public static class Quirks {
    @HopMetadataProperty private OnlyLists lists;

    @HopMetadataProperty private Fixed fixed;

    @HopMetadataProperty private Fixed present = new Fixed("x");

    @HopMetadataProperty private Part part = new NamedPart();

    @HopMetadataProperty private Part missingPart;

    @HopMetadataProperty private Tree tree;

    @HopMetadataProperty(key = "a.b")
    private String dotted;

    @HopMetadataProperty(key = "twice")
    private String first;

    @HopMetadataProperty(key = "twice")
    private String second;

    /** A field name that another property has as its key: the key wins. */
    @HopMetadataProperty(key = "first")
    private String byKey;
  }

  /** Read-only: no setter. */
  public static class NoSetter {
    @Getter @HopMetadataProperty private String value;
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

    @HopMetadataProperty(storeWithCode = true)
    private Format format;

    @HopMetadataProperty private Mode mode;

    @HopMetadataProperty(password = true)
    private String password;

    @HopMetadataProperty(groupKey = "aliases", key = "alias")
    private List<String> aliases;

    @HopMetadataProperty private FileSettings file;

    @HopMetadataProperty private Map<String, String> options;

    /** Not in the XML of a file. */
    @HopMetadataProperty private transient String cached;
  }

  @Getter
  @Setter
  public static class WithColumns {
    @HopMetadataProperty(groupKey = "columns", key = "column")
    private List<Column> columns;

    @HopMetadataProperty(groupKey = "formats", key = "format", storeWithCode = true)
    private List<Format> formats;

    /** Its group key is the key of another property: it is set by the key of its items. */
    @HopMetadataProperty(groupKey = "name", key = "label")
    private List<String> labels;

    @HopMetadataProperty private String name;

    @HopMetadataProperty private List<Part> parts;
  }

  /** Gives the numbers of a scope by a code, as LDAP input does. */
  public static class ScopeConverter implements IIntCodeConverter {
    private static final List<String> CODES = List.of("object", "onelevel", "subtree");

    @Override
    public String getCode(int type) {
      return type >= 0 && type < CODES.size() ? CODES.get(type) : CODES.get(0);
    }

    @Override
    public int getType(String code) {
      return Math.max(0, CODES.indexOf(code));
    }
  }

  /** With what a plugin says about its properties, and with some the file leaves out. */
  @Getter
  @Setter
  public static class Described {
    @HopMetadataProperty(intCodeConverter = ScopeConverter.class)
    private int scope = 2;

    @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
    private String connection;

    @HopMetadataProperty(injectionKeyDescription = "How many rows to read")
    private int rows = 100;

    @GuiWidgetElement(type = GuiElementType.TEXT, label = "Label", toolTip = "What it does")
    @HopMetadataProperty
    private String tip = "x".repeat(1000);

    @HopMetadataProperty private Format format = Format.CSV;

    @HopMetadataProperty private boolean active = true;

    @HopMetadataProperty private boolean quiet;

    @HopMetadataProperty(password = true)
    private String password = "secret";

    @HopMetadataProperty(childKeysToIgnore = "sheetname")
    private FileSettings file;

    @HopMetadataProperty(serializeOnly = "name", key = "other_file")
    private FileSettings otherFile;

    @HopMetadataProperty private transient String cached;
  }

  @Test
  void aPropertyTheFileLeavesOutIsNotListed() {
    Keys keys = MetadataPropertyKeys.of(new Described());

    assertEquals(
        List.of(
            "active",
            "connection",
            "file.name",
            "file.sheets",
            "format",
            "other_file.name",
            "password",
            "quiet",
            "rows",
            "scope",
            "tip"),
        keys(keys.settable()));
    assertEquals(List.of(), keys.other());
  }

  @Test
  void aPropertyHasWhatThePluginSaysOfIt() {
    Map<String, Settable> byKey = new LinkedHashMap<>();
    MetadataPropertyKeys.of(new Described()).settable().forEach(s -> byKey.put(s.key(), s));

    Settable scope = byKey.get("scope");
    assertEquals(List.of("object", "onelevel", "subtree"), scope.values());
    assertEquals("subtree", scope.defaultValue(), "by its code, as an edit gives it");
    assertEquals(HopMetadataPropertyType.RDBMS_CONNECTION, byKey.get("connection").propertyType());
    assertEquals(HopMetadataPropertyType.NONE, scope.propertyType());
    assertEquals("How many rows to read", byKey.get("rows").description());
    assertEquals(100, byKey.get("rows").defaultValue());
    assertEquals("What it does", byKey.get("tip").description());
    assertNull(byKey.get("tip").defaultValue(), "too long to show");
    assertEquals("csv", byKey.get("format").defaultValue());
    assertEquals(true, byKey.get("active").defaultValue());
    assertNull(byKey.get("quiet").defaultValue());
    assertNull(byKey.get("connection").defaultValue());
    assertNull(byKey.get("connection").description());
    assertNull(byKey.get("password").defaultValue(), "a password is never shown");
  }

  /** Its check follows from its level, but a file of an older version has only the check. */
  @Getter
  @Setter
  public static class Derived {
    @HopMetadataProperty private String level = "DOMAIN";
    @HopMetadataProperty private boolean check;
    @HopMetadataProperty private boolean strict = true;

    public boolean isCheck() {
      return level == null ? check : "MAILBOX".equals(level);
    }
  }

  @Test
  void aBooleanThatFollowsFromAnotherPropertyIsNotSettable() {
    Derived derived = new Derived();

    Keys keys = MetadataPropertyKeys.of(derived);

    assertEquals(List.of("level", "strict"), keys(keys.settable()));
    assertEquals(true, keys.settable().get(1).defaultValue());
    assertEquals(List.of("check"), keys.other());
    assertTrue(derived.isStrict(), "the target isn't changed");
  }

  private static List<String> keys(List<Settable> settable) {
    return settable.stream().map(Settable::key).toList();
  }

  @Test
  void theKeysAreThoseOfTheSetterWithTheirTypes() {
    Keys keys = MetadataPropertyKeys.of(new Settings());

    assertEquals(
        List.of(
            "connection",
            "fields",
            "file.name",
            "file.sheetname",
            "file.sheets",
            "format",
            "header",
            "limit",
            "password",
            "ratio",
            "size",
            "sql"),
        keys(keys.settable()));
    assertEquals(List.of("factor", "options"), keys.other());
    Settable connection = keys.settable().get(0);
    assertEquals(String.class, connection.type());
    assertFalse(connection.password());
    assertNull(connection.values());
    assertNull(connection.items());
    Settable fields = keys.settable().get(1);
    assertEquals(List.class, fields.type());
    assertEquals(new Items(String.class, null, null), fields.items());
    Settable format = keys.settable().get(5);
    assertEquals(Format.class, format.type());
    assertEquals(List.of("csv"), format.values(), "the setter takes the code");
    assertEquals(boolean.class, keys.settable().get(6).type());
    assertTrue(keys.settable().get(8).password());
  }

  @Test
  void aListIsListedWithTheKeysOfItsItemsAsTheXmlOfAFileTakesThem() {
    Keys keys = MetadataPropertyKeys.of(new WithColumns());

    assertEquals(List.of("columns", "formats", "label", "name"), keys(keys.settable()));
    assertEquals(List.of("parts"), keys.other(), "an interface can't be created");

    Items columns = keys.settable().get(0).items();
    assertEquals(Column.class, columns.type());
    assertEquals(
        List.of("aliases", "file", "format", "mode", "name", "password", "type"),
        keys(columns.keys().settable()));
    assertEquals(List.of("options"), columns.keys().other());
    Map<String, Settable> byKey = new LinkedHashMap<>();
    columns.keys().settable().forEach(settable -> byKey.put(settable.key(), settable));
    assertEquals(new Items(String.class, null, null), byKey.get("aliases").items());
    assertEquals(
        List.of("name", "sheetname", "sheets"),
        keys(byKey.get("file").keys().settable()),
        "an object in an item is given as one");
    assertEquals(List.of("csv"), byKey.get("format").values(), "stored with its code");
    assertEquals(List.of("FAST", "SAFE"), byKey.get("mode").values(), "stored with its name");
    assertTrue(byKey.get("password").password());
    assertEquals(int.class, byKey.get("type").type());
    List<String> types = byKey.get("type").values();
    assertTrue(
        types.containsAll(List.of("None", "Number", "String", "Integer")),
        "a data type is a code: " + types);

    Items formats = keys.settable().get(1).items();
    assertEquals(new Items(Format.class, List.of("csv"), null), formats);
  }

  @Test
  void theTargetIsNotChanged() {
    Settings settings = new Settings();

    MetadataPropertyKeys.of(settings);

    assertNull(settings.getFile(), "a nested object is looked into, not set");
  }

  @Test
  void nestedObjectsAreFollowedAsTheSetterFollowsThem() {
    Keys keys = MetadataPropertyKeys.of(new Quirks());

    // "twice" once: the setter sets the first property with that key. A tree isn't followed into
    // its children. "a.b" can't be set: the setter splits a key on its dots
    assertEquals(
        List.of("first", "lists.values", "part.label", "present.value", "tree.name", "twice"),
        keys(keys.settable()));
    assertEquals(List.of("fixed", "missingPart", "tree.child"), keys.other());
  }

  @Test
  void aPropertyWithoutASetterIsNotSettable() {
    assertEquals(List.of("value"), MetadataPropertyKeys.of(new NoSetter()).other());
  }

  @Test
  void nothingIsListedForNothing() {
    Keys keys = MetadataPropertyKeys.of(null);
    assertTrue(keys.settable().isEmpty());
    assertTrue(keys.other().isEmpty());
  }

  @Test
  void everyKeyListedIsSetAndNoOtherKeyIs() throws Exception {
    for (Object target :
        List.of(
            new Settings(),
            new Quirks(),
            new NoSetter(),
            new WithColumns(),
            new Described(),
            new Derived())) {
      Keys keys = MetadataPropertyKeys.of(target);
      Map<String, String> values = new LinkedHashMap<>();
      for (Settable settable : keys.settable()) {
        values.put(settable.key(), sample(settable));
      }
      assertEquals(List.of(), MetadataPropertySetter.set(target, values), target.toString());

      for (String key : keys.other()) {
        boolean set;
        try {
          set = MetadataPropertySetter.set(target, Map.of(key, "1")).isEmpty();
        } catch (HopException e) {
          set = false;
        }
        assertFalse(set, key + " is listed as not settable but is set");
      }
    }
  }

  /** A value the setter takes for a key: for a list, a JSON array with one item. */
  static String sample(Settable settable) throws Exception {
    if (settable.items() == null) {
      return settable.values() == null ? sample(settable.type()) : settable.values().get(0);
    }
    return new ObjectMapper().writeValueAsString(List.of(item(settable.items())));
  }

  /** An item of a list: a value, or an object with a value for each key. */
  private static Object item(Items items) throws Exception {
    if (items.keys() == null) {
      return items.values() == null ? sample(items.type()) : items.values().get(0);
    }
    return object(items.keys());
  }

  private static Map<String, Object> object(Keys keys) throws Exception {
    Map<String, Object> item = new LinkedHashMap<>();
    for (Settable settable : keys.settable()) {
      if (settable.items() != null) {
        item.put(settable.key(), List.of(item(settable.items())));
      } else if (settable.keys() != null) {
        item.put(settable.key(), object(settable.keys()));
      } else {
        item.put(
            settable.key(),
            settable.values() == null ? sample(settable.type()) : settable.values().get(0));
      }
    }
    return item;
  }

  /** A value the setter takes for a type. */
  static String sample(Class<?> type) {
    if (type.isEnum()) {
      Object constant = type.getEnumConstants()[0];
      return constant instanceof IEnumHasCode code ? code.getCode() : ((Enum<?>) constant).name();
    }
    if (boolean.class.equals(type) || Boolean.class.equals(type)) {
      return "Y";
    }
    if (String.class.equals(type)) {
      return "text";
    }
    return "1";
  }
}
