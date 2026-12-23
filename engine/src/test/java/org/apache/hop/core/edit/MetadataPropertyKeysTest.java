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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.edit.MetadataPropertyKeys.Keys;
import org.apache.hop.core.edit.MetadataPropertyKeys.Settable;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.junit.jupiter.api.Test;

class MetadataPropertyKeysTest {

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

  private static List<String> keys(List<Settable> settable) {
    return settable.stream().map(Settable::key).toList();
  }

  @Test
  void theKeysAreThoseOfTheSetterWithTheirTypes() {
    Keys keys = MetadataPropertyKeys.of(new Settings());

    assertEquals(
        List.of(
            "connection",
            "file.name",
            "file.sheetname",
            "format",
            "header",
            "limit",
            "password",
            "ratio",
            "size",
            "sql"),
        keys(keys.settable()));
    assertEquals(List.of("factor", "fields", "file.sheets", "options"), keys.other());
    Settable connection = keys.settable().get(0);
    assertEquals(String.class, connection.type());
    assertFalse(connection.password());
    assertEquals(Format.class, keys.settable().get(3).type());
    assertEquals(boolean.class, keys.settable().get(4).type());
    assertTrue(keys.settable().get(6).password());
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
        List.of("first", "part.label", "present.value", "tree.name", "twice"),
        keys(keys.settable()));
    assertEquals(List.of("fixed", "lists.values", "missingPart", "tree.child"), keys.other());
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
    for (Object target : List.of(new Settings(), new Quirks(), new NoSetter())) {
      Keys keys = MetadataPropertyKeys.of(target);
      Map<String, String> values = new LinkedHashMap<>();
      for (Settable settable : keys.settable()) {
        values.put(settable.key(), sample(settable.type()));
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
