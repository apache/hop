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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.apache.hop.metadata.util.ReflectionUtil;

/**
 * Sets single properties of a transform or action by their {@link HopMetadataProperty} key.
 *
 * <p>A key is the property's {@code key}, or its field name when it has none, matched ignoring
 * case. Dotted keys such as {@code file.name} reach into nested objects, which are created when
 * they are still null. These types are set:
 *
 * <ul>
 *   <li>text;
 *   <li>booleans: {@code Y}, {@code yes}, {@code true} or {@code 1}, and {@code N}, {@code no},
 *       {@code false} or {@code 0};
 *   <li>integers, longs and doubles; an integer the file holds as a code, such as the search scope
 *       of LDAP input, by that code or by its number;
 *   <li>enums: by code, then by description for an {@link IEnumHasCodeAndDescription}, then by
 *       constant name;
 *   <li>lists, from a JSON array that replaces the whole list. An item is a JSON object with the
 *       keys of the item's properties, or a value for a list of values, written as in the XML of a
 *       pipeline or workflow file: see {@link MetadataPropertyLists}.
 * </ul>
 *
 * <p>Other types, such as maps, values that do not convert or that the plugin doesn't take, and
 * properties the file doesn't hold are not set: {@link #set} returns their keys.
 */
public final class MetadataPropertySetter {

  private MetadataPropertySetter() {}

  /**
   * Set the properties on the target.
   *
   * @param target the transform or action metadata
   * @param properties property keys and their values; empty keys or values are skipped
   * @return the keys that were not set: no property has that key, or the value does not convert to
   *     the property's type
   * @throws HopException when a property cannot be read or written
   */
  public static List<String> set(Object target, Map<String, String> properties)
      throws HopException {
    return set(target, properties, null);
  }

  /**
   * Set the properties on the target.
   *
   * @param target the transform or action metadata
   * @param properties property keys and their values; empty keys or values are skipped
   * @param provider resolves the metadata the items of a list refer to by name; may be null
   * @return the keys that were not set: no property has that key, or the value does not convert to
   *     the property's type
   * @throws HopException when a property cannot be read or written
   */
  public static List<String> set(
      Object target, Map<String, String> properties, IHopMetadataProvider provider)
      throws HopException {
    List<String> notSet = new ArrayList<>();
    if (target == null || properties == null) {
      return notSet;
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      if (Utils.isEmpty(entry.getKey()) || Utils.isEmpty(entry.getValue())) {
        continue;
      }
      if (!setPath(target, entry.getKey().trim(), entry.getValue(), provider)) {
        notSet.add(entry.getKey());
      }
    }
    return notSet;
  }

  /** The keys of the properties that have a value: the ones {@link #set} tries to set. */
  public static List<String> keysWithValue(Map<String, String> properties) {
    List<String> keys = new ArrayList<>();
    if (properties == null) {
      return keys;
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      if (!Utils.isEmpty(entry.getKey()) && !Utils.isEmpty(entry.getValue())) {
        keys.add(entry.getKey());
      }
    }
    return keys;
  }

  /** Set one property, given by a dotted key. Returns false when it could not be set. */
  static boolean setPath(Object target, String path, String value, IHopMetadataProvider provider)
      throws HopException {
    if (target == null || Utils.isEmpty(path) || Utils.isEmpty(value)) {
      return false;
    }
    String[] parts = path.split("\\.");
    Object current = target;
    HopMetadataProperty holder = null;
    for (int i = 0; i < parts.length - 1; i++) {
      Field field = findPropertyField(current.getClass(), parts[i]);
      if (field == null || !isStored(field, holder)) {
        return false;
      }
      holder = field.getAnnotation(HopMetadataProperty.class);
      Object nested =
          ReflectionUtil.getFieldValue(current, field.getName(), isBooleanType(field.getType()));
      if (nested == null) {
        try {
          nested = field.getType().getDeclaredConstructor().newInstance();
        } catch (Exception e) {
          return false;
        }
        ReflectionUtil.setFieldValue(current, field.getName(), field.getType(), nested);
      }
      current = nested;
    }
    Field leaf = findPropertyField(current.getClass(), parts[parts.length - 1]);
    if (leaf == null || !isStored(leaf, holder)) {
      return false;
    }
    if (List.class.equals(leaf.getType())) {
      List<?> list;
      try {
        list = MetadataPropertyLists.value(current, leaf, value, provider);
      } catch (HopException e) {
        return false;
      }
      ReflectionUtil.setFieldValue(current, leaf.getName(), leaf.getType(), list);
      return true;
    }
    HopMetadataProperty property = leaf.getAnnotation(HopMetadataProperty.class);
    Object converted =
        isCoded(leaf.getType(), property)
            ? numberOf(property.intCodeConverter(), value.trim())
            : convertValue(leaf.getType(), value);
    if (converted == null) {
      return false;
    }
    Object before = valueOf(current, leaf);
    ReflectionUtil.setFieldValue(current, leaf.getName(), leaf.getType(), converted);
    return isTaken(current, leaf, converted, before);
  }

  /**
   * Whether a property took a value. The setter of a plugin can keep what there was when it doesn't
   * know a value, as that of the operation of Zip file does.
   */
  private static boolean isTaken(Object owner, Field field, Object value, Object before) {
    Object after;
    try {
      after = ReflectionUtil.getFieldValue(owner, field.getName(), isBooleanType(field.getType()));
    } catch (HopException e) {
      // Without a getter there is nothing to tell it by
      return true;
    }
    // A property kept for older files can pass its value on and hold none, as in Ping
    return after == null || value.equals(after) || !after.equals(before);
  }

  /** The value of a property, or null when it has none or can't be read. */
  static Object valueOf(Object owner, Field field) {
    try {
      return ReflectionUtil.getFieldValue(owner, field.getName(), isBooleanType(field.getType()));
    } catch (HopException e) {
      return null;
    }
  }

  /**
   * Whether the XML of a file holds a property. It leaves out transient and volatile fields, and in
   * an object the ones its own property leaves out, such as those of the file of JSON input that
   * JSON input has itself.
   *
   * @param field the field of the property
   * @param holder the property of the object it is in, null for the transform or action itself
   */
  static boolean isStored(Field field, HopMetadataProperty holder) {
    if (Modifier.isTransient(field.getModifiers()) || Modifier.isVolatile(field.getModifiers())) {
      return false;
    }
    if (holder == null) {
      return true;
    }
    List<String> only = Arrays.asList(holder.serializeOnly());
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    return (only.isEmpty() || only.contains(field.getName()))
        && !Arrays.asList(holder.childKeysToIgnore()).contains(property.key());
  }

  /** Whether the file holds an integer as a code. */
  static boolean isCoded(Class<?> type, HopMetadataProperty property) {
    return (int.class.equals(type) || Integer.class.equals(type))
        && property != null
        && !IIntCodeConverter.None.class.equals(property.intCodeConverter());
  }

  /** The number of a code, or this number when it has a code; null when there is no such code. */
  static Integer numberOf(Class<? extends IIntCodeConverter> converterClass, String value) {
    try {
      IIntCodeConverter converter = converterClass.getDeclaredConstructor().newInstance();
      if (value.matches("[0-9]{1,9}")) {
        int number = Integer.parseInt(value);
        String code = converter.getCode(number);
        return code != null && converter.getType(code) == number ? number : null;
      }
      for (String code : MetadataPropertyKeys.codes(converterClass)) {
        if (code.equalsIgnoreCase(value)) {
          return converter.getType(code);
        }
      }
      return null;
    } catch (Exception e) {
      // Not a code of this converter
      return null;
    }
  }

  /**
   * The field of the property with this key. A property whose key matches wins over a list whose
   * group key matches, such as {@code fields} for the list of {@code <fields><field>}, and that one
   * wins over a property whose field name matches.
   */
  public static Field findPropertyField(Class<?> clazz, String key) {
    if (clazz == null || Utils.isEmpty(key)) {
      return null;
    }
    Field byGroupKey = null;
    Field byName = null;
    for (Field field : ReflectionUtil.findAllFields(clazz)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property == null) {
        continue;
      }
      String propertyKey =
          StringUtils.isNotEmpty(property.key()) ? property.key() : field.getName();
      if (key.equalsIgnoreCase(propertyKey)) {
        return field;
      }
      if (byGroupKey == null
          && List.class.equals(field.getType())
          && key.equalsIgnoreCase(property.groupKey())) {
        byGroupKey = field;
      }
      if (key.equalsIgnoreCase(field.getName())) {
        byName = field;
      }
    }
    return byGroupKey != null ? byGroupKey : byName;
  }

  /**
   * The value as the property's type, or null when the type is not supported or it does not fit.
   */
  static Object convertValue(Class<?> type, String value) {
    if (type == null || Utils.isEmpty(value)) {
      return null;
    }
    if (String.class.equals(type)) {
      return value;
    }
    if (isBooleanType(type)) {
      return parseBoolean(value);
    }
    if (type.isEnum()) {
      return enumValue(type, value.trim());
    }
    try {
      if (int.class.equals(type) || Integer.class.equals(type)) {
        return Integer.parseInt(value.trim());
      }
      if (long.class.equals(type) || Long.class.equals(type)) {
        return Long.parseLong(value.trim());
      }
      if (double.class.equals(type) || Double.class.equals(type)) {
        double number = Double.parseDouble(value.trim());
        return Double.isFinite(number) ? number : null;
      }
    } catch (NumberFormatException e) {
      return null;
    }
    return null;
  }

  /** True or false, or null when the value is not one of the booleans this setter accepts. */
  static Boolean parseBoolean(String value) {
    String normalized = value == null ? "" : value.trim().toUpperCase(Locale.ROOT);
    return switch (normalized) {
      case "Y", "YES", "TRUE", "1" -> Boolean.TRUE;
      case "N", "NO", "FALSE", "0" -> Boolean.FALSE;
      default -> null;
    };
  }

  /**
   * The constant of an enum: the one with this code, then for an {@link IEnumHasCodeAndDescription}
   * the one with this description, then the one with this name; all matched ignoring case. Null
   * when none matches.
   */
  static Object enumValue(Class<?> type, String value) {
    Object[] constants = type.getEnumConstants();
    if (IEnumHasCode.class.isAssignableFrom(type)) {
      for (Object constant : constants) {
        if (value.equalsIgnoreCase(((IEnumHasCode) constant).getCode())) {
          return constant;
        }
      }
    }
    if (IEnumHasCodeAndDescription.class.isAssignableFrom(type)) {
      for (Object constant : constants) {
        if (value.equalsIgnoreCase(((IEnumHasCodeAndDescription) constant).getDescription())) {
          return constant;
        }
      }
    }
    for (Object constant : constants) {
      if (value.equalsIgnoreCase(((Enum<?>) constant).name())) {
        return constant;
      }
    }
    return null;
  }

  private static boolean isBooleanType(Class<?> type) {
    return boolean.class.equals(type) || Boolean.class.equals(type);
  }
}
