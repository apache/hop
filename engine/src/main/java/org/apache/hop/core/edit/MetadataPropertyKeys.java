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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.util.ReflectionUtil;

/**
 * The keys of a transform or action that {@link MetadataPropertySetter#set} can set, and those it
 * can't, such as lists. It follows the setter: the same keys, the same dotted paths into nested
 * objects and the same types, so that no key it lists is refused.
 */
public final class MetadataPropertyKeys {
  /** How deep dotted keys reach into nested objects. */
  static final int MAX_DEPTH = 5;

  /**
   * A property the setter can set.
   *
   * @param key the key, dotted for a property of a nested object, such as {@code file.name}
   * @param type the type of the property
   * @param password whether the property holds a password
   */
  public record Settable(String key, Class<?> type, boolean password) {}

  /**
   * The keys of an object.
   *
   * @param settable the properties the setter can set
   * @param other the keys of the properties it can't set, such as lists and maps: change those by
   *     replacing the whole transform or action
   */
  public record Keys(List<Settable> settable, List<String> other) {}

  private MetadataPropertyKeys() {}

  /**
   * The keys of a transform or action metadata object, sorted. Nested objects that are null are
   * looked into as the setter would create them; the target isn't changed. A nested object of a
   * type that is already on the path, as in a tree, isn't looked into again.
   *
   * @param target the transform or action metadata, as a new one of its plugin is
   */
  public static Keys of(Object target) {
    List<Settable> settable = new ArrayList<>();
    List<String> other = new ArrayList<>();
    if (target != null) {
      collect(target, "", new HashSet<>(), settable, other);
    }
    settable.sort(Comparator.comparing(Settable::key, String.CASE_INSENSITIVE_ORDER));
    other.sort(String.CASE_INSENSITIVE_ORDER);
    return new Keys(settable, other);
  }

  /** Whether the setter converts a value to this type. */
  public static boolean isSettableType(Class<?> type) {
    if (type == null) {
      return false;
    }
    if (type.isEnum()) {
      return type.getEnumConstants().length > 0;
    }
    return String.class.equals(type)
        || boolean.class.equals(type)
        || Boolean.class.equals(type)
        || int.class.equals(type)
        || Integer.class.equals(type)
        || long.class.equals(type)
        || Long.class.equals(type)
        || double.class.equals(type)
        || Double.class.equals(type);
  }

  private static void collect(
      Object current,
      String prefix,
      Set<Class<?>> path,
      List<Settable> settable,
      List<String> other) {
    Class<?> clazz = current.getClass();
    path.add(clazz);
    for (Field field : ReflectionUtil.findAllFields(clazz)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property == null) {
        continue;
      }
      String key = StringUtils.isNotEmpty(property.key()) ? property.key() : field.getName();
      // The setter splits keys on dots, and finds the first property with a key
      if (key.contains(".")
          || !field.equals(MetadataPropertySetter.findPropertyField(clazz, key))) {
        continue;
      }
      String fullKey = prefix + key;
      Class<?> type = field.getType();
      if (isSettableType(type)) {
        if (hasSetter(clazz, field)) {
          settable.add(new Settable(fullKey, type, property.password()));
        } else {
          other.add(fullKey);
        }
        continue;
      }
      Object nested = nestedObject(current, field, path);
      int settableBefore = settable.size();
      int otherBefore = other.size();
      if (nested != null) {
        collect(nested, fullKey + ".", path, settable, other);
      }
      if (settable.size() == settableBefore && other.size() == otherBefore) {
        other.add(fullKey);
      }
    }
    path.remove(clazz);
  }

  /**
   * The nested object the setter reaches into for a dotted key, or a new one as it would create it;
   * null when it doesn't reach into this field.
   */
  private static Object nestedObject(Object current, Field field, Set<Class<?>> path) {
    Class<?> type = field.getType();
    if (type.isPrimitive()
        || type.isArray()
        || Collection.class.isAssignableFrom(type)
        || Map.class.isAssignableFrom(type)
        || type.getName().startsWith("java.")
        || path.size() >= MAX_DEPTH) {
      return null;
    }
    Object nested;
    try {
      nested = ReflectionUtil.getFieldValue(current, field.getName(), false);
    } catch (Exception e) {
      return null;
    }
    if (nested != null) {
      return path.contains(nested.getClass()) ? null : nested;
    }
    // The setter creates it with its no-argument constructor and sets it with its setter
    if (type.isInterface()
        || Modifier.isAbstract(type.getModifiers())
        || path.contains(type)
        || !hasSetter(current.getClass(), field)) {
      return null;
    }
    try {
      return type.getDeclaredConstructor().newInstance();
    } catch (Exception e) {
      return null;
    }
  }

  private static boolean hasSetter(Class<?> clazz, Field field) {
    try {
      clazz.getMethod(ReflectionUtil.getSetterMethodName(field.getName()), field.getType());
      return true;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }
}
