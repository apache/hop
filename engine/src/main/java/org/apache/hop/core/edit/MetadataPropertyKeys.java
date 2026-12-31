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
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.apache.hop.metadata.util.ReflectionUtil;

/**
 * The keys of a transform or action that {@link MetadataPropertySetter#set} can set, and those it
 * can't, such as maps. It follows the setter: the same keys, the same dotted paths into nested
 * objects and the same types, so that no key it lists is refused. A list property is listed with
 * the keys of its items, as the JSON array that sets it takes them.
 */
public final class MetadataPropertyKeys {
  /** How deep dotted keys reach into nested objects. */
  static final int MAX_DEPTH = 5;

  /** A longer default, such as a script, is no value to show. */
  private static final int MAX_DEFAULT_LENGTH = 200;

  /**
   * A property the setter can set.
   *
   * @param key the key, dotted for a property of a nested object, such as {@code file.name}
   * @param type the type of the property
   * @param password whether the property holds a password
   * @param values the values an enum takes, or the codes of an integer that the file holds as a
   *     code, such as a data type by name; null for other types
   * @param items the items of a list, null for other types
   * @param keys the keys of an object in an item of a list, without dots; null for other types. An
   *     object that isn't in a list has no key of its own: its properties have dotted keys
   * @param description what the property is for, when the plugin says so; else null
   * @param defaultValue what it has in the target: a text, a number or a boolean; null when that is
   *     nothing, false or a password
   * @param propertyType what its value names, such as a database connection
   */
  public record Settable(
      String key,
      Class<?> type,
      boolean password,
      List<String> values,
      Items items,
      Keys keys,
      String description,
      Object defaultValue,
      HopMetadataPropertyType propertyType) {

    /** A property without an object, a description or a default. */
    public Settable(String key, Class<?> type, boolean password, List<String> values, Items items) {
      this(key, type, password, values, items, null, null, null, HopMetadataPropertyType.NONE);
    }

    /** A property that isn't a list, with the values the setter takes for an enum. */
    public Settable(String key, Class<?> type, boolean password) {
      this(key, type, password, enumValues(type, true), null);
    }
  }

  /**
   * The items of a list property.
   *
   * @param type the type of an item; {@code String} for items that name metadata objects
   * @param values the values an item takes when it is an enum, null for other types
   * @param keys the keys of the properties of an item that is an object, without dots: a JSON
   *     object gives them; null for a list of values
   */
  public record Items(Class<?> type, List<String> values, Keys keys) {}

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
      collect(target, "", null, target.getClass(), new HashSet<>(), settable, other);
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

  /**
   * @param holder the property the current object is the value of, null for the target
   * @param root the class of the target, whose plugin has the texts
   */
  private static void collect(
      Object current,
      String prefix,
      HopMetadataProperty holder,
      Class<?> root,
      Set<Class<?>> path,
      List<Settable> settable,
      List<String> other) {
    Class<?> clazz = current.getClass();
    path.add(clazz);
    for (Field field : ReflectionUtil.findAllFields(clazz)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property == null || !MetadataPropertySetter.isStored(field, holder)) {
        continue;
      }
      String key = keyOf(clazz, field);
      // The setter splits keys on dots, and finds the first property with a key
      if (key.contains(".")
          || !field.equals(MetadataPropertySetter.findPropertyField(clazz, key))) {
        continue;
      }
      String fullKey = prefix + key;
      Class<?> type = field.getType();
      if (List.class.equals(type)) {
        Items items = hasSetter(clazz, field) ? items(field, root, path.size()) : null;
        if (items != null && setsAnEmptyList(current, field)) {
          settable.add(
              new Settable(
                  fullKey,
                  type,
                  false,
                  null,
                  items,
                  null,
                  description(root, field, property),
                  null,
                  property.hopMetadataPropertyType()));
        } else {
          other.add(fullKey);
        }
        continue;
      }
      if (isSettableType(type)) {
        if (hasSetter(clazz, field) && canChange(current, field)) {
          List<String> values =
              MetadataPropertySetter.isCoded(type, property)
                  ? codes(property.intCodeConverter())
                  : enumValues(type, true);
          settable.add(
              new Settable(
                  fullKey,
                  type,
                  property.password(),
                  values,
                  null,
                  null,
                  description(root, field, property),
                  property.password() ? null : defaultValue(current, field, property),
                  property.hopMetadataPropertyType()));
        } else {
          other.add(fullKey);
        }
        continue;
      }
      Object nested = nestedObject(current, field, path);
      int settableBefore = settable.size();
      int otherBefore = other.size();
      if (nested != null) {
        collect(nested, fullKey + ".", property, root, path, settable, other);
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

  /**
   * The items of a list property, or null when the setter can't set it: items of no known type,
   * such as maps or interfaces, or objects it can't create.
   */
  private static Items items(Field field, Class<?> root, int depth) {
    Class<?> itemClass = MetadataPropertyLists.itemClass(field);
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    if (itemClass == null || property == null) {
      return null;
    }
    if (property.storeWithName()) {
      return new Items(String.class, null, null);
    }
    if (isSettableType(itemClass)) {
      return new Items(itemClass, enumValues(itemClass, property.storeWithCode()), null);
    }
    Keys keys = objectKeys(itemClass, property, root, depth);
    return keys == null ? null : new Items(itemClass, null, keys);
  }

  /**
   * The keys of an object that XML is read into: an item of a list, or an object in one. Null when
   * Hop can't create it, or it is too deep.
   */
  private static Keys objectKeys(
      Class<?> type, HopMetadataProperty holder, Class<?> root, int depth) {
    if (type.isPrimitive()
        || type.isArray()
        || type.isEnum()
        || type.isInterface()
        || Modifier.isAbstract(type.getModifiers())
        || Collection.class.isAssignableFrom(type)
        || Map.class.isAssignableFrom(type)
        || type.getName().startsWith("java.")
        || depth > MAX_DEPTH) {
      return null;
    }
    try {
      type.getDeclaredConstructor();
    } catch (NoSuchMethodException e) {
      return null;
    }
    return itemKeys(type, holder, root, depth + 1);
  }

  /** The keys of the properties of an item of a list, or of an object in one. */
  private static Keys itemKeys(
      Class<?> itemClass, HopMetadataProperty holder, Class<?> root, int depth) {
    List<Settable> settable = new ArrayList<>();
    List<String> other = new ArrayList<>();
    for (Field field : ReflectionUtil.findAllFields(itemClass)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property == null || !MetadataPropertySetter.isStored(field, holder)) {
        continue;
      }
      String key = keyOf(itemClass, field);
      if (!field.equals(MetadataPropertySetter.findPropertyField(itemClass, key))) {
        continue;
      }
      Class<?> type = field.getType();
      List<String> values = null;
      Items items = null;
      Keys keys = null;
      if (List.class.equals(type)) {
        items = items(field, root, depth);
      } else if (MetadataPropertySetter.isCoded(type, property)) {
        values = codes(property.intCodeConverter());
      } else if (isSettableType(type)) {
        values = enumValues(type, property.storeWithCode());
      } else if (!property.storeWithName()) {
        keys = objectKeys(type, property, root, depth);
      }
      if (hasSetter(itemClass, field) && (isSettableType(type) || items != null || keys != null)) {
        settable.add(
            new Settable(
                key,
                type,
                property.password(),
                values,
                items,
                keys,
                description(root, field, property),
                null,
                property.hopMetadataPropertyType()));
      } else {
        other.add(key);
      }
    }
    settable.sort(Comparator.comparing(Settable::key, String.CASE_INSENSITIVE_ORDER));
    other.sort(String.CASE_INSENSITIVE_ORDER);
    return new Keys(settable, other);
  }

  /**
   * The values an enum takes, null for other types. The setter takes a code, which it lists, or a
   * name; the XML of an item takes the code of an enum stored with its code, and the name of
   * others. An empty code, as some enums have for none, is no value to give and isn't listed.
   */
  private static List<String> enumValues(Class<?> type, boolean byCode) {
    if (type == null || !type.isEnum()) {
      return null;
    }
    List<String> values = new ArrayList<>();
    for (Object constant : type.getEnumConstants()) {
      String value =
          byCode && constant instanceof IEnumHasCode code
              ? code.getCode()
              : ((Enum<?>) constant).name();
      if (StringUtils.isNotEmpty(value)) {
        values.add(value);
      }
    }
    return values;
  }

  /**
   * The key a property is listed with: a list by the group key around its items when the setter
   * finds it by that key, other properties by their key.
   */
  private static String keyOf(Class<?> clazz, Field field) {
    if (List.class.equals(field.getType())) {
      String listKey = MetadataPropertyLists.listKey(field);
      if (field.equals(MetadataPropertySetter.findPropertyField(clazz, listKey))) {
        return listKey;
      }
    }
    return MetadataPropertyLists.key(field);
  }

  /**
   * What a property is for: the text of its injection key, or of its widget; null when it has none.
   * A plugin has its texts in the messages of its own package, also for the objects it nests.
   */
  private static String description(Class<?> root, Field field, HopMetadataProperty property) {
    String text = null;
    if (StringUtils.isNotEmpty(property.injectionKeyDescription())) {
      text = shown(BaseMessages.getString(root, property.injectionKeyDescription()));
    }
    GuiWidgetElement widget = field.getAnnotation(GuiWidgetElement.class);
    if (text == null && widget != null) {
      text = shown(TranslateUtil.translate(widget.toolTip(), field.getDeclaringClass()));
      if (text == null) {
        text = shown(TranslateUtil.translate(widget.label(), field.getDeclaringClass()));
      }
    }
    return text;
  }

  /**
   * A translated text, or null when it is empty or the key of a text that is missing. A plugin can
   * give the text itself instead of a key: that has spaces, and comes back between exclamation
   * marks.
   */
  private static String shown(String text) {
    if (StringUtils.isBlank(text)) {
      return null;
    }
    String shown = text.strip().replaceAll("\\s+", " ");
    if (shown.length() > 2 && shown.startsWith("!") && shown.endsWith("!")) {
      return shown.contains(" ") ? shown.substring(1, shown.length() - 1) : null;
    }
    return shown;
  }

  /** The value a property has, as an edit gives it; null when there is none worth showing. */
  private static Object defaultValue(Object owner, Field field, HopMetadataProperty property) {
    Object value = MetadataPropertySetter.valueOf(owner, field);
    if (value instanceof IEnumHasCode code) {
      value = code.getCode();
    } else if (value instanceof Enum<?> constant) {
      value = constant.name();
    } else if (value instanceof Integer number
        && MetadataPropertySetter.isCoded(field.getType(), property)) {
      List<String> codes = codes(property.intCodeConverter());
      value =
          codes.stream()
              .filter(
                  code ->
                      number.equals(
                          MetadataPropertySetter.numberOf(property.intCodeConverter(), code)))
              .findFirst()
              .orElse(null);
    }
    if (Boolean.FALSE.equals(value)) {
      return null;
    }
    return value instanceof String text && (text.isEmpty() || text.length() > MAX_DEFAULT_LENGTH)
        ? null
        : value;
  }

  /** The codes of an integer converter: those of 0 to 255 that convert back to their number. */
  static List<String> codes(Class<? extends IIntCodeConverter> converterClass) {
    List<String> codes = new ArrayList<>();
    IIntCodeConverter converter;
    try {
      converter = converterClass.getDeclaredConstructor().newInstance();
    } catch (Exception e) {
      return codes;
    }
    for (int number = 0; number < 256; number++) {
      try {
        String code = converter.getCode(number);
        if (StringUtils.isNotEmpty(code)
            && converter.getType(code) == number
            && !codes.contains(code)) {
          codes.add(code);
        }
      } catch (RuntimeException e) {
        // Not a number of this converter
      }
    }
    return codes;
  }

  /** Whether the setter sets the list from an empty JSON array, as it reads it from XML. */
  private static boolean setsAnEmptyList(Object owner, Field field) {
    try {
      MetadataPropertyLists.value(owner, field, "[]", null);
      return true;
    } catch (HopException | RuntimeException e) {
      return false;
    }
  }

  /**
   * Whether a boolean can get its other value. One that is kept for older files can follow from
   * another property, as the mailbox check of Mail validator does from its validation level.
   */
  private static boolean canChange(Object owner, Field field) {
    if (!(MetadataPropertySetter.valueOf(owner, field) instanceof Boolean before)) {
      return true;
    }
    try {
      setValue(owner, field, !before);
      boolean taken = MetadataPropertySetter.isTaken(owner, field, !before, before);
      setValue(owner, field, before);
      return taken;
    } catch (HopException e) {
      return false;
    }
  }

  private static void setValue(Object owner, Field field, Object value) throws HopException {
    ReflectionUtil.setFieldValue(owner, field.getName(), field.getType(), value);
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
