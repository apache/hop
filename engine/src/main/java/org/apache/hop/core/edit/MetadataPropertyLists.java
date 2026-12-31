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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Field;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.metadata.util.ReflectionUtil;
import org.w3c.dom.Node;

/**
 * A list property of a transform or action, set from a JSON array. The array is read as the XML the
 * property has in a pipeline or workflow file: an item is a JSON object with the keys of the item's
 * properties, or a value for a list of values, and the values are written as in that XML, such as
 * the code of an enum or a data type by name. The XML is then read as the file is, so codes,
 * converters and passwords are handled the same way.
 */
final class MetadataPropertyLists {
  private static final ObjectMapper JSON = new ObjectMapper();

  /** The element the XML of a property is read from. */
  private static final String OWNER = "owner";

  private MetadataPropertyLists() {}

  /**
   * The class of the items of a list property, or null when the field isn't a list or its items
   * have no class.
   */
  static Class<?> itemClass(Field field) {
    if (field == null || !List.class.equals(field.getType())) {
      return null;
    }
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    Class<?> itemClass = property == null ? Object.class : property.listItemClass();
    if (Object.class.equals(itemClass)
        && field.getGenericType() instanceof ParameterizedType parameterized) {
      Type[] arguments = parameterized.getActualTypeArguments();
      if (arguments.length == 1 && arguments[0] instanceof Class<?> argument) {
        itemClass = argument;
      }
    }
    return Object.class.equals(itemClass) ? null : itemClass;
  }

  /**
   * The list a JSON array gives for a list property of an object. The object isn't changed.
   *
   * @param owner the object the property is of
   * @param field the list property
   * @param json a JSON array
   * @param provider resolves the metadata items refer to by name; may be null
   * @throws HopException when the text isn't a JSON array, an item doesn't fit the property, or the
   *     XML it makes can't be read
   */
  static List<?> value(Object owner, Field field, String json, IHopMetadataProvider provider)
      throws HopException {
    if (itemClass(field) == null) {
      throw new HopException("'" + key(field) + "' is not a list property");
    }
    JsonNode array;
    try {
      array = JSON.readTree(json);
    } catch (JsonProcessingException e) {
      throw new HopException("The value of '" + key(field) + "' is not JSON", e);
    }
    if (array == null || !array.isArray()) {
      throw new HopException("The value of '" + key(field) + "' is not a JSON array");
    }
    StringBuilder xml = new StringBuilder(XmlHandler.openTag(OWNER));
    appendProperty(xml, field, array);
    xml.append(XmlHandler.closeTag(OWNER));
    Node node = XmlHandler.getSubNode(XmlHandler.loadXmlString(xml.toString()), OWNER);
    // A new object of the owner's class reads the XML of the property, as a file is read; only the
    // list is taken from it.
    try {
      Object read = XmlMetadataUtil.deSerializeFromXml(node, owner.getClass(), provider);
      if (read == null) {
        throw new HopException("The list '" + key(field) + "' can't be read");
      }
      return (List<?>) ReflectionUtil.getFieldValue(read, field.getName(), false);
    } catch (RuntimeException e) {
      throw new HopException("The list '" + key(field) + "' can't be read", e);
    }
  }

  /**
   * The key a list property is set with: the group key around its items, such as {@code fields} for
   * {@code <fields><field>}, or the key of its items when it has none.
   */
  static String listKey(Field field) {
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    return property != null && StringUtils.isNotEmpty(property.groupKey())
        ? property.groupKey()
        : key(field);
  }

  /** The key of a property, the tag of its value in XML: its {@code key}, or its field name. */
  static String key(Field field) {
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    return property != null && StringUtils.isNotEmpty(property.key())
        ? property.key()
        : field.getName();
  }

  private static void appendProperty(StringBuilder xml, Field field, JsonNode value)
      throws HopException {
    if (value == null || value.isNull()) {
      return;
    }
    HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
    String tag = key(field);
    Class<?> type = field.getType();
    if (List.class.equals(type)) {
      Class<?> itemClass = itemClass(field);
      if (itemClass == null) {
        throw new HopException("'" + tag + "' is a list of items of no known type");
      }
      if (!value.isArray()) {
        throw new HopException("'" + tag + "' is a list: give a JSON array");
      }
      String groupKey = property == null ? "" : property.groupKey();
      if (StringUtils.isNotEmpty(groupKey)) {
        xml.append(XmlHandler.openTag(groupKey));
      }
      for (JsonNode item : value) {
        appendItem(xml, tag, itemClass, property, item);
      }
      if (StringUtils.isNotEmpty(groupKey)) {
        xml.append(XmlHandler.closeTag(groupKey));
      }
    } else if (Map.class.isAssignableFrom(type)) {
      throw new HopException("'" + tag + "' is a map, which can't be given here");
    } else if (value.isObject()) {
      if (isValueType(type) || (property != null && property.storeWithName())) {
        throw new HopException("'" + tag + "' takes a value, not an object");
      }
      boolean inline = property != null && property.inline();
      if (!inline) {
        xml.append(XmlHandler.openTag(tag));
      }
      appendObject(xml, type, property, value);
      if (!inline) {
        xml.append(XmlHandler.closeTag(tag));
      }
    } else if (value.isArray()) {
      throw new HopException("'" + tag + "' is not a list");
    } else {
      xml.append(XmlHandler.addTagValue(tag, text(tag, type, property, value)));
    }
  }

  private static void appendItem(
      StringBuilder xml,
      String tag,
      Class<?> itemClass,
      HopMetadataProperty property,
      JsonNode item)
      throws HopException {
    boolean byName = property != null && property.storeWithName();
    if (item == null || item.isNull() || item.isArray()) {
      throw new HopException("An item of '" + tag + "' is empty or a list");
    }
    if (item.isObject()) {
      if (byName || isValueType(itemClass)) {
        throw new HopException("An item of '" + tag + "' is a value, not an object");
      }
      xml.append(XmlHandler.openTag(tag));
      appendObject(xml, itemClass, property, item);
      xml.append(XmlHandler.closeTag(tag));
    } else {
      if (!byName && !isValueType(itemClass)) {
        throw new HopException(
            "An item of '" + tag + "' is an object with the keys of its properties");
      }
      xml.append(
          XmlHandler.addTagValue(
              tag, byName ? item.asText() : text(tag, itemClass, property, item)));
    }
  }

  /**
   * @param holder the property the object is the value of, or an item of
   */
  private static void appendObject(
      StringBuilder xml, Class<?> clazz, HopMetadataProperty holder, JsonNode object)
      throws HopException {
    Iterator<Map.Entry<String, JsonNode>> fields = object.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> entry = fields.next();
      Field field = MetadataPropertySetter.findPropertyField(clazz, entry.getKey());
      // The value of a property that the XML of a file leaves out would be lost
      if (field == null || !MetadataPropertySetter.isStored(field, holder)) {
        throw new HopException(
            "There is no property '" + entry.getKey() + "' in " + clazz.getSimpleName());
      }
      appendProperty(xml, field, entry.getValue());
    }
  }

  /** A type the XML holds as a text: everything that isn't an object, a list or a map. */
  @SuppressWarnings("javabugs:S2259") // never null: a field's type or a checked item class
  private static boolean isValueType(Class<?> type) {
    return MetadataPropertyKeys.isSettableType(type)
        || type.isPrimitive()
        || type.isEnum()
        || type.getName().startsWith("java.");
  }

  /**
   * A JSON value as the XML of a file holds it for a type, checked as reading that XML can't: a
   * boolean is Y or N, a number has to be one, an enum is one of its codes or names and an integer
   * with a code converter is a code it knows, such as a data type by name.
   */
  private static String text(
      String tag, Class<?> type, HopMetadataProperty property, JsonNode value) throws HopException {
    String text = value.asText();
    if (String.class.equals(type)) {
      return text;
    }
    if (boolean.class.equals(type) || Boolean.class.equals(type)) {
      Boolean bool =
          value.isBoolean()
              ? Boolean.valueOf(value.booleanValue())
              : MetadataPropertySetter.parseBoolean(text);
      if (bool == null) {
        throw new HopException("'" + tag + "' is true or false, not '" + text + "'");
      }
      return bool ? "Y" : "N";
    }
    if (text.isBlank()) {
      throw new HopException("'" + tag + "' needs a value");
    }
    text = text.trim();
    try {
      if (int.class.equals(type) || Integer.class.equals(type)) {
        return integerText(tag, property, text);
      }
      if (long.class.equals(type) || Long.class.equals(type)) {
        return String.valueOf(Long.parseLong(text));
      }
      if (double.class.equals(type) || Double.class.equals(type)) {
        double number = Double.parseDouble(text);
        if (!Double.isFinite(number)) {
          throw new NumberFormatException(text);
        }
        return text;
      }
    } catch (NumberFormatException e) {
      throw new HopException("'" + tag + "' is a number, not '" + text + "'");
    }
    if (type.isEnum()) {
      return enumText(tag, type, property, text);
    }
    return text;
  }

  private static String integerText(String tag, HopMetadataProperty property, String text)
      throws HopException {
    Class<? extends IIntCodeConverter> converterClass =
        property == null ? IIntCodeConverter.None.class : property.intCodeConverter();
    if (IIntCodeConverter.None.class.equals(converterClass)) {
      return String.valueOf(Integer.parseInt(text));
    }
    String code;
    try {
      IIntCodeConverter converter = converterClass.getDeclaredConstructor().newInstance();
      code = converter.getCode(converter.getType(text));
    } catch (Exception e) {
      code = null;
    }
    if (code == null || !code.equalsIgnoreCase(text)) {
      throw new HopException("'" + tag + "' doesn't take '" + text + "'");
    }
    return code;
  }

  /** An enum by its code when it is stored with its code, else by its name, as XML reads it. */
  private static String enumText(
      String tag, Class<?> type, HopMetadataProperty property, String text) throws HopException {
    boolean byCode = property != null && property.storeWithCode();
    for (Object constant : type.getEnumConstants()) {
      String expected =
          byCode && constant instanceof IEnumHasCode code
              ? code.getCode()
              : ((Enum<?>) constant).name();
      if (text.equals(expected)) {
        return text;
      }
    }
    if (property != null && !byCode && StringUtils.isNotEmpty(property.enumNameWhenNotFound())) {
      return text;
    }
    throw new HopException("'" + tag + "' doesn't take '" + text + "'");
  }
}
