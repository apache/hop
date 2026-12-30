/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.metadata.serializer.json;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.reflect.Field;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiTableColumn;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataObjectFactory;
import org.apache.hop.metadata.util.HopMetadataProperties;
import org.apache.hop.metadata.util.HopMetadataProperties.Property;

/**
 * The JSON Schema (draft 2020-12) of a metadata type, as {@link JsonMetadataParser} writes and
 * reads its objects.
 *
 * <p>Every property but a primitive may be null, and keys the type doesn't have are allowed: the
 * parser writes null values and skips unknown keys. Besides the standard keywords, a schema
 * carries:
 *
 * <ul>
 *   <li>{@code x-hop-metadata}: the key, name, description, category and documentation of the type
 *   <li>{@code x-hop-password}: true on a password, stored encoded
 *   <li>{@code x-hop-secret}: true on another secret, stored as it is: Hop GUI hides what is typed
 *       in it, but the type doesn't mark it as a password
 *   <li>{@code x-hop-metadata-reference}: the key of the metadata type whose object a property
 *       names
 *   <li>{@code x-hop-property-type}: the {@link HopMetadataPropertyType} of a property
 * </ul>
 */
public final class JsonMetadataSchema {
  public static final String DIALECT = "https://json-schema.org/draft/2020-12/schema";

  /** How the parser writes a date: {@code yyyy/MM/dd'T'HH:mm:ss}. */
  public static final String DATE_PATTERN = "^\\d{4}/\\d{2}/\\d{2}T\\d{2}:\\d{2}:\\d{2}$";

  public static final String PASSWORD = "x-hop-password";
  public static final String SECRET = "x-hop-secret";
  public static final String METADATA = "x-hop-metadata";
  public static final String METADATA_REFERENCE = "x-hop-metadata-reference";
  public static final String PROPERTY_TYPE = "x-hop-property-type";

  /**
   * The classes a type annotated with {@link HopMetadataObject} can be, by the id the parser stores
   * an object under.
   */
  @FunctionalInterface
  public interface IObjectTypes {
    /**
     * @param type an interface or class annotated with {@link HopMetadataObject}
     * @return the classes by id; empty when they can't be told
     */
    Map<String, Class<?>> of(Class<?> type) throws HopException;
  }

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final IObjectTypes objectTypes;
  private final ObjectNode definitions = MAPPER.createObjectNode();
  private final Map<Class<?>, String> definitionNames = new HashMap<>();

  private JsonMetadataSchema(IObjectTypes objectTypes) {
    this.objectTypes = objectTypes;
  }

  /**
   * The schema of a metadata type, with the classes of {@link HopMetadataObject} properties listed
   * by their factories.
   */
  public static ObjectNode of(Class<? extends IHopMetadata> metadataClass) throws HopException {
    return of(metadataClass, JsonMetadataSchema::factoryObjectTypes);
  }

  /**
   * The schema of a metadata type.
   *
   * @param metadataClass a class annotated with {@link HopMetadata}
   * @param objectTypes finds the classes of {@link HopMetadataObject} properties
   */
  public static ObjectNode of(Class<? extends IHopMetadata> metadataClass, IObjectTypes objectTypes)
      throws HopException {
    HopMetadata annotation = metadataClass.getAnnotation(HopMetadata.class);
    if (annotation == null) {
      throw new HopException(
          "Class " + metadataClass.getName() + " is not annotated with @HopMetadata");
    }
    JsonMetadataSchema schema = new JsonMetadataSchema(objectTypes);
    ObjectNode root = MAPPER.createObjectNode();
    root.put("$schema", DIALECT);
    String name = TranslateUtil.translate(annotation.name(), metadataClass);
    String description = TranslateUtil.translate(annotation.description(), metadataClass);
    root.put("title", name);
    if (StringUtils.isNotEmpty(description)) {
      root.put("description", description);
    }
    root.put("type", "object");
    root.set(METADATA, schema.metadata(annotation, name, description, metadataClass));
    root.set("properties", schema.properties(metadataClass));
    if (!schema.definitions.isEmpty()) {
      root.set("$defs", schema.definitions);
    }
    return root;
  }

  private ObjectNode metadata(
      HopMetadata annotation, String name, String description, Class<?> metadataClass) {
    ObjectNode metadata = MAPPER.createObjectNode();
    metadata.put("key", annotation.key());
    if (annotation.legacyKeys().length > 0) {
      ArrayNode legacyKeys = metadata.putArray("legacyKeys");
      for (String legacyKey : annotation.legacyKeys()) {
        legacyKeys.add(legacyKey);
      }
    }
    metadata.put("name", name);
    putIfNotEmpty(metadata, "description", description);
    putIfNotEmpty(
        metadata, "category", TranslateUtil.translate(annotation.category(), metadataClass));
    putIfNotEmpty(metadata, "documentationUrl", annotation.documentationUrl());
    if (annotation.hopMetadataPropertyType() != HopMetadataPropertyType.NONE) {
      metadata.put("propertyType", annotation.hopMetadataPropertyType().name());
    }
    return metadata;
  }

  private ObjectNode properties(Class<?> type) throws HopException {
    ObjectNode properties = MAPPER.createObjectNode();
    for (Property property : HopMetadataProperties.of(type)) {
      properties.set(property.key(), property(property));
    }
    return properties;
  }

  private ObjectNode property(Property property) throws HopException {
    HopMetadataProperty annotation = property.annotation();
    Class<?> type = property.type();
    ObjectNode schema;
    if (List.class.equals(type)) {
      schema = list(property);
    } else if (!isValue(type) && annotation.storeWithName()) {
      schema = reference(type);
    } else {
      schema = value(type);
    }
    String description =
        TranslateUtil.translate(annotation.description(), property.field().getDeclaringClass());
    if (StringUtils.isNotEmpty(description)) {
      schema.put("description", description);
    }
    if (String.class.equals(type)) {
      if (annotation.password()) {
        schema.put(PASSWORD, true);
      } else if (isHidden(property.field())) {
        schema.put(SECRET, true);
      }
    }
    if (annotation.hopMetadataPropertyType() != HopMetadataPropertyType.NONE) {
      schema.put(PROPERTY_TYPE, annotation.hopMetadataPropertyType().name());
    }
    return schema;
  }

  /** Whether Hop GUI hides what is typed in a field, in a widget or in a column of a table. */
  private static boolean isHidden(Field field) {
    GuiWidgetElement widget = field.getAnnotation(GuiWidgetElement.class);
    GuiTableColumn column = field.getAnnotation(GuiTableColumn.class);
    return (widget != null && widget.password()) || (column != null && column.password());
  }

  /** The types the parser reads as a JSON value rather than as an object. */
  private static boolean isValue(Class<?> type) {
    return type.isEnum()
        || String.class.equals(type)
        || isInteger(type)
        || isBoolean(type)
        || Date.class.equals(type)
        || Map.class.equals(type);
  }

  private ObjectNode value(Class<?> type) throws HopException {
    ObjectNode schema = MAPPER.createObjectNode();
    if (type.isEnum()) {
      schema.set("type", types("string", "null"));
      ArrayNode values = schema.putArray("enum");
      for (Object constant : type.getEnumConstants()) {
        values.add(((Enum<?>) constant).name());
      }
      // The parser reads an empty name as no value
      values.add("");
      values.addNull();
    } else if (String.class.equals(type)) {
      schema.set("type", types("string", "null"));
    } else if (isInteger(type)) {
      schema.set("type", type.isPrimitive() ? types("integer") : types("integer", "null"));
    } else if (isBoolean(type)) {
      schema.set("type", type.isPrimitive() ? types("boolean") : types("boolean", "null"));
    } else if (Date.class.equals(type)) {
      schema.set("type", types("string", "null"));
      schema.put("pattern", DATE_PATTERN);
    } else if (Map.class.equals(type)) {
      schema.set("type", types("object", "null"));
      schema.putObject("additionalProperties").set("type", types("string", "null"));
    } else {
      return nullable(object(type));
    }
    return schema;
  }

  private ObjectNode list(Property property) throws HopException {
    HopMetadataProperty annotation = property.annotation();
    Class<?> itemClass = property.itemClass();
    ObjectNode items;
    if (String.class.equals(itemClass)) {
      items = MAPPER.createObjectNode();
      items.put("type", "string");
    } else if (annotation.storeWithName()) {
      items = reference(itemClass);
      items.put("type", "string");
    } else {
      items = object(itemClass);
    }
    ObjectNode array = MAPPER.createObjectNode();
    array.put("type", "array");
    array.set("items", items);
    if (!annotation.storeListAsJsonString()) {
      return nullable(array);
    }
    // Stored as a JSON text holding the array; the parser also reads the array itself
    ObjectNode text = MAPPER.createObjectNode();
    text.put("type", "string");
    text.put("contentMediaType", "application/json");
    ObjectNode schema = MAPPER.createObjectNode();
    ArrayNode anyOf = schema.putArray("anyOf");
    anyOf.add(text);
    anyOf.add(array);
    anyOf.addObject().put("type", "null");
    return schema;
  }

  /** The name of a metadata object, stored instead of the object. */
  private static ObjectNode reference(Class<?> type) {
    ObjectNode schema = MAPPER.createObjectNode();
    schema.set("type", types("string", "null"));
    HopMetadata metadata = type.getAnnotation(HopMetadata.class);
    if (metadata != null) {
      schema.put(METADATA_REFERENCE, metadata.key());
    }
    return schema;
  }

  /** An object written with its own properties, or by id when its type is polymorphic. */
  private ObjectNode object(Class<?> type) throws HopException {
    HopMetadataObject hopMetadataObject = type.getAnnotation(HopMetadataObject.class);
    if (hopMetadataObject == null) {
      return definition(type);
    }
    ObjectNode schema = MAPPER.createObjectNode();
    schema.put("type", "object");
    schema.put("minProperties", 1);
    schema.put("maxProperties", 1);
    Map<String, Class<?>> classes = objectTypes.of(type);
    if (classes.isEmpty()) {
      schema.putObject("additionalProperties").put("type", "object");
      return schema;
    }
    // One property, named by the id of the class: {"POSTGRESQL": {...}}
    ArrayNode oneOf = schema.putArray("oneOf");
    for (Map.Entry<String, Class<?>> entry : new TreeMap<>(classes).entrySet()) {
      ObjectNode option = oneOf.addObject();
      option.putObject("properties").set(entry.getKey(), definition(entry.getValue()));
      option.putArray("required").add(entry.getKey());
    }
    return schema;
  }

  /** A reference to the definition of a class, defined the first time it is met. */
  private ObjectNode definition(Class<?> type) throws HopException {
    String name = definitionNames.get(type);
    if (name == null) {
      name = type.getSimpleName();
      if (definitions.has(name)) {
        name = type.getName();
      }
      definitionNames.put(type, name);
      // Put before the properties are walked, so a class that holds itself refers to it
      ObjectNode definition = definitions.putObject(name);
      definition.put("type", "object");
      definition.set("properties", properties(type));
    }
    ObjectNode reference = MAPPER.createObjectNode();
    reference.put("$ref", "#/$defs/" + name);
    return reference;
  }

  private static ObjectNode nullable(ObjectNode schema) {
    ObjectNode nullable = MAPPER.createObjectNode();
    ArrayNode anyOf = nullable.putArray("anyOf");
    anyOf.add(schema);
    anyOf.addObject().put("type", "null");
    return nullable;
  }

  private static ArrayNode types(String... types) {
    ArrayNode array = MAPPER.createArrayNode();
    for (String type : types) {
      array.add(type);
    }
    return array;
  }

  private static boolean isInteger(Class<?> type) {
    return int.class.equals(type)
        || Integer.class.equals(type)
        || long.class.equals(type)
        || Long.class.equals(type);
  }

  private static boolean isBoolean(Class<?> type) {
    return boolean.class.equals(type) || Boolean.class.equals(type);
  }

  private static void putIfNotEmpty(ObjectNode node, String key, String value) {
    if (StringUtils.isNotEmpty(value)) {
      node.put(key, value);
    }
  }

  /**
   * The classes a type annotated with {@link HopMetadataObject} can be: its factory makes an object
   * for each id it lists, as the parser does on reading, and the id the factory gives that object
   * is the one the parser writes.
   */
  public static Map<String, Class<?>> factoryObjectTypes(Class<?> type) throws HopException {
    HopMetadataObject annotation = type.getAnnotation(HopMetadataObject.class);
    if (annotation == null) {
      return Map.of();
    }
    IHopMetadataObjectFactory factory;
    try {
      factory = annotation.objectFactory().getDeclaredConstructor().newInstance();
    } catch (ReflectiveOperationException e) {
      throw new HopException(
          "Unable to create the object factory of " + type.getName() + ": " + e.getMessage(), e);
    }
    Map<String, Class<?>> classes = new TreeMap<>();
    for (String id : factory.getObjectIds()) {
      try {
        Object object = factory.createObject(id, null);
        if (type.isInstance(object)) {
          classes.put(factory.getObjectId(object), object.getClass());
        }
      } catch (Exception e) {
        // A plugin that can't be loaded leaves only its own option out
        LogChannel.GENERAL.logError(
            "Unable to create '" + id + "' for the schema of " + type.getName(), e);
      }
    }
    return classes;
  }
}
