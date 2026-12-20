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

package org.apache.hop.metadata.serializer.xml;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.TranslateUtil;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataWrapper;
import org.apache.hop.metadata.api.IEnumHasCode;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.apache.hop.metadata.util.ReflectionUtil;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

/**
 * The XML Schema (XSD 1.0) of a class, as {@link XmlMetadataUtil} writes and reads its objects.
 *
 * <p>The serializer writes the properties of an object in no fixed order and leaves out the ones
 * without a value, and its reader doesn't mind the order: the content of every type is a choice of
 * its elements, each of them optional. Values are described as the reader takes them:
 *
 * <ul>
 *   <li>a boolean is {@code Y}, {@code yes}, {@code true}, {@code t} or their opposites, in any
 *       case, or empty; the reader takes any other text, a variable expression included, as false
 *   <li>an integer or a number holds digits: the reader doesn't resolve variables in them
 *   <li>an enumeration holds the name of a constant, or its code when it is stored with its code
 *   <li>a reference to a metadata object holds its name
 * </ul>
 *
 * <p>A property whose type the schema can't tell, such as an interface whose class the XML names in
 * one of its elements, or a map, is open: it takes any content. An object whose class is put in
 * place of its own properties ({@code inline}) and can't be told makes the whole element open. Pass
 * the class to use with {@link #substitute(Class, Class)}, as for the plugin of a transform.
 */
public final class XmlMetadataSchema {
  public static final String XSD = XMLConstants.W3C_XML_SCHEMA_NS_URI;

  public static final String BOOLEAN_TYPE = "hopBoolean";
  public static final String INTEGER_TYPE = "hopInteger";
  public static final String LONG_TYPE = "hopLong";
  public static final String NUMBER_TYPE = "hopNumber";
  public static final String DATE_TYPE = "hopDate";
  public static final String OPEN_TYPE = "hopOpen";

  /** What {@code Const.toBoolean} reads as true, their opposites, or nothing. */
  static final String BOOLEAN_PATTERN =
      "([Yy]|[Yy][Ee][Ss]|[Tt]|[Tt][Rr][Uu][Ee]|[Nn]|[Nn][Oo]|[Ff]|[Ff][Aa][Ll][Ss][Ee])?";

  static final String INTEGER_PATTERN = "[+\\-]?[0-9]+";

  /** What {@code Double.valueOf} reads, as {@code Double.toString} writes it. */
  static final String NUMBER_PATTERN =
      "\\s*[+\\-]?(NaN|Infinity|([0-9]+\\.?[0-9]*|\\.[0-9]+)([eE][+\\-]?[0-9]+)?[fFdD]?)\\s*";

  /** How {@code XmlHandler} writes a date: {@code yyyy/MM/dd HH:mm:ss.SSS}. */
  static final String DATE_PATTERN =
      "[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}";

  private final Document document;
  private final Element schema;
  private final Map<Class<?>, Class<?>> substitutions = new LinkedHashMap<>();
  private final Map<TypeKey, String> typeNames = new HashMap<>();
  private final Set<String> usedNames = new TreeSet<>();
  private final Set<String> simpleTypes = new LinkedHashSet<>();
  private final Map<String, Element> enumTypes = new LinkedHashMap<>();
  private final List<Element> complexTypes = new ArrayList<>();
  private final Map<String, String> globalElements = new LinkedHashMap<>();
  private String openProcessContents = "skip";

  /** A class as a type, with the properties a parent property limits it to. */
  private record TypeKey(Class<?> type, Set<String> serializeOnly, Set<String> ignored) {}

  /** An element of a choice: its name, its type or its own definition, and documentation. */
  private record Particle(String name, String type, Element definition, String documentation) {
    boolean sameAs(Particle other) {
      return name.equals(other.name)
          && definition == null
          && other.definition == null
          && Objects.equals(type, other.type);
    }
  }

  /** The elements of a type, or open when they can't be told. */
  private record Content(List<Particle> particles, boolean open) {}

  private XmlMetadataSchema() throws HopException {
    try {
      DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
      factory.setNamespaceAware(true);
      document = factory.newDocumentBuilder().newDocument();
    } catch (ParserConfigurationException e) {
      throw new HopException("Unable to create an XML document", e);
    }
    schema = document.createElementNS(XSD, "xs:schema");
    // Declared: attribute values such as type="xs:string" name types by this prefix
    schema.setAttributeNS(XMLConstants.XMLNS_ATTRIBUTE_NS_URI, "xmlns:xs", XSD);
    schema.setAttribute("elementFormDefault", "qualified");
    document.appendChild(schema);
  }

  /** A schema to build: substitute classes, then {@link #build(Class, String, String)}. */
  public static XmlMetadataSchema create() throws HopException {
    return new XmlMetadataSchema();
  }

  /**
   * Use a class for an interface or class wherever the schema meets it, such as the plugin class of
   * a transform for {@code ITransformMeta}.
   */
  public XmlMetadataSchema substitute(Class<?> type, Class<?> substitute) {
    substitutions.put(type, substitute);
    return this;
  }

  /**
   * Validate the elements in open content that the schema declares at the top level, and skip the
   * others ({@code processContents="lax"}), instead of skipping all of them. With a top-level
   * declaration of an element that open content holds, such as the name of a transform, a key can
   * take its value from it.
   */
  public XmlMetadataSchema laxOpenContent() {
    openProcessContents = "lax";
    return this;
  }

  /**
   * Declare an element at the top level, next to the root element.
   *
   * @param name the element name
   * @param type its type, such as {@code xs:string}
   */
  public XmlMetadataSchema globalElement(String name, String type) {
    globalElements.put(name, type);
    return this;
  }

  /**
   * The schema with one root element.
   *
   * @param rootClass the class of the root element's object
   * @param rootElement the name of the root element, such as {@code pipeline}
   * @param documentation what the schema describes, or null
   * @return the schema document; its root element is the first child of {@code xs:schema} that is
   *     an {@code xs:element}
   */
  public Document build(Class<?> rootClass, String rootElement, String documentation)
      throws HopException {
    if (StringUtils.isNotEmpty(documentation)) {
      schema.appendChild(annotation(documentation));
    }
    Element root = xs("element");
    root.setAttribute("name", rootElement);
    root.setAttribute("type", complexType(rootClass, null));
    schema.appendChild(root);
    for (Map.Entry<String, String> global : globalElements.entrySet()) {
      Element element = xs("element");
      element.setAttribute("name", global.getKey());
      element.setAttribute("type", global.getValue());
      schema.appendChild(element);
    }
    for (Element complexType : complexTypes) {
      schema.appendChild(complexType);
    }
    for (Element enumType : enumTypes.values()) {
      schema.appendChild(enumType);
    }
    for (String simpleType : simpleTypes) {
      schema.appendChild(simpleType(simpleType));
    }
    return document;
  }

  /** The name of the complex type of a class, defined the first time it is met. */
  private String complexType(Class<?> type, HopMetadataProperty parentProperty)
      throws HopException {
    Class<?> actual = substitutions.getOrDefault(type, type);
    TypeKey key = typeKey(actual, parentProperty);
    String name = typeNames.get(key);
    if (name != null) {
      return name;
    }
    name = uniqueName(actual.getSimpleName());
    // Named before the properties are walked, so a class that holds itself refers to it
    typeNames.put(key, name);
    Element complexType = xs("complexType");
    complexType.setAttribute("name", name);
    complexTypes.add(complexType);

    HopMetadataWrapper wrapper = actual.getAnnotation(HopMetadataWrapper.class);
    Content content = content(actual, parentProperty);
    if (wrapper == null) {
      fill(complexType, content);
    } else {
      Element inner = xs("complexType");
      fill(inner, content);
      Element choice = choice(complexType);
      Element element = xs("element");
      element.setAttribute("name", wrapper.tag());
      element.appendChild(inner);
      choice.appendChild(element);
    }
    return name;
  }

  private static TypeKey typeKey(Class<?> type, HopMetadataProperty parentProperty) {
    Set<String> serializeOnly = new TreeSet<>();
    Set<String> ignored = new TreeSet<>();
    if (parentProperty != null) {
      serializeOnly.addAll(Arrays.asList(parentProperty.serializeOnly()));
      ignored.addAll(Arrays.asList(parentProperty.childKeysToIgnore()));
    }
    return new TypeKey(type, serializeOnly, ignored);
  }

  private String uniqueName(String simpleName) {
    String base = StringUtils.defaultIfEmpty(simpleName, "Type");
    String name = base;
    for (int i = 2; usedNames.contains(name); i++) {
      name = base + i;
    }
    usedNames.add(name);
    return name;
  }

  /** A choice of the elements, any number of times, or any content when it is open. */
  private void fill(Element complexType, Content content) {
    if (content.open()) {
      complexType.setAttribute("mixed", "true");
      Element sequence = xs("sequence");
      sequence.appendChild(anyElement());
      complexType.appendChild(sequence);
      Element anyAttribute = xs("anyAttribute");
      anyAttribute.setAttribute("processContents", "skip");
      complexType.appendChild(anyAttribute);
      return;
    }
    if (content.particles().isEmpty()) {
      return;
    }
    Element choice = choice(complexType);
    for (Particle particle : content.particles()) {
      Element element = xs("element");
      element.setAttribute("name", particle.name());
      if (particle.documentation() != null) {
        element.appendChild(annotation(particle.documentation()));
      }
      if (particle.definition() != null) {
        element.appendChild(particle.definition());
      } else {
        element.setAttribute("type", particle.type());
      }
      choice.appendChild(element);
    }
  }

  private Element choice(Element complexType) {
    Element choice = xs("choice");
    choice.setAttribute("minOccurs", "0");
    choice.setAttribute("maxOccurs", "unbounded");
    complexType.appendChild(choice);
    return choice;
  }

  private Element anyElement() {
    Element any = xs("any");
    any.setAttribute("processContents", openProcessContents);
    any.setAttribute("minOccurs", "0");
    any.setAttribute("maxOccurs", "unbounded");
    return any;
  }

  /** The elements a class is written with, as the serializer picks its properties. */
  private Content content(Class<?> type, HopMetadataProperty parentProperty) throws HopException {
    Set<String> serializeOnly = new LinkedHashSet<>();
    Set<String> ignored = new LinkedHashSet<>();
    if (parentProperty != null) {
      serializeOnly.addAll(Arrays.asList(parentProperty.serializeOnly()));
      ignored.addAll(Arrays.asList(parentProperty.childKeysToIgnore()));
    }
    List<Particle> particles = new ArrayList<>();
    boolean open = false;
    for (Field field :
        ReflectionUtil.findAllFields(type, new MetadataPropertyKeyFunction(), false)) {
      HopMetadataProperty property = field.getAnnotation(HopMetadataProperty.class);
      if (property == null
          || Modifier.isTransient(field.getModifiers())
          || Modifier.isVolatile(field.getModifiers())
          || (!serializeOnly.isEmpty() && !serializeOnly.contains(field.getName()))
          || ignored.contains(property.key())) {
        continue;
      }
      Class<?> itemClass = itemClass(property, field.getGenericType());
      String tag = StringUtils.defaultIfEmpty(property.key(), field.getName());
      String documentation =
          StringUtils.trimToNull(
              TranslateUtil.translate(property.description(), field.getDeclaringClass()));
      open |= addProperty(particles, property, field.getType(), itemClass, tag, documentation);
    }
    for (Method getter : ReflectionUtil.findAllMethods(type, "get")) {
      HopMetadataProperty property = getter.getAnnotation(HopMetadataProperty.class);
      if (property == null) {
        continue;
      }
      Class<?> itemClass = itemClass(property, getter.getGenericReturnType());
      open |=
          addProperty(particles, property, getter.getReturnType(), itemClass, property.key(), null);
    }
    return new Content(particles, open);
  }

  private static Class<?> itemClass(HopMetadataProperty property, Type genericType) {
    if (!Object.class.equals(property.listItemClass())) {
      return property.listItemClass();
    }
    if (genericType instanceof ParameterizedType parameterized) {
      Type[] arguments = parameterized.getActualTypeArguments();
      if (arguments.length > 0 && arguments[0] instanceof Class<?> argument) {
        return argument;
      }
    }
    return Object.class;
  }

  /**
   * Add the elements of one property.
   *
   * @return true when the property makes its parent open
   */
  private boolean addProperty(
      List<Particle> particles,
      HopMetadataProperty property,
      Class<?> type,
      Class<?> itemClass,
      String tag,
      String documentation)
      throws HopException {
    String groupKey = property.groupKey();
    if (List.class.equals(type)) {
      Particle item = new Particle(tag, valueType(property, itemClass), null, null);
      if (StringUtils.isEmpty(groupKey)) {
        add(particles, documented(item, documentation));
      } else {
        Element group = xs("complexType");
        Element choice = choice(group);
        Element element = xs("element");
        element.setAttribute("name", item.name());
        element.setAttribute("type", item.type());
        choice.appendChild(element);
        add(particles, new Particle(groupKey, null, group, documentation));
      }
      return false;
    }
    if (Map.class.equals(type)) {
      // Written as entries of key and value elements whose names depend on the classes in it
      simpleTypes.add(OPEN_TYPE);
      String name = StringUtils.isEmpty(groupKey) ? tag : groupKey;
      add(particles, new Particle(name, OPEN_TYPE, null, documentation));
      return false;
    }
    if (property.inline() && !property.storeWithName() && !isValue(type)) {
      Class<?> actual = substitutions.getOrDefault(type, type);
      if (isOpen(actual)) {
        return true;
      }
      HopMetadataWrapper wrapper = actual.getAnnotation(HopMetadataWrapper.class);
      if (wrapper != null) {
        // The properties of the object, in an element of its own
        Element inner = xs("complexType");
        fill(inner, content(actual, property));
        add(particles, new Particle(wrapper.tag(), null, inner, documentation));
        return false;
      }
      Content content = content(actual, property);
      for (Particle particle : content.particles()) {
        add(particles, particle);
      }
      return content.open();
    }
    add(particles, new Particle(tag, valueType(property, type), null, documentation));
    return false;
  }

  private static Particle documented(Particle particle, String documentation) {
    return documentation == null
        ? particle
        : new Particle(particle.name(), particle.type(), particle.definition(), documentation);
  }

  /**
   * Add an element to a choice. Two properties written with the same element name and different
   * types make that element open: the schema can't tell which one a document holds.
   */
  private void add(List<Particle> particles, Particle particle) {
    for (int i = 0; i < particles.size(); i++) {
      Particle existing = particles.get(i);
      if (existing.name().equals(particle.name())) {
        if (!existing.sameAs(particle)) {
          simpleTypes.add(OPEN_TYPE);
          particles.set(
              i, new Particle(existing.name(), OPEN_TYPE, null, existing.documentation()));
        }
        return;
      }
    }
    particles.add(particle);
  }

  /** An interface or class whose class the schema can't tell. */
  private boolean isOpen(Class<?> type) {
    if (substitutions.containsKey(type)) {
      return false;
    }
    return type.isInterface()
        || Modifier.isAbstract(type.getModifiers())
        || type.isAnnotationPresent(HopMetadataObject.class)
        || Object.class.equals(type);
  }

  private static boolean isValue(Class<?> type) {
    return type.isPrimitive()
        || type.isEnum()
        || String.class.equals(type)
        || Integer.class.equals(type)
        || Long.class.equals(type)
        || Double.class.equals(type)
        || Boolean.class.equals(type)
        || Date.class.equals(type);
  }

  /** The type of an element that holds one value or one object. */
  private String valueType(HopMetadataProperty property, Class<?> type) throws HopException {
    if (property.storeWithName() || String.class.equals(type)) {
      return "xs:string";
    }
    if (boolean.class.equals(type) || Boolean.class.equals(type)) {
      return use(BOOLEAN_TYPE);
    }
    if (int.class.equals(type) || Integer.class.equals(type)) {
      return IIntCodeConverter.None.class.equals(property.intCodeConverter())
          ? use(INTEGER_TYPE)
          : "xs:string";
    }
    if (long.class.equals(type) || Long.class.equals(type)) {
      return use(LONG_TYPE);
    }
    if (double.class.equals(type) || Double.class.equals(type)) {
      return use(NUMBER_TYPE);
    }
    if (Date.class.equals(type)) {
      return use(DATE_TYPE);
    }
    if (type.isEnum()) {
      return enumType(type, property);
    }
    if (type.isPrimitive() || Number.class.isAssignableFrom(type)) {
      return "xs:string";
    }
    if (List.class.equals(type) || Map.class.equals(type) || isOpen(type)) {
      return use(OPEN_TYPE);
    }
    return complexType(type, property);
  }

  private String use(String simpleType) {
    simpleTypes.add(simpleType);
    return simpleType;
  }

  /** The names, or codes, of an enumeration; anything when it falls back on a default. */
  private String enumType(Class<?> type, HopMetadataProperty property) {
    if (StringUtils.isNotEmpty(property.enumNameWhenNotFound())) {
      return "xs:string";
    }
    boolean withCode = property.storeWithCode() && IEnumHasCode.class.isAssignableFrom(type);
    String key = type.getName() + (withCode ? "#code" : "");
    Element existing = enumTypes.get(key);
    if (existing != null) {
      return existing.getAttribute("name");
    }
    Element simpleType = xs("simpleType");
    String name = uniqueName(type.getSimpleName() + (withCode ? "Code" : ""));
    simpleType.setAttribute("name", name);
    Element restriction = xs("restriction");
    restriction.setAttribute("base", "xs:string");
    Set<String> values = new LinkedHashSet<>();
    // No value is read as no constant
    values.add("");
    for (Object constant : type.getEnumConstants()) {
      values.add(withCode ? ((IEnumHasCode) constant).getCode() : ((Enum<?>) constant).name());
    }
    for (String value : values) {
      Element enumeration = xs("enumeration");
      enumeration.setAttribute("value", StringUtils.defaultString(value));
      restriction.appendChild(enumeration);
    }
    simpleType.appendChild(restriction);
    enumTypes.put(key, simpleType);
    return name;
  }

  private Element simpleType(String name) {
    if (OPEN_TYPE.equals(name)) {
      Element complexType = xs("complexType");
      complexType.setAttribute("name", OPEN_TYPE);
      fill(complexType, new Content(List.of(), true));
      return complexType;
    }
    Element simpleType = xs("simpleType");
    simpleType.setAttribute("name", name);
    Element restriction = xs("restriction");
    restriction.setAttribute("base", "xs:string");
    Element pattern = xs("pattern");
    pattern.setAttribute(
        "value",
        switch (name) {
          case BOOLEAN_TYPE -> BOOLEAN_PATTERN;
          case INTEGER_TYPE, LONG_TYPE -> INTEGER_PATTERN;
          case NUMBER_TYPE -> NUMBER_PATTERN;
          case DATE_TYPE -> DATE_PATTERN;
          default -> throw new IllegalArgumentException("Unknown simple type " + name);
        });
    restriction.appendChild(pattern);
    simpleType.appendChild(restriction);
    return simpleType;
  }

  private Element annotation(String documentation) {
    Element annotation = xs("annotation");
    Element text = xs("documentation");
    text.setTextContent(documentation);
    annotation.appendChild(text);
    return annotation;
  }

  private Element xs(String name) {
    return document.createElementNS(XSD, "xs:" + name);
  }
}
