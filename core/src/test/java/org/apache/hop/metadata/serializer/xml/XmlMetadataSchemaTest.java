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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.xml.XMLConstants;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.SchemaFactory;
import javax.xml.validation.Validator;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataWrapper;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.classes.Field;
import org.apache.hop.metadata.serializer.xml.classes.Info;
import org.apache.hop.metadata.serializer.xml.classes.MetaData;
import org.apache.hop.metadata.serializer.xml.classes.TestEnum;
import org.apache.hop.metadata.serializer.xml.classes.WithListReference;
import org.apache.hop.metadata.serializer.xml.classes.WithMap;
import org.apache.hop.metadata.serializer.xml.classes.WithMapAsList;
import org.apache.hop.metadata.serializer.xml.classes.WithMapMap;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.xml.sax.ErrorHandler;
import org.xml.sax.SAXParseException;

class XmlMetadataSchemaTest {

  /** What a validator reports, one message per error. */
  private static List<String> validate(Document schema, String xml) throws Exception {
    Validator validator =
        SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI)
            .newSchema(new DOMSource(schema))
            .newValidator();
    List<String> errors = new ArrayList<>();
    validator.setErrorHandler(
        new ErrorHandler() {
          @Override
          public void warning(SAXParseException e) {
            // Not an error
          }

          @Override
          public void error(SAXParseException e) {
            errors.add(e.getMessage());
          }

          @Override
          public void fatalError(SAXParseException e) {
            errors.add(e.getMessage());
          }
        });
    validator.validate(new StreamSource(new StringReader(xml)));
    return errors;
  }

  /** Whether the validator found errors, and one of them names the text. */
  private static boolean mentions(List<String> errors, String text) {
    return !errors.isEmpty() && errors.stream().anyMatch(e -> e.contains(text));
  }

  private static Document schemaOf(Class<?> type) throws Exception {
    return XmlMetadataSchema.create().build(type, "meta", null);
  }

  private static MetaData metaData() {
    MetaData metaData = new MetaData();
    metaData.setFilename("filename.csv");
    metaData.setGroup("\"");
    metaData.setSeparator(",");
    metaData.getFields().add(new Field("a", "String", 50, -1, null, TestEnum.ONE));
    metaData.getFields().add(new Field("b", "Integer", 10, 0, "#;-#", null));
    metaData.getFields().get(1).setTestCode(2);
    metaData.setValues(Arrays.asList("v1", "v2"));
    metaData.setTestEnum(TestEnum.TWO);
    metaData.setInfo(new Info("aValue", "bValue"));
    return metaData;
  }

  private static String xmlOf(Object object) throws Exception {
    return XmlHandler.aroundTag("meta", XmlMetadataUtil.serializeObjectToXml(object));
  }

  @Test
  void whatTheSerializerWritesIsValid() throws Exception {
    WithMap withMap = new WithMap();
    withMap.getMappings().put(new WithMap.Key("k1", "k2"), new WithMap.Value("v1", "v2"));
    WithMapAsList withMapAsList = new WithMapAsList();
    WithMapAsList.Value value = new WithMapAsList.Value();
    value.setK("k");
    value.setV1("v1");
    withMapAsList.getMappings().put("k", value);
    WithMapMap withMapMap = new WithMapMap();
    withMapMap
        .getAttributesMap()
        .put("group", new java.util.HashMap<>(java.util.Map.of("key", "value")));
    WithListReference withListReference = new WithListReference();
    WithListReference.Step one = new WithListReference.Step("S1", "first", true);
    WithListReference.Step two = new WithListReference.Step("S2", "second", false);
    withListReference.getSteps().addAll(List.of(one, two));
    withListReference.getHops().add(new WithListReference.Hop(one, two));

    for (Object object :
        List.of(metaData(), withMap, withMapAsList, withMapMap, withListReference)) {
      String xml = xmlOf(object);
      assertEquals(List.of(), validate(schemaOf(object.getClass()), xml), xml);
    }
  }

  @Test
  void elementsMayComeInAnyOrder() throws Exception {
    Document schema = schemaOf(MetaData.class);
    Node meta = XmlHandler.loadXmlString(xmlOf(metaData()), "meta");
    List<Node> children = new ArrayList<>();
    for (Node child = meta.getFirstChild(); child != null; child = child.getNextSibling()) {
      children.add(child);
    }
    Collections.reverse(children);
    StringBuilder reversed = new StringBuilder("<meta>");
    for (Node child : children) {
      reversed.append(XmlHandler.formatNode(child));
    }
    reversed.append("</meta>");

    assertEquals(List.of(), validate(schema, reversed.toString()));
    MetaData read =
        XmlMetadataUtil.deSerializeFromXml(
            XmlHandler.loadXmlString(reversed.toString(), "meta"),
            MetaData.class,
            new MemoryMetadataProvider());
    assertEquals("filename.csv", read.getFilename());
    assertEquals(2, read.getFields().size());
  }

  @Test
  void anElementTheReaderIgnoresIsAnError() throws Exception {
    String xml =
        xmlOf(metaData()).replace("<filename>", "<filenam>").replace("</filename>", "</filenam>");

    List<String> errors = validate(schemaOf(MetaData.class), xml);

    assertEquals(1, errors.size(), errors.toString());
    assertTrue(errors.get(0).contains("filenam"), errors.toString());
    // The reader drops it without a word
    MetaData read =
        XmlMetadataUtil.deSerializeFromXml(
            XmlHandler.loadXmlString(xml, "meta"), MetaData.class, new MemoryMetadataProvider());
    assertEquals(null, read.getFilename());
  }

  @Test
  void numbersAndEnumerationsHoldWhatTheReaderReads() throws Exception {
    Document schema = schemaOf(MetaData.class);
    String good = xmlOf(metaData());
    String variableLength = good.replace("<length>50</length>", "<length>${LENGTH}</length>");
    String unknownConstant =
        good.replace("<test_enum>TWO</test_enum>", "<test_enum>FOUR</test_enum>");

    assertTrue(mentions(validate(schema, variableLength), "${LENGTH}"));
    assertTrue(mentions(validate(schema, unknownConstant), "FOUR"));
    // The reader can't read them either
    for (String xml : List.of(variableLength, unknownConstant)) {
      Node node = XmlHandler.loadXmlString(xml, "meta");
      assertThrows(
          Exception.class,
          () ->
              XmlMetadataUtil.deSerializeFromXml(
                  node, MetaData.class, new MemoryMetadataProvider()));
    }
    // An empty enumeration is no value
    assertEquals(
        List.of(), validate(schema, good.replace("<test_enum>TWO</test_enum>", "<test_enum/>")));
  }

  @Test
  void aBooleanHoldsWhatTheReaderTakesAsTrueOrFalse() throws Exception {
    Document schema = schemaOf(WithListReference.class);
    for (String value : List.of("Y", "N", "yes", "No", "true", "FALSE", "t", "f", "")) {
      String xml = steps(value);
      assertEquals(List.of(), validate(schema, xml), value);
    }
    // The reader takes these as false, whatever they were meant to say
    for (String value : List.of("1", "${ENABLED}", "on")) {
      assertTrue(mentions(validate(schema, steps(value)), "'" + value + "'"), value);
    }
  }

  private static String steps(String enabled) {
    return "<meta><steps><step><name>S1</name><enabled>"
        + enabled
        + "</enabled></step></steps></meta>";
  }

  /** A class whose plugin goes in its own element, inline, as a transform's. */
  public interface Plugin {}

  @Getter
  @Setter
  public static class Holder {
    @HopMetadataProperty private String name;

    @HopMetadataProperty(inline = true)
    private Plugin plugin;
  }

  @Getter
  @Setter
  public static class PluginA implements Plugin {
    @HopMetadataProperty private String a;
  }

  @Getter
  @Setter
  @HopMetadataWrapper(tag = "wrapped")
  public static class WrappedPlugin implements Plugin {
    @HopMetadataProperty private String w;
  }

  @Test
  void anInlinePluginIsOpenUnlessItsClassIsGiven() throws Exception {
    Holder holder = new Holder();
    holder.setName("h");
    PluginA plugin = new PluginA();
    plugin.setA("value");
    holder.setPlugin(plugin);
    String xml = xmlOf(holder);
    String unknown = xml.replace("<a>value</a>", "<b>value</b>");

    Document open = schemaOf(Holder.class);
    Document substituted =
        XmlMetadataSchema.create()
            .substitute(Plugin.class, PluginA.class)
            .build(Holder.class, "meta", null);

    assertEquals(List.of(), validate(open, xml));
    assertEquals(List.of(), validate(open, unknown));
    assertEquals(List.of(), validate(substituted, xml), xml);
    assertEquals(1, validate(substituted, unknown).size());
  }

  @Test
  void aWrappedInlinePluginIsInItsWrapper() throws Exception {
    Holder holder = new Holder();
    holder.setName("h");
    WrappedPlugin plugin = new WrappedPlugin();
    plugin.setW("value");
    holder.setPlugin(plugin);
    String xml = xmlOf(holder);
    Document schema =
        XmlMetadataSchema.create()
            .substitute(Plugin.class, WrappedPlugin.class)
            .build(Holder.class, "meta", null);

    assertTrue(xml.contains("<wrapped>"), xml);
    assertEquals(List.of(), validate(schema, xml), xml);
    assertEquals(1, validate(schema, "<meta><w>value</w></meta>").size());
  }
}
