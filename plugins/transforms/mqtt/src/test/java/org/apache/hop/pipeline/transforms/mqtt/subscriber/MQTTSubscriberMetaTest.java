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

package org.apache.hop.pipeline.transforms.mqtt.subscriber;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

/** The XML of the MQTT Subscriber must stay readable and written the way hop-plugins did. */
class MQTTSubscriberMetaTest {

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static MQTTSubscriberMeta load(Node transformNode) throws Exception {
    MQTTSubscriberMeta meta = new MQTTSubscriberMeta();
    meta.loadXml(transformNode, new MemoryMetadataProvider());
    return meta;
  }

  private static Node transformNode(String xml) throws Exception {
    return XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), TransformMeta.XML_TAG);
  }

  private static Node resourceNode(String resource) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlFile(MQTTSubscriberMetaTest.class.getResourceAsStream(resource)),
        TransformMeta.XML_TAG);
  }

  private static String wrap(String xml) {
    return XmlHandler.openTag(TransformMeta.XML_TAG)
        + xml
        + XmlHandler.closeTag(TransformMeta.XML_TAG);
  }

  @Test
  void readsTransformsOfTheExternalPlugin() throws Exception {
    MQTTSubscriberMeta meta = load(resourceNode("/mqtt-subscriber-legacy.xml"));

    assertEquals("ssl://broker.example.com:8883", meta.getBroker());
    assertEquals(List.of("sensors/+/temperature", "alerts/#"), meta.getTopicList());
    assertEquals("Integer", meta.getMessageType());
    assertEquals("hop-subscriber", meta.getClientId());
    assertEquals("20", meta.getTimeout());
    assertEquals("1", meta.getQos());
    assertEquals("45", meta.getKeepAliveInterval());
    assertEquals("10", meta.getExecuteForDuration());
    assertTrue(meta.isRequiresAuth());
    assertEquals("hop", meta.getUsername());
    assertEquals("String", meta.getPassword());
    assertTrue(meta.isAllowReadObjectMessageType());
    assertEquals("/certs/ca.pem", meta.getSsl().getCaFile());
    assertEquals("/certs/client.pem", meta.getSsl().getCertFile());
    assertEquals("/certs/client.key", meta.getSsl().getKeyFile());
    assertEquals("key-secret", meta.getSsl().getKeyFilePassword());
  }

  @Test
  void readsATransformWithoutAuthenticationOrSsl() throws Exception {
    MQTTSubscriberMeta meta =
        load(
            transformNode(
                wrap(
                    "<BROKER>tcp://localhost:1883</BROKER><TOPICS>hop</TOPICS>"
                        + "<CLIENT_ID>hop</CLIENT_ID><TIMEOUT>30</TIMEOUT><QOS>0</QOS>"
                        + "<KEEP_ALIVE>60</KEEP_ALIVE><EXECUTE_FOR_DURATION>5</EXECUTE_FOR_DURATION>"
                        + "<REQUIRES_AUTH>false</REQUIRES_AUTH><READ_OBJECTS>false</READ_OBJECTS>")));

    assertEquals(List.of("hop"), meta.getTopicList());
    // Without a message type the messages are strings.
    assertEquals("String", meta.getMessageType());
    assertFalse(meta.isRequiresAuth());
    assertFalse(meta.isAllowReadObjectMessageType());
  }

  @Test
  void writesTheTagsOfTheExternalPlugin() throws Exception {
    MQTTSubscriberMeta meta = load(resourceNode("/mqtt-subscriber-legacy.xml"));

    Node node = transformNode(wrap(meta.getXml()));
    assertEquals("ssl://broker.example.com:8883", XmlHandler.getTagValue(node, "BROKER"));
    assertEquals("sensors/+/temperature,alerts/#", XmlHandler.getTagValue(node, "TOPICS"));
    assertEquals("Integer", XmlHandler.getTagValue(node, "MESSAGE_TYPE"));
    assertEquals("hop-subscriber", XmlHandler.getTagValue(node, "CLIENT_ID"));
    assertEquals("20", XmlHandler.getTagValue(node, "TIMEOUT"));
    assertEquals("1", XmlHandler.getTagValue(node, "QOS"));
    assertEquals("45", XmlHandler.getTagValue(node, "KEEP_ALIVE"));
    assertEquals("10", XmlHandler.getTagValue(node, "EXECUTE_FOR_DURATION"));
    assertTrue(Const.toBoolean(XmlHandler.getTagValue(node, "REQUIRES_AUTH")));
    assertEquals("hop", XmlHandler.getTagValue(node, "USERNAME"));
    assertEquals(
        "Encrypted 2be98afc86aa7f2e4cb799d64cc9ba1dd", XmlHandler.getTagValue(node, "PASSWORD"));
    assertTrue(Const.toBoolean(XmlHandler.getTagValue(node, "READ_OBJECTS")));
    Node ssl = XmlHandler.getSubNode(node, "SSL");
    assertNotNull(ssl);
    assertEquals("/certs/ca.pem", XmlHandler.getTagValue(ssl, "CA_FILE"));
    assertEquals("/certs/client.pem", XmlHandler.getTagValue(ssl, "CERT_FILE"));
    assertEquals("/certs/client.key", XmlHandler.getTagValue(ssl, "KEY_FILE"));
    assertNotNull(XmlHandler.getTagValue(ssl, "KEY_FILE_PASS"));
  }

  @Test
  void readsWhatItWrites() throws Exception {
    MQTTSubscriberMeta meta = load(resourceNode("/mqtt-subscriber-legacy.xml"));
    String xml = meta.getXml();

    MQTTSubscriberMeta copy = load(transformNode(wrap(xml)));
    assertEquals(xml, copy.getXml());
    assertEquals(List.of("sensors/+/temperature", "alerts/#"), copy.getTopicList());
    assertEquals("String", copy.getPassword());
  }

  @Test
  void outputsTheTopicAndTheMessageOfTheChosenType() throws Exception {
    MQTTSubscriberMeta meta = load(resourceNode("/mqtt-subscriber-legacy.xml"));
    IRowMeta rowMeta = new RowMeta();
    meta.getFields(rowMeta, "subscriber", null, null, new Variables(), null);

    assertEquals(2, rowMeta.size());
    assertEquals("Topic", rowMeta.getValueMeta(0).getName());
    assertEquals(IValueMeta.TYPE_STRING, rowMeta.getValueMeta(0).getType());
    assertEquals("Message", rowMeta.getValueMeta(1).getName());
    assertEquals(IValueMeta.TYPE_INTEGER, rowMeta.getValueMeta(1).getType());
  }
}
