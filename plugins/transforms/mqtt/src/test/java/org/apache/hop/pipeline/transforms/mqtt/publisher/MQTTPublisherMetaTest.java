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

package org.apache.hop.pipeline.transforms.mqtt.publisher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.MqttVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Node;

/** The XML of the MQTT Publisher must stay readable and written the way hop-plugins did. */
class MQTTPublisherMetaTest {

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static MQTTPublisherMeta load(Node transformNode) throws Exception {
    MQTTPublisherMeta meta = new MQTTPublisherMeta();
    meta.loadXml(transformNode, new MemoryMetadataProvider());
    return meta;
  }

  private static Node transformNode(String xml) throws Exception {
    return XmlHandler.getSubNode(XmlHandler.loadXmlString(xml), TransformMeta.XML_TAG);
  }

  private static Node resourceNode(String resource) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlFile(MQTTPublisherMetaTest.class.getResourceAsStream(resource)),
        TransformMeta.XML_TAG);
  }

  private static String wrap(String xml) {
    return XmlHandler.openTag(TransformMeta.XML_TAG)
        + xml
        + XmlHandler.closeTag(TransformMeta.XML_TAG);
  }

  @Test
  void readsTransformsOfTheExternalPlugin() throws Exception {
    MQTTPublisherMeta meta = load(resourceNode("/mqtt-publisher-legacy.xml"));

    assertEquals("ssl://broker.example.com:8883", meta.getBroker());
    assertEquals("topic_field", meta.getTopic());
    assertTrue(meta.isTopicIsFromField());
    assertEquals("message", meta.getField());
    assertEquals("hop-publisher", meta.getClientId());
    assertEquals("15", meta.getTimeout());
    assertEquals("2", meta.getQos());
    assertTrue(meta.isRequiresAuth());
    assertEquals("hop", meta.getUsername());
    assertEquals("String", meta.getPassword());
    assertEquals("/certs/ca.pem", meta.getSsl().getCaFile());
    assertEquals("/certs/client.pem", meta.getSsl().getCertFile());
    assertEquals("/certs/client.key", meta.getSsl().getKeyFile());
    assertEquals("key-secret", meta.getSsl().getKeyFilePassword());
  }

  @Test
  void readsATransformWithoutAuthenticationOrSsl() throws Exception {
    MQTTPublisherMeta meta =
        load(
            transformNode(
                wrap(
                    "<BROKER>tcp://localhost:1883</BROKER><TOPIC>hop</TOPIC>"
                        + "<TOPIC_IS_FROM_FIELD>N</TOPIC_IS_FROM_FIELD><FIELD>message</FIELD>"
                        + "<CLIENT_ID>hop</CLIENT_ID><TIMEOUT>30</TIMEOUT><QOS>0</QOS>"
                        + "<REQUIRES_AUTH>false</REQUIRES_AUTH>")));

    assertEquals("tcp://localhost:1883", meta.getBroker());
    assertFalse(meta.isTopicIsFromField());
    assertEquals("0", meta.getQos());
    assertFalse(meta.isRequiresAuth());
    assertNull(meta.getPassword());
    assertNull(meta.getSsl().getCaFile());
    assertNull(meta.getSsl().getKeyFilePassword());
  }

  @Test
  void writesTheTagsOfTheExternalPlugin() throws Exception {
    MQTTPublisherMeta meta = load(resourceNode("/mqtt-publisher-legacy.xml"));

    Node node = transformNode(wrap(meta.getXml()));
    assertEquals("ssl://broker.example.com:8883", XmlHandler.getTagValue(node, "BROKER"));
    assertEquals("topic_field", XmlHandler.getTagValue(node, "TOPIC"));
    assertTrue(Const.toBoolean(XmlHandler.getTagValue(node, "TOPIC_IS_FROM_FIELD")));
    assertEquals("message", XmlHandler.getTagValue(node, "FIELD"));
    assertEquals("hop-publisher", XmlHandler.getTagValue(node, "CLIENT_ID"));
    assertEquals("15", XmlHandler.getTagValue(node, "TIMEOUT"));
    assertEquals("2", XmlHandler.getTagValue(node, "QOS"));
    assertTrue(Const.toBoolean(XmlHandler.getTagValue(node, "REQUIRES_AUTH")));
    assertEquals("hop", XmlHandler.getTagValue(node, "USERNAME"));
    assertEquals(
        "Encrypted 2be98afc86aa7f2e4cb799d64cc9ba1dd", XmlHandler.getTagValue(node, "PASSWORD"));
    Node ssl = XmlHandler.getSubNode(node, "SSL");
    assertNotNull(ssl);
    assertEquals("/certs/ca.pem", XmlHandler.getTagValue(ssl, "CA_FILE"));
    assertEquals("/certs/client.pem", XmlHandler.getTagValue(ssl, "CERT_FILE"));
    assertEquals("/certs/client.key", XmlHandler.getTagValue(ssl, "KEY_FILE"));
    assertNotNull(XmlHandler.getTagValue(ssl, "KEY_FILE_PASS"));
  }

  @Test
  void readsWhatItWrites() throws Exception {
    MQTTPublisherMeta meta = load(resourceNode("/mqtt-publisher-legacy.xml"));
    String xml = meta.getXml();

    MQTTPublisherMeta copy = load(transformNode(wrap(xml)));
    assertEquals(xml, copy.getXml());
    assertEquals("String", copy.getPassword());
    assertEquals("key-secret", copy.getSsl().getKeyFilePassword());
  }

  @Test
  void speaksMqtt3UnlessTheTransformSaysOtherwise() throws Exception {
    assertEquals(MqttVersion.MQTT_3, new MQTTPublisherMeta().getMqttVersion());
    assertEquals(
        MqttVersion.MQTT_3, load(resourceNode("/mqtt-publisher-legacy.xml")).getMqttVersion());
  }

  @Test
  void writesAndReadsTheMqttVersion() throws Exception {
    MQTTPublisherMeta meta = load(resourceNode("/mqtt-publisher-legacy.xml"));
    meta.setMqttVersion(MqttVersion.MQTT_5);

    Node node = transformNode(wrap(meta.getXml()));
    assertEquals("MQTT_5", XmlHandler.getTagValue(node, "MQTT_VERSION"));
    assertEquals(MqttVersion.MQTT_5, load(node).getMqttVersion());
  }
}
