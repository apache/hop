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

package org.apache.hop.pipeline.transforms.mqtt.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.transforms.mqtt.MqttVersion;
import org.apache.hop.pipeline.transforms.mqtt.publisher.MQTTPublisherMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class MqttConnectionsTest {

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  private static MQTTPublisherMeta meta() {
    MQTTPublisherMeta meta = new MQTTPublisherMeta();
    meta.setBroker("tcp://${BROKER_HOST}:1883");
    meta.setClientId("${CLIENT}");
    meta.setUsername("${USER}");
    meta.setPassword("secret");
    return meta;
  }

  private static IVariables variables() {
    IVariables variables = new Variables();
    variables.setVariable("BROKER_HOST", "broker");
    variables.setVariable("CLIENT", "hop");
    variables.setVariable("USER", "hop-user");
    return variables;
  }

  @Test
  void resolvesTheSettings() throws Exception {
    MQTTPublisherMeta meta = meta();
    meta.setRequiresAuth(true);
    meta.setTimeout("12");

    MqttConnectionSettings settings = MqttConnections.settings(meta, variables(), "5");
    assertEquals("tcp://broker:1883", settings.broker());
    assertEquals("hop", settings.clientId());
    assertEquals(12, settings.timeoutSeconds());
    assertEquals(5, settings.keepAliveSeconds());
    assertEquals("hop-user", settings.username());
    assertEquals("secret", settings.password());
    assertNull(settings.socketFactory());
  }

  @Test
  void sendsNoUserWithoutAuthentication() throws Exception {
    MqttConnectionSettings settings = MqttConnections.settings(meta(), variables(), null);
    assertNull(settings.username());
    assertNull(settings.password());
    assertEquals(MqttConnectionSettings.DEFAULT_KEEP_ALIVE, settings.keepAliveSeconds());
  }

  @Test
  void usesTheDefaultTlsSettingsWithoutFiles() throws Exception {
    MQTTPublisherMeta meta = meta();
    meta.setBroker("ssl://broker:8883");
    assertNull(MqttConnections.settings(meta, variables(), null).socketFactory());

    // Only TLS brokers get the files.
    meta.setBroker("tcp://broker:1883");
    meta.getSsl().setCaFile("/does/not/exist.crt");
    assertNull(MqttConnections.settings(meta, variables(), null).socketFactory());

    meta.setBroker("ssl://broker:8883");
    assertThrows(HopException.class, () -> MqttConnections.settings(meta, variables(), null));
  }

  @Test
  void speaksMqtt3UnlessMqtt5IsChosen() throws Exception {
    MQTTPublisherMeta meta = meta();
    assertEquals(MqttVersion.MQTT_3, meta.getMqttVersion());
    assertInstanceOf(MqttV3Connection.class, MqttConnections.create(meta, variables(), null, null));

    meta.setMqttVersion(MqttVersion.MQTT_5);
    assertInstanceOf(MqttV5Connection.class, MqttConnections.create(meta, variables(), null, null));

    meta.setMqttVersion(null);
    assertNotNull(MqttConnections.create(meta, variables(), null, null));
  }

  @Test
  void refusesWrongNumbers() {
    MQTTPublisherMeta meta = meta();
    meta.setTimeout("soon");
    assertThrows(HopException.class, () -> MqttConnections.settings(meta, variables(), null));

    MQTTPublisherMeta noBroker = meta();
    noBroker.setBroker("");
    assertThrows(HopException.class, () -> MqttConnections.settings(noBroker, variables(), null));
  }

  @Test
  void acceptsQosZeroToTwo() throws Exception {
    assertEquals(0, MqttConnections.qos(""));
    assertEquals(0, MqttConnections.qos("0"));
    assertEquals(2, MqttConnections.qos(" 2 "));
    assertThrows(HopException.class, () -> MqttConnections.qos("3"));
    assertThrows(HopException.class, () -> MqttConnections.qos("high"));
  }
}
