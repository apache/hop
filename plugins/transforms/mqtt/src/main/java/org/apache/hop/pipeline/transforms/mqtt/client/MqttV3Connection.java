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

import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/** MQTT 3.1.1 (falling back to 3.1) with the Eclipse Paho MQTTv3 client. */
public class MqttV3Connection implements IMqttConnection {
  private static final Class<?> PKG = BaseMqttMeta.class;

  /** The granted QoS a broker returns for a subscription it refuses. */
  private static final int SUBSCRIPTION_REFUSED = 0x80;

  private final MqttConnectionSettings settings;
  private final IMqttMessageHandler handler;
  private MqttClient client;
  private volatile boolean closing;

  public MqttV3Connection(MqttConnectionSettings settings, IMqttMessageHandler handler) {
    this.settings = settings;
    this.handler = handler;
  }

  @Override
  public void connect() throws HopException {
    try {
      // In memory: the default file persistence leaves folders in the working directory.
      client = new MqttClient(settings.broker(), settings.clientId(), new MemoryPersistence());
      MqttConnectOptions options = new MqttConnectOptions();
      options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_DEFAULT);
      options.setCleanSession(true);
      options.setConnectionTimeout(settings.timeoutSeconds());
      options.setKeepAliveInterval(settings.keepAliveSeconds());
      if (settings.username() != null) {
        options.setUserName(settings.username());
        options.setPassword(
            settings.password() == null ? new char[0] : settings.password().toCharArray());
      }
      if (settings.socketFactory() != null) {
        options.setSocketFactory(settings.socketFactory());
      }
      if (handler != null) {
        client.setCallback(new Callback());
      }
      client.connect(options);
    } catch (MqttException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "MqttConnection.Error.Connect", settings.broker()), e);
    }
  }

  @Override
  public void subscribe(List<String> topics, int qos) throws HopException {
    String[] filters = topics.toArray(new String[0]);
    int[] qoss = new int[filters.length];
    Arrays.fill(qoss, qos);
    try {
      IMqttToken token = client.subscribeWithResponse(filters, qoss);
      int[] granted = token.getGrantedQos();
      for (int i = 0; granted != null && i < granted.length && i < filters.length; i++) {
        if (granted[i] == SUBSCRIPTION_REFUSED) {
          throw new HopException(
              BaseMessages.getString(PKG, "MqttConnection.Error.SubscriptionRefused", filters[i]));
        }
      }
    } catch (MqttException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "MqttConnection.Error.Subscribe", String.join(", ", topics)),
          e);
    }
  }

  @Override
  public void publish(String topic, byte[] payload, int qos) throws HopException {
    MqttMessage message = new MqttMessage(payload);
    message.setQos(qos);
    try {
      client.publish(topic, message);
    } catch (MqttException e) {
      throw new HopException(BaseMessages.getString(PKG, "MqttConnection.Error.Publish", topic), e);
    }
  }

  @Override
  public boolean isConnected() {
    return client != null && client.isConnected();
  }

  @Override
  public void close() {
    closing = true;
    if (client == null) {
      return;
    }
    try {
      if (client.isConnected()) {
        client.disconnect();
      }
    } catch (MqttException e) {
      // Closing below drops the connection anyway.
    }
    try {
      client.close();
    } catch (MqttException e) {
      // Nothing left to release.
    }
    client = null;
  }

  private class Callback implements MqttCallback {
    @Override
    public void connectionLost(Throwable cause) {
      if (!closing) {
        handler.connectionLost(cause);
      }
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
      handler.messageArrived(topic, message.getPayload());
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
      // publish() waits for delivery itself.
    }
  }
}
