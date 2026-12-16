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

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;

/** MQTT 5 with the Eclipse Paho MQTTv5 client. */
public class MqttV5Connection implements IMqttConnection {
  private static final Class<?> PKG = BaseMqttMeta.class;

  /** Reason codes from 0x80 up are failures. */
  private static final int FIRST_FAILURE_REASON_CODE = 0x80;

  private final MqttConnectionSettings settings;
  private final IMqttMessageHandler handler;
  private MqttClient client;
  private volatile boolean closing;

  public MqttV5Connection(MqttConnectionSettings settings, IMqttMessageHandler handler) {
    this.settings = settings;
    this.handler = handler;
  }

  @Override
  public void connect() throws HopException {
    try {
      client = new MqttClient(settings.broker(), settings.clientId(), new MemoryPersistence());
      MqttConnectionOptions options = new MqttConnectionOptions();
      options.setCleanStart(true);
      options.setConnectionTimeout(settings.timeoutSeconds());
      options.setKeepAliveInterval(settings.keepAliveSeconds());
      if (settings.username() != null) {
        options.setUserName(settings.username());
        options.setPassword(
            settings.password() == null
                ? new byte[0]
                : settings.password().getBytes(StandardCharsets.UTF_8));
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
    MqttSubscription[] subscriptions = new MqttSubscription[topics.size()];
    for (int i = 0; i < subscriptions.length; i++) {
      subscriptions[i] = new MqttSubscription(topics.get(i), qos);
    }
    try {
      IMqttToken token = client.subscribe(subscriptions);
      int[] reasonCodes = token.getReasonCodes();
      for (int i = 0; reasonCodes != null && i < reasonCodes.length && i < topics.size(); i++) {
        if (reasonCodes[i] >= FIRST_FAILURE_REASON_CODE) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "MqttConnection.Error.SubscriptionRefused", topics.get(i)));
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
    public void disconnected(MqttDisconnectResponse response) {
      if (!closing) {
        handler.connectionLost(response.getException());
      }
    }

    @Override
    public void mqttErrorOccurred(MqttException exception) {
      if (!closing) {
        handler.connectionLost(exception);
      }
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws Exception {
      handler.messageArrived(topic, message.getPayload());
    }

    @Override
    public void deliveryComplete(IMqttToken token) {
      // publish() waits for delivery itself.
    }

    @Override
    public void connectComplete(boolean reconnect, String serverUri) {
      // Connecting is synchronous: nothing to do.
    }

    @Override
    public void authPacketArrived(int reasonCode, MqttProperties properties) {
      // Enhanced authentication is not used.
    }
  }
}
