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

import java.util.Locale;
import javax.net.SocketFactory;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;
import org.apache.hop.pipeline.transforms.mqtt.MqttVersion;
import org.apache.hop.pipeline.transforms.mqtt.ssl.MqttSslSettings;
import org.apache.hop.pipeline.transforms.mqtt.ssl.MqttSslSocketFactory;

/** Creates the connection a transform asks for, with its variables resolved. */
public final class MqttConnections {
  private static final Class<?> PKG = BaseMqttMeta.class;

  private MqttConnections() {}

  /**
   * @param meta the transform settings
   * @param variables resolves the variables in the settings
   * @param keepAlive the keep alive interval as set, with variables, or null for the default
   * @param handler receives messages and a lost connection, or null for a publisher
   * @return the connection, not yet connected
   * @throws HopException when a setting is missing or not a number
   */
  public static IMqttConnection create(
      BaseMqttMeta<?, ?> meta, IVariables variables, String keepAlive, IMqttMessageHandler handler)
      throws HopException {
    MqttConnectionSettings settings = settings(meta, variables, keepAlive);
    if (settings.version() == MqttVersion.MQTT_5) {
      return new MqttV5Connection(settings, handler);
    }
    return new MqttV3Connection(settings, handler);
  }

  static MqttConnectionSettings settings(
      BaseMqttMeta<?, ?> meta, IVariables variables, String keepAlive) throws HopException {
    String broker = variables.resolve(meta.getBroker());
    if (Utils.isEmpty(broker)) {
      throw new HopException(BaseMessages.getString(PKG, "MqttConnection.Error.NoBroker"));
    }
    String clientId = variables.resolve(meta.getClientId());
    if (Utils.isEmpty(clientId)) {
      throw new HopException(BaseMessages.getString(PKG, "MqttConnection.Error.NoClientId"));
    }
    int timeout =
        seconds(
            variables.resolve(meta.getTimeout()),
            Integer.parseInt(BaseMqttMeta.DEFAULT_TIMEOUT),
            "MqttConnection.Error.WrongTimeout");
    int keepAliveSeconds =
        seconds(
            variables.resolve(keepAlive),
            MqttConnectionSettings.DEFAULT_KEEP_ALIVE,
            "MqttConnection.Error.WrongKeepAlive");

    String username = null;
    String password = null;
    if (meta.isRequiresAuth()) {
      username = variables.resolve(meta.getUsername());
      password = Const.NVL(variables.resolve(meta.getPassword()), "");
    }

    return new MqttConnectionSettings(
        broker,
        clientId,
        meta.getMqttVersion() == null ? MqttVersion.MQTT_3 : meta.getMqttVersion(),
        timeout,
        keepAliveSeconds,
        username,
        password,
        socketFactory(broker, meta.getSsl(), variables));
  }

  /** The TLS socket factory for an ssl:// or wss:// broker with PEM files, else null. */
  private static SocketFactory socketFactory(
      String broker, MqttSslSettings ssl, IVariables variables) throws HopException {
    String scheme = broker.toLowerCase(Locale.ROOT);
    if (!(scheme.startsWith("ssl:") || scheme.startsWith("wss:")) || ssl.isEmpty()) {
      // No files: the MQTT client uses the JVM's default TLS settings.
      return null;
    }
    return MqttSslSocketFactory.create(
        variables.resolve(ssl.getCaFile()),
        variables.resolve(ssl.getCertFile()),
        variables.resolve(ssl.getKeyFile()),
        variables.resolve(ssl.getKeyFilePassword()));
  }

  private static int seconds(String value, int defaultValue, String errorKey) throws HopException {
    if (Utils.isEmpty(value)) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      throw new HopException(BaseMessages.getString(PKG, errorKey, value), e);
    }
  }

  /**
   * @param value the QoS as set, with variables resolved
   * @return the QoS, 0 when none is set
   * @throws HopException when it is not 0, 1 or 2
   */
  public static int qos(String value) throws HopException {
    if (Utils.isEmpty(value)) {
      return 0;
    }
    try {
      int qos = Integer.parseInt(value.trim());
      if (qos >= 0 && qos <= 2) {
        return qos;
      }
    } catch (NumberFormatException e) {
      // Reported below.
    }
    throw new HopException(BaseMessages.getString(PKG, "MqttConnection.Error.WrongQos", value));
  }
}
