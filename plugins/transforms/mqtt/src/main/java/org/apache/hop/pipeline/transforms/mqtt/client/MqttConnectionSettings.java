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

import javax.net.SocketFactory;
import org.apache.hop.pipeline.transforms.mqtt.MqttVersion;

/**
 * What a connection needs, with every variable resolved.
 *
 * @param broker the broker URL
 * @param clientId the client ID
 * @param version the protocol version
 * @param timeoutSeconds the connection timeout, 0 to wait without limit
 * @param keepAliveSeconds the keep alive interval, 0 to switch it off
 * @param username the user name, or null to connect without one
 * @param password the password, or null
 * @param socketFactory the TLS socket factory, or null for the default one
 */
public record MqttConnectionSettings(
    String broker,
    String clientId,
    MqttVersion version,
    int timeoutSeconds,
    int keepAliveSeconds,
    String username,
    String password,
    SocketFactory socketFactory) {

  /** The keep alive interval of the MQTT clients when none is set: 60 seconds. */
  public static final int DEFAULT_KEEP_ALIVE = 60;
}
