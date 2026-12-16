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

import java.util.List;
import org.apache.hop.core.exception.HopException;

/** A connection to an MQTT broker, whatever the protocol version. */
public interface IMqttConnection {

  /** Connects to the broker. Messages for subscribed topics go to the handler. */
  void connect() throws HopException;

  /**
   * Subscribes to topic filters, with the same QoS for all of them.
   *
   * @throws HopException when the broker refuses one of them
   */
  void subscribe(List<String> topics, int qos) throws HopException;

  /** Publishes a message and waits until the broker has it, as far as the QoS asks. */
  void publish(String topic, byte[] payload, int qos) throws HopException;

  boolean isConnected();

  /** Disconnects and releases the client. Safe to call more than once. */
  void close();
}
