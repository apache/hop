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

import java.util.List;
import java.util.concurrent.BlockingQueue;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transforms.mqtt.client.IMqttConnection;

public class MQTTSubscriberData extends BaseTransformData implements ITransformData {

  /** A message as it arrived, waiting for the transform's thread. */
  @SuppressWarnings("java:S6218") // a value holder, never compared or hashed
  record ReceivedMessage(String topic, byte[] payload) {}

  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  volatile IMqttConnection connection;

  IRowMeta outputRowMeta;
  int messageType;
  boolean allowObjects;
  List<String> topics;
  int qos;

  /** When to stop listening, in epoch milliseconds, or 0 to listen until the pipeline stops. */
  long deadline;

  /** Filled by the MQTT client's thread, emptied by the transform's thread. */
  BlockingQueue<ReceivedMessage> messages;

  /** Set by the MQTT client's thread when the broker went away. */
  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  volatile Throwable connectionLost;
}
