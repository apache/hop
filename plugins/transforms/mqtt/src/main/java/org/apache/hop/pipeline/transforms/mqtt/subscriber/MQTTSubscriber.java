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

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;
import org.apache.hop.pipeline.transforms.mqtt.MqttMessageCodec;
import org.apache.hop.pipeline.transforms.mqtt.client.IMqttMessageHandler;
import org.apache.hop.pipeline.transforms.mqtt.client.MqttConnections;
import org.apache.hop.pipeline.transforms.mqtt.subscriber.MQTTSubscriberData.ReceivedMessage;

/**
 * Subscribes in {@link #init()}, so it listens before the other transforms of the pipeline start,
 * and outputs a row with the topic and the message for every message that arrives.
 *
 * <p>The MQTT client hands the messages over through a bounded queue. When the transforms after
 * this one fall behind, the queue fills up and the client stops reading from the broker.
 */
public class MQTTSubscriber extends BaseTransform<MQTTSubscriberMeta, MQTTSubscriberData> {

  private static final Class<?> PKG = MQTTSubscriberMeta.class;

  /** Messages waiting for the transform's thread before the MQTT client is held up. */
  private static final int QUEUE_SIZE = 10_000;

  /** How long to wait for a message before checking for a stop or the end of the duration. */
  private static final long POLL_MILLIS = 100;

  public MQTTSubscriber(
      TransformMeta transformMeta,
      MQTTSubscriberMeta meta,
      MQTTSubscriberData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    if (!super.init()) {
      return false;
    }
    try {
      data.messageType = ValueMetaFactory.getIdForValueMeta(meta.getEffectiveMessageType());
      data.allowObjects = meta.isAllowReadObjectMessageType();
      if (ValueMetaFactory.createValueMeta(data.messageType).isSerializableType()
          && !data.allowObjects) {
        throw new HopException(
            BaseMessages.getString(PKG, "MQTTSubscriber.Error.ObjectsNotAllowed"));
      }

      data.topics = meta.getTopicList().stream().map(this::resolve).toList();
      if (data.topics.isEmpty()) {
        throw new HopException(BaseMessages.getString(PKG, "MQTTSubscriber.Error.NoTopics"));
      }
      data.qos = MqttConnections.qos(resolve(meta.getQos()));

      long seconds = Const.toLong(resolve(meta.getExecuteForDuration()), -1L);
      if (seconds < 0) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "MQTTSubscriber.Error.WrongDuration", meta.getExecuteForDuration()));
      }
      data.deadline = seconds == 0 ? 0 : System.currentTimeMillis() + seconds * 1000L;

      data.outputRowMeta = new RowMeta();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
      data.messages = new ArrayBlockingQueue<>(QUEUE_SIZE);

      connect();
      return true;
    } catch (HopException e) {
      logError(e.getMessage(), e);
      disconnect();
      return false;
    }
  }

  private void connect() throws HopException {
    data.connectionLost = null;
    data.connection =
        MqttConnections.create(meta, this, meta.getKeepAliveInterval(), new MessageHandler());
    logBasic(
        BaseMessages.getString(
            BaseMqttMeta.class,
            "MqttConnection.Log.Connecting",
            resolve(meta.getBroker()),
            resolve(meta.getClientId()),
            meta.getMqttVersion().getDescription()));
    data.connection.connect();
    data.connection.subscribe(data.topics, data.qos);
    logBasic(
        BaseMessages.getString(
            BaseMqttMeta.class,
            "MqttConnection.Log.Subscribed",
            resolve(meta.getClientId()),
            String.join(", ", data.topics)));
  }

  @Override
  public boolean processRow() throws HopException {
    if (isStopped()) {
      finish();
      return false;
    }
    if (data.deadline > 0 && System.currentTimeMillis() >= data.deadline) {
      // Messages that arrived in time still go out.
      finish();
      return false;
    }
    if (data.connectionLost != null) {
      reconnect();
    }

    ReceivedMessage message;
    try {
      message = data.messages.poll(POLL_MILLIS, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      finish();
      return false;
    }
    if (message != null) {
      putMessage(message);
    }
    return true;
  }

  /** One attempt to get back to the broker, as the transform always did. */
  private void reconnect() throws HopException {
    logBasic(
        BaseMessages.getString(
            PKG, "MQTTSubscriber.Log.ConnectionLost", String.valueOf(data.connectionLost)));
    disconnect();
    try {
      connect();
    } catch (HopException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "MQTTSubscriber.Error.ReconnectFailed"), e);
    }
  }

  private void putMessage(ReceivedMessage message) throws HopException {
    Object[] row = RowDataUtil.allocateRowData(data.outputRowMeta.size());
    row[0] = message.topic();
    try {
      row[1] = MqttMessageCodec.fromBytes(message.payload(), data.messageType, data.allowObjects);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw e;
      }
      row[1] = null;
      putError(
          data.outputRowMeta, row, 1, e.getMessage(), MQTTSubscriberMeta.FIELD_MESSAGE, "MQTT002");
      return;
    }
    incrementLinesInput();
    putRow(data.outputRowMeta, row);
  }

  /** Stops listening, then outputs what already arrived. */
  private void finish() throws HopException {
    disconnect();
    if (data.messages != null && !isStopped()) {
      ReceivedMessage message;
      while ((message = data.messages.poll()) != null) {
        putMessage(message);
      }
    }
    setOutputDone();
  }

  @Override
  public void dispose() {
    disconnect();
    super.dispose();
  }

  @Override
  public void stopRunning() throws HopException {
    disconnect();
    super.stopRunning();
  }

  private synchronized void disconnect() {
    if (data.connection != null) {
      logDetailed(BaseMessages.getString(BaseMqttMeta.class, "MqttConnection.Log.Disconnecting"));
      data.connection.close();
      data.connection = null;
    }
  }

  /** Runs on the MQTT client's thread: only queues. */
  private class MessageHandler implements IMqttMessageHandler {
    @Override
    public void messageArrived(String topic, byte[] payload) throws InterruptedException {
      ReceivedMessage message = new ReceivedMessage(topic, payload);
      while (!isStopped()) {
        if (data.messages.offer(message, POLL_MILLIS, TimeUnit.MILLISECONDS)) {
          return;
        }
      }
    }

    @Override
    public void connectionLost(Throwable cause) {
      data.connectionLost = cause == null ? new IllegalStateException("connection lost") : cause;
    }
  }
}
