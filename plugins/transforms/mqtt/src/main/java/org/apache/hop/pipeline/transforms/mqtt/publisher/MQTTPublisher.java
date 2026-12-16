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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;
import org.apache.hop.pipeline.transforms.mqtt.MqttMessageCodec;
import org.apache.hop.pipeline.transforms.mqtt.client.IMqttConnection;
import org.apache.hop.pipeline.transforms.mqtt.client.MqttConnections;

/** Publishes the message field of every row to the broker and passes the row on. */
public class MQTTPublisher extends BaseTransform<MQTTPublisherMeta, MQTTPublisherData> {

  private static final Class<?> PKG = MQTTPublisherMeta.class;

  public MQTTPublisher(
      TransformMeta transformMeta,
      MQTTPublisherMeta meta,
      MQTTPublisherData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      prepare(getInputRowMeta());
    }

    try {
      publish(row);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw e;
      }
      putError(getInputRowMeta(), row, 1, e.getMessage(), null, "MQTT001");
      return true;
    }
    putRow(getInputRowMeta(), row);
    return true;
  }

  /** Finds the fields and connects, on the first row: a pipeline without rows never connects. */
  private void prepare(IRowMeta inputRowMeta) throws HopException {
    String messageField = resolve(meta.getField());
    if (Utils.isEmpty(messageField)) {
      throw new HopException(BaseMessages.getString(PKG, "MQTTPublisher.Error.NoMessageField"));
    }
    data.messageFieldIndex = inputRowMeta.indexOfValue(messageField);
    if (data.messageFieldIndex < 0) {
      throw new HopException(
          BaseMessages.getString(PKG, "MQTTPublisher.Error.FieldNotFound", messageField));
    }
    data.messageValueMeta = inputRowMeta.getValueMeta(data.messageFieldIndex);

    String topic = resolve(meta.getTopic());
    if (Utils.isEmpty(topic)) {
      throw new HopException(BaseMessages.getString(PKG, "MQTTPublisher.Error.NoTopic"));
    }
    if (meta.isTopicIsFromField()) {
      data.topicFieldIndex = inputRowMeta.indexOfValue(topic);
      if (data.topicFieldIndex < 0) {
        throw new HopException(
            BaseMessages.getString(PKG, "MQTTPublisher.Error.TopicFieldNotFound", topic));
      }
      if (inputRowMeta.getValueMeta(data.topicFieldIndex).getType() != IValueMeta.TYPE_STRING) {
        throw new HopException(
            BaseMessages.getString(PKG, "MQTTPublisher.Error.TopicFieldNotString", topic));
      }
    } else {
      data.topic = topic;
    }

    data.qos = MqttConnections.qos(resolve(meta.getQos()));
    data.connection = MqttConnections.create(meta, this, null, null);
    logBasic(
        BaseMessages.getString(
            BaseMqttMeta.class,
            "MqttConnection.Log.Connecting",
            resolve(meta.getBroker()),
            resolve(meta.getClientId()),
            meta.getMqttVersion().getDescription()));
    data.connection.connect();
  }

  private void publish(Object[] row) throws HopException {
    Object value = row[data.messageFieldIndex];
    byte[] payload = MqttMessageCodec.toBytes(value, data.messageValueMeta);
    if (payload == null) {
      logDetailed(BaseMessages.getString(PKG, "MQTTPublisher.Log.NoMessage"));
      return;
    }
    String topic = data.topic;
    if (data.topicFieldIndex >= 0) {
      Object topicValue = row[data.topicFieldIndex];
      topic = topicValue == null ? null : getInputRowMeta().getString(row, data.topicFieldIndex);
      if (Utils.isEmpty(topic)) {
        logDetailed(BaseMessages.getString(PKG, "MQTTPublisher.Log.NoTopic"));
        return;
      }
    }
    if (isRowLevel()) {
      logRowlevel(
          BaseMessages.getString(
              PKG,
              "MQTTPublisher.Log.Publishing",
              topic,
              Integer.toString(data.qos),
              data.messageValueMeta.getString(value)));
    }
    IMqttConnection connection = data.connection;
    if (connection == null) {
      // Stopped from another thread.
      return;
    }
    connection.publish(topic, payload, data.qos);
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
      data.connection.close();
      data.connection = null;
    }
  }
}
