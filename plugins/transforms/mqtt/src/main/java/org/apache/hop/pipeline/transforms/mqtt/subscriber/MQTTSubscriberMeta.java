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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;

/**
 * Subscribes to topics of an MQTT broker and outputs a row with the topic and the message for every
 * message that arrives.
 *
 * <p>The plugin ID and the XML keys are those of the MQTT Subscriber of the external hop-plugins
 * project, so its pipelines load unchanged.
 */
@Transform(
    id = "MQTTSubscriberMeta",
    image = "mqtt-subscriber.svg",
    name = "i18n::MQTTSubscriber.Name",
    description = "i18n::MQTTSubscriber.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Input",
    keywords = "i18n::MQTTSubscriber.Keywords",
    documentationUrl = "/pipeline/transforms/mqttsubscriber.html")
@GuiPlugin
@Getter
@Setter
public class MQTTSubscriberMeta extends BaseMqttMeta<MQTTSubscriber, MQTTSubscriberData> {

  public static final String WIDGET_KEEP_ALIVE = "MQTT_SUBSCRIBER_KEEP_ALIVE";
  public static final String WIDGET_EXECUTE_FOR_DURATION = "MQTT_SUBSCRIBER_EXECUTE_FOR_DURATION";
  public static final String WIDGET_TOPICS = "MQTT_SUBSCRIBER_TOPICS";
  public static final String WIDGET_MESSAGE_TYPE = "MQTT_SUBSCRIBER_MESSAGE_TYPE";
  public static final String WIDGET_READ_OBJECTS = "MQTT_SUBSCRIBER_READ_OBJECTS";

  public static final String FIELD_TOPIC = "Topic";
  public static final String FIELD_MESSAGE = "Message";

  private static final String TAB_TOPICS = "i18n::MQTTSubscriberMeta.Tab.Topics";
  private static final String TAB_TOPICS_ORDER = "0200";

  /** Keep alive interval in seconds. */
  @GuiWidgetElement(
      id = WIDGET_KEEP_ALIVE,
      order = "0710",
      type = GuiElementType.TEXT,
      label = "i18n::MQTTSubscriberMeta.KeepAlive.Label",
      toolTip = "i18n::MQTTSubscriberMeta.KeepAlive.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "KEEP_ALIVE")
  private String keepAliveInterval = "60";

  /** How many seconds to listen before the transform stops. 0 listens until the pipeline stops. */
  @GuiWidgetElement(
      id = WIDGET_EXECUTE_FOR_DURATION,
      order = "0720",
      type = GuiElementType.TEXT,
      label = "i18n::MQTTSubscriberMeta.ExecuteForDuration.Label",
      toolTip = "i18n::MQTTSubscriberMeta.ExecuteForDuration.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "EXECUTE_FOR_DURATION")
  private String executeForDuration = "0";

  /** The topics to subscribe to, separated by commas. See {@link #getTopicList()}. */
  @GuiWidgetElement(
      id = WIDGET_TOPICS,
      order = "0100",
      type = GuiElementType.TEXT,
      label = "i18n::MQTTSubscriberMeta.Topics.Label",
      toolTip = "i18n::MQTTSubscriberMeta.Topics.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_TOPICS,
      groupOrder = TAB_TOPICS_ORDER)
  @HopMetadataProperty(key = "TOPICS")
  private String topics;

  /** The Hop data type the messages are read as, by its name: String, Integer, ... */
  @GuiWidgetElement(
      id = WIDGET_MESSAGE_TYPE,
      order = "0200",
      type = GuiElementType.COMBO,
      variables = false,
      comboValuesMethod = "getMessageTypes",
      label = "i18n::MQTTSubscriberMeta.MessageType.Label",
      toolTip = "i18n::MQTTSubscriberMeta.MessageType.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_TOPICS,
      groupOrder = TAB_TOPICS_ORDER)
  @HopMetadataProperty(key = "MESSAGE_TYPE")
  private String messageType = IValueMeta.getTypeDescription(IValueMeta.TYPE_STRING);

  /** Java deserialization of the messages, for message type Serializable. Off by default. */
  @GuiWidgetElement(
      id = WIDGET_READ_OBJECTS,
      order = "0300",
      type = GuiElementType.CHECKBOX,
      label = "i18n::MQTTSubscriberMeta.ReadObjects.Label",
      toolTip = "i18n::MQTTSubscriberMeta.ReadObjects.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_TOPICS,
      groupOrder = TAB_TOPICS_ORDER)
  @HopMetadataProperty(key = "READ_OBJECTS")
  private boolean allowReadObjectMessageType;

  /**
   * @return the topics to subscribe to, without blanks
   */
  public List<String> getTopicList() {
    List<String> list = new ArrayList<>();
    if (!Utils.isEmpty(topics)) {
      for (String topic : topics.split(",")) {
        if (!Utils.isEmpty(topic.trim())) {
          list.add(topic.trim());
        }
      }
    }
    return list;
  }

  /** The values of the message type combo. Used by the dialog through {@code comboValuesMethod}. */
  public List<String> getMessageTypes(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return Arrays.asList(ValueMetaFactory.getAllValueMetaNames());
  }

  /** The message type, String when none is set. */
  public String getEffectiveMessageType() {
    return Utils.isEmpty(messageType)
        ? IValueMeta.getTypeDescription(IValueMeta.TYPE_STRING)
        : messageType;
  }

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    inputRowMeta.clear();
    try {
      IValueMeta topic = ValueMetaFactory.createValueMeta(FIELD_TOPIC, IValueMeta.TYPE_STRING);
      topic.setOrigin(name);
      inputRowMeta.addValueMeta(topic);
      IValueMeta message =
          ValueMetaFactory.createValueMeta(
              FIELD_MESSAGE, ValueMetaFactory.getIdForValueMeta(getEffectiveMessageType()));
      message.setOrigin(name);
      inputRowMeta.addValueMeta(message);
    } catch (HopPluginException e) {
      throw new HopTransformException(e);
    }
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    checkConnection(remarks, transformMeta);
    error(remarks, transformMeta, getTopicList().isEmpty(), "BaseMqttMeta.Check.InvalidTopic");
  }
}
