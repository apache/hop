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

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.BaseMqttMeta;

/**
 * Publishes the value of a field as a message to a topic of an MQTT broker.
 *
 * <p>The plugin ID and the XML keys are those of the MQTT Publisher of the external hop-plugins
 * project, so its pipelines load unchanged.
 */
@Transform(
    id = "MQTTPublisherMeta",
    image = "mqtt-publisher.svg",
    name = "i18n::MQTTPublisher.Name",
    description = "i18n::MQTTPublisher.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Output",
    keywords = "i18n::MQTTPublisher.Keywords",
    documentationUrl = "/pipeline/transforms/mqttpublisher.html")
@GuiPlugin
@Getter
@Setter
public class MQTTPublisherMeta extends BaseMqttMeta<MQTTPublisher, MQTTPublisherData> {

  public static final String WIDGET_TOPIC = "MQTT_PUBLISHER_TOPIC";
  public static final String WIDGET_TOPIC_IS_FROM_FIELD = "MQTT_PUBLISHER_TOPIC_IS_FROM_FIELD";
  public static final String WIDGET_FIELD = "MQTT_PUBLISHER_FIELD";

  /** The topic, or with {@link #topicIsFromField} the name of the field that holds it. */
  @GuiWidgetElement(
      id = WIDGET_TOPIC,
      order = "0300",
      type = GuiElementType.COMBO,
      label = "i18n::MQTTPublisherMeta.Topic.Label",
      toolTip = "i18n::MQTTPublisherMeta.Topic.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "TOPIC")
  private String topic;

  @GuiWidgetElement(
      id = WIDGET_TOPIC_IS_FROM_FIELD,
      order = "0400",
      type = GuiElementType.CHECKBOX,
      label = "i18n::MQTTPublisherMeta.TopicIsFromField.Label",
      toolTip = "i18n::MQTTPublisherMeta.TopicIsFromField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "TOPIC_IS_FROM_FIELD")
  private boolean topicIsFromField;

  /** The field with the message to publish. */
  @GuiWidgetElement(
      id = WIDGET_FIELD,
      order = "0500",
      type = GuiElementType.COMBO,
      label = "i18n::MQTTPublisherMeta.Field.Label",
      toolTip = "i18n::MQTTPublisherMeta.Field.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "FIELD")
  private String field;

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
    error(remarks, transformMeta, Utils.isEmpty(topic), "BaseMqttMeta.Check.InvalidTopic");
    error(remarks, transformMeta, Utils.isEmpty(field), "BaseMqttMeta.Check.InvalidField");
  }
}
