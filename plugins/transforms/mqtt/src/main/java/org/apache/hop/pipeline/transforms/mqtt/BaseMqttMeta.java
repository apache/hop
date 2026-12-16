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

package org.apache.hop.pipeline.transforms.mqtt;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.ssl.MqttSslSettings;

/**
 * The broker connection that the MQTT Publisher and Subscriber share.
 *
 * <p>The XML keys are those of the MQTT transforms of the external hop-plugins project, so their
 * pipelines load unchanged.
 */
@Getter
@Setter
public abstract class BaseMqttMeta<T extends ITransform, D extends ITransformData>
    extends BaseTransformMeta<T, D> {

  private static final Class<?> PKG = BaseMqttMeta.class;

  /** Parent of the widgets in the MQTT Publisher and Subscriber dialogs. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "MQTT_TRANSFORM_OPTIONS";

  public static final String WIDGET_BROKER = "MQTT_BROKER";
  public static final String WIDGET_CLIENT_ID = "MQTT_CLIENT_ID";
  public static final String WIDGET_MQTT_VERSION = "MQTT_VERSION";
  public static final String WIDGET_QOS = "MQTT_QOS";
  public static final String WIDGET_TIMEOUT = "MQTT_TIMEOUT";
  public static final String WIDGET_REQUIRES_AUTH = "MQTT_REQUIRES_AUTH";
  public static final String WIDGET_USERNAME = "MQTT_USERNAME";
  public static final String WIDGET_PASSWORD = "MQTT_PASSWORD";

  /** Tab names, with the package so the subclasses in other packages land in the same tabs. */
  public static final String TAB_GENERAL =
      "i18n:org.apache.hop.pipeline.transforms.mqtt:BaseMqttMeta.Tab.General";

  public static final String TAB_GENERAL_ORDER = "0100";
  public static final String TAB_AUTHENTICATION =
      "i18n:org.apache.hop.pipeline.transforms.mqtt:BaseMqttMeta.Tab.Authentication";
  public static final String TAB_AUTHENTICATION_ORDER = "0800";

  /** The TLS tab is not an annotated group: the dialogs add it for {@link MqttSslSettings}. */
  public static final String TAB_TLS_ORDER = "0900";

  public static final String DEFAULT_TIMEOUT = "30";
  public static final String DEFAULT_QOS = "0";

  @GuiWidgetElement(
      id = WIDGET_BROKER,
      order = "0100",
      type = GuiElementType.TEXT,
      label = "i18n::BaseMqttMeta.Broker.Label",
      toolTip = "i18n::BaseMqttMeta.Broker.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "BROKER")
  private String broker;

  @GuiWidgetElement(
      id = WIDGET_CLIENT_ID,
      order = "0200",
      type = GuiElementType.TEXT,
      label = "i18n::BaseMqttMeta.ClientId.Label",
      toolTip = "i18n::BaseMqttMeta.ClientId.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "CLIENT_ID")
  private String clientId;

  /**
   * The protocol version. Transforms of the external hop-plugins project have none and speak MQTT
   * 3.1.1, as they did there.
   */
  @GuiWidgetElement(
      id = WIDGET_MQTT_VERSION,
      order = "0250",
      type = GuiElementType.COMBO,
      variables = false,
      label = "i18n::BaseMqttMeta.MqttVersion.Label",
      toolTip = "i18n::BaseMqttMeta.MqttVersion.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "MQTT_VERSION", storeWithCode = true)
  private MqttVersion mqttVersion = MqttVersion.MQTT_3;

  @GuiWidgetElement(
      id = WIDGET_QOS,
      order = "0600",
      type = GuiElementType.COMBO,
      comboValuesMethod = "getQosValues",
      label = "i18n::BaseMqttMeta.Qos.Label",
      toolTip = "i18n::BaseMqttMeta.Qos.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "QOS")
  private String qos = DEFAULT_QOS;

  /** Connection timeout in seconds. */
  @GuiWidgetElement(
      id = WIDGET_TIMEOUT,
      order = "0700",
      type = GuiElementType.TEXT,
      label = "i18n::BaseMqttMeta.Timeout.Label",
      toolTip = "i18n::BaseMqttMeta.Timeout.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(key = "TIMEOUT")
  private String timeout = DEFAULT_TIMEOUT;

  @GuiWidgetElement(
      id = WIDGET_REQUIRES_AUTH,
      order = "0100",
      type = GuiElementType.CHECKBOX,
      label = "i18n::BaseMqttMeta.RequiresAuth.Label",
      toolTip = "i18n::BaseMqttMeta.RequiresAuth.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_AUTHENTICATION,
      groupOrder = TAB_AUTHENTICATION_ORDER)
  @HopMetadataProperty(key = "REQUIRES_AUTH")
  private boolean requiresAuth;

  @GuiWidgetElement(
      id = WIDGET_USERNAME,
      order = "0200",
      type = GuiElementType.TEXT,
      label = "i18n::BaseMqttMeta.Username.Label",
      toolTip = "i18n::BaseMqttMeta.Username.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_AUTHENTICATION,
      groupOrder = TAB_AUTHENTICATION_ORDER)
  @HopMetadataProperty(key = "USERNAME")
  private String username;

  @GuiWidgetElement(
      id = WIDGET_PASSWORD,
      order = "0300",
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::BaseMqttMeta.Password.Label",
      toolTip = "i18n::BaseMqttMeta.Password.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_AUTHENTICATION,
      groupOrder = TAB_AUTHENTICATION_ORDER)
  @HopMetadataProperty(key = "PASSWORD", password = true)
  private String password;

  @HopMetadataProperty(key = "SSL")
  private MqttSslSettings ssl = new MqttSslSettings();

  protected BaseMqttMeta() {}

  /** A copy that does not share the TLS settings with this transform. */
  @Override
  public Object clone() {
    BaseMqttMeta<?, ?> copy = (BaseMqttMeta<?, ?>) super.clone();
    copy.ssl = new MqttSslSettings(getSsl());
    return copy;
  }

  /** The TLS settings, never null: a pipeline without an SSL element reads as no files. */
  public MqttSslSettings getSsl() {
    if (ssl == null) {
      ssl = new MqttSslSettings();
    }
    return ssl;
  }

  /** The values of the QoS combo. Used by the dialog through {@code comboValuesMethod}. */
  public List<String> getQosValues(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of("0", "1", "2");
  }

  /** Adds the remarks about the connection settings. */
  protected void checkConnection(List<ICheckResult> remarks, TransformMeta transformMeta) {
    error(remarks, transformMeta, Utils.isEmpty(broker), "BaseMqttMeta.Check.InvalidBroker");
    error(remarks, transformMeta, Utils.isEmpty(clientId), "BaseMqttMeta.Check.InvalidClientID");
    error(
        remarks,
        transformMeta,
        Utils.isEmpty(timeout),
        "BaseMqttMeta.Check.InvalidConnectionTimeout");
    error(remarks, transformMeta, Utils.isEmpty(qos), "BaseMqttMeta.Check.InvalidQOS");
    if (requiresAuth) {
      error(remarks, transformMeta, Utils.isEmpty(username), "BaseMqttMeta.Check.InvalidUsername");
      error(remarks, transformMeta, Utils.isEmpty(password), "BaseMqttMeta.Check.InvalidPassword");
    }
  }

  protected static void error(
      List<ICheckResult> remarks, TransformMeta transformMeta, boolean condition, String key) {
    if (condition) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR, BaseMessages.getString(PKG, key), transformMeta));
    }
  }
}
