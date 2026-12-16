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

package org.apache.hop.pipeline.transforms.mqtt.ssl;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.util.Utils;
import org.apache.hop.metadata.api.HopMetadataProperty;

/**
 * The PEM files for a TLS connection to the broker. Stored in an {@code <SSL>} element, the way the
 * MQTT transforms of the external hop-plugins project wrote it.
 */
@GuiPlugin
@Getter
@Setter
public class MqttSslSettings {

  /** Parent of the TLS widgets, shown in their own tab of the MQTT transform dialogs. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "MQTT_SSL_OPTIONS";

  public static final String WIDGET_CA_FILE = "MQTT_SSL_CA_FILE";
  public static final String WIDGET_CERT_FILE = "MQTT_SSL_CERT_FILE";
  public static final String WIDGET_KEY_FILE = "MQTT_SSL_KEY_FILE";
  public static final String WIDGET_KEY_FILE_PASSWORD = "MQTT_SSL_KEY_FILE_PASSWORD";

  @GuiWidgetElement(
      id = WIDGET_CA_FILE,
      order = "0100",
      type = GuiElementType.FILENAME,
      label = "i18n::MqttSslSettings.CaFile.Label",
      toolTip = "i18n::MqttSslSettings.CaFile.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "CA_FILE")
  private String caFile;

  @GuiWidgetElement(
      id = WIDGET_CERT_FILE,
      order = "0200",
      type = GuiElementType.FILENAME,
      label = "i18n::MqttSslSettings.CertFile.Label",
      toolTip = "i18n::MqttSslSettings.CertFile.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "CERT_FILE")
  private String certFile;

  @GuiWidgetElement(
      id = WIDGET_KEY_FILE,
      order = "0300",
      type = GuiElementType.FILENAME,
      label = "i18n::MqttSslSettings.KeyFile.Label",
      toolTip = "i18n::MqttSslSettings.KeyFile.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "KEY_FILE")
  private String keyFile;

  /**
   * Decrypts an encrypted private key. The external plugin stored it in plain text: that still
   * loads, and it is encrypted the next time the pipeline is saved.
   */
  @GuiWidgetElement(
      id = WIDGET_KEY_FILE_PASSWORD,
      order = "0400",
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::MqttSslSettings.KeyFilePassword.Label",
      toolTip = "i18n::MqttSslSettings.KeyFilePassword.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID)
  @HopMetadataProperty(key = "KEY_FILE_PASS", password = true)
  private String keyFilePassword;

  public MqttSslSettings() {}

  public MqttSslSettings(MqttSslSettings settings) {
    this.caFile = settings.caFile;
    this.certFile = settings.certFile;
    this.keyFile = settings.keyFile;
    this.keyFilePassword = settings.keyFilePassword;
  }

  /**
   * @return true when no file is set: the JVM's trust store checks the broker, no client
   *     certificate is sent
   */
  public boolean isEmpty() {
    return Utils.isEmpty(caFile)
        && Utils.isEmpty(certFile)
        && Utils.isEmpty(keyFile)
        && Utils.isEmpty(keyFilePassword);
  }
}
