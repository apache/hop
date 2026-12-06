/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.ui.core.config;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * UI-only projection of the OpenTelemetry run-configuration settings.
 *
 * <p>This class is NOT a serialized settings object. It only drives the grouped widgets of the
 * extra {@code OpenTelemetry} group in the standard pipeline/workflow run-configuration editors;
 * {@link OpenTelemetryRunConfigurationWidgets} reads from / writes to the standard {@code
 * configurationVariables} list of the run configuration (the {@code DescribedVariable} entries
 * under the {@code OTEL_*} keys below). Expressions are kept as entered and resolved at execution.
 */
@GuiPlugin(id = "OpenTelemetryRunConfigurationOptions")
@Getter
@Setter
public class OpenTelemetryRunConfigurationOptions {

  /** Parent id under which the widget elements of this projection are registered. */
  public static final String WIDGETS_PARENT_ID = "OpenTelemetryRunConfigurationOptions";

  /** The standard OTel SDK variable names edited by this projection. */
  public static final String OTEL_SDK_DISABLED = "OTEL_SDK_DISABLED";

  public static final String OTEL_SERVICE_NAME = "OTEL_SERVICE_NAME";
  public static final String OTEL_EXPORTER_OTLP_ENDPOINT = "OTEL_EXPORTER_OTLP_ENDPOINT";
  public static final String OTEL_EXPORTER_OTLP_PROTOCOL = "OTEL_EXPORTER_OTLP_PROTOCOL";
  public static final String OTEL_EXPORTER_OTLP_COMPRESSION = "OTEL_EXPORTER_OTLP_COMPRESSION";

  /** Widget ids of the projection; also used to map an edited widget back to its variable key. */
  public static final String WIDGET_ACTIVATION = "otel-activation";

  public static final String WIDGET_SERVICE_NAME = "otel-service-name";
  public static final String WIDGET_ENDPOINT = "otel-endpoint";
  public static final String WIDGET_PROTOCOL = "otel-protocol";
  public static final String WIDGET_COMPRESSION = "otel-compression";

  public static final String GROUP_ORDER = "40";

  public static final String ACTIVATION_INHERIT = "inherit";
  public static final String ACTIVATION_ENABLED = "enabled";
  public static final String ACTIVATION_DISABLED = "disabled";

  public static final String PROTOCOL_INHERIT = "inherit";
  public static final String PROTOCOL_GRPC = "grpc";
  public static final String PROTOCOL_HTTP_PROTOBUF = "http/protobuf";

  public static final String COMPRESSION_INHERIT = "inherit";
  public static final String COMPRESSION_NONE = "none";
  public static final String COMPRESSION_GZIP = "gzip";

  /** Activation: {@code inherit}, {@code enabled} or {@code disabled}. */
  @GuiWidgetElement(
      id = WIDGET_ACTIVATION,
      parentId = WIDGETS_PARENT_ID,
      order = "0100",
      type = GuiElementType.COMBO,
      label = "OpenTelemetryRunConfiguration.Activation.Label",
      toolTip = "OpenTelemetryRunConfiguration.Activation.Tooltip",
      variables = true,
      comboValuesMethod = "getActivationValues",
      group = "i18n::OpenTelemetryRunConfiguration.Group.Label",
      groupOrder = GROUP_ORDER,
      groupType = GuiWidgetGroupType.BOXES)
  private String activation = ACTIVATION_INHERIT;

  /** The value of {@code OTEL_SERVICE_NAME}, as entered (may be a variable expression). */
  @GuiWidgetElement(
      id = WIDGET_SERVICE_NAME,
      parentId = WIDGETS_PARENT_ID,
      order = "0200",
      type = GuiElementType.TEXT,
      label = "OpenTelemetryRunConfiguration.ServiceName.Label",
      toolTip = "OpenTelemetryRunConfiguration.ServiceName.Tooltip",
      variables = true,
      group = "i18n::OpenTelemetryRunConfiguration.Group.Label",
      groupOrder = GROUP_ORDER,
      groupType = GuiWidgetGroupType.BOXES)
  private String serviceName = "";

  /** The value of {@code OTEL_EXPORTER_OTLP_ENDPOINT} for all signals, as entered. */
  @GuiWidgetElement(
      id = WIDGET_ENDPOINT,
      parentId = WIDGETS_PARENT_ID,
      order = "0300",
      type = GuiElementType.TEXT,
      label = "OpenTelemetryRunConfiguration.Endpoint.Label",
      toolTip = "OpenTelemetryRunConfiguration.Endpoint.Tooltip",
      variables = true,
      group = "i18n::OpenTelemetryRunConfiguration.Group.Label",
      groupOrder = GROUP_ORDER,
      groupType = GuiWidgetGroupType.BOXES)
  private String endpoint = "";

  /** Protocol: {@code inherit}, {@code grpc} or {@code http/protobuf}. */
  @GuiWidgetElement(
      id = WIDGET_PROTOCOL,
      parentId = WIDGETS_PARENT_ID,
      order = "0400",
      type = GuiElementType.COMBO,
      label = "OpenTelemetryRunConfiguration.Protocol.Label",
      toolTip = "OpenTelemetryRunConfiguration.Protocol.Tooltip",
      variables = true,
      comboValuesMethod = "getProtocolValues",
      group = "i18n::OpenTelemetryRunConfiguration.Group.Label",
      groupOrder = GROUP_ORDER,
      groupType = GuiWidgetGroupType.BOXES)
  private String protocol = PROTOCOL_INHERIT;

  /** Compression: {@code inherit}, {@code none} or {@code gzip}. */
  @GuiWidgetElement(
      id = WIDGET_COMPRESSION,
      parentId = WIDGETS_PARENT_ID,
      order = "0500",
      type = GuiElementType.COMBO,
      label = "OpenTelemetryRunConfiguration.Compression.Label",
      toolTip = "OpenTelemetryRunConfiguration.Compression.Tooltip",
      variables = true,
      comboValuesMethod = "getCompressionValues",
      group = "i18n::OpenTelemetryRunConfiguration.Group.Label",
      groupOrder = GROUP_ORDER,
      groupType = GuiWidgetGroupType.BOXES)
  private String compression = COMPRESSION_INHERIT;

  /** Combo items for the activation field. */
  public List<String> getActivationValues(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of(ACTIVATION_INHERIT, ACTIVATION_ENABLED, ACTIVATION_DISABLED);
  }

  /** Combo items for the protocol field. */
  public List<String> getProtocolValues(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of(PROTOCOL_INHERIT, PROTOCOL_GRPC, PROTOCOL_HTTP_PROTOBUF);
  }

  /** Combo items for the compression field. */
  public List<String> getCompressionValues(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of(COMPRESSION_INHERIT, COMPRESSION_NONE, COMPRESSION_GZIP);
  }
}
