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
package org.apache.hop.ai.metadata;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * An MCP server whose tools the AI Assistant may call while it answers: reached over Streamable
 * HTTP, or started as a process that talks over its standard input and output (STDIO).
 */
@Getter
@Setter
@GuiPlugin(classLoaderGroup = "hop-ai")
@SuppressWarnings("java:S2160")
@HopMetadata(
    key = "mcp-server-connection",
    name = "i18n::McpServerConnection.name",
    description = "i18n::McpServerConnection.description",
    image = "mcp-server-connection.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/mcp-server-connection.html",
    classLoaderGroup = "hop-ai")
public class McpServerConnection extends HopMetadataBase implements IHopMetadata {

  public static final String GUI_WIDGETS_PARENT_ID = "McpServerConnectionEditor.Widgets";
  public static final String DEFAULT_TIMEOUT_SECONDS = "60";
  public static final String WIDGET_TRANSPORT = "0200-transport";

  private static final String GROUP_SERVER = "i18n::McpServerConnection.Group.Server";
  private static final String GROUP_TOOLS = "i18n::McpServerConnection.Group.Tools";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0100-description",
      order = "0100",
      type = GuiElementType.TEXT,
      variables = false,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Description.Label",
      toolTip = "i18n::McpServerConnection.Description.Tooltip")
  private String description = "";

  @HopMetadataProperty(storeWithCode = true)
  @GuiWidgetElement(
      id = WIDGET_TRANSPORT,
      order = "0200",
      type = GuiElementType.COMBO,
      variables = false,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Transport.Label",
      toolTip = "i18n::McpServerConnection.Transport.Tooltip")
  private McpTransportType transport = McpTransportType.STREAMABLE_HTTP;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0300-url",
      order = "0300",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Url.Label",
      toolTip = "i18n::McpServerConnection.Url.Tooltip")
  private String url = "";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0400-headers",
      order = "0400",
      type = GuiElementType.TABLE,
      tableRows = 3,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Headers.Label",
      toolTip = "i18n::McpServerConnection.Headers.Tooltip")
  private List<McpServerHeader> headers = new ArrayList<>();

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0500-command",
      order = "0500",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Command.Label",
      toolTip = "i18n::McpServerConnection.Command.Tooltip")
  private String command = "";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0600-arguments",
      order = "0600",
      type = GuiElementType.TABLE,
      tableRows = 3,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Arguments.Label",
      toolTip = "i18n::McpServerConnection.Arguments.Tooltip")
  private List<McpServerArgument> arguments = new ArrayList<>();

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "0700-timeout",
      order = "0700",
      type = GuiElementType.TEXT,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_SERVER,
      groupOrder = "10",
      label = "i18n::McpServerConnection.Timeout.Label",
      toolTip = "i18n::McpServerConnection.Timeout.Tooltip")
  private String timeoutSeconds = DEFAULT_TIMEOUT_SECONDS;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "1000-used-by-ai-assistant",
      order = "1000",
      type = GuiElementType.CHECKBOX,
      variables = false,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_TOOLS,
      groupOrder = "20",
      label = "i18n::McpServerConnection.UsedByAiAssistant.Label",
      toolTip = "i18n::McpServerConnection.UsedByAiAssistant.Tooltip")
  private boolean usedByAiAssistant;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "1100-allowed-tools",
      order = "1100",
      type = GuiElementType.MULTI_LINE_TEXT,
      multiLineTextHeight = 6,
      variables = false,
      parentId = GUI_WIDGETS_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = GROUP_TOOLS,
      groupOrder = "20",
      label = "i18n::McpServerConnection.AllowedTools.Label",
      toolTip = "i18n::McpServerConnection.AllowedTools.Tooltip")
  private String allowedTools = "";

  public McpServerConnection() {
    super();
  }

  /** Never null, also for a connection saved without a transport. */
  public McpTransportType getTransport() {
    return transport == null ? McpTransportType.STREAMABLE_HTTP : transport;
  }

  /**
   * The names of the tools the connection may offer, one per line or separated by commas. Empty
   * means every tool of the server.
   */
  public Set<String> allowedToolNames() {
    Set<String> names = new LinkedHashSet<>();
    for (String name : Const.NVL(allowedTools, "").split("[,\\r\\n]+")) {
      if (!name.isBlank()) {
        names.add(name.trim());
      }
    }
    return names;
  }

  /** Whether the connection may offer the named tool. */
  public boolean allowsTool(String toolName) {
    Set<String> names = allowedToolNames();
    return names.isEmpty() || names.contains(toolName);
  }
}
