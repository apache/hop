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

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiTableColumn;
import org.apache.hop.core.gui.plugin.GuiTableColumnType;
import org.apache.hop.metadata.api.HopMetadataProperty;

/**
 * An HTTP header sent to an MCP server, such as an API key. The value is treated as a secret: it is
 * stored encrypted, masked in the editor, and never shown in the AI Assistant or written to its
 * log.
 */
@Getter
@Setter
public class McpServerHeader {

  @HopMetadataProperty
  @GuiTableColumn(
      id = "name",
      order = "10",
      type = GuiTableColumnType.TEXT,
      variables = false,
      label = "i18n::McpServerHeader.Name.Label",
      toolTip = "i18n::McpServerHeader.Name.Tooltip",
      width = 200)
  private String name = "";

  @HopMetadataProperty(password = true)
  @GuiTableColumn(
      id = "value",
      order = "20",
      type = GuiTableColumnType.TEXT,
      password = true,
      label = "i18n::McpServerHeader.Value.Label",
      toolTip = "i18n::McpServerHeader.Value.Tooltip",
      width = 300)
  private String value = "";

  public McpServerHeader() {}

  public McpServerHeader(String name, String value) {
    this.name = name;
    this.value = value;
  }
}
