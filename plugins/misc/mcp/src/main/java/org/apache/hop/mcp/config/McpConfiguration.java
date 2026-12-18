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

package org.apache.hop.mcp.config;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * What {@code hop mcp harvest} collects for the active project, and the knowledge store it writes
 * to. Several projects can write to one store: each keeps its own part of it.
 */
@HopMetadata(
    key = "mcp-configuration",
    name = "i18n::McpConfiguration.name",
    description = "i18n::McpConfiguration.description",
    image = "mcp-configuration.svg",
    documentationUrl = "/metadata-types/mcp-configuration.html")
@GuiPlugin
@Getter
@Setter
public class McpConfiguration extends HopMetadataBase implements IHopMetadata {
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "McpConfiguration-Options";

  private static final String GROUP = "i18n::McpConfiguration.Group.Harvest";

  @GuiWidgetElement(
      id = "description",
      order = "0010",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.description.Label",
      toolTip = "i18n::McpConfiguration.description.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String description;

  @GuiWidgetElement(
      id = "knowledgeStore",
      order = "0020",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.METADATA,
      metadata = McpKnowledgeStoreMeta.class,
      label = "i18n::McpConfiguration.knowledgeStore.Label",
      toolTip = "i18n::McpConfiguration.knowledgeStore.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String knowledgeStore;

  @GuiWidgetElement(
      id = "harvestingRuntime",
      order = "0030",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.harvestingRuntime.Label",
      toolTip = "i18n::McpConfiguration.harvestingRuntime.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private boolean harvestingRuntime;

  @GuiWidgetElement(
      id = "harvestingProject",
      order = "0040",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.harvestingProject.Label",
      toolTip = "i18n::McpConfiguration.harvestingProject.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private boolean harvestingProject;

  @GuiWidgetElement(
      id = "excludedFiles",
      order = "0050",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.excludedFiles.Label",
      toolTip = "i18n::McpConfiguration.excludedFiles.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String excludedFiles;

  public McpConfiguration() {
    harvestingRuntime = true;
    harvestingProject = true;
  }
}
