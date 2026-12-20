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

package org.apache.hop.schema;

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;

/** What to export with {@link HopSchemaService#export}, as Hop GUI asks for it. */
@GuiPlugin
@Getter
@Setter
public class HopSchemaExportOptions {
  /** The parent id of the widgets that edit the options in Hop GUI. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "HopSchemaExportOptions-Options";

  private static final String GROUP = "i18n::HopSchemaExportOptions.Group";

  @GuiWidgetElement(
      id = "folder",
      order = "0010",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.FOLDER,
      label = "i18n::HopSchemaExportOptions.Folder.Label",
      toolTip = "i18n::HopSchemaExportOptions.Folder.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String folder;

  @GuiWidgetElement(
      id = "metadata",
      order = "0020",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::HopSchemaExportOptions.Metadata.Label",
      toolTip = "i18n::HopSchemaExportOptions.Metadata.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private boolean metadata = true;

  @GuiWidgetElement(
      id = "extensionPoints",
      order = "0030",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::HopSchemaExportOptions.ExtensionPoints.Label",
      toolTip = "i18n::HopSchemaExportOptions.ExtensionPoints.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private boolean extensionPoints = true;

  @GuiWidgetElement(
      id = "xmlSchemas",
      order = "0040",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::HopSchemaExportOptions.XmlSchemas.Label",
      toolTip = "i18n::HopSchemaExportOptions.XmlSchemas.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private boolean xmlSchemas = true;
}
