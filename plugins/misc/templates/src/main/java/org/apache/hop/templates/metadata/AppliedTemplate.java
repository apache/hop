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

package org.apache.hop.templates.metadata;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * The record of a template added to a project: which template, which version, from which catalog,
 * and the SHA-256 of every file it added. It holds the names and scopes of the variables the
 * template set, never their values. With it Hop can tell whether a newer version exists and which
 * added files the user changed since.
 */
@Getter
@Setter
@GuiPlugin
@HopMetadata(
    key = "applied-template",
    name = "i18n::AppliedTemplate.Name",
    description = "i18n::AppliedTemplate.Description",
    image = "template.svg",
    documentationUrl = "/metadata-types/applied-template.html")
public class AppliedTemplate extends HopMetadataBase implements IHopMetadata {

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "AppliedTemplateEditor";
  private static final String GROUP = "i18n::AppliedTemplate.Group.Template";

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "title",
      order = "0100",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.Title.Label",
      toolTip = "i18n::AppliedTemplate.Title.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String title;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "version",
      order = "0200",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.Version.Label",
      toolTip = "i18n::AppliedTemplate.Version.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String version;

  /** {@code PROJECT} or {@code ITEMS}. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "type",
      order = "0300",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.Type.Label",
      toolTip = "i18n::AppliedTemplate.Type.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String type;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "catalogId",
      order = "0400",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.CatalogId.Label",
      toolTip = "i18n::AppliedTemplate.CatalogId.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String catalogId;

  @HopMetadataProperty
  @GuiWidgetElement(
      id = "catalogUrl",
      order = "0500",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.CatalogUrl.Label",
      toolTip = "i18n::AppliedTemplate.CatalogUrl.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String catalogUrl;

  /** The folder the items went into, relative to the project home; empty for a project. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "folder",
      order = "0600",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.Folder.Label",
      toolTip = "i18n::AppliedTemplate.Folder.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String folder;

  /** When the template was added, as an ISO-8601 instant. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "appliedOn",
      order = "0700",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.AppliedOn.Label",
      toolTip = "i18n::AppliedTemplate.AppliedOn.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String appliedOn;

  /** The version of the licence agreement the user accepted, if the template has one. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "eulaVersion",
      order = "0800",
      type = GuiElementType.TEXT,
      label = "i18n::AppliedTemplate.EulaVersion.Label",
      toolTip = "i18n::AppliedTemplate.EulaVersion.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      variables = false,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String eulaVersion;

  /** The variables the template set and where their values went; never the values. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "variables",
      order = "0900",
      type = GuiElementType.TABLE,
      label = "i18n::AppliedTemplate.Variables.Label",
      toolTip = "i18n::AppliedTemplate.Variables.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP,
      tableRows = 4)
  private List<AppliedTemplateVariable> variables = new ArrayList<>();

  /** Every file the template added, with its SHA-256 at that time. */
  @HopMetadataProperty
  @GuiWidgetElement(
      id = "files",
      order = "1000",
      type = GuiElementType.TABLE,
      label = "i18n::AppliedTemplate.Files.Label",
      toolTip = "i18n::AppliedTemplate.Files.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP,
      tableRows = 8)
  private List<AppliedTemplateFile> files = new ArrayList<>();

  public AppliedTemplate() {
    super();
  }

  public AppliedTemplate(String name) {
    super(name);
  }

  public AppliedTemplateFile findFile(String path) {
    for (AppliedTemplateFile file : files) {
      if (file.getPath().equals(path)) {
        return file;
      }
    }
    return null;
  }
}
