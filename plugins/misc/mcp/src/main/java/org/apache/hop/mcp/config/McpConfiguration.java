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

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.mcp.store.IMcpKnowledgeStoreConnection;
import org.apache.hop.mcp.store.McpKnowledgeStoreMeta;
import org.apache.hop.mcp.store.McpKnowledgeStorePluginType;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * What {@code hop mcp harvest} collects for the active project, the knowledge store it writes to,
 * and what {@code hop mcp serve} offers MCP clients from that store. Several projects can write to
 * one store: each keeps its own part of it.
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

  /** Excluded files are matched ignoring case, also outside ASCII. */
  private static final int IGNORE_CASE = Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "McpConfiguration-Options";

  /** The redact patterns of a new configuration. */
  public static final String DEFAULT_PROPOSAL_EXPIRY_MINUTES = "60";

  public static final String DEFAULT_REDACT_PATTERNS = "*PASSWORD*,*TOKEN*,*SECRET*";

  private static final String GROUP = "i18n::McpConfiguration.Group.Harvest";
  private static final String GROUP_SERVE = "i18n::McpConfiguration.Group.Serve";
  private static final String GROUP_HTTP = "i18n::McpConfiguration.Group.Http";

  /** The address hop mcp serve listens on over HTTP when none is configured. */
  public static final String DEFAULT_HTTP_HOST = "127.0.0.1";

  /** The port hop mcp serve listens on over HTTP when none is configured. */
  public static final String DEFAULT_HTTP_PORT = "8686";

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
  @HopMetadataProperty(defaultBoolean = true)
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
  @HopMetadataProperty(defaultBoolean = true)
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

  @GuiWidgetElement(
      id = "readScope",
      order = "0100",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.readScope.Label",
      toolTip = "i18n::McpConfiguration.readScope.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty(defaultBoolean = true)
  private boolean readScope;

  @GuiWidgetElement(
      id = "proposeScope",
      order = "0102",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.proposeScope.Label",
      toolTip = "i18n::McpConfiguration.proposeScope.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty
  private boolean proposeScope;

  @GuiWidgetElement(
      id = "applyScope",
      order = "0103",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.applyScope.Label",
      toolTip = "i18n::McpConfiguration.applyScope.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty
  private boolean applyScope;

  @GuiWidgetElement(
      id = "manageScope",
      order = "0106",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::McpConfiguration.manageScope.Label",
      toolTip = "i18n::McpConfiguration.manageScope.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty
  private boolean manageScope;

  @GuiWidgetElement(
      id = "proposalExpiryMinutes",
      order = "0104",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.proposalExpiryMinutes.Label",
      toolTip = "i18n::McpConfiguration.proposalExpiryMinutes.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty
  private String proposalExpiryMinutes;

  @GuiWidgetElement(
      id = "redactPatterns",
      order = "0110",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.redactPatterns.Label",
      toolTip = "i18n::McpConfiguration.redactPatterns.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty
  private String redactPatterns;

  @GuiWidgetElement(
      id = "serveTransport",
      order = "0090",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.COMBO,
      variables = false,
      label = "i18n::McpConfiguration.serveTransport.Label",
      toolTip = "i18n::McpConfiguration.serveTransport.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_SERVE)
  @HopMetadataProperty(storeWithCode = true)
  private McpServeTransport serveTransport;

  @GuiWidgetElement(
      id = "httpHost",
      order = "0200",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.httpHost.Label",
      toolTip = "i18n::McpConfiguration.httpHost.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String httpHost;

  @GuiWidgetElement(
      id = "httpPort",
      order = "0210",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.httpPort.Label",
      toolTip = "i18n::McpConfiguration.httpPort.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String httpPort;

  @GuiWidgetElement(
      id = "resourceUrl",
      order = "0220",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.resourceUrl.Label",
      toolTip = "i18n::McpConfiguration.resourceUrl.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String resourceUrl;

  @GuiWidgetElement(
      id = "oauthIssuer",
      order = "0230",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.oauthIssuer.Label",
      toolTip = "i18n::McpConfiguration.oauthIssuer.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String oauthIssuer;

  @GuiWidgetElement(
      id = "oauthAudience",
      order = "0240",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.oauthAudience.Label",
      toolTip = "i18n::McpConfiguration.oauthAudience.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String oauthAudience;

  @GuiWidgetElement(
      id = "oauthJwksUrl",
      order = "0250",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::McpConfiguration.oauthJwksUrl.Label",
      toolTip = "i18n::McpConfiguration.oauthJwksUrl.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_HTTP)
  @HopMetadataProperty
  private String oauthJwksUrl;

  public McpConfiguration() {
    harvestingRuntime = true;
    harvestingProject = true;
    readScope = true;
    redactPatterns = DEFAULT_REDACT_PATTERNS;
    proposalExpiryMinutes = DEFAULT_PROPOSAL_EXPIRY_MINUTES;
    httpHost = DEFAULT_HTTP_HOST;
    httpPort = DEFAULT_HTTP_PORT;
  }

  /** Never null, also for a configuration saved before the transport could be chosen. */
  public McpServeTransport getServeTransport() {
    return serveTransport == null ? McpServeTransport.STDIO : serveTransport;
  }

  /**
   * The excluded files as a regular expression, with variables resolved, that ignores case; null
   * when none are excluded.
   */
  public Pattern excludedFilesPattern(IVariables variables) throws HopException {
    if (StringUtils.isBlank(excludedFiles)) {
      return null;
    }
    try {
      return Pattern.compile(variables.resolve(excludedFiles), IGNORE_CASE);
    } catch (PatternSyntaxException e) {
      throw new HopException(
          "The excluded files of MCP configuration '"
              + getName()
              + "' are not a valid regular expression",
          e);
    }
  }

  /**
   * Whether a path, relative to the project home, is one of the excluded files. Case is ignored,
   * whatever flags the pattern has: on macOS and Windows, Archive/old.hpl is the file archive/.*
   * leaves out.
   *
   * @param excludedFiles the excluded files, or null for none
   * @param relativePath the path relative to the project home
   */
  public static boolean isExcluded(Pattern excludedFiles, String relativePath) {
    if (excludedFiles == null || relativePath == null) {
      return false;
    }
    Pattern pattern =
        (excludedFiles.flags() & IGNORE_CASE) == IGNORE_CASE
            ? excludedFiles
            : Pattern.compile(excludedFiles.pattern(), excludedFiles.flags() | IGNORE_CASE);
    return pattern.matcher(relativePath).matches();
  }

  /**
   * Open the knowledge store this configuration names. The caller closes the connection.
   *
   * @param log where to log to
   * @param variables to resolve the store name and its settings with
   * @param metadataProvider where the store is defined
   * @return an open connection
   * @throws HopException when the store doesn't exist or can't be opened
   */
  public IMcpKnowledgeStoreConnection connectKnowledgeStore(
      ILogChannel log, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException {
    McpKnowledgeStorePluginType.registerWithHop();
    String storeName = variables.resolve(knowledgeStore);
    McpKnowledgeStoreMeta storeMeta = McpKnowledgeStoreMeta.load(metadataProvider, storeName);
    if (storeMeta == null) {
      throw new HopException(
          "MCP configuration '"
              + getName()
              + "' refers to knowledge store '"
              + Const.NVL(storeName, "")
              + "', which doesn't exist");
    }
    return storeMeta.connect(log, variables, metadataProvider);
  }
}
