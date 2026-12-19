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

package org.apache.hop.templates.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.http.HttpCredentials;
import org.apache.hop.core.http.HttpSecrets;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * A template catalog Hop reads, as configured in hop-config.json under {@code templates.catalogs}.
 *
 * <p>Credentials are looked up in this order: the entry's own username and password (which may be
 * variables or variable resolver expressions), then {@code HOP_TEMPLATES_<ID>_USERNAME} / {@code
 * _PASSWORD} / {@code _TOKEN}. There is no global pair: a credential belongs to one catalog. They
 * are sent only to the catalog's own scheme, host and port.
 */
@GuiPlugin
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateCatalogSource {
  /** The parent id of the widgets that edit a catalog in Hop GUI. */
  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "TemplateCatalogSource-Options";

  private static final String GROUP = "i18n::TemplateCatalogSource.Group";

  /** The prefix of the credential variables: {@code HOP_TEMPLATES_<ID>_*}. */
  public static final String VARIABLE_PREFIX = "HOP_TEMPLATES";

  @GuiWidgetElement(
      id = "id",
      order = "0010",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      variables = false,
      label = "i18n::TemplateCatalogSource.id.Label",
      toolTip = "i18n::TemplateCatalogSource.id.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String id;

  @GuiWidgetElement(
      id = "name",
      order = "0020",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::TemplateCatalogSource.name.Label",
      toolTip = "i18n::TemplateCatalogSource.name.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String name;

  /** The catalog file: https, a local file or folder, or http on this machine only. */
  @GuiWidgetElement(
      id = "url",
      order = "0030",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::TemplateCatalogSource.url.Label",
      toolTip = "i18n::TemplateCatalogSource.url.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String url;

  @GuiWidgetElement(
      id = "enabled",
      order = "0040",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::TemplateCatalogSource.enabled.Label",
      toolTip = "i18n::TemplateCatalogSource.enabled.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private boolean enabled = true;

  @GuiWidgetElement(
      id = "username",
      order = "0050",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::TemplateCatalogSource.username.Label",
      toolTip = "i18n::TemplateCatalogSource.username.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String username;

  @GuiWidgetElement(
      id = "password",
      order = "0060",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::TemplateCatalogSource.password.Label",
      toolTip = "i18n::TemplateCatalogSource.password.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @JsonSerialize(using = HttpSecrets.Serializer.class)
  @JsonDeserialize(using = HttpSecrets.Deserializer.class)
  private String password;

  /** {@code auto} (default), {@code none}, {@code basic} or {@code token}. */
  @GuiWidgetElement(
      id = "authType",
      order = "0070",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.COMBO,
      variables = false,
      comboValuesMethod = "authTypes",
      label = "i18n::TemplateCatalogSource.authType.Label",
      toolTip = "i18n::TemplateCatalogSource.authType.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String authType = HttpCredentials.AUTH_AUTO;

  /**
   * Where the publisher's public keys are, for signature checks once Hop does them. Added and
   * confirmed together with the catalog.
   */
  @GuiWidgetElement(
      id = "keysUrl",
      order = "0080",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::TemplateCatalogSource.keysUrl.Label",
      toolTip = "i18n::TemplateCatalogSource.keysUrl.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  private String keysUrl;

  /** Fingerprints of the publisher's keys. */
  private List<String> keyFingerprints = new ArrayList<>();

  public TemplateCatalogSource() {
    // Jackson
  }

  public TemplateCatalogSource(String id, String url) {
    this.id = id;
    this.name = id;
    this.url = url;
  }

  /** The credentials of this catalog as configured right now. */
  public HttpCredentials credentials() {
    return new HttpCredentials(VARIABLE_PREFIX, id, username, password, authType, false, null);
  }

  /** The authentication types a catalog can use, for the combo of the catalog editor. */
  public List<String> authTypes(ILogChannel log, IHopMetadataProvider metadataProvider) {
    return List.of(
        HttpCredentials.AUTH_AUTO,
        HttpCredentials.AUTH_NONE,
        HttpCredentials.AUTH_BASIC,
        HttpCredentials.AUTH_TOKEN);
  }

  public String displayName() {
    return name == null || name.isBlank() ? id : name;
  }
}
