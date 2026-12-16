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

package org.apache.hop.workflow.actions.qlikview;

import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * Where a QlikView Management Service is, and which of its distribution services runs the tasks:
 * defined once and referenced by name from the {@link ActionQlikView} actions, as a database
 * connection is. The QMS is called with the user and the password of a Windows account. All the
 * fields may hold variables, resolved by the action.
 */
@Getter
@Setter
@GuiPlugin
@HopMetadata(
    key = "qlikview-connection",
    name = "i18n::QlikViewConnection.Name",
    description = "i18n::QlikViewConnection.Description",
    image = "qlikview.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/qlikview-connection.html")
public class QlikViewConnection extends HopMetadataBase implements IHopMetadata {

  private static final Class<?> PKG = QlikViewConnection.class;

  /** The URL of the QMS API by default, on the host running Hop. */
  public static final String DEFAULT_QMS_URL = "http://localhost:4799/QMS/Service";

  private static final String PARENT = QlikViewConnectionEditor.GUI_PLUGIN_ELEMENT_PARENT_ID;

  private static final String GROUP_OPTIONS = "i18n::QlikViewConnection.Group.Options";

  /** The id of the widget of the distribution service id, filled by the editor on request. */
  public static final String WIDGET_QDS_ID = "qdsId";

  /** The URL of the QMS API. */
  @GuiWidgetElement(
      id = "qmsUrl",
      order = "0100",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::QlikViewConnection.QmsUrl.Label",
      toolTip = "i18n::QlikViewConnection.QmsUrl.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_OPTIONS)
  @HopMetadataProperty(key = "qms_url")
  private String qmsUrl = DEFAULT_QMS_URL;

  /**
   * The id of the QlikView Distribution Service: empty to ask the QMS, which needs the group {@code
   * QlikView Management API}.
   */
  @GuiWidgetElement(
      id = WIDGET_QDS_ID,
      order = "0200",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::QlikViewConnection.QdsId.Label",
      toolTip = "i18n::QlikViewConnection.QdsId.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_OPTIONS)
  @HopMetadataProperty(key = "qds_id")
  private String qdsId;

  /** The Windows user the QMS is called with, DOMAIN&#92;user. */
  @GuiWidgetElement(
      id = "username",
      order = "0300",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::QlikViewConnection.Username.Label",
      toolTip = "i18n::QlikViewConnection.Username.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_OPTIONS)
  @HopMetadataProperty(key = "username")
  private String username;

  /** The password of the user, stored encrypted. */
  @GuiWidgetElement(
      id = "password",
      order = "0400",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::QlikViewConnection.Password.Label",
      toolTip = "i18n::QlikViewConnection.Password.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_OPTIONS)
  @HopMetadataProperty(key = "password", password = true)
  private String password;

  /** Creates a connection to the QMS of this host, asking it for its distribution service. */
  public QlikViewConnection() {
    super();
  }

  /**
   * Creates a connection.
   *
   * @param name the name of the connection
   * @param qmsUrl the URL of the QMS API
   * @param qdsId the id of the distribution service, empty to ask the QMS
   */
  public QlikViewConnection(String name, String qmsUrl, String qdsId) {
    super(name);
    this.qmsUrl = qmsUrl;
    this.qdsId = qdsId;
  }

  /**
   * Creates a client of the QMS, called with the user and the password.
   *
   * @param variables resolves the variables of the fields
   * @param log logs the answers of the QMS at the debug level
   * @return the client
   * @throws HopException if the URL of the QMS or the user isn't set
   */
  public QmsClient createClient(IVariables variables, ILogChannel log) throws HopException {
    String url = variables.resolve(qmsUrl);
    if (StringUtils.isBlank(url)) {
      throw new HopException(
          BaseMessages.getString(PKG, "QlikViewConnection.Error.QmsUrl", Const.NVL(getName(), "")));
    }
    String user = variables.resolve(username);
    if (StringUtils.isBlank(user)) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "QlikViewConnection.Error.Username", Const.NVL(getName(), "")));
    }
    return new QmsClient(
        url.trim(),
        user,
        Encr.decryptPasswordOptionallyEncrypted(variables.resolve(password)),
        log);
  }
}
