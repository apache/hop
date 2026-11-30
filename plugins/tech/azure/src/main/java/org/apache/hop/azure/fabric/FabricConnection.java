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

package org.apache.hop.azure.fabric;

import java.io.Serializable;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * How Hop signs in to Microsoft Fabric: a Microsoft Entra application with a client secret, or the
 * Azure sign-in of the machine. The native Spark engine's Fabric cluster type submits runs and
 * stages files in OneLake with it.
 */
@Getter
@Setter
@GuiPlugin
@HopMetadata(
    key = "fabric-connection",
    name = "i18n::FabricConnection.Name",
    description = "i18n::FabricConnection.Description",
    image = "azure.svg",
    category = HopMetadataCategory.CONNECTIONS,
    documentationUrl = "/metadata-types/fabric-connection.html",
    classLoaderGroup = "vfs-azure")
public class FabricConnection extends HopMetadataBase implements Serializable, IHopMetadata {

  private static final String PARENT = FabricConnectionEditor.GUI_WIDGETS_PARENT_ID;

  @GuiWidgetElement(
      id = "10000-description",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::FabricConnection.Description.Label",
      toolTip = "i18n::FabricConnection.Description.Tooltip")
  @HopMetadataProperty
  private String description;

  @GuiWidgetElement(
      id = "10010-authentication",
      parentId = PARENT,
      type = GuiElementType.COMBO,
      variables = false,
      label = "i18n::FabricConnection.Authentication.Label",
      toolTip = "i18n::FabricConnection.Authentication.Tooltip")
  @HopMetadataProperty(storeWithCode = true)
  private FabricAuthentication authentication;

  @GuiWidgetElement(
      id = "10020-tenant",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::FabricConnection.Tenant.Label",
      toolTip = "i18n::FabricConnection.Tenant.Tooltip")
  @HopMetadataProperty
  private String tenantId;

  @GuiWidgetElement(
      id = "10030-client-id",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      label = "i18n::FabricConnection.ClientId.Label",
      toolTip = "i18n::FabricConnection.ClientId.Tooltip")
  @HopMetadataProperty
  private String clientId;

  @GuiWidgetElement(
      id = "10040-client-secret",
      parentId = PARENT,
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::FabricConnection.ClientSecret.Label",
      toolTip = "i18n::FabricConnection.ClientSecret.Tooltip")
  @HopMetadataProperty(password = true)
  private String clientSecret;

  public FabricConnection() {
    this.authentication = FabricAuthentication.CLIENT_SECRET;
  }
}
