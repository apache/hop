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

package org.apache.hop.qdrant;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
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
import org.apache.hop.core.vectorstore.BaseVectorStore;
import org.apache.hop.core.vectorstore.IVectorStoreConnection;
import org.apache.hop.core.vectorstore.VectorStoreHttpClient;
import org.apache.hop.core.vectorstore.VectorStoreMeta;
import org.apache.hop.core.vectorstore.VectorStorePlugin;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/** Qdrant, over its REST API. */
@VectorStorePlugin(
    id = "QDRANT",
    name = "i18n::QdrantVectorStore.name",
    description = "i18n::QdrantVectorStore.description",
    documentationUrl = "/metadata-types/vector-store-connection.html")
@GuiPlugin
@Getter
@Setter
public class QdrantVectorStore extends BaseVectorStore {
  private static final String GROUP = "i18n::QdrantVectorStore.Group.Connection";

  @GuiWidgetElement(
      id = "hostname",
      order = "0010",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::QdrantVectorStore.hostname.Label",
      toolTip = "i18n::QdrantVectorStore.hostname.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String hostname;

  @GuiWidgetElement(
      id = "port",
      order = "0020",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::QdrantVectorStore.port.Label",
      toolTip = "i18n::QdrantVectorStore.port.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String port;

  @GuiWidgetElement(
      id = "usingTls",
      order = "0030",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.CHECKBOX,
      label = "i18n::QdrantVectorStore.usingTls.Label",
      toolTip = "i18n::QdrantVectorStore.usingTls.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private boolean usingTls;

  @GuiWidgetElement(
      id = "apiKey",
      order = "0040",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      password = true,
      label = "i18n::QdrantVectorStore.apiKey.Label",
      toolTip = "i18n::QdrantVectorStore.apiKey.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty(password = true)
  private String apiKey;

  @GuiWidgetElement(
      id = "timeoutSeconds",
      order = "0050",
      parentId = VectorStoreMeta.GUI_PLUGIN_ELEMENT_PARENT_ID,
      type = GuiElementType.TEXT,
      label = "i18n::QdrantVectorStore.timeoutSeconds.Label",
      toolTip = "i18n::QdrantVectorStore.timeoutSeconds.Tooltip",
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP)
  @HopMetadataProperty
  private String timeoutSeconds;

  public QdrantVectorStore() {
    hostname = "localhost";
    port = "6333";
    timeoutSeconds = "30";
  }

  /** The URL of the REST API. */
  public String getUrl(IVariables variables) {
    return (usingTls ? "https://" : "http://")
        + Const.NVL(variables.resolve(hostname), "localhost")
        + ":"
        + Const.toInt(variables.resolve(port), 6333);
  }

  VectorStoreHttpClient createClient(IVariables variables) {
    Map<String, String> headers = new LinkedHashMap<>();
    // Stripped: a key read from a file or a secret often ends with a newline.
    String realApiKey = variables.resolve(apiKey);
    String key =
        StringUtils.isEmpty(realApiKey)
            ? null
            : StringUtils.strip(Encr.decryptPasswordOptionallyEncrypted(realApiKey));
    if (StringUtils.isNotEmpty(key)) {
      headers.put("api-key", key);
    }
    int timeout = Const.toInt(variables.resolve(timeoutSeconds), 30);
    return new VectorStoreHttpClient(
        getUrl(variables), headers, Duration.ofSeconds(Math.max(1, timeout)));
  }

  @Override
  public IVectorStoreConnection connect(
      ILogChannel log,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      String connectionName) {
    return new QdrantVectorStoreConnection(createClient(variables), log);
  }

  @Override
  public String test(
      IVariables variables, IHopMetadataProvider metadataProvider, String connectionName)
      throws HopException {
    try (VectorStoreHttpClient client = createClient(variables)) {
      VectorStoreHttpClient.Response response = client.send("GET", "/collections", null);
      QdrantVectorStoreConnection.check(response, "list the collections");
      return client.getBaseUrl();
    }
  }
}
