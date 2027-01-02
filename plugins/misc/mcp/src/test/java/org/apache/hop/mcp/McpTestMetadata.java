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

package org.apache.hop.mcp;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;

/**
 * A metadata type that refers to database connections in both ways Hop has: by a name in a text
 * property, and as a connection stored by its name. It used to have another key, and holds secrets
 * under names that don't say so.
 */
@HopMetadata(
    key = "mcp-test-metadata",
    legacyKeys = {"McpTestMetadata"},
    name = "MCP test metadata",
    description = "For tests")
@Getter
@Setter
public class McpTestMetadata extends HopMetadataBase implements IHopMetadata {
  @HopMetadataProperty private String url;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connectionName;

  @HopMetadataProperty(storeWithName = true)
  private DatabaseMeta database;

  /** A secret under a name that no default redact pattern matches. */
  @HopMetadataProperty(password = true)
  private String apiKey;

  /** A secret that Hop GUI hides, but that Hop doesn't encode. Its name doesn't tell either. */
  @GuiWidgetElement(type = GuiElementType.TEXT, password = true)
  @HopMetadataProperty
  private String certificate;

  @HopMetadataProperty private String clusterNodes;

  @HopMetadataProperty private List<String> endpoints;

  @HopMetadataProperty private List<McpTestHeader> headers;
}
