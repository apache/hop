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

import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiTableColumn;
import org.apache.hop.core.gui.plugin.GuiTableColumnType;
import org.apache.hop.metadata.api.HopMetadataProperty;

/** A file a template added, relative to the project home, with its SHA-256 at that time. */
@Getter
@Setter
public class AppliedTemplateFile {

  @GuiTableColumn(
      order = "010",
      type = GuiTableColumnType.TEXT,
      label = "i18n::AppliedTemplate.Files.Path.Label",
      toolTip = "i18n::AppliedTemplate.Files.Path.Tooltip",
      variables = false)
  @HopMetadataProperty
  private String path;

  @GuiTableColumn(
      order = "020",
      type = GuiTableColumnType.TEXT,
      label = "i18n::AppliedTemplate.Files.Sha256.Label",
      toolTip = "i18n::AppliedTemplate.Files.Sha256.Tooltip",
      variables = false)
  @HopMetadataProperty
  private String sha256;

  public AppliedTemplateFile() {
    // For the metadata serializer and the editor
  }

  public AppliedTemplateFile(String path, String sha256) {
    this.path = path;
    this.sha256 = sha256;
  }
}
