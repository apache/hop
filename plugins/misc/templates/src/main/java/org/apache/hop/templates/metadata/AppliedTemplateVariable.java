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

/** A variable a template set: its name and where its value went, never the value. */
@Getter
@Setter
public class AppliedTemplateVariable {

  @GuiTableColumn(
      order = "010",
      type = GuiTableColumnType.TEXT,
      label = "i18n::AppliedTemplate.Variables.Name.Label",
      toolTip = "i18n::AppliedTemplate.Variables.Name.Tooltip",
      variables = false)
  @HopMetadataProperty
  private String name;

  /** {@code project} or {@code environment}. */
  @GuiTableColumn(
      order = "020",
      type = GuiTableColumnType.TEXT,
      label = "i18n::AppliedTemplate.Variables.Scope.Label",
      toolTip = "i18n::AppliedTemplate.Variables.Scope.Tooltip",
      variables = false)
  @HopMetadataProperty
  private String scope;

  public AppliedTemplateVariable() {
    // For the metadata serializer and the editor
  }

  public AppliedTemplateVariable(String name, String scope) {
    this.name = name;
    this.scope = scope;
  }
}
