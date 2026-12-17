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

package org.apache.hop.templates.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.util.Locale;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/** What a template adds: a new project, or items for an existing project. */
public enum TemplateType implements IEnumHasCodeAndDescription {
  PROJECT,
  ITEMS;

  private static final Class<?> PKG = TemplateType.class;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(PKG, "TemplateType." + name());
  }

  /** The value in template.yaml and catalogs: {@code project} or {@code items}. */
  @JsonValue
  public String yamlValue() {
    return name().toLowerCase(Locale.ROOT);
  }

  @JsonCreator
  public static TemplateType fromValue(String value) {
    if (value == null) {
      return null;
    }
    for (TemplateType type : values()) {
      if (type.name().equalsIgnoreCase(value.trim())) {
        return type;
      }
    }
    throw new IllegalArgumentException(
        "Unknown template type '" + value + "': use project or items");
  }
}
