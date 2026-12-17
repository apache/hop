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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;

/**
 * The template settings in hop-config.json, under {@code templates}. Separate from the
 * marketplace's repositories: a catalog lists templates, not plugins.
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplatesConfig {
  public static final String CONFIG_KEY = "templates";

  /** The catalogs the user added. The samples that ship with Hop are always there as well. */
  private List<TemplateCatalogSource> catalogs = new ArrayList<>();

  public static TemplatesConfig load() throws HopException {
    try {
      Object raw = HopConfig.readOption(CONFIG_KEY);
      if (raw == null) {
        return new TemplatesConfig();
      }
      TemplatesConfig config = HopJson.newMapper().convertValue(raw, TemplatesConfig.class);
      if (config.getCatalogs() == null) {
        config.setCatalogs(new ArrayList<>());
      }
      return config;
    } catch (Exception e) {
      throw new HopException("Unable to read the template settings in hop-config.json", e);
    }
  }

  @SuppressWarnings("unchecked")
  public void save() throws HopException {
    Map<String, Object> asMap = HopJson.newMapper().convertValue(this, Map.class);
    HopConfig.getInstance().saveOption(CONFIG_KEY, asMap);
  }

  public TemplateCatalogSource findCatalog(String id) {
    for (TemplateCatalogSource source : catalogs) {
      if (source.getId() != null && source.getId().equalsIgnoreCase(id)) {
        return source;
      }
    }
    return null;
  }
}
