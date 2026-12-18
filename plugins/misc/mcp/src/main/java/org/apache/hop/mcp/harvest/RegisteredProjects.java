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

package org.apache.hop.mcp.harvest;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.json.HopJson;

/**
 * The projects registered in the Hop configuration, read without the projects plugin's classes: the
 * option holds a map when read from hop-config.json, and the plugin's own object once the projects
 * plugin has loaded it. Jackson turns either into the same tree.
 */
public final class RegisteredProjects {
  static final String OPTION_PROJECTS_CONFIG = "projectsConfig";

  private RegisteredProjects() {}

  /**
   * @return the registered projects, name to home folder (as configured, variables unresolved), or
   *     null when they can't be read. Null means: don't remove anything for not being registered.
   */
  public static Map<String, String> read() {
    try {
      return fromOption(HopConfig.readOption(OPTION_PROJECTS_CONFIG));
    } catch (Exception e) {
      return null;
    }
  }

  static Map<String, String> fromOption(Object option) {
    if (option == null) {
      return null;
    }
    JsonNode projects = HopJson.newMapper().valueToTree(option).get("projectConfigurations");
    if (projects == null || !projects.isArray()) {
      return null;
    }
    Map<String, String> homes = new LinkedHashMap<>();
    for (JsonNode project : projects) {
      String name = project.path("projectName").asText(null);
      if (StringUtils.isNotEmpty(name)) {
        homes.put(name, project.path("projectHome").asText(null));
      }
    }
    return homes;
  }
}
