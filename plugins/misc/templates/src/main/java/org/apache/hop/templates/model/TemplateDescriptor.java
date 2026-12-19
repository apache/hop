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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;

/**
 * The contents of a {@code template.yaml}: what a template is, what it needs and which variables it
 * asks for.
 *
 * <pre>
 * schemaVersion: "1.0"
 * kind: hop-template
 * id: rest-public-holidays
 * version: 1.0.0
 * type: items
 * title: Read public holidays from a REST API
 * licence: Apache-2.0
 * hop: { min: 2.21.0 }
 * requires:
 *   plugins: [{ artifactId: hop-transform-rest }]
 * variables:
 *   - { name: COUNTRY_CODE, default: BE, scope: project }
 *   - { name: API_TOKEN, secret: true }
 * install: { folder: public-holidays, open: [public-holidays.hwf] }
 * </pre>
 */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateDescriptor {
  public static final String KIND = "hop-template";
  public static final String SCHEMA_VERSION = "1.0";

  /** The name of the descriptor in a template folder or archive. */
  public static final String FILENAME = "template.yaml";

  private String schemaVersion = SCHEMA_VERSION;
  private String kind = KIND;
  private String id;
  private String version;
  private TemplateType type;
  private String title;
  private String description;

  /** An SPDX licence identifier, or any other licence name. */
  private String licence;

  private TemplateEula eula;
  private List<String> tags = new ArrayList<>();
  private HopVersionRange hop;
  private TemplateRequirements requires = new TemplateRequirements();
  private List<TemplateVariable> variables = new ArrayList<>();
  private TemplateInstall install = new TemplateInstall();

  /**
   * The files of the template, relative to the folder the descriptor describes. Empty means every
   * file in the template folder. Used by the samples, which share one folder: there each template
   * lists its own files, and a folder in the list means all files in it. {@code .} means every file
   * of the folder, apart from hidden files and folders.
   */
  private List<String> files = new ArrayList<>();

  /**
   * Files and folders to leave out of {@link #files}, the same way relative to the folder the
   * descriptor describes. A listed path that does not exist is ignored, as the samples of a plugin
   * that is not installed are not there.
   */
  private List<String> exclude = new ArrayList<>();

  public TemplateVariable findVariable(String name) {
    if (variables == null) {
      return null;
    }
    for (TemplateVariable variable : variables) {
      if (variable.getName() != null && variable.getName().equals(name)) {
        return variable;
      }
    }
    return null;
  }
}
