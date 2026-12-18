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

package org.apache.hop.templates.engine;

import java.util.LinkedHashMap;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;

/** The choices a user makes when adding a template. */
@Getter
@Setter
public class TemplateApplyOptions {
  /**
   * For an items template: the folder in the project, relative to the project home. Blank means the
   * template's own default folder.
   */
  private String folder;

  private ConflictPolicy conflicts = ConflictPolicy.SKIP;

  /** Variable values by name; a variable without one gets its default. */
  private Map<String, String> values = new LinkedHashMap<>();

  /** The environment that receives the environment variables. */
  private String environment;

  /** Replace the value of a variable the project or environment has already. */
  private boolean overwriteVariables;

  /** The catalog the template came from, for the record. */
  private String catalogId;

  private String catalogUrl;

  /** The version of the licence agreement the user accepted, if there is one. */
  private String eulaVersion;
}
