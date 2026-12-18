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
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;

/** A variable a template uses and asks a value for. */
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class TemplateVariable {
  private String name;
  private String description;

  /** The value used when the user gives none. */
  @JsonProperty("default")
  private String defaultValue;

  /** A value shown as a hint; never used as a value. */
  private String example;

  /** A secret is never stored in a template and always goes into an environment file. */
  private boolean secret;

  /** Where the value goes; when unset see {@link #effectiveScope()}. */
  private VariableScope scope;

  /**
   * Secrets and variables without a default differ per environment; the rest is the same
   * everywhere. A secret is an environment variable even when the template says otherwise.
   */
  public VariableScope effectiveScope() {
    if (secret) {
      return VariableScope.ENVIRONMENT;
    }
    if (scope != null) {
      return scope;
    }
    return StringUtils.isEmpty(defaultValue) ? VariableScope.ENVIRONMENT : VariableScope.PROJECT;
  }
}
