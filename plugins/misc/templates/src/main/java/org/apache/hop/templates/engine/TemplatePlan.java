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

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;

/**
 * Everything adding a template would do, worked out before anything is written: the files and their
 * conflicts, the variables and where they go, the requirements, and what to review.
 */
@Getter
@Setter
public class TemplatePlan {
  private TemplatePackage templatePackage;
  private TemplateApplyOptions options;

  /** For an items template: the folder in the project, relative to the project home. */
  private String folder;

  private final List<PlannedFile> files = new ArrayList<>();
  private final List<PlannedVariable> variables = new ArrayList<>();

  /** The environment that receives the environment variables, or {@code null}. */
  private String environment;

  /** The project's requirements after the merge, or {@code null} when they do not change. */
  private HopInstallSpec requirements;

  /** What the merge adds or raises, for display. */
  private final List<String> requirementChanges = new ArrayList<>();

  /** Plugins and jars that are not installed, or {@code null} when that cannot be checked. */
  private List<String> missingPlugins;

  private final List<ReviewItem> review = new ArrayList<>();
  private final List<String> warnings = new ArrayList<>();

  /** Reasons the template cannot be added; empty when it can. */
  private final List<String> errors = new ArrayList<>();

  public boolean isApplicable() {
    return errors.isEmpty();
  }

  public long countFiles(FileAction action) {
    return files.stream().filter(f -> f.getAction() == action).count();
  }
}
