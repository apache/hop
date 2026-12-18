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

package org.apache.hop.templates.command;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import org.apache.hop.templates.engine.PlannedFile;
import org.apache.hop.templates.engine.PlannedVariable;
import org.apache.hop.templates.engine.ReviewItem;
import org.apache.hop.templates.engine.TemplatePlan;
import org.apache.hop.templates.metadata.AppliedTemplate;

/**
 * What {@code hop template apply --json} prints. Variable values are left out: they may be secrets.
 */
@Getter
public class TemplateReport {

  private String id;
  private String version;
  private boolean applied;
  private String folder;
  private String environment;
  private final List<File> files = new ArrayList<>();
  private final List<Variable> variables = new ArrayList<>();
  private final List<String> requirementChanges = new ArrayList<>();
  private List<String> missingPlugins;
  private final List<String> review = new ArrayList<>();
  private final List<String> warnings = new ArrayList<>();
  private final List<String> errors = new ArrayList<>();

  /** A file in the report. */
  public record File(String path, String action) {}

  /** A variable in the report. */
  public record Variable(String name, String scope, boolean secret, String action) {}

  public static TemplateReport of(TemplatePlan plan, AppliedTemplate record) {
    TemplateReport report = new TemplateReport();
    report.id = plan.getTemplatePackage().getDescriptor().getId();
    report.version = plan.getTemplatePackage().getDescriptor().getVersion();
    report.applied = record != null;
    report.folder = plan.getFolder();
    report.environment = plan.getEnvironment();
    for (PlannedFile file : plan.getFiles()) {
      report.files.add(new File(file.getTarget(), file.getAction().name()));
    }
    for (PlannedVariable variable : plan.getVariables()) {
      report.variables.add(
          new Variable(
              variable.getName(),
              variable.getScope().yamlValue(),
              variable.isSecret(),
              variable.getAction().name()));
    }
    report.requirementChanges.addAll(plan.getRequirementChanges());
    report.missingPlugins = plan.getMissingPlugins();
    for (ReviewItem item : plan.getReview()) {
      report.review.add(item.getFile() + ": " + item.getWhat());
    }
    report.warnings.addAll(plan.getWarnings());
    report.errors.addAll(plan.getErrors());
    return report;
  }
}
