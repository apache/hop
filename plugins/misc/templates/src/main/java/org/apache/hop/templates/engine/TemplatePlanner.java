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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.HopInstallSpecFiles;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateType;
import org.apache.hop.templates.model.TemplateVariable;
import org.apache.hop.templates.model.VariableScope;

/** Works out what adding a template would do. Nothing is written. */
public class TemplatePlanner {

  /** The folder the record of an added template goes in, below the metadata folder. */
  public static final String RECORD_FOLDER = "applied-template";

  /** The files a project template may hold and an items template may not. */
  static final Set<String> PROJECT_FILES =
      Set.of("project-config.json", HopInstallSpecFiles.DEFAULT_FILENAME);

  private final String hopVersion;
  private final IPluginInstallService installService;

  /**
   * @param hopVersion the running Hop version, {@code null} when unknown
   * @param installService checks the requirements; {@code null} when the marketplace is missing
   */
  public TemplatePlanner(String hopVersion, IPluginInstallService installService) {
    this.hopVersion = hopVersion;
    this.installService = installService;
  }

  public TemplatePlan plan(
      TemplatePackage templatePackage, ITemplateTarget target, TemplateApplyOptions options)
      throws HopException {
    TemplatePlan plan = new TemplatePlan();
    plan.setTemplatePackage(templatePackage);
    plan.setOptions(options);
    TemplateDescriptor descriptor = templatePackage.getDescriptor();

    checkDescriptor(descriptor, plan);
    if (!plan.isApplicable()) {
      return plan;
    }
    String metadataFolder = target.getMetadataFolder();
    String recordPath = metadataFolder + "/" + RECORD_FOLDER + "/" + descriptor.getId() + ".json";
    if (target.sha256(recordPath) != null) {
      plan.getErrors()
          .add(
              "Template '"
                  + descriptor.getId()
                  + "' was added to "
                  + target.getDescription()
                  + " already ("
                  + recordPath
                  + ")");
    }
    if (StringUtils.isNotBlank(eulaVersion(descriptor))
        && !eulaVersion(descriptor).equals(options.getEulaVersion())) {
      plan.getErrors()
          .add(
              "Accept the licence agreement of the template first: "
                  + StringUtils.defaultString(descriptor.getEula().getUrl())
                  + " (version "
                  + eulaVersion(descriptor)
                  + ")");
    }

    planFiles(templatePackage, target, options, metadataFolder, plan);
    planVariables(descriptor, target, options, plan);
    planRequirements(descriptor, target, plan);
    plan.getReview().addAll(ContentReview.review(templatePackage));
    return plan;
  }

  private static String eulaVersion(TemplateDescriptor descriptor) {
    if (descriptor.getEula() == null) {
      return null;
    }
    return StringUtils.defaultIfBlank(descriptor.getEula().getVersion(), "1");
  }

  private void checkDescriptor(TemplateDescriptor descriptor, TemplatePlan plan) {
    if (!TemplateValidator.isValidId(descriptor.getId())) {
      plan.getErrors().add("The template has no valid id: " + descriptor.getId());
    }
    if (descriptor.getType() == null) {
      plan.getErrors().add("The template has no type: use project or items");
    }
    if (!HopVersions.fits(hopVersion, descriptor.getHop())) {
      plan.getErrors()
          .add(
              "The template needs Hop "
                  + StringUtils.defaultIfBlank(descriptor.getHop().getMin(), "*")
                  + " to "
                  + StringUtils.defaultIfBlank(descriptor.getHop().getMax(), "*")
                  + "; this is Hop "
                  + hopVersion);
    }
  }

  private void planFiles(
      TemplatePackage templatePackage,
      ITemplateTarget target,
      TemplateApplyOptions options,
      String metadataFolder,
      TemplatePlan plan)
      throws HopException {
    TemplateDescriptor descriptor = templatePackage.getDescriptor();
    boolean items = descriptor.getType() == TemplateType.ITEMS;
    String folder = "";
    if (items) {
      folder =
          StringUtils.defaultIfBlank(
              options.getFolder(),
              StringUtils.defaultIfBlank(
                  descriptor.getInstall() == null ? null : descriptor.getInstall().getFolder(),
                  descriptor.getId()));
      folder = StringUtils.strip(folder.trim().replace('\\', '/'), "/");
      if (!folder.isEmpty()) {
        folder = TemplateZip.checkedName(folder);
      }
      plan.setFolder(folder);
    }
    Set<String> planned = new HashSet<>();
    for (String source : templatePackage.getFiles()) {
      if (items && PROJECT_FILES.contains(source)) {
        plan.getErrors().add("An items template cannot contain " + source);
        continue;
      }
      boolean metadata = source.startsWith("metadata/");
      String targetPath;
      if (items) {
        targetPath =
            metadata
                ? join(metadataFolder, source.substring("metadata/".length()))
                : join(folder, source);
      } else {
        targetPath = source;
      }
      String sourceSha = ProjectFolderTarget.sha256(templatePackage.resolve(source));
      String targetSha = target.sha256(targetPath);
      FileAction action;
      if (targetSha == null) {
        action = FileAction.ADD;
      } else if (targetSha.equals(sourceSha)) {
        action = FileAction.SKIP_IDENTICAL;
      } else {
        switch (options.getConflicts()) {
          case OVERWRITE -> action = FileAction.OVERWRITE;
          case RENAME -> {
            if (metadata) {
              action = FileAction.SKIP_CONFLICT;
              plan.getWarnings()
                  .add(
                      "Metadata item "
                          + targetPath
                          + " exists with other content and is kept; renaming metadata items"
                          + " comes later");
            } else {
              action = FileAction.RENAME;
              targetPath = freeName(target, targetPath, planned);
            }
          }
          default -> action = FileAction.SKIP_CONFLICT;
        }
      }
      planned.add(targetPath);
      plan.getFiles().add(new PlannedFile(source, targetPath, action, metadata, sourceSha));
    }
  }

  private static String join(String folder, String path) {
    return StringUtils.isEmpty(folder) ? path : folder + "/" + path;
  }

  /** {@code name-1.ext}, {@code name-2.ext}, ... whichever is free first. */
  private static String freeName(ITemplateTarget target, String path, Set<String> planned)
      throws HopException {
    int slash = path.lastIndexOf('/');
    int dot = path.lastIndexOf('.');
    boolean hasExtension = dot > slash + 1;
    String base = hasExtension ? path.substring(0, dot) : path;
    String extension = hasExtension ? path.substring(dot) : "";
    for (int i = 1; i < 1000; i++) {
      String candidate = base + "-" + i + extension;
      if (!planned.contains(candidate) && target.sha256(candidate) == null) {
        return candidate;
      }
    }
    throw new HopException("No free name for " + path);
  }

  private void planVariables(
      TemplateDescriptor descriptor,
      ITemplateTarget target,
      TemplateApplyOptions options,
      TemplatePlan plan)
      throws HopException {
    List<TemplateVariable> variables =
        descriptor.getVariables() == null ? List.of() : descriptor.getVariables();
    if (variables.isEmpty()) {
      return;
    }
    List<DescribedVariable> projectVariables = target.getProjectVariables();
    String environment = chooseEnvironment(target, options, variables, plan);
    plan.setEnvironment(environment);
    List<DescribedVariable> environmentVariables =
        environment == null ? List.of() : environmentVariables(target, environment, plan);

    for (TemplateVariable variable : variables) {
      if (StringUtils.isBlank(variable.getName())) {
        continue;
      }
      VariableScope scope = variable.effectiveScope();
      String value =
          options.getValues().containsKey(variable.getName())
              ? options.getValues().get(variable.getName())
              : variable.getDefaultValue();
      PlannedVariable.Action action;
      if (scope == VariableScope.ENVIRONMENT && environment == null) {
        action = PlannedVariable.Action.NOT_SET;
      } else {
        List<DescribedVariable> existing =
            scope == VariableScope.PROJECT ? projectVariables : environmentVariables;
        DescribedVariable current = find(existing, variable.getName());
        if (current != null && !options.isOverwriteVariables()) {
          action = PlannedVariable.Action.KEEP;
          if (!StringUtils.equals(current.getValue(), value) && !variable.isSecret()) {
            plan.getWarnings()
                .add(
                    "Variable "
                        + variable.getName()
                        + " keeps its value '"
                        + current.getValue()
                        + "'");
          }
        } else {
          action = PlannedVariable.Action.SET;
        }
      }
      plan.getVariables()
          .add(
              new PlannedVariable(
                  variable.getName(),
                  scope,
                  StringUtils.defaultString(value),
                  variable.isSecret(),
                  action,
                  StringUtils.defaultString(variable.getDescription())));
    }
    long notSet =
        plan.getVariables().stream()
            .filter(v -> v.getAction() == PlannedVariable.Action.NOT_SET)
            .count();
    if (notSet > 0) {
      plan.getWarnings()
          .add(
              notSet
                  + " environment variable(s) are not set: "
                  + target.getDescription()
                  + " has no environment to put them in");
    }
  }

  private static List<DescribedVariable> environmentVariables(
      ITemplateTarget target, String environment, TemplatePlan plan) {
    try {
      return target.getEnvironmentVariables(environment);
    } catch (HopException e) {
      plan.getErrors().add(e.getMessage());
      return List.of();
    }
  }

  private static String chooseEnvironment(
      ITemplateTarget target,
      TemplateApplyOptions options,
      List<TemplateVariable> variables,
      TemplatePlan plan)
      throws HopException {
    boolean needed =
        variables.stream().anyMatch(v -> v.effectiveScope() == VariableScope.ENVIRONMENT);
    if (!needed) {
      return null;
    }
    List<String> environments = target.getEnvironments();
    if (StringUtils.isNotBlank(options.getEnvironment())) {
      if (!environments.contains(options.getEnvironment())) {
        plan.getErrors()
            .add(
                "Environment '"
                    + options.getEnvironment()
                    + "' does not belong to "
                    + target.getDescription());
        return null;
      }
      return options.getEnvironment();
    }
    if (environments.size() == 1) {
      return environments.get(0);
    }
    if (environments.size() > 1) {
      plan.getErrors()
          .add(
              "Choose the environment for the template's environment variables: "
                  + String.join(", ", environments));
    }
    return null;
  }

  private void planRequirements(
      TemplateDescriptor descriptor, ITemplateTarget target, TemplatePlan plan)
      throws HopException {
    if (descriptor.getRequires() == null || descriptor.getRequires().isEmpty()) {
      return;
    }
    HopInstallSpec required = descriptor.getRequires().toInstallSpec();
    HopInstallSpec merged = copy(target.getRequirements());
    List<String> changes = RequirementsMerger.merge(merged, required);
    if (!changes.isEmpty()) {
      plan.setRequirements(merged);
      plan.getRequirementChanges().addAll(changes);
    }
    if (installService != null) {
      try {
        plan.setMissingPlugins(installService.findMissing(required));
      } catch (HopException e) {
        plan.getWarnings().add("Unable to check the installed plugins: " + e.getMessage());
      }
    }
  }

  /** A copy, so the target's own spec is not changed by planning. */
  private static HopInstallSpec copy(HopInstallSpec spec) throws HopException {
    HopInstallSpec copy = new HopInstallSpec();
    copy.setVersion(spec.getVersion());
    copy.setHopVersion(spec.getHopVersion());
    copy.setEnforceOnRun(spec.isEnforceOnRun());
    copy.setRepositories(new ArrayList<>(nullSafe(spec.getRepositories())));
    copy.setPlugins(new ArrayList<>());
    for (HopInstallSpec.PluginRef plugin : nullSafe(spec.getPlugins())) {
      HopInstallSpec.PluginRef p = new HopInstallSpec.PluginRef();
      p.setGroupId(plugin.getGroupId());
      p.setArtifactId(plugin.getArtifactId());
      p.setVersion(plugin.getVersion());
      copy.getPlugins().add(p);
    }
    copy.setDependencies(new ArrayList<>());
    for (HopInstallSpec.DependencyRef dependency : nullSafe(spec.getDependencies())) {
      HopInstallSpec.DependencyRef d = new HopInstallSpec.DependencyRef();
      d.setGroupId(dependency.getGroupId());
      d.setArtifactId(dependency.getArtifactId());
      d.setVersion(dependency.getVersion());
      d.setTarget(dependency.getTarget());
      copy.getDependencies().add(d);
    }
    return copy;
  }

  private static <T> List<T> nullSafe(List<T> list) {
    return list == null ? List.of() : list;
  }

  private static DescribedVariable find(List<DescribedVariable> list, String name) {
    for (DescribedVariable variable : list) {
      if (name.equals(variable.getName())) {
        return variable;
      }
    }
    return null;
  }
}
