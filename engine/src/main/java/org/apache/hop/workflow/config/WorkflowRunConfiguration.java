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

package org.apache.hop.workflow.config;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataCategory;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;

@HopMetadata(
    key = "workflow-run-configuration",
    name = "i18n::WorkflowRunConfiguration.name",
    description = "i18n::WorkflowRunConfiguration.description",
    image = "ui/images/workflow_run_config.svg",
    category = HopMetadataCategory.RUN_CONFIG,
    documentationUrl = "/metadata-types/workflow-run-config.html",
    hopMetadataPropertyType = HopMetadataPropertyType.WORKFLOW_RUN_CONFIG,
    supportsGlobalReplace = true)
public class WorkflowRunConfiguration extends HopMetadataBase implements Cloneable, IHopMetadata {

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID =
      "WorkflowRunConfiguration-PluginSpecific-Options";

  @HopMetadataProperty private String description;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.WORKFLOW_RUN_CONFIG)
  private IWorkflowEngineRunConfiguration engineRunConfiguration;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.EXEC_INFO_LOCATION)
  private String executionInfoLocationName;

  /** The name of the lineage sink the runs report their lineage to, besides the default ones. */
  @Getter
  @Setter
  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.LINEAGE_SINK)
  private String lineageSinkName;

  /** Standard configuration variables applied to the workflow variables before execution. */
  @Getter
  @Setter
  @HopMetadataProperty(storeListAsJsonString = true)
  private List<DescribedVariable> configurationVariables;

  @HopMetadataProperty protected boolean defaultSelection;

  /** When set, log the workflow description at Basic level at the start of the run. */
  @Getter
  @Setter
  @HopMetadataProperty(defaultBoolean = false)
  private boolean logDescriptionAtStart;

  public WorkflowRunConfiguration() {
    configurationVariables = new ArrayList<>();
  }

  public WorkflowRunConfiguration(
      String name,
      String description,
      String executionInfoLocationName,
      IWorkflowEngineRunConfiguration engineRunConfiguration,
      boolean defaultSelection) {
    this();
    this.name = name;
    this.description = description;
    this.executionInfoLocationName = executionInfoLocationName;
    this.engineRunConfiguration = engineRunConfiguration;
    this.defaultSelection = defaultSelection;
  }

  public WorkflowRunConfiguration(WorkflowRunConfiguration c) {
    this();
    this.name = c.name;
    this.description = c.description;
    this.executionInfoLocationName = c.executionInfoLocationName;
    this.lineageSinkName = c.lineageSinkName;
    if (c.engineRunConfiguration != null) {
      this.engineRunConfiguration = c.engineRunConfiguration.clone();
    }
    this.defaultSelection = c.defaultSelection;
    this.logDescriptionAtStart = c.logDescriptionAtStart;
    if (c.configurationVariables != null) {
      this.configurationVariables.addAll(
          c.configurationVariables.stream()
              .map(v -> v == null ? null : new DescribedVariable(v))
              .collect(java.util.stream.Collectors.toList()));
    }
  }

  /** Applies the standard configuration variables to the given variable scope. */
  public void applyToVariables(IVariables variables) {
    for (DescribedVariable vvd : configurationVariables) {
      if (StringUtils.isNotEmpty(vvd.getName())) {
        variables.setVariable(vvd.getName(), variables.resolve(vvd.getValue()));
      }
    }
  }

  @Override
  protected WorkflowRunConfiguration clone() {
    return new WorkflowRunConfiguration(this);
  }

  /**
   * Gets description
   *
   * @return value of description
   */
  public String getDescription() {
    return description;
  }

  /**
   * @param description The description to set
   */
  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * Gets engineRunConfiguration
   *
   * @return value of engineRunConfiguration
   */
  public IWorkflowEngineRunConfiguration getEngineRunConfiguration() {
    return engineRunConfiguration;
  }

  /**
   * @param engineRunConfiguration The engineRunConfiguration to set
   */
  public void setEngineRunConfiguration(IWorkflowEngineRunConfiguration engineRunConfiguration) {
    this.engineRunConfiguration = engineRunConfiguration;
  }

  /**
   * Gets executionInfoLocationName
   *
   * @return value of executionInfoLocationName
   */
  public String getExecutionInfoLocationName() {
    return executionInfoLocationName;
  }

  /**
   * Sets executionInfoLocationName
   *
   * @param executionInfoLocationName value of executionInfoLocationName
   */
  public void setExecutionInfoLocationName(String executionInfoLocationName) {
    this.executionInfoLocationName = executionInfoLocationName;
  }

  /**
   * Gets defaultSelection
   *
   * @return value of defaultSelection
   */
  public boolean isDefaultSelection() {
    return defaultSelection;
  }

  /**
   * Sets defaultSelection
   *
   * @param defaultSelection value of defaultSelection
   */
  public void setDefaultSelection(boolean defaultSelection) {
    this.defaultSelection = defaultSelection;
  }

  /**
   * Find the first default run configuration in the metadata and return it. Return null if there's
   * no default.
   *
   * @param metadataProvider
   * @return The default run configuration or null if none is specified.
   * @throws HopException
   */
  public static final WorkflowRunConfiguration findDefault(IHopMetadataProvider metadataProvider)
      throws HopException {
    for (WorkflowRunConfiguration runConfiguration :
        metadataProvider.getSerializer(WorkflowRunConfiguration.class).loadAll()) {
      if (runConfiguration.isDefaultSelection()) {
        return runConfiguration;
      }
    }

    return null;
  }

  /**
   * Clear the default flag on every workflow run configuration except the one named {@code
   * keepName}, and save those updates. Ensures at most one default after the named configuration is
   * saved as default.
   *
   * @param metadataProvider the metadata provider
   * @param keepName name of the run configuration that should remain (or become) the default
   * @throws HopException if metadata cannot be loaded or saved
   */
  public static void clearDefaultFlagFromOthers(
      IHopMetadataProvider metadataProvider, String keepName) throws HopException {
    IHopMetadataSerializer<WorkflowRunConfiguration> serializer =
        metadataProvider.getSerializer(WorkflowRunConfiguration.class);
    for (WorkflowRunConfiguration runConfiguration : serializer.loadAll()) {
      if (runConfiguration.isDefaultSelection()
          && !Objects.equals(runConfiguration.getName(), keepName)) {
        runConfiguration.setDefaultSelection(false);
        serializer.save(runConfiguration);
      }
    }
  }
}
