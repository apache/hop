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
 *
 */

package org.apache.hop.reflection.workflow.transform;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaJson;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.context.ExecutionAttribute;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.reflection.LoggedValues;

@Transform(
    id = "WorkflowLogging",
    name = "i18n::WorkflowLogging.Transform.Name",
    description = "i18n::WorkflowLogging.Transform.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Input",
    documentationUrl = "/pipeline/transforms/workflow-logging.html",
    image = "workflow-log.svg",
    keywords = "i18n::WorkflowLoggingMeta.keyword")
@Getter
@Setter
@GuiPlugin
public class WorkflowLoggingMeta extends BaseTransformMeta<WorkflowLogging, WorkflowLoggingData> {

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "WORKFLOW_LOGGING_DIALOG_OPTIONS";

  @GuiWidgetElement(
      id = "loggingActionResults",
      order = "0100",
      type = GuiElementType.CHECKBOX,
      label = "i18n::WorkflowLoggingDialog.LoggingActions.Label",
      toolTip = "i18n::WorkflowLoggingDialog.LoggingActions.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::WorkflowLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "log_transforms")
  @ExecutionAttribute(key = "hop.reflection.workflow_logging_action_results")
  private boolean loggingActionResults;

  /** Output the parameters of the logged workflow and their values, as JSON */
  @GuiWidgetElement(
      id = "includingParameters",
      order = "0200",
      type = GuiElementType.CHECKBOX,
      label = "i18n::WorkflowLoggingDialog.IncludingParameters.Label",
      toolTip = "i18n::WorkflowLoggingDialog.IncludingParameters.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::WorkflowLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "include_parameters")
  private boolean includingParameters;

  /**
   * A regular expression: the variables of the logged workflow whose names match it are output as
   * JSON. It is resolved against the logged workflow, so each workflow can set its own. Empty means
   * no variables field.
   */
  @GuiWidgetElement(
      id = "variablesPattern",
      order = "0300",
      type = GuiElementType.TEXT,
      label = "i18n::WorkflowLoggingDialog.VariablesPattern.Label",
      toolTip = "i18n::WorkflowLoggingDialog.VariablesPattern.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::WorkflowLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "variables_pattern")
  private String variablesPattern;

  public WorkflowLoggingMeta() {
    super();
  }

  @Override
  public boolean consumesMainInput() {
    return false;
  }

  @Override
  public boolean canStartWithoutInput() {
    return true;
  }

  @Override
  public void setDefault() {
    loggingActionResults = true;
  }

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {

    inputRowMeta.clear();

    // Logging date
    inputRowMeta.addValueMeta(new ValueMetaDate("loggingDate"));

    // Logging date
    inputRowMeta.addValueMeta(new ValueMetaString("loggingPhase"));

    // Name of the workflow
    inputRowMeta.addValueMeta(new ValueMetaString("workflowName", 255, -1));

    // Filename of the workflow
    inputRowMeta.addValueMeta(new ValueMetaString("workflowFilename", 255, -1));

    // Start date of the workflow
    inputRowMeta.addValueMeta(new ValueMetaDate("workflowStart"));

    // End date of the workflow
    inputRowMeta.addValueMeta(new ValueMetaDate("workflowEnd"));

    // Workflow log channel ID
    inputRowMeta.addValueMeta(new ValueMetaString("workflowLogChannelId", 36, -1));

    // Parent log channel ID
    inputRowMeta.addValueMeta(new ValueMetaString("workflowParentLogChannelId", 36, -1));

    // Logging text of the workflow
    inputRowMeta.addValueMeta(new ValueMetaString("workflowLogging", 1000000, -1));

    // Number of errors
    inputRowMeta.addValueMeta(new ValueMetaInteger("workflowErrorCount", 3, 0));

    // Workflow status description
    inputRowMeta.addValueMeta(new ValueMetaString("workflowStatusDescription", 32, -1));

    // Parameters of the workflow
    if (includingParameters) {
      inputRowMeta.addValueMeta(compactJson("workflowParameters"));
    }

    // Variables of the workflow, selected by name
    if (isIncludingVariables()) {
      inputRowMeta.addValueMeta(compactJson("workflowVariables"));
    }

    if (loggingActionResults) {
      // Name of the action
      inputRowMeta.addValueMeta(new ValueMetaString("actionName"));

      // Copy number of the action
      inputRowMeta.addValueMeta(new ValueMetaInteger("actionNr"));

      // Copy number of the action
      inputRowMeta.addValueMeta(new ValueMetaBoolean("actionResult"));

      // action log channel ID
      inputRowMeta.addValueMeta(new ValueMetaString("actionLogChannelId", 36, -1));

      // action logging text
      inputRowMeta.addValueMeta(new ValueMetaString("actionLoggingText", 1000000, -1));

      // Number of errors
      inputRowMeta.addValueMeta(new ValueMetaInteger("actionErrors", 3, 0));

      // Logging date
      inputRowMeta.addValueMeta(new ValueMetaDate("actionLogDate"));

      // Execution duration in ms
      inputRowMeta.addValueMeta(new ValueMetaInteger("actionDuration", 12, 0));

      // Exit status
      inputRowMeta.addValueMeta(new ValueMetaInteger("actionExitStatus", 3, 0));

      // Nr of files retrieved
      inputRowMeta.addValueMeta(new ValueMetaInteger("actionNrFilesRetrieved", 10, 0));

      // Action filename
      inputRowMeta.addValueMeta(new ValueMetaString("actionFilename", 255, -1));

      // Action comment
      inputRowMeta.addValueMeta(new ValueMetaString("actionComment", 255, -1));

      // Action reason
      inputRowMeta.addValueMeta(new ValueMetaString("actionReason", 255, -1));
    }
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    String error = LoggedValues.checkPattern(variables.resolve(variablesPattern));
    if (error != null) {
      remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, error, transformMeta));
    }
  }

  /**
   * @return true when the output has a variables field
   */
  public boolean isIncludingVariables() {
    return StringUtils.isNotEmpty(variablesPattern);
  }

  /** A JSON field written on one line, as suits a log table or file */
  private static ValueMetaJson compactJson(String name) {
    ValueMetaJson valueMeta = new ValueMetaJson(name);
    valueMeta.setPrettyPrinting(false);
    return valueMeta;
  }
}
