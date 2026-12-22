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

package org.apache.hop.reflection.pipeline.transform;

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
    id = "PipelineLogging",
    name = "i18n::PipelineLogging.Transform.Name",
    description = "i18n::PipelineLogging.Transform.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Input",
    image = "pipeline-log.svg",
    keywords = "i18n::PipelineLoggingMeta.keyword",
    documentationUrl = "/pipeline/transforms/pipeline-logging.html")
@Getter
@Setter
@GuiPlugin
public class PipelineLoggingMeta extends BaseTransformMeta<PipelineLogging, PipelineLoggingData> {

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "PIPELINE_LOGGING_DIALOG_OPTIONS";

  @GuiWidgetElement(
      id = "loggingTransforms",
      order = "0100",
      type = GuiElementType.CHECKBOX,
      label = "i18n::PipelineLoggingDialog.LoggingTransforms.Label",
      toolTip = "i18n::PipelineLoggingDialog.LoggingTransforms.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::PipelineLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "log_transforms")
  @ExecutionAttribute(key = "hop.reflection.pipeline_logging_transforms")
  private boolean loggingTransforms;

  /** Output the parameters of the logged pipeline and their values, as JSON */
  @GuiWidgetElement(
      id = "includingParameters",
      order = "0200",
      type = GuiElementType.CHECKBOX,
      label = "i18n::PipelineLoggingDialog.IncludingParameters.Label",
      toolTip = "i18n::PipelineLoggingDialog.IncludingParameters.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::PipelineLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "include_parameters")
  private boolean includingParameters;

  /**
   * A regular expression: the variables of the logged pipeline whose names match it are output as
   * JSON. It is resolved against the logged pipeline, so each pipeline can set its own. Empty means
   * no variables field.
   */
  @GuiWidgetElement(
      id = "variablesPattern",
      order = "0300",
      type = GuiElementType.TEXT,
      label = "i18n::PipelineLoggingDialog.VariablesPattern.Label",
      toolTip = "i18n::PipelineLoggingDialog.VariablesPattern.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = "i18n::PipelineLoggingDialog.Group.Options")
  @HopMetadataProperty(key = "variables_pattern")
  private String variablesPattern;

  public PipelineLoggingMeta() {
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
    loggingTransforms = true;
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

    // Name of the pipeline
    inputRowMeta.addValueMeta(new ValueMetaString("pipelineName", 255, -1));

    // Filename of the pipeline
    inputRowMeta.addValueMeta(new ValueMetaString("pipelineFilename", 255, -1));

    // Start date of the pipeline
    inputRowMeta.addValueMeta(new ValueMetaDate("pipelineStart"));

    // End date of the pipeline
    inputRowMeta.addValueMeta(new ValueMetaDate("pipelineEnd"));

    // Pipeline log channel ID
    inputRowMeta.addValueMeta(new ValueMetaString("pipelineLogChannelId", 36, -1));

    // Parent log channel ID
    inputRowMeta.addValueMeta(new ValueMetaString("parentLogChannelId", 36, -1));

    // Logging text of the pipeline
    inputRowMeta.addValueMeta(new ValueMetaString("pipelineLogging", 1000000, -1));

    // Number of errors
    inputRowMeta.addValueMeta(new ValueMetaInteger("pipelineErrorCount", 3, 0));

    // Pipeline status description
    inputRowMeta.addValueMeta(new ValueMetaString("pipelineStatusDescription", 32, -1));

    // Parameters of the pipeline
    if (includingParameters) {
      inputRowMeta.addValueMeta(compactJson("pipelineParameters"));
    }

    // Variables of the pipeline, selected by name
    if (isIncludingVariables()) {
      inputRowMeta.addValueMeta(compactJson("pipelineVariables"));
    }

    if (loggingTransforms) {
      // Name of the transform
      inputRowMeta.addValueMeta(new ValueMetaString("transformName"));

      // Copy number of the transform
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformCopyNr"));

      // Copy number of the transform
      inputRowMeta.addValueMeta(new ValueMetaString("transformStatusDescription", 100, -1));

      // Transform log channel ID
      inputRowMeta.addValueMeta(new ValueMetaString("transformLogChannelId", 36, -1));

      // Transform logging text
      inputRowMeta.addValueMeta(new ValueMetaString("transformLoggingText", 1000000, -1));

      // Number of lines read
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesRead", 12, 0));

      // Number of lines written
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesWritten", 12, 0));

      // Number of lines input
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesInput", 12, 0));

      // Number of lines output
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesOutput", 12, 0));

      // Number of lines updated
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesUpdated", 12, 0));

      // Number of lines rejected
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformLinesRejected", 12, 0));

      // Data volume (row-based estimate from getRow, when HOP_METRIC_DATA_VOLUME is enabled)
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformDataVolume", 18, 0));

      // Data volume in (bytes from InputStream; input transforms only)
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformDataVolumeIn", 18, 0));

      // Data volume out (bytes from OutputStream; output transforms only)
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformDataVolumeOut", 18, 0));

      // Number of errors
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformErrors", 3, 0));

      // Execution start
      inputRowMeta.addValueMeta(new ValueMetaDate("transformStart"));

      // Execution end
      inputRowMeta.addValueMeta(new ValueMetaDate("transformEnd"));

      // Execution duration in ms
      inputRowMeta.addValueMeta(new ValueMetaInteger("transformDuration", 12, 0));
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
