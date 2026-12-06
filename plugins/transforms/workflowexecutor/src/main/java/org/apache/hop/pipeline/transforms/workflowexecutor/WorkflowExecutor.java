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

package org.apache.hop.pipeline.transforms.workflowexecutor;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.Result;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.parameters.SubExecutionParameters;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.ExecutionWait;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEngineFactory;

/** Execute a workflow for every input row. */
public class WorkflowExecutor extends BaseTransform<WorkflowExecutorMeta, WorkflowExecutorData> {
  private static final Class<?> PKG = WorkflowExecutorMeta.class;

  public WorkflowExecutor(
      TransformMeta transformMeta,
      WorkflowExecutorMeta meta,
      WorkflowExecutorData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * Process a single row. In our case, we send one row of data to a piece of pipeline. In the
   * pipeline, we look up the MappingInput transform to send our rows to it. As a consequence, for
   * the time being, there can only be one MappingInput and one MappingOutput transform in the
   * WorkflowExecutor.
   */
  @Override
  public boolean processRow() throws HopException {
    try {
      // Wait for a row...
      //
      Object[] row = getRow();

      if (row == null) {
        if (data.groupBuffer != null && !data.groupBuffer.isEmpty()) {
          executeWorkflow();
        }
        setOutputDone();
        return false;
      }

      if (first) {
        first = false;
        if (!meta.isFilenameInField()) {
          initOnFirstProcessingIteration();
        }
      }

      if (meta.isFilenameInField()) {
        int pos = getInputRowMeta().indexOfValue(meta.getFilenameField());
        if (pos < 0) {
          throw new HopException(
              BaseMessages.getString(
                  PKG, "WorkflowExecutor.Exception.UnableToFindField", meta.getFilenameField()));
        }
        String filename = getInputRowMeta().getString(row, pos);
        if (data.prevFilename == null || !data.prevFilename.equals(filename)) {
          // When grouping by size, flush a partial group before switching child workflow so each
          // execution only receives rows for the previous path. Per-copy buffer; shared meta is
          // not touched (see runtimeWorkflowFilename).
          if (data.prevFilename != null
              && data.groupSize > 0
              && data.groupBuffer != null
              && !data.groupBuffer.isEmpty()) {
            executeWorkflow();
          }
          if (isDetailed()) {
            logDetailed("Identified a new workflow to execute: '" + filename + "'");
          }
          data.runtimeWorkflowFilename = filename;
          data.prevFilename = filename;
          if (!initWorkflow()) {
            throw new HopException(
                BaseMessages.getString(
                    PKG, "WorkflowExecutor.Exception.UnableToLoadWorkflow", filename));
          }
          initOnFirstProcessingIteration();
        }
      }

      // Grouping by field and execution time works ONLY if grouping by size is disabled.
      if (data.groupSize < 0) {
        if (data.groupFieldIndex >= 0) { // grouping by field
          Object groupFieldData = row[data.groupFieldIndex];
          if (data.prevGroupFieldData != null
              && data.groupFieldMeta.compare(data.prevGroupFieldData, groupFieldData) != 0) {
            executeWorkflow();
          }
          data.prevGroupFieldData = groupFieldData;
        } else if (data.groupTime > 0) { // grouping by execution time
          long now = System.currentTimeMillis();
          if (now - data.groupTimeStart >= data.groupTime) {
            executeWorkflow();
          }
        }
      }

      // Add next value AFTER workflow execution, in case we are grouping by field,
      // and BEFORE checking size of a group, in case we are grouping by size.
      data.groupBuffer.add(
          new RowMetaAndData(getInputRowMeta(), row)); // should we clone for safety?

      // Grouping by size.
      // If group buffer size exceeds specified limit, then execute workflow and flush group buffer.
      if (data.groupSize > 0 && data.groupBuffer.size() >= data.groupSize) {
        // Pass all input rows...
        executeWorkflow();
      }

      return true;
    } catch (Exception e) {
      throw new HopException(BaseMessages.getString(PKG, "WorkflowExecutor.UnexpectedError"), e);
    }
  }

  private void initOnFirstProcessingIteration() throws HopException {
    // calculate the various output row layouts first...
    //
    data.inputRowMeta = getInputRowMeta();
    data.executionResultsOutputRowMeta = data.inputRowMeta.clone();
    data.resultRowsOutputRowMeta = data.inputRowMeta.clone();
    data.resultFilesOutputRowMeta = data.inputRowMeta.clone();

    if (meta.getExecutionResultTargetTransformMeta() != null) {
      meta.getFields(
          data.executionResultsOutputRowMeta,
          getTransformName(),
          null,
          meta.getExecutionResultTargetTransformMeta(),
          this,
          metadataProvider);
      data.executionResultRowSet =
          findOutputRowSet(meta.getExecutionResultTargetTransformMeta().getName());
    }
    if (meta.getResultRowsTargetTransformMeta() != null) {
      meta.getFields(
          data.resultRowsOutputRowMeta,
          getTransformName(),
          null,
          meta.getResultRowsTargetTransformMeta(),
          this,
          metadataProvider);
      data.resultRowsRowSet = findOutputRowSet(meta.getResultRowsTargetTransformMeta().getName());
    }
    if (meta.getResultFilesTargetTransformMeta() != null) {
      meta.getFields(
          data.resultFilesOutputRowMeta,
          getTransformName(),
          null,
          meta.getResultFilesTargetTransformMeta(),
          this,
          metadataProvider);
      data.resultFilesRowSet = findOutputRowSet(meta.getResultFilesTargetTransformMeta().getName());
    }

    // Remember which column to group on, if any...
    //
    data.groupFieldIndex = -1;
    if (!Utils.isEmpty(data.groupField)) {
      data.groupFieldIndex = getInputRowMeta().indexOfValue(data.groupField);
      if (data.groupFieldIndex < 0) {
        throw new HopException(
            BaseMessages.getString(
                PKG, "WorkflowExecutor.Exception.GroupFieldNotFound", data.groupField));
      }
      data.groupFieldMeta = getInputRowMeta().getValueMeta(data.groupFieldIndex);
    }

    // Edge case: no grouping information given at all...
    //
    if (data.groupSize < 0 && data.groupFieldIndex < 0 && data.groupTime <= 0) {
      // We assume that we want to execute once per input row, not once for all the input
      // rows...
      // This is the default but the case might come about anyway
      //
      data.groupSize = 1;
    }
  }

  private void executeWorkflow() throws HopException {

    // If we got 0 rows on input we don't really want to execute the workflow
    //
    if (data.groupBuffer.isEmpty()) {
      return;
    }

    data.groupTimeStart = System.currentTimeMillis();

    if (first) {
      discardLogLines(data);
    }

    data.executorWorkflow = createWorkflow(data.executorWorkflowMeta, this);

    // Re-apply variables from this transform after factory create so nested execution-info
    // locations see HOP_DATA / EXECUTIONS_INFORMATION_FOLDER (and any mapPartitions injects).
    data.executorWorkflow.initializeFrom(this);
    data.executorWorkflow.setParentPipeline(getPipeline());
    data.executorWorkflow.setLogLevel(getLogLevel());
    data.executorWorkflow.setInternalHopVariables();

    // Copy the parameters
    data.executorWorkflow.copyParametersFromDefinitions(data.executorWorkflowMeta);

    // Pass the accumulated rows
    //
    data.executorWorkflow.setSourceRows(data.groupBuffer);

    // Pass parameter values
    //
    passParametersToWorkflow();

    // keep track for drill down in HopGui...
    //
    getPipeline().addActiveSubWorkflow(getTransformName(), data.executorWorkflow);

    final var childWorkflow = data.executorWorkflow;
    AtomicReference<Result> resultRef = new AtomicReference<>();
    Thread runner =
        new Thread(
            () -> resultRef.set(childWorkflow.startExecution()),
            "WorkflowExecutor-" + getTransformName());
    runner.start();

    long timeoutMs = ExecutionWait.parseTimeoutMs(this, meta.getWaitTimeout());
    boolean finishedInTime =
        ExecutionWait.waitForThread(
            runner, () -> isStopped() || getPipeline().isStopped(), timeoutMs);

    if (!finishedInTime || isStopped() || getPipeline().isStopped()) {
      if (!finishedInTime) {
        logError(
            BaseMessages.getString(
                PKG, "WorkflowExecutor.Log.WaitTimeoutReached", Long.toString(timeoutMs)));
      }
      childWorkflow.stopExecution();
      ExecutionWait.joinQuietly(runner);
    }

    Result result = resultRef.get();
    if (result == null) {
      result = new Result();
      result.setResult(false);
      result.setNrErrors(1);
    }
    if (!finishedInTime) {
      result.setResult(false);
      result.setNrErrors(Math.max(1, result.getNrErrors()));
    }

    // First the natural output...
    // Execution-result rows keep the first input row fields (e.g. filename) and append metrics.
    //
    if (meta.getExecutionResultTargetTransformMeta() != null) {
      Object[] outputRow = RowDataUtil.allocateRowData(data.executionResultsOutputRowMeta.size());
      int idx = 0;

      // Copy fields from the first buffered input row
      Object[] inputData = data.groupBuffer.get(0).getData();
      int nrInputFields = data.inputRowMeta.size();
      for (int i = 0; i < nrInputFields; i++) {
        outputRow[idx++] = inputData[i];
      }

      if (!Utils.isEmpty(meta.getExecutionTimeField())) {
        outputRow[idx++] = System.currentTimeMillis() - data.groupTimeStart;
      }
      if (!Utils.isEmpty(meta.getExecutionResultField())) {
        outputRow[idx++] = result.isResult();
      }
      if (!Utils.isEmpty(meta.getExecutionNrErrorsField())) {
        outputRow[idx++] = result.getNrErrors();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesReadField())) {
        outputRow[idx++] = result.getNrLinesRead();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesWrittenField())) {
        outputRow[idx++] = result.getNrLinesWritten();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesInputField())) {
        outputRow[idx++] = result.getNrLinesInput();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesOutputField())) {
        outputRow[idx++] = result.getNrLinesOutput();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesRejectedField())) {
        outputRow[idx++] = result.getNrLinesRejected();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesUpdatedField())) {
        outputRow[idx++] = result.getNrLinesUpdated();
      }
      if (!Utils.isEmpty(meta.getExecutionLinesDeletedField())) {
        outputRow[idx++] = result.getNrLinesDeleted();
      }
      if (!Utils.isEmpty(meta.getExecutionFilesRetrievedField())) {
        outputRow[idx++] = result.getNrFilesRetrieved();
      }
      if (!Utils.isEmpty(meta.getExecutionExitStatusField())) {
        outputRow[idx++] = (long) result.getExitStatus();
      }
      if (!Utils.isEmpty(meta.getExecutionLogTextField())) {
        String channelId = data.executorWorkflow.getLogChannelId();
        String logText = HopLogStore.getAppender().getBuffer(channelId, false).toString();
        outputRow[idx++] = logText;
      }
      if (!Utils.isEmpty(meta.getExecutionLogChannelIdField())) {
        outputRow[idx++] = data.executorWorkflow.getLogChannelId();
      }

      putRowTo(data.executionResultsOutputRowMeta, outputRow, data.executionResultRowSet);
    }

    // Optionally also send the result rows to a specified target transform...
    //
    boolean rowConsistencyChecked = false;

    String missingFields = "";
    String expectedTypes = "";
    String currentTypes = "";

    if (meta.getResultRowsTargetTransformMeta() != null && result.getRows() != null) {

      for (RowMetaAndData row : result.getRows()) {
        // .. but before, perform all the consistency checks just one time just in the first result
        // row
        if (!rowConsistencyChecked) {
          for (int i = 0; i < meta.getResultRowsField().size(); i++) {
            int idx = row.getRowMeta().indexOfValue(meta.getResultRowsField().get(i).getName());

            if (idx == -1) {
              missingFields +=
                  (!missingFields.isEmpty() ? "," : "")
                      + meta.getResultRowsField().get(i).getName();
            }

            IValueMeta valueMeta = row.getRowMeta().getValueMeta(i);

            if (valueMeta != null
                && valueMeta.getType()
                    != ValueMetaFactory.getIdForValueMeta(
                        meta.getResultRowsField().get(i).getType())) {
              expectedTypes +=
                  (!expectedTypes.isEmpty() ? "," : "")
                      + meta.getResultRowsField().get(i).getType();
              currentTypes += (!currentTypes.isEmpty() ? "," : "") + valueMeta.getTypeDesc();
            }
          }
          rowConsistencyChecked = true;

          if (!missingFields.isEmpty()) {
            logError("Unable to find required fields [" + missingFields + "] in result row!");
          }

          if (!currentTypes.isEmpty()) {
            logError(
                BaseMessages.getString(
                    PKG, "WorkflowExecutor.IncorrectDataTypePassed", currentTypes, expectedTypes));
            throw new HopException(
                "We got into troubles while performing a consistency check on incoming result"
                    + " rows!");
          }
        }

        Object[] targetRow = RowDataUtil.allocateRowData(data.resultRowsOutputRowMeta.size());

        for (int i = 0; i < meta.getResultRowsField().size(); i++) {
          targetRow[i] = row.getData()[i];
        }

        putRowTo(data.resultRowsOutputRowMeta, targetRow, data.resultRowsRowSet);
      }
    }

    if (meta.getResultFilesTargetTransformMeta() != null && result.getResultFilesList() != null) {
      for (ResultFile resultFile : result.getResultFilesList()) {
        Object[] targetRow = RowDataUtil.allocateRowData(data.resultFilesOutputRowMeta.size());
        int idx = 0;
        targetRow[idx++] = resultFile.getFile().getName().toString();

        // TODO: time, origin, ...

        putRowTo(data.resultFilesOutputRowMeta, targetRow, data.resultFilesRowSet);
      }
    }

    data.groupBuffer.clear();
  }

  @VisibleForTesting
  IWorkflowEngine<WorkflowMeta> createWorkflow(
      WorkflowMeta workflowMeta, ILoggingObject parentLogging) throws HopException {

    // Use this transform as the variable source (same space as the parent pipeline, including
    // Spark-injected HOP_DATA / EXECUTIONS_INFORMATION_FOLDER) so execution-info location paths
    // resolve when the workflow is nested under Native Spark mapPartitions / DRIVER_ONLY.
    return WorkflowEngineFactory.createWorkflowEngine(
        this,
        resolve(meta.getRunConfigurationName()),
        metadataProvider,
        workflowMeta,
        parentLogging);
  }

  @VisibleForTesting
  void discardLogLines(WorkflowExecutorData data) {
    // Keep the strain on the logging back-end conservative.
    // TODO: make this optional/user-defined later
    if (data.executorWorkflow != null) {
      HopLogStore.discardLines(data.executorWorkflow.getLogChannelId(), false);
      LoggingRegistry.getInstance()
          .removeIncludingChildren(data.executorWorkflow.getLogChannelId());
    }
  }

  private void passParametersToWorkflow() throws HopException {
    // Set parameters, when fields are used take the first row in the set.
    //
    List<WorkflowExecutorParameters> parameters = meta.getParameters();

    List<String> names = new ArrayList<>();
    List<String> values = new ArrayList<>();
    for (WorkflowExecutorParameters parameter : parameters) {
      String variableName = parameter.getVariable();
      String variableInput = parameter.getInput();
      String fieldName = parameter.getField();
      String variableValue = null;
      if (StringUtils.isNotEmpty(variableName)
          && (StringUtils.isNotEmpty(fieldName) || StringUtils.isNotEmpty(variableInput))) {
        // The value is provided by a field in an input row
        //
        if (StringUtils.isNotEmpty(fieldName)) {
          int idx = getInputRowMeta().indexOfValue(this.resolve(fieldName));
          if (idx < 0) {
            throw new HopException(
                BaseMessages.getString(
                    PKG, "WorkflowExecutor.Exception.UnableToFindField", this.resolve(fieldName)));
          }
          variableValue = data.groupBuffer.get(0).getString(idx, "");
        } else {
          // The value is provided by a static String or variable expression as an Input value
          //
          if (StringUtils.isNotEmpty(variableInput)) {
            variableValue = this.resolve(variableInput);
          }
        }

        names.add(variableName);
        values.add(Const.NVL(variableValue, ""));
      }
    }

    // A sub-workflow resolves its parameters exactly like a sub-pipeline does. This is also where
    // "pass parent values to matching parameters" is honoured, which used to be a dialog-only
    // setting on this transform.
    //
    SubExecutionParameters.activate(
        data.executorWorkflow,
        data.executorWorkflow,
        this,
        data.executorWorkflow.listParameters(),
        names.toArray(new String[0]),
        values.toArray(new String[0]),
        meta.isInheritingAllVariables(),
        false);
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.workflow_executor.filename_in_field",
                meta.isFilenameInField(),
                "hop.workflow_executor.configured_parameter_count",
                (long) (meta.getParameters() == null ? 0 : meta.getParameters().size()),
                "hop.workflow_executor.inherit_variables",
                meta.isInheritingAllVariables()));

    if (super.init()) {
      try {
        // Init commons parameters and data structures. groupBuffer is initialized only once.
        data.groupBuffer = new ArrayList<>();

        // How many rows do we group together for the workflow?
        data.groupSize = -1;
        if (!Utils.isEmpty(meta.getGroupSize())) {
          data.groupSize = Const.toIntExpanded(resolve(meta.getGroupSize()), -1);
        }

        // Is there a grouping time set?
        data.groupTime = -1;
        if (!Utils.isEmpty(meta.getGroupTime())) {
          data.groupTime = Const.toInt(resolve(meta.getGroupTime()), -1);
        }
        data.groupTimeStart = System.currentTimeMillis();

        // Is there a grouping field set?
        data.groupField = null;
        if (!Utils.isEmpty(meta.getGroupField())) {
          data.groupField = resolve(meta.getGroupField());
        }

        // First we need to load the workflow (unless the filename comes from a field)
        if ((!meta.isFilenameInField() && Utils.isEmpty(meta.getFilename()))
            || (meta.isFilenameInField() && Utils.isEmpty(meta.getFilenameField()))) {
          logError("No workflow filename given either in path or in a field!");
          return false;
        }

        if (!meta.isFilenameInField() && !Utils.isEmpty(meta.getFilename())) {
          return initWorkflow();
        }

        // Filename comes from a field; load on first row in processRow()
        return true;
      } catch (Exception e) {
        logError("Unable to load the executor workflow because of an error : ", e);
      }
    }
    return false;
  }

  private boolean initWorkflow() throws HopException {
    String explicit = meta.isFilenameInField() ? data.runtimeWorkflowFilename : null;
    data.executorWorkflowMeta =
        WorkflowExecutorMeta.loadWorkflowMeta(meta, explicit, metadataProvider, this);

    if (data.executorWorkflowMeta != null) {
      data.groupTimeStart = System.currentTimeMillis();
      return true;
    } else {
      logError("No valid workflow was specified nor loaded!");
      return false;
    }
  }

  @Override
  public void dispose() {
    data.groupBuffer = null;

    super.dispose();
  }

  @Override
  public void stopRunning() throws HopException {
    if (data.executorWorkflow != null) {
      data.executorWorkflow.stopExecution();
    }
  }

  @Override
  public void stopAll() {
    // Stop the workflow execution.
    if (data.executorWorkflow != null) {
      data.executorWorkflow.stopExecution();
    }

    // Also stop this transform
    super.stopAll();
  }
}
