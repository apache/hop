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

package org.apache.hop.pipeline.transforms.pipelineexecutor;

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.Result;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.parameters.SubExecutionParameters;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.ExecutionWait;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Execute a pipeline for every input row, set parameters. */
public class PipelineExecutor extends BaseTransform<PipelineExecutorMeta, PipelineExecutorData> {

  private static final Class<?> PKG = PipelineExecutorMeta.class;

  public PipelineExecutor(
      TransformMeta transformMeta,
      PipelineExecutorMeta meta,
      PipelineExecutorData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * Process a single row. In our case, we send one row of data to a piece of pipeline. In the
   * pipeline, we look up the MappingInput transform to send our rows to it. As a consequence, for
   * the time being, there can only be one MappingInput and one MappingOutput transform in the
   * PipelineExecutor.
   */
  @Override
  public boolean processRow() throws HopException {
    try {
      PipelineExecutorData pipelineExecutorData = getData();
      // Wait for a row...
      Object[] row = getRow();

      if (row == null) {
        executePipeline(null);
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
        IRowMeta rowMeta = getInputRowMeta();
        int pos = rowMeta.indexOfValue(meta.getFilenameField());
        String filename = (String) row[pos];
        if (pipelineExecutorData.prevFilename == null
            || !pipelineExecutorData.prevFilename.equals(filename)) {
          // When grouping by size, flush a partial group before switching child pipeline so each
          // execution only receives rows for the previous path. Per-copy buffer; shared meta is
          // not touched (see runtimeMappingFilename).
          if (pipelineExecutorData.prevFilename != null
              && pipelineExecutorData.groupSize > 0
              && !pipelineExecutorData.groupBuffer.isEmpty()) {
            executePipeline(fieldValues(getInputRowMeta(), row));
          }
          if (isDetailed()) {
            logDetailed("Identified a new pipeline to execute: '" + filename + "'");
          }
          pipelineExecutorData.runtimeMappingFilename = filename;
          pipelineExecutorData.prevFilename = filename;
          initPipeline(pipelineExecutorData);
          initOnFirstProcessingIteration();
        }
      }

      IRowSet executorTransformOutputRowSet =
          pipelineExecutorData.getExecutorTransformOutputRowSet();
      if (pipelineExecutorData.getExecutorTransformOutputRowMeta() != null
          && executorTransformOutputRowSet != null) {
        putRowTo(
            pipelineExecutorData.getExecutorTransformOutputRowMeta(),
            row,
            executorTransformOutputRowSet);
      }

      // Grouping by field and execution time works ONLY if grouping by size is disabled.
      if (pipelineExecutorData.groupSize < 0) {
        if (pipelineExecutorData.groupFieldIndex >= 0) { // grouping by field
          Object groupFieldData = row[pipelineExecutorData.groupFieldIndex];
          if (pipelineExecutorData.prevGroupFieldData != null
              && pipelineExecutorData.groupFieldMeta.compare(
                      pipelineExecutorData.prevGroupFieldData, groupFieldData)
                  != 0) {
            executePipeline(getLastIncomingFieldValues());
          }
          pipelineExecutorData.prevGroupFieldData = groupFieldData;
        } else if (pipelineExecutorData.groupTime > 0) { // grouping by execution time
          long now = System.currentTimeMillis();
          if (now - pipelineExecutorData.groupTimeStart >= pipelineExecutorData.groupTime) {
            executePipeline(fieldValues(getInputRowMeta(), row));
          }
        }
      }

      // Add next value AFTER pipeline execution, in case we are grouping by field,
      // and BEFORE checking size of a group, in case we are grouping by size.
      pipelineExecutorData.groupBuffer.add(
          new RowMetaAndData(getInputRowMeta(), row)); // should we clone for safety?

      // Grouping by size.
      // If group buffer size exceeds specified limit, then execute pipeline and flush group buffer.
      if (pipelineExecutorData.groupSize > 0
          && pipelineExecutorData.groupBuffer.size() >= pipelineExecutorData.groupSize) {
        executePipeline(fieldValues(getInputRowMeta(), row));
      }

      return true;
    } catch (Exception e) {
      throw new HopException(BaseMessages.getString(PKG, "PipelineExecutor.UnexpectedError"), e);
    }
  }

  /**
   * The values of a row as text, for the parameters that take their value from a field, see {@link
   * #passParametersToPipeline(List)}. Only asked for when a child pipeline is about to run, and
   * only the fields a parameter takes its value from are converted: with a group size of one a
   * child pipeline runs for every row.
   *
   * @return one value per field of the row, null for a field that no parameter uses
   */
  private List<String> fieldValues(IRowMeta rowMeta, Object[] row) throws HopValueException {
    List<String> values = new ArrayList<>();
    if (rowMeta != null) {
      Set<String> parameterFields = parameterFields();
      for (int i = 0; i < rowMeta.size(); i++) {
        values.add(
            parameterFields.contains(rowMeta.getValueMeta(i).getName())
                ? rowMeta.getString(row, i)
                : null);
      }
    }
    return values;
  }

  /** The names of the fields that parameters take their value from, as they are matched. */
  private Set<String> parameterFields() {
    PipelineExecutorData pipelineExecutorData = getData();
    if (pipelineExecutorData.parameterFields == null) {
      Set<String> fields = new HashSet<>();
      List<PipelineExecutorParameters> parameters = meta.getParameters();
      if (parameters != null) {
        for (PipelineExecutorParameters parameter : parameters) {
          if (parameter != null && parameter.getField() != null) {
            fields.add(parameter.getField());
          }
        }
      }
      pipelineExecutorData.parameterFields = fields;
    }
    return pipelineExecutorData.parameterFields;
  }

  private void initOnFirstProcessingIteration() throws HopException {
    PipelineExecutorData pipelineExecutorData = getData();
    // internal pipeline's first transform has exactly the same input
    pipelineExecutorData.setInputRowMeta(getInputRowMeta());

    // internal pipeline's execution results
    pipelineExecutorData.setExecutionResultsOutputRowMeta(new RowMeta());
    if (meta.getExecutionResultTargetTransformMeta() != null) {
      meta.prepareExecutionResultsFields(
          pipelineExecutorData.getExecutionResultsOutputRowMeta(),
          meta.getExecutionResultTargetTransformMeta());
      pipelineExecutorData.setExecutionResultRowSet(
          findOutputRowSet(meta.getExecutionResultTargetTransformMeta().getName()));
    }
    // internal pipeline's execution result's file
    pipelineExecutorData.setResultFilesOutputRowMeta(new RowMeta());
    if (meta.getResultFilesTargetTransformMeta() != null) {
      meta.prepareExecutionResultsFileFields(
          pipelineExecutorData.getResultFilesOutputRowMeta(),
          meta.getResultFilesTargetTransformMeta());
      pipelineExecutorData.setResultFilesRowSet(
          findOutputRowSet(meta.getResultFilesTargetTransformMeta().getName()));
    }
    // internal pipeline's execution output
    pipelineExecutorData.setResultRowsOutputRowMeta(new RowMeta());
    if (meta.getOutputRowsSourceTransformMeta() != null) {
      meta.prepareResultsRowsFields(pipelineExecutorData.getResultRowsOutputRowMeta());
      pipelineExecutorData.setResultRowsRowSet(
          findOutputRowSet(meta.getOutputRowsSourceTransformMeta().getName()));
    }

    // executor's self output is exactly its input
    if (meta.getExecutorsOutputTransformMeta() != null) {
      pipelineExecutorData.setExecutorTransformOutputRowMeta(getInputRowMeta().clone());
      pipelineExecutorData.setExecutorTransformOutputRowSet(
          findOutputRowSet(meta.getExecutorsOutputTransformMeta().getName()));
    }

    // Remember which column to group on, if any...
    pipelineExecutorData.groupFieldIndex = -1;
    if (!Utils.isEmpty(pipelineExecutorData.groupField)) {
      pipelineExecutorData.groupFieldIndex =
          getInputRowMeta().indexOfValue(pipelineExecutorData.groupField);
      if (pipelineExecutorData.groupFieldIndex < 0) {
        throw new HopException(
            BaseMessages.getString(
                PKG,
                "PipelineExecutor.Exception.GroupFieldNotFound",
                pipelineExecutorData.groupField));
      }
      pipelineExecutorData.groupFieldMeta =
          getInputRowMeta().getValueMeta(pipelineExecutorData.groupFieldIndex);
    }
  }

  private void executePipeline(List<String> incomingFieldValues) throws HopException {

    PipelineExecutorData pipelineExecutorData = getData();
    // If we got 0 rows on input we don't really want to execute the pipeline
    if (Utils.isEmpty(pipelineExecutorData.groupBuffer)) {
      return;
    }
    pipelineExecutorData.groupTimeStart = System.currentTimeMillis();

    List<String> parameterValues = incomingFieldValues;
    if (parameterValues == null) {
      List<String> lastIncomingFieldValues = getLastIncomingFieldValues();
      parameterValues = !Utils.isEmpty(lastIncomingFieldValues) ? lastIncomingFieldValues : null;
    }

    // Execute the pipeline with retries if necessary
    Result result = executeWithRetries(parameterValues);

    collectPipelineResults(result);
    collectExecutionResults(result);
    collectExecutionResultFiles(result);

    pipelineExecutorData.groupBuffer.clear();
  }

  @VisibleForTesting
  Result executePipelineAttempt(List<String> parameterValues, long timeoutMs) throws HopException {
    PipelineExecutorData pipelineExecutorData = getData();

    IPipelineEngine<PipelineMeta> executorPipeline = createInternalPipeline();
    pipelineExecutorData.setExecutorPipeline(executorPipeline);

    passParametersToPipeline(parameterValues);

    // keep track for drill down in HopGui...
    getPipeline().addActiveSubPipeline(getTransformName(), executorPipeline);

    Result previousResult = new Result();
    previousResult.setRows(pipelineExecutorData.groupBuffer);
    executorPipeline.setPreviousResult(previousResult);

    Result result = new Result();
    try {
      executorPipeline.prepareExecution();

      // run pipeline
      executorPipeline.startThreads();

      // Wait a while until we're done with the pipeline
      boolean finishedInTime = ExecutionWait.waitForPipeline(executorPipeline, timeoutMs);

      result = executorPipeline.getResult();
      if (result == null) {
        result = new Result();
      }
      if (!finishedInTime) {
        logError(
            BaseMessages.getString(
                PKG, "PipelineExecutor.Log.WaitTimeoutReached", Long.toString(timeoutMs)));
        result.setResult(false);
        result.setNrErrors(Math.max(1, result.getNrErrors()));
      }
    } catch (HopException e) {
      logError("An error occurred executing the pipeline: ", e);
      result.setResult(false);
      result.setNrErrors(1);
      stopPreviousAttemptPipeline(pipelineExecutorData);
    }
    return result;
  }

  private boolean isFailedResult(Result result) {
    if (result == null) {
      return true;
    }
    return !result.isResult() || result.getNrErrors() > 0;
  }

  @VisibleForTesting
  Result executeWithRetries(List<String> parameterValues) throws HopException {
    int retryAttempts = Math.max(0, Const.toIntExpanded(resolve(meta.getRetryAttempts()), 0));
    long retryDelayMs = Math.max(0L, Const.toLongExpanded(resolve(meta.getRetryDelay()), 0L));
    long configuredTimeoutMs = ExecutionWait.parseTimeoutMs(this, meta.getWaitTimeout());

    Result result = null;
    for (int attempt = 0; attempt <= retryAttempts; attempt++) {
      if (isStopped()) {
        if (result == null) {
          result = new Result();
          result.setResult(false);
          result.setNrErrors(1);
        }
        break;
      }

      if (attempt > 0) {
        refreshRetriedParameterVariablesFromExternalScopes();
      }

      result = executePipelineAttempt(parameterValues, configuredTimeoutMs);
      if (!isFailedResult(result) || attempt == retryAttempts) {
        break;
      }
      if (!waitRetryDelay(retryDelayMs)) {
        break;
      }
      cleanupPreviousAttemptPipeline(getData());
    }
    return result;
  }

  @VisibleForTesting
  void refreshRetriedParameterVariablesFromExternalScopes() {
    Set<String> variableNamesToRefresh = new LinkedHashSet<>(Arrays.asList(getVariableNames()));
    List<PipelineExecutorParameters> parameters = meta.getParameters();
    if (parameters != null) {
      for (PipelineExecutorParameters parameter : parameters) {
        if (parameter == null) {
          continue;
        }
        String parameterVariable = Const.trim(parameter.getVariable());
        if (!Utils.isEmpty(parameterVariable)) {
          variableNamesToRefresh.add(parameterVariable);
        }
      }
    }

    for (String variableName : variableNamesToRefresh) {
      String latestValue = resolveRetriedVariableValueFromExternalScopes(variableName);
      if (latestValue != null) {
        setVariable(variableName, latestValue);
      }
    }
  }

  private String resolveRetriedVariableValueFromExternalScopes(String variableName) {
    if (Utils.isEmpty(variableName)) {
      return null;
    }

    IPipelineEngine<PipelineMeta> pipeline = getPipeline();
    IVariables parent = pipeline != null ? pipeline.getParentVariables() : null;
    int guard = 0;
    while (parent != null && guard++ < 100) {
      String value = parent.getVariable(variableName);
      if (value != null) {
        return value;
      }
      parent = parent.getParentVariables();
    }

    return System.getProperty(variableName);
  }

  private boolean waitRetryDelay(long retryDelayMs) {
    long remainingDelayMs = retryDelayMs;
    while (remainingDelayMs > 0) {
      if (isStopped()) {
        return false;
      }
      long sleepMs = Math.min(remainingDelayMs, 100L);
      try {
        Thread.sleep(sleepMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        logError(BaseMessages.getString(PKG, "PipelineExecutor.Log.RetryInterrupted"), e);
        return false;
      }
      remainingDelayMs -= sleepMs;
    }
    return !isStopped();
  }

  @VisibleForTesting
  void cleanupPreviousAttemptPipeline(PipelineExecutorData pipelineExecutorData) {
    stopPreviousAttemptPipeline(pipelineExecutorData);
    discardLogLines(pipelineExecutorData);
  }

  private void stopPreviousAttemptPipeline(PipelineExecutorData pipelineExecutorData) {
    IPipelineEngine<PipelineMeta> executorPipeline = pipelineExecutorData.getExecutorPipeline();
    if (executorPipeline != null && executorPipeline.isRunning()) {
      executorPipeline.stopAll();
    }
  }

  @VisibleForTesting
  void discardLogLines(PipelineExecutorData pipelineExecutorData) {
    // Keep the strain on the logging back-end conservative.
    // TODO: make this optional/user-defined later
    IPipelineEngine<PipelineMeta> executorPipeline = pipelineExecutorData.getExecutorPipeline();
    if (executorPipeline != null) {
      HopLogStore.discardLines(executorPipeline.getLogChannelId(), false);
      LoggingRegistry.getInstance().removeIncludingChildren(executorPipeline.getLogChannelId());
    }
  }

  @VisibleForTesting
  IPipelineEngine<PipelineMeta> createInternalPipeline() throws HopException {

    String runConfigurationName = resolve(meta.getRunConfigurationName());
    // Variable source is this transform so nested engines resolve EXECUTIONS_INFORMATION_FOLDER /
    // HOP_DATA the same way when running under Native Spark mapPartitions.
    IPipelineEngine<PipelineMeta> executorPipeline =
        PipelineEngineFactory.createPipelineEngine(
            this,
            runConfiguration(runConfigurationName),
            metadataProvider,
            getData().getExecutorPipelineMeta());
    executorPipeline.setParentPipeline(getPipeline());
    executorPipeline.setParent(this);
    executorPipeline.setLogLevel(getLogLevel());
    executorPipeline.setInternalHopVariables(this);
    executorPipeline.setPreview(getPipeline().isPreview());

    return executorPipeline;
  }

  /**
   * The run configuration of the child pipeline. It is read from the metadata the first time this
   * transform copy needs it and kept for the rest of the run: a change to the run configuration
   * while the pipeline runs does not reach the executions that follow. Every execution gets its own
   * copy, because the engine keeps it and applies variables to it.
   */
  private PipelineRunConfiguration runConfiguration(String name) throws HopException {
    Map<String, PipelineRunConfiguration> loaded = getData().runConfigurations;
    PipelineRunConfiguration runConfiguration = loaded.get(name);
    if (runConfiguration == null) {
      runConfiguration = PipelineEngineFactory.loadRunConfiguration(name, metadataProvider);
      loaded.put(name, runConfiguration);
    }
    return new PipelineRunConfiguration(runConfiguration);
  }

  @VisibleForTesting
  void passParametersToPipeline(List<String> incomingFieldValues) {
    // The values of the incoming fields from the previous transform.
    if (incomingFieldValues == null) {
      incomingFieldValues = new ArrayList<>();
    }

    // Set parameters, when fields are used take the first row in the set.
    List<PipelineExecutorParameters> parameters = meta.getParameters();

    // A map where the final parameters and values are stored.
    Map<String, String> resolvingValuesMap = new LinkedHashMap<>();
    List<String> resolvingParameters = new ArrayList<>();
    List<String> fieldsToUse = new ArrayList<>();
    List<String> staticInputs = new ArrayList<>();

    for (PipelineExecutorParameters parameter : parameters) {
      resolvingParameters.add(parameter.getVariable());
      resolvingValuesMap.put(parameter.getVariable(), null);
      fieldsToUse.add(parameter.getField());
      staticInputs.add(parameter.getInput());
    }

    // The names of the incoming fields from the previous transform.
    List<String> incomingFields = new ArrayList<>();
    if (data.getInputRowMeta() != null) {
      incomingFields = Arrays.asList(data.getInputRowMeta().getFieldNames());
    }

    // For all parameters declared in pipelineExecutor
    for (int i = 0; i < parameters.size(); i++) {
      String currentVariableToUpdate = (String) resolvingValuesMap.keySet().toArray()[i];
      boolean hasIncomingFieldValues = !Utils.isEmpty(incomingFieldValues);
      try {
        if (i < fieldsToUse.size()
            && incomingFields.contains(fieldsToUse.get(i))
            && hasIncomingFieldValues
            && (!Utils.isEmpty(
                Const.trim(incomingFieldValues.get(incomingFields.indexOf(fieldsToUse.get(i))))))) {
          // if field to use is defined on previous transforms ( incomingFields ) and is not empty
          // put that value
          resolvingValuesMap.put(
              currentVariableToUpdate,
              incomingFieldValues.get(incomingFields.indexOf(fieldsToUse.get(i))));
        } else {
          if (i < staticInputs.size() && !Utils.isEmpty(Const.trim(staticInputs.get(i)))) {
            // if we do not have a field to use then check for static input values - if not empty
            // put that value
            resolvingValuesMap.put(currentVariableToUpdate, staticInputs.get(i));
          } else {
            if (!Utils.isEmpty(Const.trim(fieldsToUse.get(i)))) {
              // if both -field to use- and -static values- are empty, then check if it is in fact
              // an empty field cell
              // if not an empty cell then it is a declared variable that was resolved as null by
              // previous transforms
              // put "" value ( not null) and also set pipelineExecutor variable - to force create
              // this variable
              resolvingValuesMap.put(currentVariableToUpdate, "");
              this.setVariable(
                  parameters.get(i).getVariable(),
                  resolvingValuesMap.get(parameters.get(i).getVariable()));
            } else {
              if (!Utils.isEmpty(Const.trim(this.getVariable(parameters.get(i).getVariable())))
                  && meta.isInheritingAllVariables()) {
                // if everything is empty, then check for last option - parent variables if
                // isInheriting is checked - if exists - put that value
                resolvingValuesMap.put(
                    currentVariableToUpdate, this.getVariable(parameters.get(i).getVariable()));
              } else {
                // last case - if no variables defined - put "" value ( not null)
                // and also set pipelineExecutor variable - to force create this variable
                resolvingValuesMap.put(currentVariableToUpdate, "");
                this.setVariable(
                    parameters.get(i).getVariable(),
                    resolvingValuesMap.get(parameters.get(i).getVariable()));
              }
            }
          }
        }
      } catch (Exception e) {
        // Set the value to the first parameter in the resolvingValuesMap.
        resolvingValuesMap.put((String) resolvingValuesMap.keySet().toArray()[i], "");
        this.setVariable(
            parameters.get(i).getVariable(),
            resolvingValuesMap.get(parameters.get(i).getVariable()));
      }
    }

    // Transform the values of the resolvingValuesMap into a String array "inputFieldValues" to be
    // passed as parameter..
    String[] inputFieldValues = new String[parameters.size()];
    for (int i = 0; i < parameters.size(); i++) {
      inputFieldValues[i] = resolvingValuesMap.get(parameters.get(i).getVariable());
    }

    IPipelineEngine<PipelineMeta> pipeline = getExecutorPipeline();

    // A value listed on the Parameters tab is authoritative, an empty one included: it never
    // falls back to a leftover value from a previous iteration. SubExecutionParameters keeps
    // that promise, so no sticky values have to be cleared here.
    //
    SubExecutionParameters.activate(
        pipeline,
        pipeline,
        this,
        pipeline.listParameters(),
        resolvingParameters.toArray(new String[0]),
        inputFieldValues,
        meta.isInheritingAllVariables(),
        true);
  }

  @VisibleForTesting
  void collectPipelineResults(Result result) throws HopException {
    IRowSet pipelineResultsRowSet = getData().getResultRowsRowSet();
    if (meta.getOutputRowsSourceTransformMeta() != null && pipelineResultsRowSet != null) {
      for (RowMetaAndData metaAndData : result.getRows()) {
        putRowTo(metaAndData.getRowMeta(), metaAndData.getData(), pipelineResultsRowSet);
      }
    }
  }

  @VisibleForTesting
  void collectExecutionResults(Result result) throws HopException {
    IRowSet executionResultsRowSet = getData().getExecutionResultRowSet();
    if (meta.getExecutionResultTargetTransformMeta() != null && executionResultsRowSet != null) {
      Object[] outputRow =
          RowDataUtil.allocateRowData(getData().getExecutionResultsOutputRowMeta().size());
      int idx = 0;

      if (!Utils.isEmpty(meta.getExecutionTimeField())) {
        outputRow[idx++] = System.currentTimeMillis() - getData().groupTimeStart;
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
        String channelId = getData().getExecutorPipeline().getLogChannelId();
        String logText = HopLogStore.getAppender().getBuffer(channelId, false).toString();
        outputRow[idx++] = logText;
      }
      if (!Utils.isEmpty(meta.getExecutionLogChannelIdField())) {
        outputRow[idx++] = getData().getExecutorPipeline().getLogChannelId();
      }

      putRowTo(getData().getExecutionResultsOutputRowMeta(), outputRow, executionResultsRowSet);
    }
  }

  @VisibleForTesting
  void collectExecutionResultFiles(Result result) throws HopException {
    IRowSet resultFilesRowSet = getData().getResultFilesRowSet();
    if (meta.getResultFilesTargetTransformMeta() != null
        && result.getResultFilesList() != null
        && resultFilesRowSet != null) {
      for (ResultFile resultFile : result.getResultFilesList()) {
        Object[] targetRow =
            RowDataUtil.allocateRowData(getData().getResultFilesOutputRowMeta().size());
        int idx = 0;
        targetRow[idx++] = resultFile.getFile().getName().toString();

        // TODO: time, origin, ...

        putRowTo(getData().getResultFilesOutputRowMeta(), targetRow, resultFilesRowSet);
      }
    }
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.pipeline_executor.filename_from_field",
                meta.isFilenameInField(),
                "hop.pipeline_executor.parameter.count",
                (long) (meta.getParameters() == null ? 0 : meta.getParameters().size()),
                "hop.pipeline_executor.inherit_variables",
                meta.isInheritingAllVariables()));

    PipelineExecutorData pipelineExecutorData = getData();
    boolean transformSuccessfullyInitialized = super.init();

    if (transformSuccessfullyInitialized) {

      // Init subpipeline commons parameters and data structures
      // We are sure groupBuffer is initialized only once
      pipelineExecutorData.groupBuffer = new ArrayList<>();

      // How many rows do we group together for the pipeline?
      if (!Utils.isEmpty(meta.getGroupSize())) {
        pipelineExecutorData.groupSize = Const.toIntExpanded(resolve(meta.getGroupSize()), -1);
      } else {
        pipelineExecutorData.groupSize = -1;
      }
      // Is there a grouping time set?
      if (!Utils.isEmpty(meta.getGroupTime())) {
        pipelineExecutorData.groupTime = Const.toInt(resolve(meta.getGroupTime()), -1);
      } else {
        pipelineExecutorData.groupTime = -1;
      }

      // Is there a grouping field set?
      if (!Utils.isEmpty(meta.getGroupField())) {
        pipelineExecutorData.groupField = resolve(meta.getGroupField());
      }

      // First we need to load the mapping (pipeline)
      try {
        if ((!meta.isFilenameInField() && Utils.isEmpty(meta.getFilename()))
            || (meta.isFilenameInField() && Utils.isEmpty(meta.getFilenameField()))) {
          logError("No pipeline filename given either in path or in a field!");
          transformSuccessfullyInitialized = false;
        } else {

          if (!meta.isFilenameInField() && !Utils.isEmpty(meta.getFilename())) {
            transformSuccessfullyInitialized = initPipeline(pipelineExecutorData);
          }
        }

      } catch (Exception e) {
        logError("Unable to load the pipeline executor because of an error : ", e);
      }
      return transformSuccessfullyInitialized;
    }

    return transformSuccessfullyInitialized;
  }

  private boolean initPipeline(PipelineExecutorData pipelineExecutorData) throws HopException {

    pipelineExecutorData.setExecutorPipelineMeta(loadExecutorPipelineMeta());

    // Do we have a pipeline at all?
    if (pipelineExecutorData.getExecutorPipelineMeta() != null) {
      // Init timing for group time timing
      pipelineExecutorData.groupTimeStart = System.currentTimeMillis();
      // That's all for now...
      return true;
    } else {
      logError("No valid pipeline was specified nor loaded!");
      return false;
    }
  }

  @VisibleForTesting
  PipelineMeta loadExecutorPipelineMeta() throws HopException {
    String explicit = meta.isFilenameInField() ? getData().runtimeMappingFilename : null;
    return TransformWithMappingMeta.loadMappingMeta(meta, explicit, metadataProvider, this);
  }

  @Override
  public void dispose() {
    PipelineExecutorData pipelineExecutorData = getData();
    pipelineExecutorData.groupBuffer = null;
    super.dispose();
  }

  @Override
  public void stopRunning() throws HopException {
    if (getData().getExecutorPipeline() != null) {
      getData().getExecutorPipeline().stopAll();
    }
  }

  @Override
  public void stopAll() {
    // Stop the pipeline execution.
    if (getData().getExecutorPipeline() != null) {
      getData().getExecutorPipeline().stopAll();
    }

    // Also stop this transform
    super.stopAll();
  }

  public IPipelineEngine<PipelineMeta> getExecutorPipeline() {
    return getData().getExecutorPipeline();
  }

  /**
   * @return the values of the last row in the group, as text, for the parameters that take their
   *     value from a field: null for a field that no parameter uses. Null when there is no row.
   */
  protected List<String> getLastIncomingFieldValues() throws HopException {
    PipelineExecutorData pipelineExecutorData = getData();
    if (pipelineExecutorData == null
        || pipelineExecutorData.groupBuffer == null
        || pipelineExecutorData.groupBuffer.isEmpty()) {
      return null;
    }

    RowMetaAndData lastBufferedRow =
        pipelineExecutorData.groupBuffer.get(pipelineExecutorData.groupBuffer.size() - 1);
    IRowMeta rowMeta = lastBufferedRow.getRowMeta();
    Object[] rowData = lastBufferedRow.getData();
    if (rowMeta == null || rowData == null) {
      return null;
    }

    try {
      return fieldValues(rowMeta, rowData);
    } catch (HopValueException e) {
      throw new HopException("Error converting buffered row values", e);
    }
  }
}
