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

package org.apache.hop.pipeline.transforms.mapping;

import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.SingleThreadedPipelineExecutor;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.input.MappingInput;
import org.apache.hop.pipeline.transforms.output.MappingOutput;

/** Execute a mapping: a reusable pipeline */
public class SimpleMapping extends BaseTransform<SimpleMappingMeta, SimpleMappingData> {

  private static final Class<?> PKG = SimpleMappingMeta.class;

  public SimpleMapping(
      TransformMeta transformMeta,
      SimpleMappingMeta meta,
      SimpleMappingData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * Process a single row. In our case, we send one row of data to a piece of pipeline. In the
   * pipeline, we look up the MappingInput transform to send our rows to it. As a consequence, for
   * the time being, there can only be one MappingInput and one MappingOutput transform in the
   * Mapping.
   */
  @Override
  public boolean processRow() throws HopException {

    try {
      if (first) {
        first = false;
        data.wasStarted = true;

        if (!meta.isNoInput()) {
          // Rows read are injected into the one available Mapping Input transform.
          // This adds an input RowSet to the Mapping Input transform.
          //
          String mappingInputTransformName = data.mappingInput.getTransformName();
          RowProducer rowProducer =
              data.mappingPipeline.addRowProducer(mappingInputTransformName, 0);
          data.rowDataInputMapper = new RowDataInputMapper(meta.getInputMapping(), rowProducer);
        } else {
          // If the sub-pipeline still has MappingInput transform(s) when noInput is selected,
          // mark their producers finished immediately so they don't block.
          for (MappingInput mappingInput : findMappingInputs(data.mappingPipeline)) {
            RowProducer rowProducer =
                data.mappingPipeline.addRowProducer(mappingInput.getTransformName(), 0);
            rowProducer.finished();
          }
        }

        if (!meta.isNoOutput()) {
          // Rows produced by the mapping are read and passed on.
          //
          String mappingOutputTransformName = data.mappingOutput.getTransformName();
          ITransform iOutputTransform =
              data.mappingPipeline.getTransform(mappingOutputTransformName, 0);
          MappingIODefinition inputDefinition = meta.isNoInput() ? null : meta.getInputMapping();
          RowOutputDataMapper outputDataMapper =
              new RowOutputDataMapper(inputDefinition, meta.getOutputMapping(), this::putRow);
          iOutputTransform.addRowListener(outputDataMapper);
        }

        // Start the mapping/sub-pipeline threads
        //
        data.mappingPipeline.startThreads();
      }

      if (meta.isNoInput()) {
        if (data.executor != null) {
          while (data.executor.oneIteration() && !isStopped()) {
            // Keep driving iterations until all transforms in the sub-pipeline are done
          }
        } else {
          data.mappingPipeline.waitUntilFinished();
        }
        setOutputDone();
        return false;
      }

      // The data we read we pass to the mapping
      //
      Object[] row = getRow();
      boolean rowWasPut = false;
      if (row != null) {
        while (!(data.mappingPipeline.isFinishedOrStopped() || rowWasPut)) {
          rowWasPut = data.rowDataInputMapper.putRow(getInputRowMeta(), row);
        }
        if (rowWasPut && data.executor != null && data.isBeamContext()) {
          // On Beam the batch only completes at the end of a bundle: run the row through the
          // mapping now, or every row of the bundle would wait in its input until then
          data.executor.oneIteration();
        }
      }

      if (!rowWasPut) {
        if (data.rowDataInputMapper != null) {
          data.rowDataInputMapper.finished();
        }
        if (data.executor != null) {
          // A single-threaded mapping only runs when it is driven: nothing else finishes it
          while (data.executor.oneIteration() && !isStopped()) {
            // Keep driving iterations until all transforms in the sub-pipeline are done
          }
        } else {
          data.mappingPipeline.waitUntilFinished();
        }
        setOutputDone();
        return false;
      }

      return true;
    } catch (Exception e) {
      // Some unexpected situation occurred.
      // Better to stop the mapping pipeline.
      //
      if (data.mappingPipeline != null) {
        data.mappingPipeline.stopAll();
      }

      // Forward the exception...
      //
      throw new HopException(e);
    }
  }

  public void prepareMappingExecution() throws HopException {
    SimpleMappingData simpleMappingData = getData();
    // Resolve pipeline full name in case variables are used and pipeline meta is not initialized in
    // advance
    if (simpleMappingData.mappingPipelineMeta == null) {
      simpleMappingData.mappingPipelineMeta =
          new PipelineMeta(variables.resolve(meta.getFilename()), metadataProvider, variables);
      simpleMappingData.mappingPipelineMeta.clearChanged();
    }

    String runConfigName = resolve(meta.getRunConfigurationName());
    if (StringUtils.isEmpty(runConfigName)) {
      // Create the pipeline from meta-data...
      simpleMappingData.mappingPipeline =
          new LocalPipelineEngine(simpleMappingData.mappingPipelineMeta, this, this);
    } else {
      // Validate the run configuration to be a local one.
      //
      PipelineRunConfiguration runConfig =
          metadataProvider.getSerializer(PipelineRunConfiguration.class).load(runConfigName);
      if (runConfig == null) {
        throw new HopException("Unable to find run configuration with name " + runConfigName);
      }
      if (!(runConfig.getEngineRunConfiguration() instanceof LocalPipelineRunConfiguration)) {
        throw new HopException(
            "Apache Hop can only run simple mappings with a local pipeline engine, not with run configuration "
                + runConfigName);
      }

      // We can use the pipeline engine factory if we have a run configuration name.
      //
      simpleMappingData.mappingPipeline =
          (LocalPipelineEngine)
              PipelineEngineFactory.createPipelineEngine(
                  getPipeline(),
                  runConfigName,
                  metadataProvider,
                  simpleMappingData.mappingPipelineMeta);
    }

    if (isSingleThreaded()) {
      simpleMappingData.mappingPipeline.setPipelineType(PipelineMeta.PipelineType.SingleThreaded);
      // This child is driven again on every parent iteration and does not finish between them.
      // A location here would register a second caching session (metadata document, sampler rows,
      // and a timer) for the whole parent run.
      if (suppressExecutionInformation(simpleMappingData.mappingPipeline)) {
        logDetailed(
            BaseMessages.getString(
                PKG,
                "SimpleMapping.Log.IgnoringExecutionInformationLocation",
                simpleMappingData.mappingPipeline.getPipelineRunConfiguration().getName()));
      }
    }

    // Copy the parameters over...
    //
    simpleMappingData.mappingPipeline.copyParametersFromDefinitions(
        simpleMappingData.mappingPipelineMeta);

    // Set the parameters values in the mapping.
    //
    TransformWithMappingMeta.activateParams(
        simpleMappingData.mappingPipeline,
        simpleMappingData.mappingPipeline,
        this,
        simpleMappingData.mappingPipelineMeta.listParameters(),
        meta.getMappingParameters().getVariables(),
        meta.getMappingParameters().getInputs(),
        meta.getMappingParameters().isInheritingAllVariables());

    // Leave a path up so that we can set variables in sub-pipelines...
    //
    simpleMappingData.mappingPipeline.setParentPipeline(getPipeline());
    simpleMappingData.mappingPipeline.setParent(this);

    // Pass down the safe mode flag to the mapping...
    //
    simpleMappingData.mappingPipeline.setSafeModeEnabled(getPipeline().isSafeModeEnabled());

    // Pass down the metrics gathering flag:
    //
    simpleMappingData.mappingPipeline.setGatheringMetrics(getPipeline().isGatheringMetrics());

    // We launch the pipeline in the processRow when the first row is
    // received.
    // This will allow the correct variables to be passed.
    // Otherwise, the parent is the init() thread which will be gone once the
    // init is done.
    //
    try {
      simpleMappingData.mappingPipeline.prepareExecution();
    } catch (HopException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "SimpleMapping.Exception.UnableToPrepareExecutionOfMapping"),
          e);
    }

    // If there is no read/write logging transform set, we can insert the data from
    // the first mapping input/output transform...
    //
    if (!meta.isNoInput()) {
      List<MappingInput> mappingInputs = findMappingInputs(simpleMappingData.mappingPipeline);
      if (mappingInputs.isEmpty()) {
        throw new HopException(
            "The simple mapping transform needs one Mapping Input transform to write to in the sub-pipeline");
      }
      if (mappingInputs.size() > 1) {
        throw new HopException(
            "The simple mapping transform does not support multiple Mapping Input transforms to write to in the sub-pipeline");
      }
      simpleMappingData.mappingInput = mappingInputs.get(0);
    } else {
      simpleMappingData.mappingInput = null;
    }

    if (!meta.isNoOutput()) {
      List<MappingOutput> mappingOutputs = findMappingOutputs(simpleMappingData.mappingPipeline);
      if (mappingOutputs.isEmpty()) {
        throw new HopException(
            "The simple mapping transform needs one Mapping Output transform to read from in the sub-pipeline");
      }
      if (mappingOutputs.size() > 1) {
        throw new HopException(
            "The simple mapping transform does not support multiple Mapping Output transforms to read from in the sub-pipeline");
      }
      simpleMappingData.mappingOutput = mappingOutputs.get(0);
    } else {
      simpleMappingData.mappingOutput = null;
    }

    // Finally, add the mapping pipeline to the active sub-pipelines
    // map in the parent pipeline
    //
    getPipeline().addActiveSubPipeline(getTransformName(), simpleMappingData.mappingPipeline);
  }

  /**
   * Are we running in a context where the sub-pipeline has to be driven row by row from this
   * transform instead of by threads of its own?
   */
  private boolean isSingleThreaded() {
    return data.isBeamContext()
        || (getPipeline() != null
            && getPipeline().getPipelineType() == PipelineMeta.PipelineType.SingleThreaded);
  }

  /**
   * Drops the execution-information location from a copy of the child's run configuration. The
   * metadata object itself is left unchanged.
   *
   * @return true when a location was removed
   */
  static boolean suppressExecutionInformation(LocalPipelineEngine engine) {
    PipelineRunConfiguration runConfig = engine.getPipelineRunConfiguration();
    if (runConfig == null || StringUtils.isEmpty(runConfig.getExecutionInfoLocationName())) {
      return false;
    }
    PipelineRunConfiguration copy = new PipelineRunConfiguration(runConfig);
    copy.setExecutionInfoLocationName(null);
    copy.setExecutionDataProfileName(null);
    engine.setPipelineRunConfiguration(copy);
    return true;
  }

  public static List<MappingInput> findMappingInputs(Pipeline mappingPipeline) {
    return MappingTransforms.findMappingInputs(mappingPipeline);
  }

  private List<MappingOutput> findMappingOutputs(Pipeline mappingPipeline) {
    return MappingTransforms.findMappingOutputs(mappingPipeline);
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.mapping.no_input", meta.isNoInput(),
                "hop.mapping.no_output", meta.isNoOutput()));

    // Incoming hops are refused by BaseTransform.init() when consumesMainInput() is false.
    // Outgoing hops have no engine equivalent.
    if (meta.isNoOutput() && !getOutputRowSets().isEmpty()) {
      logError(BaseMessages.getString(PKG, "SimpleMapping.Log.NoOutputButOutgoingHops"));
      setErrors(1);
      return false;
    }

    if (super.init()) {
      // First we need to load the mapping (pipeline)
      try {
        // Pass the MetaStore down to the metadata object...
        //
        data.mappingPipelineMeta =
            TransformWithMappingMeta.loadMappingMeta(meta, getMetadataProvider(), this);
        if (data.mappingPipelineMeta != null) { // Do we have a mapping at all?

          // OK, now prepare the execution of the mapping.
          // This includes the allocation of RowSet buffers, the creation of the
          // sub-pipeline threads, etc.
          //
          prepareMappingExecution();

          // Create the single threaded executor on top of the pipeline.
          // We don't want to process one-row batches in a parallel engine where we need to wait for
          // the threads to finish.
          //
          if (isSingleThreaded()) {
            data.executor = new SingleThreadedPipelineExecutor(data.mappingPipeline);
            if (data.isBeamContext()) {
              // Rows run through the mapping one by one (see processRow), and its batch completes
              // with the batch of this transform, at the end of the Beam bundle: then transforms
              // in the mapping group and write per bundle, as the transforms around it do
              data.executor.setBatchCompleteAfterIteration(false);
            }
          }

          // That's all for now...
          return true;
        } else {
          logError("No valid mapping was specified!");
          return false;
        }
      } catch (Exception e) {
        // Include resolved path + PROJECT_HOME so Spark executors surface the real cause
        // (missing package file, wrong PROJECT_HOME) instead of only a later dispose() NPE.
        logError(
            "Unable to load the mapping pipeline '"
                + resolve(meta.getFilename())
                + "' (PROJECT_HOME="
                + getVariable("PROJECT_HOME")
                + "): "
                + e);
        logError(Const.getStackTracker(e));
        setErrors(1);
      }
    }
    return false;
  }

  @Override
  public void dispose() {
    // mappingPipeline is null when init() failed before prepareMappingExecution completed
    // (e.g. child .hpl not found). Pipeline.prepareExecution still calls dispose() on every
    // transform — must not NPE and mask the original init error.
    try {
      if (data.executor != null) {
        try {
          // A single-threaded child has no transform threads, so it does not finish on its own.
          if (data.mappingPipeline != null && !data.mappingPipeline.isFinished()) {
            data.mappingPipeline.stopAll();
          }
          data.executor.dispose();
        } catch (Exception e) {
          logError("Error calling dispose() on single threaded Simple Mapping executor", e);
          setErrors(1);
        }
      } else if (data.mappingPipeline != null) {
        // Close the running pipeline
        if (!data.wasStarted) {
          // Prepared in init() but never started: let go of what its transforms took
          data.mappingPipeline.cleanup();
        } else if (!data.mappingPipeline.isFinished()) {
          // Wait until the child pipeline has finished.
          data.mappingPipeline.waitUntilFinished();
        }
        // See if there was an error in the sub-pipeline, in that case, flag error etc.
        if (data.mappingPipeline.getErrors() > 0) {
          logError(BaseMessages.getString(PKG, "SimpleMapping.Log.ErrorOccurredInSubPipeline"));
          setErrors(1);
        }
      }
    } finally {
      super.dispose();
    }
  }

  @Override
  public void batchComplete() throws HopException {
    if (data.executor != null) {
      // Execute all transforms single-threaded, one after the other.
      // This way input rows can end up in the mapping output transform.
      //
      data.executor.oneIteration();
      if (data.isBeamContext()) {
        // The rows already ran through the mapping one by one: complete its batch too
        data.executor.batchComplete();
      }
    }
  }

  @Override
  public void startBundle() throws HopException {
    // Do nothing
  }

  @Override
  public void finishBundle() throws HopException {
    // Do Nothing
  }

  @Override
  public void stopRunning() {
    if (data.mappingPipeline != null) {
      data.mappingPipeline.stopAll();
    }
  }

  @Override
  public void stopAll() {
    // Stop the mapping transform.
    if (data.mappingPipeline != null) {
      data.mappingPipeline.stopAll();
    }

    // Also stop this transform
    super.stopAll();
  }

  public Pipeline getMappingPipeline() {
    return data.mappingPipeline;
  }
}
