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
 *
 */

package org.apache.hop.beam.core.transform;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Timer;
import java.util.TimerTask;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowMetaBuilder;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionDataSetMeta;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateBuilder;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.profiling.ExecutionDataProfile;
import org.apache.hop.execution.sampler.ExecutionDataSamplerMeta;
import org.apache.hop.execution.sampler.IExecutionDataSampler;
import org.apache.hop.execution.sampler.IExecutionDataSamplerStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.SingleThreadedPipelineExecutor;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.w3c.dom.Node;

public abstract class TransformBaseFn extends DoFn<HopRow, HopRow> {

  protected static final Logger LOG = LoggerFactory.getLogger(TransformBaseFn.class);

  protected String transformName;
  protected String parentLogChannelId;
  protected String runConfigName;
  protected String dataSamplersJson;

  protected transient SingleThreadedPipelineExecutor executor;

  protected transient ExecutionInfoLocation executionInfoLocation;
  protected transient List<IExecutionDataSampler> dataSamplers;
  protected transient List<IExecutionDataSamplerStore> dataSamplerStores;
  protected transient Timer executionInfoTimer;
  protected transient BoundedWindow batchWindow;

  /** The timestamp of the last row of the batch: rows written at its end get the same one. */
  protected transient Instant batchTimestamp;

  /**
   * The error handling of the transform ({@link TransformErrorMeta#getXml()}), null without an
   * error hop. Its target is the last of the target transforms: the rows with errors leave the
   * transform on an output of their own, with the layout of an error row.
   */
  protected String errorHandlingXml;

  public void setErrorHandlingXml(String errorHandlingXml) {
    this.errorHandlingXml = errorHandlingXml;
  }

  /** Gives the transform of the mini-pipeline its error handling, to the error target's dummy. */
  protected void applyErrorHandling(PipelineMeta pipelineMeta, TransformMeta transformMeta)
      throws HopXmlException {
    if (errorHandlingXml == null) {
      return;
    }
    Node node = XmlHandler.loadXmlString(errorHandlingXml, TransformErrorMeta.XML_ERROR_TAG);
    TransformErrorMeta errorMeta = new TransformErrorMeta(node, pipelineMeta.getTransforms());
    errorMeta.setEnabled(true);
    transformMeta.setTransformErrorMeta(errorMeta);
  }

  /**
   * @return true when the rows the transform writes are its main output: no target streams, the
   *     error target aside
   */
  protected boolean capturesMainOutput(List<String> targetTransforms) {
    return targetTransforms.size() == (errorHandlingXml == null ? 0 : 1);
  }

  public TransformBaseFn(String parentLogChannelId, String runConfigName, String dataSamplersJson) {
    this.parentLogChannelId = parentLogChannelId;
    this.runConfigName = runConfigName;
    this.dataSamplersJson = dataSamplersJson;
  }

  protected void sendSamplesToLocation(boolean finished) throws HopException {
    if (executor == null) {
      return;
    }
    Pipeline pipeline = executor.getPipeline();
    if (pipeline == null) {
      return;
    }

    String logChannelId = pipeline.getLogChannelId();

    ExecutionDataBuilder dataBuilder =
        ExecutionDataBuilder.of()
            .withOwnerId(logChannelId)
            .withParentId(parentLogChannelId)
            .withExecutionType(ExecutionType.Transform)
            .withCollectionDate(new Date())
            .withFinished(finished);
    for (IExecutionDataSamplerStore store : dataSamplerStores) {
      dataBuilder.addDataSets(store.getSamples()).addSetMeta(store.getSamplesMetadata());
    }
    // Add some metadata about the transform being sampled
    //
    ITransform transform = pipeline.findRunThread(transformName);

    dataBuilder.addSetMeta(
        logChannelId,
        new ExecutionDataSetMeta(
            logChannelId,
            logChannelId,
            transformName,
            logChannelId,
            transformName + "." + logChannelId + " (Metrics)"));
    dataBuilder.addDataSet(
        logChannelId,
        new RowBuffer(
            new RowMetaBuilder().addString("metric").addInteger("value").build(),
            List.of(
                new Object[] {Pipeline.METRIC_NAME_INPUT, transform.getLinesInput()},
                new Object[] {Pipeline.METRIC_NAME_OUTPUT, transform.getLinesOutput()},
                new Object[] {Pipeline.METRIC_NAME_READ, transform.getLinesRead()},
                new Object[] {Pipeline.METRIC_NAME_WRITTEN, transform.getLinesWritten()},
                new Object[] {Pipeline.METRIC_NAME_REJECTED, transform.getLinesRejected()},
                new Object[] {Pipeline.METRIC_NAME_ERROR, transform.getErrors()})));

    IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();

    // Register this data in the execution information location
    //
    iLocation.registerData(dataBuilder.build());

    // Also update the execution state of the transform
    //
    IEngineComponent transformComponent = pipeline.getComponentCopies(transformName).get(0);
    ExecutionState transformState =
        ExecutionStateBuilder.fromTransform(pipeline, transformComponent).build();
    transformState.setParentId(parentLogChannelId);

    iLocation.updateExecutionState(transformState);
  }

  protected void lookupExecutionInformation(
      IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopException, JsonProcessingException {
    executionInfoLocation = null;
    dataSamplers = new ArrayList<>();
    dataSamplerStores = new ArrayList<>();
    PipelineRunConfiguration runConf =
        metadataProvider.getSerializer(PipelineRunConfiguration.class).load(runConfigName);
    if (runConf != null) {
      String locationName = runConf.getExecutionInfoLocationName();
      if (StringUtils.isNotEmpty(locationName)) {
        ExecutionInfoLocation location =
            metadataProvider.getSerializer(ExecutionInfoLocation.class).load(locationName);
        if (location != null) {
          // See if we have a data profile.
          // If not there's nothing we have to do in this transform really
          //
          String profileName = runConf.getExecutionDataProfileName();
          ExecutionDataProfile dataProfile = null;
          if (StringUtils.isNotEmpty(profileName)) {
            dataProfile =
                metadataProvider.getSerializer(ExecutionDataProfile.class).load(profileName);
            if (dataProfile != null) {
              dataSamplers.addAll(dataProfile.getSamplers());
            }

            // Also inflate the samplers JSON
            //
            if (StringUtils.isNotEmpty(dataSamplersJson)) {
              IExecutionDataSampler<?>[] extraSamplers =
                  HopJson.newMapper().readValue(dataSamplersJson, IExecutionDataSampler[].class);
              dataSamplers.addAll(Arrays.asList(extraSamplers));
            }
            if (dataProfile != null) {
              dataProfile.applyLimits(dataSamplers, variables);
            }

            executionInfoLocation = location;

            IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();

            // Initialize the location
            //
            iLocation.initialize(variables, metadataProvider);
          }
        }
      }
    }
  }

  protected void attachExecutionSamplersToOutput(
      IVariables variables,
      String transformName,
      String logChannelId,
      IRowMeta inputRowMeta,
      IRowMeta outputRowMeta,
      ITransform transform) {
    // If we're sending execution information to a location we should do it differently from a
    // Beam node.
    // We're only going to go through the effort if we actually have any rows to sample.
    //
    if (executionInfoLocation != null && !dataSamplers.isEmpty()) {

      // The sampler metadata.
      //
      ExecutionDataSamplerMeta dataSamplerMeta =
          new ExecutionDataSamplerMeta(transformName, logChannelId, logChannelId, false, false);

      // Create a sampler store for every sampler
      //
      for (IExecutionDataSampler<?> dataSampler : dataSamplers) {
        IExecutionDataSamplerStore dataSamplerStore =
            dataSampler.createSamplerStore(dataSamplerMeta);
        dataSamplerStore.init(variables, inputRowMeta, outputRowMeta);
        dataSamplerStores.add(dataSamplerStore);
      }

      // We always only have a single transform copy here.
      //
      transform.addRowListener(
          new RowAdapter() {
            @Override
            public void rowWrittenEvent(IRowMeta rowMeta, Object[] row)
                throws HopTransformException {
              for (int s = 0; s < dataSamplers.size(); s++) {
                IExecutionDataSampler sampler = dataSamplers.get(s);
                IExecutionDataSamplerStore store = dataSamplerStores.get(s);
                try {
                  sampler.sampleRow(store, IStream.StreamType.OUTPUT, rowMeta, row);
                } catch (HopException e) {
                  throw new HopRuntimeException("Error sampling row", e);
                }
              }
            }
          });

      // We want to send the data collected from the execution data stores over to the
      // location on a regular
      // basis.  To do so we'll add a timer here.
      //
      TimerTask task =
          new TimerTask() {
            @Override
            public void run() {
              try {
                sendSamplesToLocation(false);
              } catch (HopException e) {
                LOG.error("Error sending transform samples to location (non-fatal)", e);
              }
            }
          };
      executionInfoTimer = new Timer(transformName);
      executionInfoTimer.schedule(
          task,
          Const.toLong(executionInfoLocation.getDataLoggingDelay(), 5000L),
          Const.toLong(executionInfoLocation.getDataLoggingInterval(), 10000L));
    }
  }

  protected void registerExecutingTransform(Pipeline pipeline) {
    if (executionInfoLocation == null) {
      return;
    }

    // Register the execution of the transform and its state
    //
    try {
      ITransform transform = pipeline.getTransform(transformName, 0);
      IEngineComponent transformComponent = pipeline.getComponentCopies(transformName).get(0);
      Execution execution = ExecutionBuilder.fromTransform(pipeline, transform).build();
      execution.setParentId(parentLogChannelId);
      executionInfoLocation.getExecutionInfoLocation().registerExecution(execution);
      ExecutionState transformState =
          ExecutionStateBuilder.fromTransform(pipeline, transformComponent).build();

      transformState.setParentId(parentLogChannelId);
      executionInfoLocation.getExecutionInfoLocation().updateExecutionState(transformState);
    } catch (Exception e) {
      LOG.error("Error updating transform execution state in location (non-fatal)", e);
    }
  }

  protected interface TupleOutputContext<T> {
    void output(TupleTag<T> tupleTag, T output);
  }

  protected class TransformProcessContext implements TupleOutputContext<HopRow> {

    private final DoFn.ProcessContext context;

    public TransformProcessContext(DoFn.ProcessContext processContext) {
      this.context = processContext;
    }

    @Override
    public void output(TupleTag<HopRow> tupleTag, HopRow output) {
      context.output(tupleTag, output);
    }
  }

  /**
   * Passes on the rows written at the end of a bundle, with the window and timestamp of the last
   * input row of the bundle. A timestamp outside that window would put a row in another window
   * further on, or fail a grouping in that window.
   */
  protected static class TransformFinishBundleContext implements TupleOutputContext<HopRow> {

    private final DoFn.FinishBundleContext context;
    private final BoundedWindow window;
    private final Instant timestamp;

    /**
     * @param context the finish bundle context
     * @param window the window of the last input row, the global window without one
     * @param timestamp the timestamp of the last input row, now without one
     */
    public TransformFinishBundleContext(
        DoFn.FinishBundleContext context, BoundedWindow window, Instant timestamp) {
      this.context = context;
      this.window = window != null ? window : GlobalWindow.INSTANCE;
      this.timestamp = timestamp != null ? timestamp : Instant.now();
    }

    @Override
    public void output(TupleTag<HopRow> tupleTag, HopRow output) {
      context.output(tupleTag, output, timestamp, window);
    }
  }
}
