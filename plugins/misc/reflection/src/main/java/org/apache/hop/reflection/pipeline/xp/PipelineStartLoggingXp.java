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

package org.apache.hop.reflection.pipeline.xp;

import java.util.List;
import java.util.Timer;
import java.util.TimerTask;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.extension.ExtensionPoint;
import org.apache.hop.core.extension.IExtensionPoint;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.reflection.RunMetadata;
import org.apache.hop.reflection.pipeline.meta.PipelineLog;
import org.apache.hop.reflection.pipeline.meta.PipelineToLogLocation;
import org.apache.hop.reflection.pipeline.transform.PipelineLogging;

@ExtensionPoint(
    id = "PipelineStartLoggingXp",
    extensionPointId = "PipelinePrepareExecution",
    description = "At the start of a pipeline, handle any Pipeline Log metadata objects")
public class PipelineStartLoggingXp implements IExtensionPoint<IPipelineEngine<PipelineMeta>> {
  private static final String CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT =
      "Error handling Pipeline Log metadata object '";

  public static final String PIPELINE_LOGGING_FLAG = "PipelineLoggingActive";

  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, IPipelineEngine<PipelineMeta> pipeline)
      throws HopException {
    // Prevent recursive logging of the logging pipeline, and skip the pipelines an engine makes
    // for itself: Beam and Spark run every transform in one on their workers
    //
    if (pipeline.getExtensionDataMap().get(PIPELINE_LOGGING_FLAG) != null
        || pipeline.getExtensionDataMap().get(Pipeline.EXTENSION_DATA_INTERNAL_PIPELINE_FLAG)
            != null) {
      return;
    }

    // Is the pipeline doing a preview?  We don't want to log in that case.
    //
    if (pipeline.getVariableBoolean(IPipelineEngine.PIPELINE_IN_PREVIEW_MODE, false)) {
      return;
    }

    List<PipelineLog> pipelineLogs =
        RunMetadata.loadAll(pipeline, pipeline.getMetadataProvider(), PipelineLog.class);

    for (PipelineLog pipelineLog : pipelineLogs) {
      handlePipelineLog(log, pipelineLog, pipeline, variables);
    }
  }

  private void handlePipelineLog(
      final ILogChannel log,
      final PipelineLog pipelineLog,
      final IPipelineEngine<PipelineMeta> pipeline,
      final IVariables variables)
      throws HopException {

    // See if we need to do anything at all...
    //
    if (!pipelineLog.isEnabled()) {
      return;
    }

    // If we log parent (root) pipelines only we don't want a parent
    //
    if (pipelineLog.isLoggingParentsOnly()
        && (pipeline.getParentWorkflow() != null || pipeline.getParentPipeline() != null)) {
      return;
    }

    // Load the pipeline filename specified in the Pipeline Log object...
    //
    final String loggingPipelineFilename = variables.resolve(pipelineLog.getPipelineFilename());

    // See if the file exists...
    FileObject loggingFileObject = HopVfs.getFileObject(loggingPipelineFilename);
    try {
      if (!loggingFileObject.exists()) {
        log.logBasic(
            "WARNING: The Pipeline Log pipeline file '"
                + loggingPipelineFilename
                + "' couldn't be found to execute.");
        return;
      }
    } catch (Exception e) {
      if (pipelineLog.isFailParentOnLoggingFailure()) {
        pipeline.stopAll();
        throw new HopException(
            CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT
                + pipelineLog.getName()
                + "' at the start of pipeline: "
                + e.getMessage(),
            e);
      } else {
        log.logError(
            CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT
                + pipelineLog.getName()
                + "' at the start of pipeline: "
                + e.getMessage(),
            e);
        return;
      }
    }

    // Check if we need to log everything, the listed pipelines only or everything except the
    // listed pipelines.
    //
    if (shouldLogPipeline(variables, pipelineLog, pipeline)) {
      logPipeline(log, pipelineLog, pipeline, loggingPipelineFilename, variables);
    }
  }

  /**
   * An empty list means that every pipeline is logged. A filled list logs only the listed
   * pipelines, or with the exclude option set, every pipeline except the listed ones.
   */
  static boolean shouldLogPipeline(
      IVariables variables, PipelineLog pipelineLog, IPipelineEngine<PipelineMeta> pipeline)
      throws HopException {

    if (pipelineLog.getPipelinesToLog().isEmpty()) {
      return true;
    }

    // Log the pipeline when it is or isn't in the list, depending on the exclude option.
    //
    return pipelineLog.isExcludeListedPipelines()
        != isListedPipeline(variables, pipelineLog, pipeline);
  }

  /** Checks whether the running pipeline is one of the pipelines in the list. */
  static boolean isListedPipeline(
      IVariables variables, PipelineLog pipelineLog, IPipelineEngine<PipelineMeta> pipeline)
      throws HopException {

    if (StringUtils.isEmpty(pipeline.getFilename())) {
      return false;
    }

    String pipelineUri = HopVfs.getFileObject(pipeline.getFilename()).getPublicURIString();
    for (PipelineToLogLocation pipelineToLogLocation : pipelineLog.getPipelinesToLog()) {

      // Check if ok to start logging.
      if (logLocationExists(variables, pipelineToLogLocation, pipeline)) {
        String pipelineToLogUri =
            HopVfs.getFileObject(
                    variables.resolve(pipelineToLogLocation.getPipelineToLogFilename()))
                .getPublicURIString();
        if (pipelineUri.equals(pipelineToLogUri)) {
          return true;
        }
      }
    }
    return false;
  }

  private void logPipeline(
      ILogChannel log,
      PipelineLog pipelineLog,
      IPipelineEngine<PipelineMeta> pipeline,
      String loggingPipelineFilename,
      IVariables variables)
      throws HopException {
    try {
      final Timer timer = new Timer();

      if (pipelineLog.isExecutingAtStart()) {
        executeLoggingPipeline(pipelineLog, "start", loggingPipelineFilename, pipeline, variables);
      }

      if (pipelineLog.isExecutingAtEnd()) {
        pipeline.addExecutionFinishedListener(
            engine -> {
              try {
                executeLoggingPipeline(
                    pipelineLog, "end", loggingPipelineFilename, pipeline, variables);
              } catch (HopException e) {
                if (pipelineLog.isFailParentOnLoggingFailure()) {
                  throw e;
                } else {
                  log.logError(
                      CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT
                          + pipelineLog.getName()
                          + "' at the end of pipeline: "
                          + e.getMessage(),
                      e);
                }
              } finally {
                ExecutorUtil.cleanup(timer);
              }
            });
        pipeline.addExecutionStoppedListener(
            engine -> {
              try {
                executeLoggingPipeline(
                    pipelineLog, "stop", loggingPipelineFilename, pipeline, variables);
              } catch (Exception e) {
                if (pipelineLog.isFailParentOnLoggingFailure()) {
                  throw new HopRuntimeException(
                      "Unable to do stop logging for Pipeline Log object '"
                          + pipelineLog.getName()
                          + "'",
                      e);
                } else {
                  log.logError(
                      "Unable to do stop logging for Pipeline Log object '"
                          + pipelineLog.getName()
                          + "': "
                          + e.getMessage(),
                      e);
                }
              } finally {
                ExecutorUtil.cleanup(timer);
              }
            });
      }

      if (pipelineLog.isExecutingPeriodically()) {
        int intervalInSeconds =
            Const.toInt(variables.resolve(pipelineLog.getIntervalInSeconds()), -1);
        if (intervalInSeconds > 0) {
          TimerTask timerTask =
              new TimerTask() {
                @Override
                public void run() {
                  try {
                    executeLoggingPipeline(
                        pipelineLog, "interval", loggingPipelineFilename, pipeline, variables);
                  } catch (Exception e) {
                    if (pipelineLog.isFailParentOnLoggingFailure()) {
                      throw new HopRuntimeException(
                          "Unable to do interval logging for Pipeline Log object '"
                              + pipelineLog.getName()
                              + "'",
                          e);
                    } else {
                      log.logError(
                          "Unable to do interval logging for Pipeline Log object '"
                              + pipelineLog.getName()
                              + "': "
                              + e.getMessage(),
                          e);
                    }
                  }
                }
              };
          timer.schedule(timerTask, intervalInSeconds * 1000L, intervalInSeconds * 1000L);
        }
      }
    } catch (Exception e) {
      if (pipelineLog.isFailParentOnLoggingFailure()) {
        pipeline.stopAll();
        throw new HopException(
            CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT
                + pipelineLog.getName()
                + "' at the start of pipeline: "
                + e.getMessage(),
            e);
      } else {
        log.logError(
            CONST_ERROR_HANDLING_PIPELINE_LOG_METADATA_OBJECT
                + pipelineLog.getName()
                + "' at the start of pipeline: "
                + e.getMessage(),
            e);
      }
    }
  }

  private synchronized void executeLoggingPipeline(
      PipelineLog pipelineLog,
      String loggingPhase,
      String loggingPipelineFilename,
      IPipelineEngine<PipelineMeta> pipeline,
      IVariables variables)
      throws HopException {

    PipelineMeta loggingPipelineMeta =
        new PipelineMeta(loggingPipelineFilename, pipeline.getMetadataProvider(), variables);

    // Create a local pipeline engine...
    //
    LocalPipelineEngine loggingPipeline =
        new LocalPipelineEngine(loggingPipelineMeta, variables, pipeline);
    loggingPipeline.setParentPipeline(null);

    // Flag it as a logging pipeline so we don't log ourselves...
    //
    loggingPipeline.getExtensionDataMap().put(PIPELINE_LOGGING_FLAG, "Y");

    loggingPipeline.setLogLevel(pipelineLog.getLogLevel());
    loggingPipeline.prepareExecution();

    // Grab the WorkflowLogging transforms and inject the pipeline information...
    //
    for (TransformMetaDataCombi combi : loggingPipeline.getTransforms()) {
      if (combi.transform instanceof PipelineLogging pipelineLogging) {
        pipelineLogging.setLoggingPipeline(pipeline);
        pipelineLogging.setLoggingPhase(loggingPhase);
      }
    }

    // Execute the logging pipeline to save the logging information
    //
    loggingPipeline.startThreads();
    loggingPipeline.waitUntilFinished();

    if (loggingPipeline.getErrors() > 0) {
      throw new HopException("Errors occurred during logging pipeline execution.");
    }
  }

  private static boolean logLocationExists(
      IVariables variables,
      PipelineToLogLocation pipelineToLogLocation,
      IPipelineEngine<PipelineMeta> pipeline)
      throws HopException {

    // Not saved to a file, let's not probe
    if (StringUtils.isEmpty(pipeline.getFilename())) {
      return false;
    }

    // Match filenames
    //
    FileObject parentFileObject = HopVfs.getFileObject(pipeline.getFilename());
    String parentFilename = parentFileObject.getName().getPath();

    FileObject locationFileObject =
        HopVfs.getFileObject(variables.resolve(pipelineToLogLocation.getPipelineToLogFilename()));
    String locationFilename = locationFileObject.getName().getPath();
    if (!parentFilename.equals(locationFilename)) {
      // No match
      return false;
    }

    return true;
  }
}
