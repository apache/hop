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

package org.apache.hop.reflection.workflow.xp;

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
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.reflection.RunMetadata;
import org.apache.hop.reflection.pipeline.xp.PipelineStartLoggingXp;
import org.apache.hop.reflection.workflow.meta.WorkflowLog;
import org.apache.hop.reflection.workflow.transform.WorkflowLogging;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engines.remote.RemoteWorkflowEngine;

@ExtensionPoint(
    id = "WorkflowStartLoggingXp",
    extensionPointId = "WorkflowStart",
    description = "At the start of a workflow, handle any Workflow Log metadata objects")
public class WorkflowStartLoggingXp implements IExtensionPoint<IWorkflowEngine<WorkflowMeta>> {
  private static final String CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT =
      "Error handling Workflow Log metadata object '";

  @SuppressWarnings("javabugs:S2259") // a running workflow always has a metadata provider
  @Override
  public void callExtensionPoint(
      ILogChannel log, IVariables variables, IWorkflowEngine<WorkflowMeta> workflow)
      throws HopException {
    if (workflow instanceof RemoteWorkflowEngine) {
      // The Hop Server logs the workflow it runs: logging it on the client too logs it twice
      return;
    }

    List<WorkflowLog> workflowLogs =
        RunMetadata.loadAll(workflow, workflow.getMetadataProvider(), WorkflowLog.class);

    for (WorkflowLog workflowLog : workflowLogs) {
      handleWorkflowLog(log, workflowLog, workflow, variables);
    }
  }

  private void handleWorkflowLog(
      final ILogChannel log,
      final WorkflowLog workflowLog,
      final IWorkflowEngine<WorkflowMeta> workflow,
      final IVariables variables)
      throws HopException {

    // See if we need to do anything at all...
    //
    if (!workflowLog.isEnabled()) {
      return;
    }

    // If we log parent (root) workflows only we don't want a parent
    //
    if (workflowLog.isLoggingParentsOnly()
        && (workflow.getParentPipeline() != null || workflow.getParentWorkflow() != null)) {
      return;
    }

    // Load the pipeline filename specified in the Workflow Log object...
    //
    final String loggingPipelineFilename = variables.resolve(workflowLog.getPipelineFilename());

    // See if the file exists...
    FileObject loggingFileObject = HopVfs.getFileObject(loggingPipelineFilename);
    try {
      if (!loggingFileObject.exists()) {
        log.logBasic(
            "WARNING: The Workflow Log pipeline file '"
                + loggingPipelineFilename
                + "' couldn't be found to execute.");
        return;
      }
    } catch (Exception e) {
      if (workflowLog.isFailParentOnLoggingFailure()) {
        workflow.stopExecution();
        throw new HopException(
            CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT
                + workflowLog.getName()
                + "' at the start of workflow: "
                + e.getMessage(),
            e);
      } else {
        log.logError(
            CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT
                + workflowLog.getName()
                + "' at the start of workflow: "
                + e.getMessage(),
            e);
        return;
      }
    }

    if (shouldLogWorkflow(variables, workflowLog, workflow)) {
      logWorkflow(log, workflowLog, workflow, variables, loggingPipelineFilename);
    }
  }

  /**
   * An empty list means that every workflow is logged. A filled list logs only the listed
   * workflows, or with the exclude option set, every workflow except the listed ones.
   */
  static boolean shouldLogWorkflow(
      IVariables variables, WorkflowLog workflowLog, IWorkflowEngine<WorkflowMeta> workflow)
      throws HopException {

    if (workflowLog.getWorkflowToLog().isEmpty()) {
      return true;
    }

    // Log the workflow when it is or isn't in the list, depending on the exclude option.
    //
    return workflowLog.isExcludeListedWorkflows()
        != isListedWorkflow(variables, workflowLog, workflow);
  }

  /** Checks whether the running workflow is one of the workflows in the list. */
  static boolean isListedWorkflow(
      IVariables variables, WorkflowLog workflowLog, IWorkflowEngine<WorkflowMeta> workflow)
      throws HopException {

    if (StringUtils.isEmpty(workflow.getFilename())) {
      return false;
    }

    String workflowUri = HopVfs.getFileObject(workflow.getFilename()).getPublicURIString();
    for (String workflowToLog : workflowLog.getWorkflowToLog()) {
      String workflowToLogUri =
          HopVfs.getFileObject(variables.resolve(workflowToLog)).getPublicURIString();
      if (workflowUri.equals(workflowToLogUri)) {
        return true;
      }
    }
    return false;
  }

  private void logWorkflow(
      ILogChannel log,
      WorkflowLog workflowLog,
      IWorkflowEngine<WorkflowMeta> workflow,
      IVariables variables,
      String loggingPipelineFilename)
      throws HopException {
    try {
      final Timer timer = new Timer();

      if (workflowLog.isExecutingAtStart()) {
        executeLoggingPipeline(workflowLog, "start", loggingPipelineFilename, workflow, variables);
      }

      if (workflowLog.isExecutingAtEnd()) {
        workflow.addExecutionFinishedListener(
            engine -> {
              try {
                executeLoggingPipeline(
                    workflowLog, "end", loggingPipelineFilename, workflow, variables);
              } catch (HopException e) {
                if (workflowLog.isFailParentOnLoggingFailure()) {
                  throw e;
                } else {
                  log.logError(
                      CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT
                          + workflowLog.getName()
                          + "' at the end of workflow: "
                          + e.getMessage(),
                      e);
                }
              } finally {
                ExecutorUtil.cleanup(timer);
              }
            });
      }

      if (workflowLog.isExecutingPeriodically()) {
        int intervalInSeconds =
            Const.toInt(variables.resolve(workflowLog.getIntervalInSeconds()), -1);
        if (intervalInSeconds > 0) {
          TimerTask timerTask =
              new TimerTask() {
                @Override
                public void run() {
                  try {
                    executeLoggingPipeline(
                        workflowLog, "interval", loggingPipelineFilename, workflow, variables);
                  } catch (Exception e) {
                    if (workflowLog.isFailParentOnLoggingFailure()) {
                      throw new HopRuntimeException(
                          "Unable to do interval logging for Workflow Log object '"
                              + workflowLog.getName()
                              + "'",
                          e);
                    } else {
                      log.logError(
                          "Unable to do interval logging for Workflow Log object '"
                              + workflowLog.getName()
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
      if (workflowLog.isFailParentOnLoggingFailure()) {
        workflow.stopExecution();
        throw new HopException(
            CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT
                + workflowLog.getName()
                + "' at the start of workflow: "
                + e.getMessage(),
            e);
      } else {
        log.logError(
            CONST_ERROR_HANDLING_WORKFLOW_LOG_METADATA_OBJECT
                + workflowLog.getName()
                + "' at the start of workflow: "
                + e.getMessage(),
            e);
      }
    }
  }

  private synchronized void executeLoggingPipeline(
      WorkflowLog pipelineLog,
      String loggingPhase,
      String loggingPipelineFilename,
      IWorkflowEngine<WorkflowMeta> workflow,
      IVariables variables)
      throws HopException {

    PipelineMeta loggingPipelineMeta =
        new PipelineMeta(loggingPipelineFilename, workflow.getMetadataProvider(), variables);

    // Create a local pipeline engine...
    //
    LocalPipelineEngine loggingPipeline =
        new LocalPipelineEngine(loggingPipelineMeta, variables, workflow);
    loggingPipeline.setParentWorkflow(null);

    // Flag it as a logging pipeline so we don't log ourselves...
    //
    loggingPipeline.getExtensionDataMap().put(PipelineStartLoggingXp.PIPELINE_LOGGING_FLAG, "Y");
    loggingPipeline.setLogLevel(pipelineLog.getLogLevel());
    loggingPipeline.prepareExecution();

    // Grab the WorkflowLogging transforms and inject the pipeline information...
    //
    for (TransformMetaDataCombi combi : loggingPipeline.getTransforms()) {
      if (combi.transform instanceof WorkflowLogging workflowLogging) {
        workflowLogging.setLoggingWorkflow(workflow);
        workflowLogging.setLoggingPhase(loggingPhase);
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
}
