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
package org.apache.hop.www;

import java.io.Serial;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannelFileWriter;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.parameters.UnknownParamException;
import org.apache.hop.core.util.FileUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.lineage.LineageRemoteRuns;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataUtil;
import org.apache.hop.pipeline.PipelineConfiguration;
import org.apache.hop.pipeline.PipelineExecutionConfiguration;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.workflow.WorkflowConfiguration;
import org.apache.hop.workflow.WorkflowExecutionConfiguration;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEngineFactory;

public abstract class BaseWorkflowServlet extends BodyHttpServlet {
  @Serial private static final long serialVersionUID = 8523062215275251356L;

  protected IWorkflowEngine<WorkflowMeta> createWorkflow(
      WorkflowConfiguration workflowConfiguration) throws HopException {
    return createWorkflow(workflowConfiguration, 0);
  }

  // The lambda is not a thread: HopServerAdmission runs it on the caller's own thread
  @SuppressWarnings("java:S2654")
  protected IWorkflowEngine<WorkflowMeta> createWorkflow(
      WorkflowConfiguration workflowConfiguration, int maxConcurrent) throws HopException {
    WorkflowExecutionConfiguration workflowExecutionConfiguration =
        workflowConfiguration.getWorkflowExecutionConfiguration();

    IHopMetadataProvider metadataProvider =
        HopMetadataUtil.createMulti(
            Encr.getEncoder(),
            HopMetadataUtil.providersOf(
                getServerConfig().getMetadataProvider(),
                workflowConfiguration.getMetadataProvider()),
            variables);

    WorkflowMeta workflowMeta = workflowConfiguration.getWorkflowMeta();

    String serverObjectId = UUID.randomUUID().toString();

    SimpleLoggingObject servletLoggingObject =
        getServletLogging(
            getContextPath(), serverObjectId, workflowExecutionConfiguration.getLogLevel());

    // Create the workflow and store in the list...
    //
    String runConfigurationName =
        variables.resolve(workflowExecutionConfiguration.getRunConfiguration());
    final IWorkflowEngine<WorkflowMeta> workflow =
        WorkflowEngineFactory.createWorkflowEngine(
            variables, runConfigurationName, metadataProvider, workflowMeta, servletLoggingObject);

    // Setting variables
    workflow.initializeFrom(null);
    workflow.getWorkflowMeta().setMetadataProvider(metadataProvider);
    workflow.getWorkflowMeta().setInternalHopVariables(workflow);
    workflow.setVariables(
        workflowConfiguration.getWorkflowExecutionConfiguration().getVariablesMap());
    // A client's run this run reports in lineage, when the client passed one
    LineageRemoteRuns.adopt(
        workflow,
        workflow,
        metadataProvider,
        workflowExecutionConfiguration.getVariablesMap(),
        workflow.getLogChannel());

    copyWorkflowParameters(workflow, workflowExecutionConfiguration.getParametersMap());

    // Check if there is a starting point specified.
    String startActionName = workflowExecutionConfiguration.getStartActionName();
    if (!Utils.isEmpty(startActionName)) {
      ActionMeta startActionMeta = workflowMeta.findAction(startActionName);
      workflow.setStartActionMeta(startActionMeta);
    }

    HopServerAdmission.admitAndAdd(
        getPipelineMap(),
        getWorkflowMap(),
        maxConcurrent,
        () ->
            getWorkflowMap()
                .addWorkflow(
                    workflow.getWorkflowName(), serverObjectId, workflow, workflowConfiguration));

    // Remember the generated container ID
    //
    workflow.setContainerId(serverObjectId);

    return workflow;
  }

  protected IPipelineEngine<PipelineMeta> createPipeline(
      PipelineConfiguration pipelineConfiguration) throws HopException {
    return createPipeline(pipelineConfiguration, 0);
  }

  // The lambda is not a thread: HopServerAdmission runs it on the caller's own thread
  @SuppressWarnings("java:S2654")
  protected IPipelineEngine<PipelineMeta> createPipeline(
      PipelineConfiguration pipelineConfiguration, int maxConcurrent) throws HopException {
    PipelineMeta pipelineMeta = pipelineConfiguration.getPipelineMeta();
    PipelineExecutionConfiguration pipelineExecutionConfiguration =
        pipelineConfiguration.getPipelineExecutionConfiguration();

    IHopMetadataProvider metadataProvider =
        HopMetadataUtil.createMulti(
            Encr.getEncoder(),
            HopMetadataUtil.providersOf(
                getServerConfig().getMetadataProvider(),
                pipelineConfiguration.getMetadataProvider()),
            variables);

    String serverObjectId = UUID.randomUUID().toString();
    SimpleLoggingObject servletLoggingObject =
        getServletLogging(
            getContextPath(), serverObjectId, pipelineExecutionConfiguration.getLogLevel());

    // Create the pipeline and store in the list...
    //
    String runConfigurationName =
        pipelineConfiguration.getPipelineExecutionConfiguration().getRunConfiguration();
    final IPipelineEngine<PipelineMeta> pipeline =
        PipelineEngineFactory.createPipelineEngine(
            variables, variables.resolve(runConfigurationName), metadataProvider, pipelineMeta);
    pipeline.setParent(servletLoggingObject);
    pipeline.setMetadataProvider(metadataProvider);
    pipeline.setLogLevel(pipelineExecutionConfiguration.getLogLevel());
    // A client's run this run reports in lineage, when the client passed one
    LineageRemoteRuns.adopt(
        pipeline,
        pipeline,
        metadataProvider,
        pipelineExecutionConfiguration.getVariablesMap(),
        pipeline.getLogChannel());

    // Also copy the parameters over...
    copyParameters(pipeline, pipelineExecutionConfiguration.getParametersMap());

    if (pipelineExecutionConfiguration.isSetLogfile()) {
      String realLogFilename = pipelineExecutionConfiguration.getLogFileName();
      try {
        FileUtil.createParentFolder(
            AddPipelineServlet.class,
            realLogFilename,
            pipelineExecutionConfiguration.isCreateParentFolder(),
            pipeline.getLogChannel());
        final LogChannelFileWriter logChannelFileWriter =
            new LogChannelFileWriter(
                servletLoggingObject.getLogChannelId(),
                HopVfs.getFileObject(realLogFilename),
                pipelineExecutionConfiguration.isSetAppendLogfile());
        logChannelFileWriter.startLogging();

        pipeline.addExecutionFinishedListener(
            pipelineEngine -> {
              if (logChannelFileWriter != null) {
                logChannelFileWriter.stopLogging();
              }
            });
      } catch (HopException e) {
        logError(Const.getStackTracker(e));
      }
    }

    pipeline.setContainerId(serverObjectId);
    HopServerAdmission.admitAndAdd(
        getPipelineMap(),
        getWorkflowMap(),
        maxConcurrent,
        () ->
            getPipelineMap()
                .addPipeline(
                    pipelineMeta.getName(), serverObjectId, pipeline, pipelineConfiguration));

    return pipeline;
  }

  private void copyParameters(
      final INamedParameters namedParameters, final Map<String, String> params)
      throws UnknownParamException {
    for (String parameterName : params.keySet()) {
      String thisValue = params.get(parameterName);
      if (!StringUtils.isBlank(thisValue)) {
        namedParameters.setParameterValue(parameterName, thisValue);
      }
    }
  }

  private void copyWorkflowParameters(
      IWorkflowEngine<WorkflowMeta> workflow, Map<String, String> params)
      throws UnknownParamException {
    WorkflowMeta workflowMeta = workflow.getWorkflowMeta();
    // Also copy the parameters over...
    workflow.copyParametersFromDefinitions(workflowMeta);
    workflow.clearParameterValues();
    String[] parameterNames = workflow.listParameters();
    for (String parameterName : parameterNames) {
      // Grab the parameter value set in the action
      String thisValue = params.get(parameterName);
      if (!StringUtils.isBlank(thisValue)) {
        // Set the value as specified by the user in the action
        workflow.setParameterValue(parameterName, thisValue);
      }
    }
    workflow.activateParameters(workflow);
  }
}
