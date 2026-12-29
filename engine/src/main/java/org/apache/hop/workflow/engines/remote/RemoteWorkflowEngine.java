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

package org.apache.hop.workflow.engines.remote;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.Result;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.gui.WorkflowTracker;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.parameters.DuplicateParamException;
import org.apache.hop.core.parameters.INamedParameterDefinitions;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.parameters.NamedParameters;
import org.apache.hop.core.parameters.UnknownParamException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageRemoteRuns;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.IExecutionFinishedListener;
import org.apache.hop.pipeline.IExecutionStartedListener;
import org.apache.hop.pipeline.IExecutionStoppedListener;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engines.remote.RemotePipelineEngine;
import org.apache.hop.resource.ResourceUtil;
import org.apache.hop.resource.TopLevelResource;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.server.IRemoteCapableRunConfiguration;
import org.apache.hop.workflow.ActionResult;
import org.apache.hop.workflow.IActionListener;
import org.apache.hop.workflow.IDelegationListener;
import org.apache.hop.workflow.Workflow;
import org.apache.hop.workflow.WorkflowConfiguration;
import org.apache.hop.workflow.WorkflowExecutionConfiguration;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.ActionStatus;
import org.apache.hop.workflow.action.Status;
import org.apache.hop.workflow.config.IWorkflowEngineRunConfiguration;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEnginePlugin;
import org.apache.hop.www.HopServerAdmission;
import org.apache.hop.www.HopServerWorkflowStatus;
import org.apache.hop.www.RegisterPackageServlet;
import org.apache.hop.www.RegisterWorkflowServlet;
import org.apache.hop.www.RemoteHopServer;
import org.apache.hop.www.WebResult;

@WorkflowEnginePlugin(
    id = "Remote",
    name = "Hop remote workflow engine",
    description = "Executes your workflow on a remote hop server")
public class RemoteWorkflowEngine extends Variables implements IWorkflowEngine<WorkflowMeta> {

  private static final Class<?> PKG = Workflow.class;

  /**
   * Constant specifying a filename containing XML to inject into a ZIP file created during resource
   * export.
   */
  public static final String CONFIGURATION_IN_EXPORT_FILENAME =
      "__workflow_execution_configuration__.xml";

  protected WorkflowMeta workflowMeta;
  protected String pluginId;
  protected WorkflowRunConfiguration workflowRunConfiguration;
  protected IRemoteCapableRunConfiguration remoteWorkflowRunConfiguration;

  /** Set by a load-balancing engine after it picks a server; otherwise the config name is used. */
  protected String selectedHopServerName;

  /** Optional server-side admission cap sent as {@code max_concurrent} on register. */
  protected int admissionMaxConcurrent;

  protected Result previousResult;
  protected Result result;
  protected IHopMetadataProvider metadataProvider;
  protected ILogChannel logChannel;
  protected LoggingObject loggingObject;
  protected LogLevel logLevel;
  protected RemoteHopServer hopServer;
  protected String containerId;
  protected int lastLogLineNr;
  protected boolean stopped;
  protected HopServerWorkflowStatus workflowStatus;

  protected boolean interactive;
  protected boolean finished;
  protected boolean initialized;
  protected boolean running;
  protected boolean active;
  protected String statusDescription;

  protected boolean gatheringMetrics;
  protected boolean forcingSeparateLogging;

  protected Date executionStartDate;
  protected Date executionEndDate;

  protected List<IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>>>
      executionFinishedListeners;
  protected List<IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>>>
      executionStartedListeners;
  protected List<IExecutionStoppedListener<IWorkflowEngine<WorkflowMeta>>>
      executionStoppedListeners;

  protected List<IActionListener> actionListeners;

  protected List<IDelegationListener> delegationListeners;

  protected Set<ActionMeta> activeActions;

  protected Map<String, Object> extensionDataMap;

  /**
   * The rows that were passed onto this workflow by a previous pipeline. These rows are passed onto
   * the first workflow entry in this workflow (on the result object)
   */
  private List<RowMetaAndData> sourceRows;

  /** Parameters of the workflow. */
  private INamedParameters namedParams = new NamedParameters();

  private ActionMeta startActionMeta;

  /**
   * The workflow that's launching this (sub-) workflow. This gives us access to the whole chain,
   * including the parent variables, etc.
   */
  protected IWorkflowEngine<WorkflowMeta> parentWorkflow;

  /** The parent pipeline */
  protected IPipelineEngine<PipelineMeta> parentPipeline;

  /** The parent logging interface to reference */
  private ILoggingObject parentLoggingObject;

  /**
   * Keep a list of the actions that were executed.
   * org.apache.hop.core.logging.CentralLogStore.getInstance()
   */
  private WorkflowTracker workflowTracker;

  /** A flat list of results in THIS workflow, in the order of execution of actions */
  private final LinkedList<ActionResult> actionResults = new LinkedList<>();

  public RemoteWorkflowEngine() {
    executionStartedListeners = Collections.synchronizedList(new ArrayList<>());
    executionFinishedListeners = Collections.synchronizedList(new ArrayList<>());
    executionStoppedListeners = Collections.synchronizedList(new ArrayList<>());
    actionListeners = new ArrayList<>();
    activeActions = Collections.synchronizedSet(new HashSet<>());
    extensionDataMap = new HashMap<>();
    logChannel = LogChannel.GENERAL;
    logLevel = LogLevel.BASIC;
    workflowTracker = new WorkflowTracker(null);
  }

  @Override
  public IWorkflowEngineRunConfiguration createDefaultWorkflowEngineRunConfiguration() {
    return new RemoteWorkflowRunConfiguration();
  }

  @Override
  public void setInternalHopVariables() {
    if (workflowMeta == null) {
      Workflow.setInternalHopVariables(this, null, null);
    } else {
      Workflow.setInternalHopVariables(this, workflowMeta.getFilename(), workflowMeta.getName());
    }
  }

  @Override
  public String getWorkflowName() {
    return workflowMeta == null ? null : workflowMeta.getName();
  }

  /**
   * A remote run configuration names the run configuration the workflow is executed with on the
   * server. That one can be a remote run configuration again, which hands the workflow to yet
   * another server. Such a chain has to end somewhere: when it leads back to a run configuration it
   * already passed, every server in the chain keeps handing the workflow to the next one and the
   * workflow is registered over and over again. See issue #4086.
   *
   * <p>Only the run configurations this client can see are followed. A chain that continues into a
   * run configuration that only exists on the server is left to that server to sort out.
   *
   * @param runConfiguration the remote run configuration to start from
   * @throws HopException when the chain leads back to a run configuration it already passed
   */
  protected void validateRunConfigurationChain(WorkflowRunConfiguration runConfiguration)
      throws HopException {
    List<String> chain = new ArrayList<>();
    chain.add(runConfiguration.getName());

    WorkflowRunConfiguration current = runConfiguration;
    while (current != null
        && current.getEngineRunConfiguration() instanceof IRemoteCapableRunConfiguration remote) {
      String linkedName = resolve(remote.getRunConfigurationName());
      if (StringUtils.isEmpty(linkedName)) {
        // Reported for the run configuration this engine was asked to run with.
        //
        return;
      }
      if (chain.contains(linkedName)) {
        chain.add(linkedName);
        throw new HopException(
            "The remote workflow run configuration leads back to itself: "
                + String.join(" -> ", chain)
                + ". The run configuration to run the workflow with on the server should not lead "
                + "back to a remote run configuration.");
      }
      chain.add(linkedName);
      current = metadataProvider.getSerializer(WorkflowRunConfiguration.class).load(linkedName);
    }
  }

  @Override
  public Result startExecution() {
    workflowFinishFired = false;
    try {
      executionStartDate = new Date();

      // Create a new log channel when we start the action
      // It's only now that we use it
      //
      logChannel = new LogChannel(workflowMeta, parentLoggingObject, gatheringMetrics);
      loggingObject = new LoggingObject(this);
      logLevel = logChannel.getLogLevel();

      // Reset the tracker rather than replace it: the GUI picks up this instance right after
      // execution starts and keeps reading from it while the workflow runs. Handing it a tracker
      // that is thrown away here would leave it looking at an object nothing ever updates.
      //
      if (workflowTracker == null) {
        workflowTracker = new WorkflowTracker(workflowMeta);
      } else {
        workflowTracker.clear();
        workflowTracker.setWorkflowName(workflowMeta.getName());
        workflowTracker.setWorkflowFilename(workflowMeta.getFilename());
      }

      if (previousResult == null) {
        result = new Result();
      } else {
        result = previousResult;
      }

      // As the local engine: plugins on the client see the run start and end. The Hop Server fires
      // these for the workflow it runs, in its own JVM. Before the run is submitted, so a plugin
      // that refuses it (the active project check) stops it before it runs on the server.
      // The server may report the run in lineage itself: whether it does is known once it started
      // the run, so the run's lineage start waits until then, keeping the time it started.
      if (reportsLineageOnHopServer()) {
        LineageRemoteRuns.submitting(this);
      }
      try {
        ExtensionPointHandler.callExtensionPoint(
            logChannel, this, HopExtensionPoint.WorkflowStart.id, this);

        submitToRemoteServer();
      } finally {
        LineageRemoteRuns.submitted(this);
      }
      fireExecutionStartedListeners();

      initialized = true;

      monitorRemoteWorkflowUntilFinished();
      executionEndDate = new Date();

      fireWorkflowFinish();
      fireExecutionFinishedListeners();
    } catch (Exception e) {
      logChannel.logError("Error starting workflow", e);
      result.setNrErrors(result.getNrErrors() + 1);
      if (executionEndDate == null || executionEndDate.before(executionStartDate)) {
        executionEndDate = new Date();
      }
      try {
        fireWorkflowFinish();
        fireExecutionFinishedListeners();
      } catch (Exception ex) {
        logChannel.logError("Error executing workflow finished listeners", ex);
        result.setNrErrors(result.getNrErrors() + 1);
      }
    }

    return result;
  }

  /** Whether this run fired WorkflowFinish: once per run, also when the run failed. */
  private boolean workflowFinishFired;

  /**
   * Fire WorkflowFinish, before the execution finished listeners, as the local engine does. Once
   * per run.
   */
  private void fireWorkflowFinish() throws HopException {
    if (!workflowFinishFired) {
      workflowFinishFired = true;
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.WorkflowFinish.id, this);
    }
  }

  public void monitorRemoteWorkflowUntilFinished() {
    try {
      // Start with a little bit of a wait
      //
      long serverPollDelay =
          Const.toLong(resolve(remoteWorkflowRunConfiguration.getServerPollDelay()), 1000L);
      Thread.sleep(serverPollDelay);

      long serverPollInterval =
          Const.toLong(resolve(remoteWorkflowRunConfiguration.getServerPollInterval()), 500L);
      int failedPolls = 0;
      while (!stopped && !finished) {
        try {
          getWorkflowStatus();
          failedPolls = 0;
        } catch (HopException e) {
          // One lost answer must not end the follow-up of a workflow that goes on running
          failedPolls++;
          if (failedPolls >= RemoteHopServer.MAX_FAILED_POLLS) {
            throw e;
          }
          logChannel.logBasic(
              "Could not read the status of workflow '"
                  + workflowMeta.getName()
                  + "' from hop server '"
                  + hopServer.getName()
                  + "' ("
                  + failedPolls
                  + " time(s) in a row), trying again: "
                  + Const.getRootCauseMessage(e));
        }
        Thread.sleep(serverPollInterval);
      }

    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      endWithoutStatus(e);
    } catch (Exception e) {
      endWithoutStatus(e);
    }
  }

  /** The run is over on this side, with an error, because its status can't be read any more. */
  private void endWithoutStatus(Exception e) {
    logChannel.logError(
        "Workflow '"
            + workflowMeta.getName()
            + "' ends with an error, because its status can't be read from hop server '"
            + hopServer.getName()
            + "' any more. It may still be running there.",
        e);
    if (result == null) {
      // The server only sends one when the workflow has ended
      result = new Result();
    }
    result.setNrErrors(1);
    result.setResult(false);
    statusDescription = Pipeline.STRING_FINISHED_WITH_ERRORS;
    activeActions.clear();
    active = false;
    running = false;
    finished = true;
  }

  public synchronized void getWorkflowStatus() throws HopException {
    if (containerId == null) {
      // Nothing to look for yet...
      return;
    }
    try {
      HopServerWorkflowStatus serverStatus =
          hopServer.requestWorkflowStatus(this, workflowMeta.getName(), containerId, lastLogLineNr);
      if (serverStatus.getWorkflowName() == null) {
        // Not a status but an error. Read as a status, it's that of a run that never ends
        throw new HopException("The server doesn't know this workflow, it may have been restarted");
      }
      workflowStatus = serverStatus;
      lastLogLineNr = workflowStatus.getLastLoggingLineNr();
      if (StringUtils.isNotEmpty(workflowStatus.getLoggingString())) {
        // TODO implement detailed logging and add option to log at all
        logChannel.logBasic(workflowStatus.getLoggingString());
      }
      finished = workflowStatus.isFinished();
      stopped = workflowStatus.isStopped();
      running = workflowStatus.isRunning();
      active = running; // TODO: differentiate
      statusDescription = workflowStatus.getStatusDescription();
      result = workflowStatus.getResult();

      this.actionResults.clear();
      this.activeActions.clear();

      for (ActionStatus actionStatus : workflowStatus.getActionStatusList()) {
        ActionMeta actionMeta = workflowMeta.findAction(actionStatus.getName());

        if (actionStatus.getStatus() == Status.FINISHED) {
          ActionResult actionResult = new ActionResult();
          actionResult.setActionName(actionStatus.getName());
          actionResult.setResult(actionStatus.getResult());
          this.actionResults.add(actionResult);
        } else if (actionStatus.getStatus() == Status.RUNNING) {
          this.activeActions.add(actionMeta);
        }
      }

      updateWorkflowTracker(workflowStatus.getWorkflowTracker());

    } catch (Exception e) {
      throw new HopException("Error getting workflow status", e);
    }
  }

  /**
   * Copies what the server reported into the tracker of this engine, keeping the tracker instance
   * itself. The GUI holds on to that instance to show the workflow metrics, so it has to be updated
   * in place rather than swapped out.
   *
   * @param serverTracker the tracker as reported by the server, null when the server does not send
   *     one
   */
  private void updateWorkflowTracker(WorkflowTracker serverTracker) {
    if (serverTracker == null) {
      return;
    }
    workflowTracker.setWorkflowName(serverTracker.getWorkflowName());
    workflowTracker.setWorkflowFilename(serverTracker.getWorkflowFilename());

    List<WorkflowTracker> children = serverTracker.getWorkflowTrackers();
    for (WorkflowTracker child : children) {
      child.setParentWorkflowTracker(workflowTracker);
    }
    workflowTracker.setWorkflowTrackers(children);
  }

  @Override
  public void stopExecution() {
    try {
      hopServer.requestStopWorkflow(this, workflowMeta.getName(), containerId);
      getWorkflowStatus();

      fireExecutionStoppedListeners();
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Stopping of workflow '"
              + workflowMeta.getName()
              + "' with ID "
              + containerId
              + " failed",
          e);
    }
  }

  /**
   * Whether this engine sends the run to a Hop Server, which may report the run's lineage itself
   * ({@link LineageRemoteRuns}): the run's lineage start then waits for the server's answer. An
   * engine that runs the workflow elsewhere returns false, so its start goes out right away.
   */
  protected boolean reportsLineageOnHopServer() {
    return true;
  }

  /**
   * Resolve the target server, send the workflow and start it. Extracted so the load-balancing
   * engine can retry this part without monitoring.
   */
  protected void submitToRemoteServer() throws HopException {
    IWorkflowEngineRunConfiguration engineRunConfiguration =
        workflowRunConfiguration.getEngineRunConfiguration();
    if (!(engineRunConfiguration instanceof IRemoteCapableRunConfiguration remoteCapable)) {
      throw new HopException("The remote workflow engine expects a remote workflow configuration");
    }
    remoteWorkflowRunConfiguration = remoteCapable;

    String hopServerName = resolveTargetHopServerName();
    if (StringUtils.isEmpty(hopServerName)) {
      throw new HopException("No remote Hop server was specified to run the workflow on");
    }
    String remoteRunConfigurationName = remoteWorkflowRunConfiguration.getRunConfigurationName();
    if (StringUtils.isEmpty(remoteRunConfigurationName)) {
      throw new HopException("No run configuration was specified to the remote workflow with");
    }
    if (metadataProvider == null) {
      throw new HopException(
          "The remote workflow engine didn't receive a metadata to load hop server '"
              + hopServerName
              + "'");
    }
    validateRunConfigurationChain(workflowRunConfiguration);

    logChannel.logBasic(
        "Executing this workflow using the Remote Workflow Engine with run configuration '"
            + workflowRunConfiguration.getName()
            + "'");

    HopServerMeta hopServerMeta =
        metadataProvider.getSerializer(HopServerMeta.class).load(hopServerName);
    if (hopServerMeta == null) {
      throw new HopException("Hop server '" + hopServerName + "' could not be found");
    }
    hopServer = new RemoteHopServer(hopServerMeta);

    WorkflowExecutionConfiguration workflowExecutionConfiguration =
        new WorkflowExecutionConfiguration();
    workflowExecutionConfiguration.setRunConfiguration(remoteRunConfigurationName);
    if (logLevel != null) {
      workflowExecutionConfiguration.setLogLevel(logLevel);
    }
    if (previousResult != null) {
      // This contains result rows, files, ...
      //
      workflowExecutionConfiguration.setPreviousResult(previousResult);
    }
    workflowExecutionConfiguration.setGatheringMetrics(gatheringMetrics);

    sendToHopServer(this, workflowMeta, workflowExecutionConfiguration, metadataProvider);
  }

  protected String resolveTargetHopServerName() {
    if (StringUtils.isNotEmpty(selectedHopServerName)) {
      return resolve(selectedHopServerName);
    }
    if (remoteWorkflowRunConfiguration == null) {
      return null;
    }
    return resolve(remoteWorkflowRunConfiguration.getHopServerName());
  }

  /**
   * Send to hop server.
   *
   * @param workflowMeta the workflow meta
   * @param executionConfiguration the execution configuration
   * @param metadataProvider the metadataProvider
   * @throws HopException the hop exception
   */
  public void sendToHopServer(
      IVariables variables,
      WorkflowMeta workflowMeta,
      WorkflowExecutionConfiguration executionConfiguration,
      IHopMetadataProvider metadataProvider)
      throws HopException {

    if (hopServer == null) {
      throw new HopException(BaseMessages.getString(PKG, "Workflow.Log.NoHopServerSpecified"));
    }
    if (Utils.isEmpty(workflowMeta.getName())) {
      throw new HopException(BaseMessages.getString(PKG, "Workflow.Log.UniqueWorkflowName"));
    }

    // Align logging levels between execution configuration and remote server
    hopServer.getLog().setLogLevel(executionConfiguration.getLogLevel());

    try {
      // Add current variables to the configuration
      //
      for (String var : getVariableNames()) {
        if (RemotePipelineEngine.isVariablePassedToRemoteServer(var)) {
          executionConfiguration.getVariablesMap().put(var, getVariable(var));
        }
      }

      // This run, for the lineage the server reports of it
      LineageRemoteRuns.pass(this, executionConfiguration.getVariablesMap());
      LineageRemoteRuns.Answer lineage = null;

      // Add parameters to the execution configuration
      //
      Map<String, String> parametersMap = executionConfiguration.getParametersMap();
      for (String param : listParameters()) {
        parametersMap.put(param, getVariable(param));
      }

      if (remoteWorkflowRunConfiguration.isExportingResources()) {
        // First export the workflow...
        //
        try (FileObject tempFile =
            HopVfs.createTempFile("workflowExport", ".zip", System.getProperty("java.io.tmpdir"))) {

          TopLevelResource topLevelResource =
              ResourceUtil.serializeResourceExportInterface(
                  tempFile.getName().toString(),
                  workflowMeta,
                  this,
                  metadataProvider,
                  executionConfiguration,
                  CONFIGURATION_IN_EXPORT_FILENAME,
                  remoteWorkflowRunConfiguration.getNamedResourcesSourceFolder(),
                  remoteWorkflowRunConfiguration.getNamedResourcesTargetFolder());

          // Send the zip file over to the hop server...
          String result =
              hopServer.sendExport(
                  this,
                  topLevelResource.getArchiveName(),
                  RegisterPackageServlet.TYPE_WORKFLOW,
                  topLevelResource.getBaseResourceName(),
                  admissionMaxConcurrent);
          WebResult webResult = WebResult.fromXmlString(result);
          if (!webResult.getResult().equalsIgnoreCase(WebResult.STRING_OK)) {
            throw new HopException(
                "There was an error passing the exported workflow to the remote server: "
                    + Const.CR
                    + webResult.getMessage());
          }
          containerId = webResult.getId();
          lineage = webResult.getLineageAnswer();
        }
      } else {
        String xml =
            new WorkflowConfiguration(workflowMeta, executionConfiguration, metadataProvider)
                .getXml(variables);

        String reply =
            hopServer.sendXml(
                this,
                xml,
                RegisterWorkflowServlet.CONTEXT_PATH
                    + "/?xml=Y"
                    + HopServerAdmission.querySuffix(admissionMaxConcurrent));
        WebResult webResult = WebResult.fromXmlString(reply);
        if (!webResult.getResult().equalsIgnoreCase(WebResult.STRING_OK)) {
          throw new HopException(
              "There was an error posting the workflow on the remote server: "
                  + Const.CR
                  + webResult.getMessage());
        }
        containerId = webResult.getId();
        lineage = webResult.getLineageAnswer();
      }

      // Start the workflow
      //
      WebResult webResult =
          hopServer.requestStartWorkflow(this, workflowMeta.getName(), containerId);
      if (!webResult.getResult().equalsIgnoreCase(WebResult.STRING_OK)) {
        throw new HopException(
            "There was an error starting the workflow on the remote server: "
                + Const.CR
                + webResult.getMessage().replace('\t', '\n'));
      }
      // Only now the server runs it: it reports the run in lineage from here on
      LineageRemoteRuns.answered(this, lineage);
    } catch (HopException ke) {
      throw ke;
    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  /**
   * @deprecated
   * @param finishedListener
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void addWorkflowFinishedListener(
      IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>> finishedListener) {
    synchronized (executionFinishedListeners) {
      executionFinishedListeners.add(finishedListener);
    }
  }

  /**
   * @deprecated
   * @throws HopException
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void fireWorkflowFinishListeners() throws HopException {
    synchronized (executionFinishedListeners) {
      for (IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>> listener :
          executionFinishedListeners) {
        listener.finished(this);
      }
    }
  }

  /**
   * @deprecated
   * @param finishedListener
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void addWorkflowStartedListener(
      IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>> finishedListener) {
    synchronized (executionStartedListeners) {
      executionStartedListeners.add(finishedListener);
    }
  }

  /**
   * @deprecated
   * @throws HopException
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void fireWorkflowStartedListeners() throws HopException {
    synchronized (executionStartedListeners) {
      for (IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>> listener :
          executionStartedListeners) {
        listener.started(this);
      }
    }
  }

  @Override
  public void addExecutionStartedListener(
      IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionStartedListeners) {
      executionStartedListeners.add(listener);
    }
  }

  @Override
  public void removeExecutionStartedListener(
      IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionStartedListeners) {
      executionStartedListeners.remove(listener);
    }
  }

  @Override
  public void fireExecutionStartedListeners() throws HopException {
    synchronized (executionStartedListeners) {
      for (IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>> listener :
          executionStartedListeners) {
        listener.started(this);
      }
    }
  }

  @Override
  public void addExecutionFinishedListener(
      IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionFinishedListeners) {
      executionFinishedListeners.add(listener);
    }
  }

  @Override
  public void removeExecutionFinishedListener(
      IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionFinishedListeners) {
      executionFinishedListeners.remove(listener);
    }
  }

  @Override
  public void fireExecutionFinishedListeners() throws HopException {
    synchronized (executionFinishedListeners) {
      for (IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>> listener :
          executionFinishedListeners) {
        listener.finished(this);
      }
    }
  }

  @Override
  public void addExecutionStoppedListener(
      IExecutionStoppedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionStoppedListeners) {
      executionStoppedListeners.add(listener);
    }
  }

  @Override
  public void removeExecutionStoppedListener(
      IExecutionStoppedListener<IWorkflowEngine<WorkflowMeta>> listener) {
    synchronized (executionStoppedListeners) {
      executionStoppedListeners.remove(listener);
    }
  }

  @Override
  public void fireExecutionStoppedListeners() {
    synchronized (executionStoppedListeners) {
      for (IExecutionStoppedListener<IWorkflowEngine<WorkflowMeta>> listener :
          executionStoppedListeners) {
        listener.stopped(this);
      }
    }
  }

  @Override
  public void addActionListener(IActionListener actionListener) {
    actionListeners.add(actionListener);
  }

  public void removeActionListener(IActionListener actionListener) {
    actionListeners.remove(actionListener);
  }

  /**
   * Gets the registration date. For workflow, this always returns null
   *
   * @return null
   */
  @Override
  public Date getRegistrationDate() {
    return null;
  }

  /**
   * Gets the log channel id.
   *
   * @return the logChannelId
   */
  @Override
  public String getLogChannelId() {
    return logChannel.getLogChannelId();
  }

  /**
   * Gets LoggingObjectType.JOB, which is always the value for Workflow.
   *
   * @return LoggingObjectType LoggingObjectType.JOB
   */
  @Override
  public LoggingObjectType getObjectType() {
    return LoggingObjectType.WORKFLOW;
  }

  /**
   * Gets parent logging object.
   *
   * @return parentLoggingObject
   */
  @Override
  public ILoggingObject getParent() {
    return parentLoggingObject;
  }

  /**
   * Gets the workflow name.
   *
   * @return workflowName
   */
  @Override
  public String getObjectName() {
    return getWorkflowName();
  }

  /**
   * Always returns null for Workflow.
   *
   * @return null
   */
  @Override
  public String getObjectCopy() {
    return null;
  }

  /**
   * Gets the file name.
   *
   * @return the filename
   */
  @Override
  public String getFilename() {
    if (workflowMeta == null) {
      return null;
    }
    return workflowMeta.getFilename();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#addParameterDefinition(java.lang.String, java.lang.String,
   * java.lang.String)
   */
  @Override
  public void addParameterDefinition(String key, String defValue, String description)
      throws DuplicateParamException {
    namedParams.addParameterDefinition(key, defValue, description);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#getParameterDescription(java.lang.String)
   */
  @Override
  public String getParameterDescription(String key) throws UnknownParamException {
    return namedParams.getParameterDescription(key);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#getParameterDefault(java.lang.String)
   */
  @Override
  public String getParameterDefault(String key) throws UnknownParamException {
    return namedParams.getParameterDefault(key);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#getParameterValue(java.lang.String)
   */
  @Override
  public String getParameterValue(String key) throws UnknownParamException {
    return namedParams.getParameterValue(key);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#listParameters()
   */
  @Override
  public String[] listParameters() {
    return namedParams.listParameters();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#setParameterValue(java.lang.String, java.lang.String)
   */
  @Override
  public void setParameterValue(String key, String value) throws UnknownParamException {
    namedParams.setParameterValue(key, value);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#eraseParameters()
   */
  @Override
  public void removeAllParameters() {
    namedParams.removeAllParameters();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#clearParameters()
   */
  @Override
  public void clearParameterValues() {
    namedParams.clearParameterValues();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.parameters.INamedParameters#activateParameters()
   */
  @Override
  public void activateParameters(IVariables variables) {
    namedParams.activateParameters(variables);
  }

  @Override
  public void copyParametersFromDefinitions(INamedParameterDefinitions definitions) {
    namedParams.copyParametersFromDefinitions(definitions);
  }

  /**
   * Gets workflowMeta
   *
   * @return value of workflowMeta
   */
  @Override
  public WorkflowMeta getWorkflowMeta() {
    return workflowMeta;
  }

  /**
   * @param workflowMeta The workflowMeta to set
   */
  @Override
  public void setWorkflowMeta(WorkflowMeta workflowMeta) {
    this.workflowMeta = workflowMeta;
  }

  /**
   * Gets pluginId
   *
   * @return value of pluginId
   */
  public String getPluginId() {
    return pluginId;
  }

  /**
   * @param pluginId The pluginId to set
   */
  public void setPluginId(String pluginId) {
    this.pluginId = pluginId;
  }

  /**
   * Gets workflowRunConfiguration
   *
   * @return value of workflowRunConfiguration
   */
  public WorkflowRunConfiguration getWorkflowRunConfiguration() {
    return workflowRunConfiguration;
  }

  /**
   * @param workflowRunConfiguration The workflowRunConfiguration to set
   */
  @Override
  public void setWorkflowRunConfiguration(WorkflowRunConfiguration workflowRunConfiguration) {
    this.workflowRunConfiguration = workflowRunConfiguration;
  }

  /**
   * Gets previousResult
   *
   * @return value of previousResult
   */
  public Result getPreviousResult() {
    return previousResult;
  }

  /**
   * @param previousResult The previousResult to set
   */
  public void setPreviousResult(Result previousResult) {
    this.previousResult = previousResult;
  }

  /**
   * Gets result
   *
   * @return value of result
   */
  @Override
  public Result getResult() {
    return result;
  }

  /**
   * @param result The result to set
   */
  @Override
  public void setResult(Result result) {
    this.result = result;
  }

  /**
   * Gets metadataProvider
   *
   * @return value of metadataProvider
   */
  @Override
  public IHopMetadataProvider getMetadataProvider() {
    return metadataProvider;
  }

  /**
   * @param metadataProvider The metadataProvider to set
   */
  @Override
  public void setMetadataProvider(IHopMetadataProvider metadataProvider) {
    this.metadataProvider = metadataProvider;
  }

  /**
   * Gets logChannel
   *
   * @return value of logChannel
   */
  @Override
  public ILogChannel getLogChannel() {
    return logChannel;
  }

  /**
   * @param logChannel The logChannel to set
   */
  public void setLogChannel(ILogChannel logChannel) {
    this.logChannel = logChannel;
  }

  /**
   * Gets loggingObject
   *
   * @return value of loggingObject
   */
  public LoggingObject getLoggingObject() {
    return loggingObject;
  }

  /**
   * @param loggingObject The loggingObject to set
   */
  public void setLoggingObject(LoggingObject loggingObject) {
    this.loggingObject = loggingObject;
  }

  /**
   * Gets logLevel
   *
   * @return value of logLevel
   */
  @Override
  public LogLevel getLogLevel() {
    return logLevel;
  }

  /**
   * @param logLevel The logLevel to set
   */
  @Override
  public void setLogLevel(LogLevel logLevel) {
    this.logLevel = logLevel;
  }

  /**
   * Gets serverObjectId
   *
   * @return value of serverObjectId
   */
  @Override
  public String getContainerId() {
    return containerId;
  }

  /**
   * @param containerId The serverObjectId to set
   */
  @Override
  public void setContainerId(String containerId) {
    this.containerId = containerId;
  }

  /**
   * Gets lastLogLineNr
   *
   * @return value of lastLogLineNr
   */
  public int getLastLogLineNr() {
    return lastLogLineNr;
  }

  /**
   * @param lastLogLineNr The lastLogLineNr to set
   */
  public void setLastLogLineNr(int lastLogLineNr) {
    this.lastLogLineNr = lastLogLineNr;
  }

  /**
   * Gets stopped
   *
   * @return value of stopped
   */
  @Override
  public boolean isStopped() {
    return stopped;
  }

  /**
   * @param stopped The stopped to set
   */
  @Override
  public void setStopped(boolean stopped) {
    this.stopped = stopped;
  }

  /**
   * @param workflowStatus The workflowStatus to set
   */
  public void setWorkflowStatus(HopServerWorkflowStatus workflowStatus) {
    this.workflowStatus = workflowStatus;
  }

  /**
   * Gets interactive
   *
   * @return value of interactive
   */
  @Override
  public boolean isInteractive() {
    return interactive;
  }

  /**
   * @param interactive The interactive to set
   */
  @Override
  public void setInteractive(boolean interactive) {
    this.interactive = interactive;
  }

  /**
   * Gets finished
   *
   * @return value of finished
   */
  @Override
  public boolean isFinished() {
    return finished;
  }

  /**
   * @param finished The finished to set
   */
  @Override
  public void setFinished(boolean finished) {
    this.finished = finished;
  }

  /**
   * Gets initialized
   *
   * @return value of initialized
   */
  @Override
  public boolean isInitialized() {
    return initialized;
  }

  /**
   * @param initialized The initialized to set
   */
  public void setInitialized(boolean initialized) {
    this.initialized = initialized;
  }

  /**
   * Gets running
   *
   * @return value of running
   */
  public boolean isRunning() {
    return running;
  }

  /**
   * @param running The running to set
   */
  public void setRunning(boolean running) {
    this.running = running;
  }

  /**
   * Gets statusDescription
   *
   * @return value of statusDescription
   */
  @Override
  public String getStatusDescription() {
    return statusDescription;
  }

  /**
   * @param statusDescription The statusDescription to set
   */
  public void setStatusDescription(String statusDescription) {
    this.statusDescription = statusDescription;
  }

  /**
   * Gets active
   *
   * @return value of active
   */
  @Override
  public boolean isActive() {
    return active;
  }

  /**
   * @param active The active to set
   */
  public void setActive(boolean active) {
    this.active = active;
  }

  /**
   * Gets executionStartDate
   *
   * @return value of executionStartDate
   */
  @Override
  public Date getExecutionStartDate() {
    return executionStartDate;
  }

  /**
   * @param executionStartDate The executionStartDate to set
   */
  public void setExecutionStartDate(Date executionStartDate) {
    this.executionStartDate = executionStartDate;
  }

  /**
   * Gets executionEndDate
   *
   * @return value of executionEndDate
   */
  @Override
  public Date getExecutionEndDate() {
    return executionEndDate;
  }

  /**
   * @param executionEndDate The executionEndDate to set
   */
  public void setExecutionEndDate(Date executionEndDate) {
    this.executionEndDate = executionEndDate;
  }

  /**
   * @deprecated Gets workflowFinishedListeners
   * @return value of workflowFinishedListeners
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public List<IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>>>
      getWorkflowFinishedListeners() {
    return executionFinishedListeners;
  }

  /**
   * @deprecated
   * @param workflowFinishedListeners The workflowFinishedListeners to set
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public void setWorkflowFinishedListeners(
      List<IExecutionFinishedListener<IWorkflowEngine<WorkflowMeta>>> workflowFinishedListeners) {
    this.executionFinishedListeners = workflowFinishedListeners;
  }

  /**
   * @deprecated Gets workflowStartedListeners
   * @return value of workflowStartedListeners
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public List<IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>>>
      getWorkflowStartedListeners() {
    return executionStartedListeners;
  }

  /**
   * @deprecated
   * @param workflowStartedListeners The workflowStartedListeners to set
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public void setWorkflowStartedListeners(
      List<IExecutionStartedListener<IWorkflowEngine<WorkflowMeta>>> workflowStartedListeners) {
    this.executionStartedListeners = workflowStartedListeners;
  }

  /**
   * Gets actionListeners
   *
   * @return value of actionListeners
   */
  @Override
  public List<IActionListener> getActionListeners() {
    return actionListeners;
  }

  /**
   * @param actionListeners The actionListeners to set
   */
  public void setActionListeners(List<IActionListener> actionListeners) {
    this.actionListeners = actionListeners;
  }

  /**
   * Gets delegationListeners
   *
   * @return value of delegationListeners
   */
  public List<IDelegationListener> getDelegationListeners() {
    return delegationListeners;
  }

  /**
   * @param delegationListeners The delegationListeners to set
   */
  public void setDelegationListeners(List<IDelegationListener> delegationListeners) {
    this.delegationListeners = delegationListeners;
  }

  /**
   * Gets activeActionPipeline
   *
   * @return value of activeActionPipeline
   */
  @Override
  public Set<ActionMeta> getActiveActions() {
    return activeActions;
  }

  /**
   * @param activeActions The activeActions to set
   */
  public void setActiveActions(Set<ActionMeta> activeActions) {
    this.activeActions = activeActions;
  }

  /**
   * Gets namedParams
   *
   * @return value of namedParams
   */
  public INamedParameters getNamedParams() {
    return namedParams;
  }

  /**
   * @param namedParams The namedParams to set
   */
  public void setNamedParams(INamedParameters namedParams) {
    this.namedParams = namedParams;
  }

  /**
   * Gets extensionDataMap
   *
   * @return value of extensionDataMap
   */
  @Override
  public Map<String, Object> getExtensionDataMap() {
    return extensionDataMap;
  }

  /**
   * @param extensionDataMap The extensionDataMap to set
   */
  public void setExtensionDataMap(Map<String, Object> extensionDataMap) {
    this.extensionDataMap = extensionDataMap;
  }

  /**
   * Gets sourceRows
   *
   * @return value of sourceRows
   */
  public List<RowMetaAndData> getSourceRows() {
    return sourceRows;
  }

  /**
   * @param sourceRows The sourceRows to set
   */
  @Override
  public void setSourceRows(List<RowMetaAndData> sourceRows) {
    this.sourceRows = sourceRows;
  }

  /**
   * Gets start action meta
   *
   * @return value of start action meta
   */
  public ActionMeta getStartActionMeta() {
    return startActionMeta;
  }

  /**
   * @param actionMeta The start action to set
   */
  @Override
  public void setStartActionMeta(ActionMeta actionMeta) {
    this.startActionMeta = actionMeta;
  }

  /**
   * Gets workflowTracker
   *
   * @return value of workflowTracker
   */
  @Override
  public WorkflowTracker getWorkflowTracker() {
    return workflowTracker;
  }

  /**
   * @param workflowTracker The workflowTracker to set
   */
  public void setWorkflowTracker(WorkflowTracker workflowTracker) {
    this.workflowTracker = workflowTracker;
  }

  /**
   * Gets parentWorkflow
   *
   * @return value of parentWorkflow
   */
  @Override
  public IWorkflowEngine<WorkflowMeta> getParentWorkflow() {
    return parentWorkflow;
  }

  /**
   * @param parentWorkflow The parentWorkflow to set
   */
  @Override
  public void setParentWorkflow(IWorkflowEngine<WorkflowMeta> parentWorkflow) {
    this.parentWorkflow = parentWorkflow;
  }

  /**
   * Gets parentPipeline
   *
   * @return value of parentPipeline
   */
  @Override
  public IPipelineEngine<PipelineMeta> getParentPipeline() {
    return parentPipeline;
  }

  /**
   * @param parentPipeline The parentPipeline to set
   */
  @Override
  public void setParentPipeline(IPipelineEngine parentPipeline) {
    this.parentPipeline = parentPipeline;
  }

  /**
   * Gets parentLoggingObject
   *
   * @return value of parentLoggingObject
   */
  public ILoggingObject getParentLoggingObject() {
    return parentLoggingObject;
  }

  /**
   * @param parentLoggingObject The parentLoggingObject to set
   */
  public void setParentLoggingObject(ILoggingObject parentLoggingObject) {
    this.parentLoggingObject = parentLoggingObject;
  }

  /**
   * Gets actionResults
   *
   * @return value of actionResults
   */
  @Override
  public LinkedList<ActionResult> getActionResults() {
    return actionResults;
  }

  /**
   * Gets forcingSeparateLogging
   *
   * @return value of forcingSeparateLogging
   */
  @Override
  public boolean isForcingSeparateLogging() {
    return forcingSeparateLogging;
  }

  /**
   * @param forcingSeparateLogging The forcingSeparateLogging to set
   */
  @Override
  public void setForcingSeparateLogging(boolean forcingSeparateLogging) {
    this.forcingSeparateLogging = forcingSeparateLogging;
  }

  /**
   * Gets gatheringMetrics
   *
   * @return value of gatheringMetrics
   */
  @Override
  public boolean isGatheringMetrics() {
    return gatheringMetrics;
  }

  /**
   * @param gatheringMetrics The gatheringMetrics to set
   */
  @Override
  public void setGatheringMetrics(boolean gatheringMetrics) {
    this.gatheringMetrics = gatheringMetrics;
  }
}
