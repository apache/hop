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

package org.apache.hop.run;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.IExecutionConfiguration;
import org.apache.hop.core.Const;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.FileLoggingEventListener;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.parameters.INamedParameterDefinitions;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.parameters.UnknownParamException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.RejectedRows;
import org.apache.hop.execution.failure.ExecutionFailures;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.pipeline.PipelineExecutionConfiguration;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.EngineCompatibilityChecker;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.workflow.WorkflowExecutionConfiguration;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEngineFactory;
import org.apache.hop.workflow.engine.WorkflowEnginePluginType;
import picocli.CommandLine;
import picocli.CommandLine.ExecutionException;
import picocli.CommandLine.ParameterException;

@Getter
@Setter
public abstract class HopRunBase implements Runnable, IHasHopMetadataProvider {
  @CommandLine.Option(
      names = {"-f", "--file"},
      description = "The filename of the workflow or pipeline to run")
  protected String filename;

  @CommandLine.Option(
      names = {"-l", "--level"},
      description =
          "The debug level, one of NOTHING, ERROR, MINIMAL, BASIC, DETAILED, DEBUG, ROWLEVEL")
  protected String level;

  @CommandLine.Option(
      names = {"-h", "--help"},
      usageHelp = true,
      description = "Displays this help message and quits.")
  protected boolean helpRequested;

  @CommandLine.Option(
      names = {"-v", "--version"},
      versionHelp = true,
      description = "Print version information and exit")
  protected boolean versionRequested;

  @CommandLine.Option(
      names = {"-lf", "--logfile"},
      description =
          "The complete filename where hop-run will write the Hop console log. "
              + "An existing file is replaced unless --logfile-append is set")
  protected String logFile;

  @CommandLine.Option(
      names = {"-lfa", "--logfile-append"},
      description =
          "Append to the file given by --logfile instead of replacing it. "
              + "Without this option an existing log file is overwritten. "
              + "Ignored when --logfile is not set")
  protected boolean appendLogFile = false;

  @CommandLine.Option(
      names = {"-p", "--parameters"},
      description =
          "A list of PARAMETER=VALUE pairs (default separator: comma). "
              + "For values containing the separator, wrap in double quotes, e.g. -p 'key1=\"value1,value2\"'")
  protected String[] parameters = null;

  @CommandLine.Option(
      names = {"-ps", "--parameters-separator"},
      description =
          "A character to be used as separator for our list of PARAMETER=VALUE pairs (default is ,)")
  protected String parametersSeparator = null;

  @CommandLine.Option(
      names = {"-s", "--system-properties"},
      description = "A comma separated list of KEY=VALUE pairs",
      split = ",")
  protected String[] systemProperties = null;

  @CommandLine.Option(
      names = {"-r", "--runconfig"},
      description = "The name of the Run Configuration to use")
  protected String runConfigurationName = null;

  @CommandLine.Option(
      names = {"-a", "--startaction"},
      description = "The name of the action where to start a workflow")
  protected String startActionName = null;

  @CommandLine.Option(
      names = {"-m", "--metadata-export"},
      description = "A file containing exported metadata in JSON format")
  protected String metadataExportFile;

  @CommandLine.Option(
      names = {"-o", "--printoptions"},
      description = "Print the used options")
  protected boolean printingOptions = false;

  @CommandLine.Option(
      names = {"-au", "--allow-unsupported"},
      description =
          "Allow running pipelines or workflows that contain transforms or actions marked UNSUPPORTED on the selected engine. "
              + "By default such runs are rejected at startup with the list of incompatible elements; "
              + "this flag is the CLI equivalent of the GUI \"Run anyway\" override.")
  protected boolean allowUnsupported = false;

  @CommandLine.Option(
      names = {"-swt", "--shutdown-timeout"},
      description =
          "The maximum number of seconds to wait for the pipeline or workflow to stop when hop-run "
              + "receives a termination signal (SIGTERM, SIGINT, SIGHUP), for example from docker "
              + "stop or Kubernetes. Hop Run stops the run like the Stop button in Hop GUI does. "
              + "Can also be set with the HOP_RUN_SHUTDOWN_TIMEOUT environment variable.",
      defaultValue = "${env:HOP_RUN_SHUTDOWN_TIMEOUT:-5}")
  protected long shutdownTimeout = 5;

  @CommandLine.Option(
      names = {"-rj", "--result-json"},
      description =
          "The file where hop-run writes the outcome of the run as JSON when it ends: whether it"
              + " succeeded, its counters and, when it failed, why. Experimental.")
  protected String resultJsonFile;

  /** The pipeline that ran, for the result file. */
  protected IPipelineEngine<PipelineMeta> pipelineEngine;

  /** The workflow that ran, for the result file. */
  protected IWorkflowEngine<WorkflowMeta> workflowEngine;

  protected IVariables variables;
  protected String realRunConfigurationName;
  protected String realFilename;
  protected CommandLine cmd;
  protected ILogChannel log;
  protected MultiMetadataProvider metadataProvider;
  protected boolean finishedWithoutError;
  protected Exception runError;
  protected HopRunShutdownHook shutdownHook;

  protected HopRunBase() {
    variables = new Variables();
  }

  @Override
  public void run() {
    try (var owner = HopLifecycle.openOwner(HopLifecycle.OWNER_HOP_RUN)) {
      run(owner);
    }
  }

  protected final void run(final HopLifecycle.Owner owner) {
    validateOptions();
    FileLoggingEventListener fileLoggingEventListener = null;
    Thread shutdownHookThread = null;

    try {
      log = new LogChannel("HopRun", null, false, true);
      HopLifecycle.bindOwner(log, owner);
      log.setLogLevel(determineLogLevel());
      log.logDetailed("Start of Hop Run");

      // Stop the pipeline or workflow like Hop GUI does when the process gets a termination
      // signal, for example when a container platform moves the pod to another node. Then
      // deliver the lineage of the run: the JVM exits as soon as the hook returns.
      //
      shutdownHook =
          new HopRunShutdownHook(
              log,
              Duration.ofSeconds(Math.max(0L, shutdownTimeout)),
              () -> LineageHub.getInstance().shutdown());
      shutdownHookThread = new Thread(shutdownHook, "hop-run-stop-on-shutdown");
      // The exit hook of the lineage hub waits for this run, so that its end is delivered as
      // well.
      LineageHub.getInstance().holdShutdownOnExit(shutdownHook.getRunOver());
      Runtime.getRuntime().addShutdownHook(shutdownHookThread);

      // Allow plugins to modify the elements loaded so far, before a pipeline or workflow is even
      // loaded
      //
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.HopRunStart.id, this);

      // Handle the options of the configuration plugins
      //
      Map<String, Object> mixins = cmd.getMixins();
      for (String key : mixins.keySet()) {
        Object mixin = mixins.get(key);
        if (mixin instanceof IConfigOptions configOptions) {
          configOptions.handleOption(log, this, variables);
        }
      }

      // Root-level options such as --project-locations enable the project before this subcommand
      // runs. Use that metadata provider when it was rebuilt against the project folder.
      //
      MultiMetadataProvider instanceProvider = HopMetadataInstance.getMetadataProvider();
      if (instanceProvider != null
          && StringUtils.isNotEmpty(variables.getVariable(Const.HOP_METADATA_FOLDER))) {
        metadataProvider = instanceProvider;
      }

      // Optionally we can configure metadata to come from a JSON export file.
      //
      String metadataExportFile = variables.resolve(getMetadataExportFile());
      if (StringUtils.isNotEmpty(metadataExportFile)) {
        // Load the JSON from the specified file:
        //
        try (InputStream inputStream = HopVfs.getInputStream(metadataExportFile)) {
          String json = IOUtils.toString(inputStream, StandardCharsets.UTF_8);
          SerializableMetadataProvider exportedProvider = new SerializableMetadataProvider(json);
          metadataProvider.getProviders().add(exportedProvider);

          log.logBasic("Metadata provider is now: " + metadataProvider.getDescription());
        }
      }

      if (!Utils.isEmpty(logFile)) {
        fileLoggingEventListener = createFileLoggingEventListener();
        HopLogStore.getAppender().addLoggingEventListener(fileLoggingEventListener);
      }

      if (isPipeline()) {
        runPipeline(cmd, log);
      }
      if (isWorkflow()) {
        runWorkflow(cmd, log);
      }

      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.HopRunEnd.id, this);
    } catch (Exception e) {
      runError = e;
      throw new ExecutionException(
          cmd, "There was an error during execution of file '" + filename + "'", e);
    } finally {
      try {
        try {
          writeResultJson();
          if (fileLoggingEventListener != null) {
            HopLogStore.getAppender().removeLoggingEventListener(fileLoggingEventListener);
          }
        } finally {
          // Flush this invocation before releasing the shutdown hook's completion barrier.
          owner.close();
        }
      } finally {
        if (shutdownHook != null) {
          shutdownHook.runFinished();
          LineageHub.getInstance().releaseShutdownOnExit(shutdownHook.getRunOver());
        }
      }
      if (shutdownHookThread != null) {
        try {
          Runtime.getRuntime().removeShutdownHook(shutdownHookThread);
        } catch (IllegalStateException e) {
          // The JVM is already shutting down: the hook is running and waits for this run.
        }
      }
    }
  }

  /**
   * Write the outcome of the run to the file of {@code --result-json}, if one was given. Never
   * throws: a supervisor that finds no file knows nothing, and the exit code still tells.
   */
  protected void writeResultJson() {
    if (StringUtils.isEmpty(resultJsonFile)) {
      return;
    }
    String realResultFile = variables.resolve(resultJsonFile);
    try (OutputStream outputStream = HopVfs.getOutputStream(realResultFile, false)) {
      HopJson.newMapper().writerWithDefaultPrettyPrinter().writeValue(outputStream, buildResult());
    } catch (Exception e) {
      if (log != null) {
        log.logError("Unable to write the result of the run to " + realResultFile, e);
      }
    }
  }

  /** The outcome of the run, as {@code --result-json} writes it. */
  protected HopRunResult buildResult() {
    HopRunResult runResult = new HopRunResult();
    runResult.setFilename(realFilename != null ? realFilename : filename);
    runResult.setRunConfiguration(realRunConfigurationName);
    runResult.setSuccess(finishedWithoutError && runError == null);
    if (pipelineEngine != null) {
      runResult.setType(HopRunResult.TYPE_PIPELINE);
      runResult.setName(pipelineEngine.getPipelineMeta().getName());
      runResult.setExecutionId(pipelineEngine.getLogChannelId());
      runResult.setStartDate(pipelineEngine.getExecutionStartDate());
      runResult.setEndDate(pipelineEngine.getExecutionEndDate());
      runResult.setCountersFrom(pipelineEngine.getResult());
      runResult.setRejectedRows(RejectedRows.of(pipelineEngine));
      runResult.setDegraded(runResult.isSuccess() && !runResult.getRejectedRows().isEmpty());
      runResult.setFailure(pipelineEngine.getRunFailure());
      runResult.setFailures(pipelineEngine.getFailures());
    } else if (workflowEngine != null) {
      runResult.setType(HopRunResult.TYPE_WORKFLOW);
      runResult.setName(workflowEngine.getWorkflowMeta().getName());
      runResult.setExecutionId(workflowEngine.getLogChannelId());
      runResult.setStartDate(workflowEngine.getExecutionStartDate());
      runResult.setEndDate(workflowEngine.getExecutionEndDate());
      runResult.setCountersFrom(workflowEngine.getResult());
      runResult.setFailure(workflowEngine.getRunFailure());
      runResult.setFailures(workflowEngine.getFailures());
    } else if (isPipeline()) {
      runResult.setType(HopRunResult.TYPE_PIPELINE);
    } else if (isWorkflow()) {
      runResult.setType(HopRunResult.TYPE_WORKFLOW);
    }
    if (runError != null && runResult.getFailure() == null) {
      runResult.setError(ExecutionFailures.causeOf(runError, variables));
    }
    return runResult;
  }

  protected void buildVariableSpace() {
    // Also grabs the system properties from hop.config.
    //
    variables = Variables.getADefaultVariableSpace();
  }

  protected void runPipeline(CommandLine cmd, ILogChannel log) {

    try {
      calculateRealFilename();

      // Run the pipeline with the given filename
      //
      PipelineMeta pipelineMeta = new PipelineMeta(realFilename, metadataProvider, variables);

      // Configure the basic execution settings
      //
      PipelineExecutionConfiguration configuration = new PipelineExecutionConfiguration();

      // Overwrite if the user decided this
      //
      parseOptions(cmd, configuration, pipelineMeta);

      // Do we have a default run configuration?
      // That way the user doesn't have to specify the run configuration name
      //
      if (StringUtils.isEmpty(configuration.getRunConfiguration())) {
        PipelineRunConfiguration defaultRunConfiguration =
            PipelineRunConfiguration.findDefault(metadataProvider);
        if (defaultRunConfiguration != null) {
          configuration.setRunConfiguration(defaultRunConfiguration.getName());
        }
      }

      // Before running, do we print the options?
      //
      if (printingOptions) {
        printOptions(configuration);
      }

      // Now run the pipeline using the run configuration
      //
      runPipeline(cmd, log, configuration, pipelineMeta);
    } catch (Exception e) {
      throw new ExecutionException(
          cmd, "There was an error during execution of pipeline '" + filename + "'", e);
    }
  }

  /** This way we can actually use environment variables to parse the real filename */
  protected void calculateRealFilename() throws HopException {
    realFilename = variables.resolve(filename);

    ExtensionPointHandler.callExtensionPoint(
        log, variables, HopExtensionPoint.HopRunCalculateFilename.id, this);
  }

  protected void runPipeline(
      CommandLine cmd,
      ILogChannel log,
      PipelineExecutionConfiguration configuration,
      PipelineMeta pipelineMeta) {
    try {
      String pipelineRunConfigurationName = variables.resolve(configuration.getRunConfiguration());
      IPipelineEngine<PipelineMeta> pipeline =
          PipelineEngineFactory.createPipelineEngine(
              variables, pipelineRunConfigurationName, metadataProvider, pipelineMeta);
      pipelineEngine = pipeline;
      final var pipelineLog = new LoggingObject(log);
      pipelineLog.setLogChannelId(log.getLogChannelId());
      pipeline.setParent(pipelineLog);
      pipeline.getPipelineMeta().setInternalHopVariables(pipeline);
      // Do not call initializeFrom(null) here: the factory already initialized the engine from
      // hop-run's variables (project + environment). Re-initializing from null would drop those
      // values (e.g. HOSTNAME, TEST_0012) and only re-apply hop-config defaults — breaking the
      // single-JVM IT suite runner and any hop-run of a pipeline with -e.

      List<EngineCompatibilityChecker.Violation> pipelineViolations =
          EngineCompatibilityChecker.checkPipeline(pipelineMeta, pipeline);
      gateOnViolations(
          log,
          pipelineViolations,
          "pipeline",
          pipelineMeta.getName() != null ? pipelineMeta.getName() : realFilename,
          pipeline.getPluginId());

      // Propagate the CLI --allow-unsupported flag into the variables map so the engine-side deep
      // gate (Pipeline.prepareExecution + Workflow.executeFromStart) honors it for nested children
      // (ActionPipeline, PipelineExecutor, WorkflowExecutor, Repeat, ActionWorkflow), which all
      // thread parent IVariables.
      if (allowUnsupported) {
        configuration.getVariablesMap().put(Const.HOP_ALLOW_UNSUPPORTED, "Y");
      }

      pipeline.setVariables(configuration.getVariablesMap());

      // configure the variables and parameters
      //
      pipeline.copyParametersFromDefinitions(pipelineMeta);
      configureParametersAndVariables(cmd, configuration, pipeline, pipeline);

      pipeline.setLogLevel(configuration.getLogLevel());
      pipeline.setMetadataProvider(metadataProvider);

      pipeline.activateParameters(pipeline);

      log.logMinimal("Starting pipeline: " + pipelineMeta.getFilename());

      // Run it!
      //
      pipeline.prepareExecution();
      pipeline.startThreads();
      if (shutdownHook != null) {
        shutdownHook.track(pipeline);
      }
      pipeline.waitUntilFinished();
      setFinishedWithoutError(pipeline.getResult().getNrErrors() == 0L);
    } catch (Exception e) {
      throw new ExecutionException(cmd, "Error running pipeline locally", e);
    }
  }

  protected void runWorkflow(CommandLine cmd, ILogChannel log) {
    try {
      calculateRealFilename();

      // Run the workflow with the given filename
      //
      WorkflowMeta workflowMeta = new WorkflowMeta(variables, realFilename, metadataProvider);

      // Configure the basic execution settings
      //
      WorkflowExecutionConfiguration configuration = new WorkflowExecutionConfiguration();

      // Overwrite the run configuration with optional command line options
      //
      parseOptions(cmd, configuration, workflowMeta);

      // Do we have a default run configuration?
      // That way the user doesn't have to specify the run configuration name
      //
      if (StringUtils.isEmpty(configuration.getRunConfiguration())) {
        WorkflowRunConfiguration defaultRunConfiguration =
            WorkflowRunConfiguration.findDefault(metadataProvider);
        if (defaultRunConfiguration != null) {
          configuration.setRunConfiguration(defaultRunConfiguration.getName());
        }
      }

      // Start workflow at action
      //
      configuration.setStartActionName(startActionName);

      // Certain Hop plugins rely on this.  Meh.
      //
      ExtensionPointHandler.callExtensionPoint(
          log,
          variables,
          HopExtensionPoint.HopGuiWorkflowBeforeStart.id,
          new Object[] {configuration, null, workflowMeta, null});

      // Before running, do we print the options?
      //
      if (printingOptions) {
        printOptions(configuration);
      }

      runWorkflow(cmd, log, configuration, workflowMeta);

    } catch (Exception e) {
      throw new ExecutionException(
          cmd, "There was an error during execution of workflow '" + filename + "'", e);
    }
  }

  protected void runWorkflow(
      CommandLine cmd,
      ILogChannel log,
      WorkflowExecutionConfiguration configuration,
      WorkflowMeta workflowMeta) {
    try {
      String runConfigurationName = variables.resolve(configuration.getRunConfiguration());
      // Create a logging object to push down the correct loglevel to the Workflow
      //
      LoggingObject workflowLog = new LoggingObject(log);
      workflowLog.setLogChannelId(log.getLogChannelId());
      workflowLog.setLogLevel(configuration.getLogLevel());

      IWorkflowEngine<WorkflowMeta> workflow =
          WorkflowEngineFactory.createWorkflowEngine(
              variables, runConfigurationName, metadataProvider, workflowMeta, workflowLog);
      workflowEngine = workflow;
      workflow.getWorkflowMeta().setInternalHopVariables(workflow);

      // Propagate the CLI --allow-unsupported flag into the variables map so the engine-side deep
      // gate (Workflow.executeFromStart) honors it for nested workflow/pipeline executions, which
      // all thread parent IVariables.
      if (allowUnsupported) {
        configuration.getVariablesMap().put(Const.HOP_ALLOW_UNSUPPORTED, "Y");
      }

      workflow.setVariables(configuration.getVariablesMap());

      // Copy the parameter definitions from the metadata, with empty values
      //
      workflow.copyParametersFromDefinitions(workflowMeta);
      configureParametersAndVariables(cmd, configuration, workflow, workflow);

      // Also copy the parameter values over to the variables...
      //
      workflow.activateParameters(workflow);

      // If there is an alternative start action, pass it to the workflow
      //
      if (!Utils.isEmpty(configuration.getStartActionName())) {
        ActionMeta startActionMeta = workflowMeta.findAction(configuration.getStartActionName());

        if (startActionMeta == null) {
          throw new ExecutionException(
              cmd, "Error running workflow, specified start action not found");
        }
        workflow.setStartActionMeta(startActionMeta);
      }

      List<EngineCompatibilityChecker.Violation> workflowViolations =
          EngineCompatibilityChecker.checkWorkflow(workflowMeta, workflow);
      String workflowEngineId =
          PluginRegistry.getInstance().getPluginId(WorkflowEnginePluginType.class, workflow);
      gateOnViolations(
          log,
          workflowViolations,
          "workflow",
          workflowMeta.getName() != null ? workflowMeta.getName() : realFilename,
          workflowEngineId);

      log.logMinimal("Starting workflow: " + workflowMeta.getFilename());

      if (shutdownHook != null) {
        shutdownHook.track(workflow);
      }
      beforeWorkflowStart(workflow);
      workflow.startExecution();
      setFinishedWithoutError(workflow.getResult().isResult());
      afterWorkflowFinished(workflow);
    } catch (Exception e) {
      throw new ExecutionException(cmd, "Error running workflow locally", e);
    }
  }

  /**
   * Called when the workflow engine is set up, with its parameters and variables, just before it
   * starts. Does nothing; a command that extends this one can change the run here.
   */
  protected void beforeWorkflowStart(IWorkflowEngine<WorkflowMeta> workflow) throws HopException {
    // Nothing to do
  }

  /**
   * Called when the workflow has finished, after {@code finishedWithoutError} is set from its
   * result. Does nothing; see {@link #beforeWorkflowStart}.
   */
  protected void afterWorkflowFinished(IWorkflowEngine<WorkflowMeta> workflow) throws HopException {
    // Nothing to do
  }

  protected void parseOptions(
      CommandLine cmd,
      IExecutionConfiguration configuration,
      INamedParameterDefinitions namedParams)
      throws HopException {

    realRunConfigurationName = variables.resolve(runConfigurationName);
    configuration.setRunConfiguration(realRunConfigurationName);
    configuration.setLogLevel(determineLogLevel());

    // Set variables and parameters...
    //
    parseParametersAndVariables(cmd, configuration, namedParams);
  }

  protected LogLevel determineLogLevel() {
    return LogLevel.lookupCode(variables.resolve(level));
  }

  /**
   * Aborts the run when {@code violations} is non-empty unless {@code --allow-unsupported} was
   * passed. The CLI equivalent of the GUI's "Run anyway" override — strict by default because
   * headless contexts (CI, scheduled jobs) want to fail fast rather than silently produce wrong
   * results.
   */
  protected void gateOnViolations(
      ILogChannel log,
      List<EngineCompatibilityChecker.Violation> violations,
      String elementType,
      String elementName,
      String engineId)
      throws HopException {
    if (violations == null || violations.isEmpty()) {
      return;
    }
    String header =
        "Engine '"
            + engineId
            + "' has "
            + violations.size()
            + " incompatible "
            + (elementType.equals("workflow") ? "action(s)" : "transform(s)")
            + " in "
            + elementType
            + " '"
            + elementName
            + "':";
    String body = EngineCompatibilityChecker.formatViolations(violations);
    if (allowUnsupported) {
      log.logMinimal(header + " (overridden via --allow-unsupported)");
      log.logMinimal(body);
      return;
    }
    log.logError(header);
    log.logError(body);
    log.logError(
        "Pass --allow-unsupported (-au) to bypass this check. The "
            + elementType
            + " will not start.");
    throw new HopException(
        "Engine '"
            + engineId
            + "' refuses "
            + violations.size()
            + " element(s) in "
            + elementType
            + " '"
            + elementName
            + "'. Use --allow-unsupported to override.");
  }

  protected boolean isPipeline() {
    if (StringUtils.isEmpty(filename)) {
      return false;
    }
    return filename.toLowerCase().endsWith(".hpl");
  }

  protected boolean isWorkflow() {
    if (StringUtils.isEmpty(filename)) {
      return false;
    }
    return filename.toLowerCase().endsWith(".hwf");
  }

  /**
   * Split a string by the given separator, but do not split on separators that appear inside
   * double-quoted sections. This allows values like key1="value1,value2" to be kept as one pair.
   *
   * @param s the string to split (e.g. key1="value1,value2",key2=value2)
   * @param separator the separator character(s) between pairs (e.g. ",")
   * @return array of pair strings (e.g. ["key1=\"value1,value2\"", "key2=value2"])
   */
  protected static String[] splitParameterPairsRespectingQuotes(String s, String separator) {
    if (s == null || separator == null || separator.isEmpty()) {
      return s == null ? new String[0] : new String[] {s};
    }
    List<String> pairs = new ArrayList<>();
    StringBuilder current = new StringBuilder();
    boolean inQuotes = false;
    int i = 0;
    while (i < s.length()) {
      char c = s.charAt(i);
      if (c == '"') {
        inQuotes = !inQuotes;
        current.append(c);
        i++;
      } else if (!inQuotes && s.substring(i).startsWith(separator)) {
        pairs.add(current.toString().trim());
        current.setLength(0);
        i += separator.length();
      } else {
        current.append(c);
        i++;
      }
    }
    pairs.add(current.toString().trim());
    return pairs.toArray(new String[0]);
  }

  /** Set the variables and parameters */
  protected void parseParametersAndVariables(
      CommandLine cmd,
      IExecutionConfiguration configuration,
      INamedParameterDefinitions namedParams) {
    try {
      String[] availableParameters = namedParams.listParameters();

      if (parameters != null) {
        parametersSeparator = parametersSeparator == null ? "," : parametersSeparator;

        for (String parameter : parameters) {
          for (String singleParameter :
              splitParameterPairsRespectingQuotes(parameter, parametersSeparator)) {
            if (singleParameter.isEmpty()) {
              continue;
            }
            String[] split = singleParameter.split("=", 2);
            String key = split.length > 0 ? split[0] : null;
            String value = split.length > 1 ? split[1] : null;
            if (value != null && value.startsWith("\"") && value.endsWith("\"")) {
              value = value.substring(1, value.length() - 1);
            }

            if (key != null) {
              // We can work with this.
              //
              if (Const.indexOfString(key, availableParameters) < 0) {
                // A variable
                //
                configuration.getVariablesMap().put(key, value);
              } else {
                // A parameter
                //
                configuration.getParametersMap().put(key, value);
              }
            }
          }
        }
      }
    } catch (Exception e) {
      throw new ExecutionException(
          cmd, "There was an error during execution of pipeline '" + filename + "'", e);
    }
  }

  /**
   * Configure the variables and parameters in the given configuration on the given variable
   * variables and named parameters.
   *
   * <p>A declared parameter only gets the value passed with the -p option. Without one, activating
   * the parameters gives it its default, even when the project, environment or hop-config has a
   * variable with the same name. Hop Gui and child executions (#8101) do the same (#9003).
   */
  protected void configureParametersAndVariables(
      CommandLine cmd,
      IExecutionConfiguration configuration,
      IVariables variables,
      INamedParameters namedParams) {

    // Copy variables over to the pipeline or workflow
    //
    variables.setVariables(configuration.getVariablesMap());

    // Set the parameter values set by the user (-p option)
    //
    for (String key : configuration.getParametersMap().keySet()) {
      String value = configuration.getParametersMap().get(key);
      try {
        namedParams.setParameterValue(key, value);
      } catch (UnknownParamException e) {
        throw new ParameterException(cmd, "Unable to set parameter '" + key + "'", e);
      }
    }
  }

  protected void validateOptions() {
    if (StringUtils.isEmpty(filename)) {
      throw new ParameterException(
          new CommandLine(this), "A filename is needed to run a workflow or pipeline");
    }
  }

  /**
   * Opens the hop-run console log. An existing file is replaced unless {@link #appendLogFile} was
   * set with {@code --logfile-append}.
   */
  protected FileLoggingEventListener createFileLoggingEventListener() throws HopException {
    return new FileLoggingEventListener(logFile, appendLogFile);
  }

  protected void printOptions(IExecutionConfiguration configuration) {
    if (StringUtils.isNotEmpty(realFilename)) {
      log.logMinimal("OPTION: filename : '" + realFilename + "'");
    }
    if (StringUtils.isNotEmpty(configuration.getRunConfiguration())) {
      log.logMinimal("OPTION: run configuration : '" + configuration.getRunConfiguration() + "'");
    }
    log.logMinimal("OPTION: Logging level : " + configuration.getLogLevel().getDescription());

    if (!configuration.getVariablesMap().isEmpty()) {
      log.logMinimal("OPTION: Variables: ");
      for (String variable : configuration.getVariablesMap().keySet()) {
        log.logMinimal("  " + variable + " : '" + configuration.getVariablesMap().get(variable));
      }
    }
    if (!configuration.getParametersMap().isEmpty()) {
      log.logMinimal("OPTION: Parameters: ");
      for (String parameter : configuration.getParametersMap().keySet()) {
        log.logMinimal(
            "OPTION:   " + parameter + " : '" + configuration.getParametersMap().get(parameter));
      }
    }
  }
}
