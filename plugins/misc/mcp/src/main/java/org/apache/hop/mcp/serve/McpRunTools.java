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

package org.apache.hop.mcp.serve;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.apache.hop.core.parameters.INamedParameterDefinitions;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineFactory;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.hop.workflow.engine.WorkflowEngineFactory;
import org.apache.hop.workflow.engines.local.LocalWorkflowRunConfiguration;

/**
 * The tools of the {@code run} scope: start_execution runs a pipeline or workflow of the active
 * project in this process, as {@code hop run} does, and stop_execution stops one that the same
 * caller started.
 *
 * <p>A flow does whatever Hop can: it writes data, and runs SQL, scripts and programs. How it went
 * is read from the execution information location its run configuration names, with the tools of
 * {@link McpExecutionTools}, so nothing is started without one.
 */
public final class McpRunTools implements AutoCloseable {
  public static final String START_EXECUTION = "start_execution";
  public static final String STOP_EXECUTION = "stop_execution";

  /** How long a call waits until the execution is recorded: its transforms can have to connect. */
  static final Duration START_WAIT = Duration.ofSeconds(15);

  /** How long its location gets to show an execution: a search engine needs a second for it. */
  static final Duration SHOW_WAIT = Duration.ofSeconds(3);

  /** How long a call waits until an execution has stopped. */
  static final Duration STOP_WAIT = Duration.ofSeconds(10);

  private static final String ID = "id";
  private static final String PATH = "path";
  private static final String RUN_CONFIGURATION = "runConfiguration";
  private static final String PARAMETERS = "parameters";
  private static final String RUNNING = "running";
  private static final String NOTHING_STARTED = "Nothing was started: ";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final McpRedactor redactor;
  private final ILogChannel log;
  private final Duration startWait;
  private final McpRuns runs;
  private final String owner;
  private final McpExecutionTools executionTools;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that can't be started; null for
   *     none
   * @param variables the variables of the active project, which every execution gets
   * @param metadataProvider the metadata of the active project
   * @param redactor what keeps secrets out
   * @param log where everything that is started or stopped is logged
   */
  public McpRunTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor,
      ILogChannel log) {
    this(projectHome, excludedFiles, variables, metadataProvider, redactor, log, START_WAIT);
  }

  McpRunTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor,
      ILogChannel log,
      Duration startWait) {
    this(
        projectHome,
        excludedFiles,
        variables,
        metadataProvider,
        redactor,
        log,
        startWait,
        new McpRuns(log),
        null);
  }

  private McpRunTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor,
      ILogChannel log,
      Duration startWait,
      McpRuns runs,
      String owner) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.redactor = redactor;
    this.log = log;
    this.startWait = startWait;
    this.runs = runs;
    this.owner = owner;
    this.executionTools =
        new McpExecutionTools(projectHome, excludedFiles, variables, metadataProvider, redactor);
  }

  /**
   * The same tools for one caller over HTTP, who can only stop what it started.
   *
   * @param owner who calls, such as the subject of an access token
   */
  public McpRunTools forOwner(String owner) {
    return new McpRunTools(
        projectHome,
        excludedFiles,
        variables,
        metadataProvider,
        redactor,
        log,
        startWait,
        runs,
        owner);
  }

  /** Stop what every caller started, and wait a moment for it. */
  @Override
  public void close() {
    runs.close();
  }

  /** The tools. */
  public List<SyncToolSpecification> specifications(McpJsonMapper jsonMapper) {
    return List.of(
        McpTools.projectSpecification(
            jsonMapper,
            START_EXECUTION,
            "Start a pipeline or workflow of the active Hop project, as it is now. It does what the"
                + " file says, such as write data, run SQL and scripts or reach other systems: only"
                + " start one the person asked for or agreed to. Returns the id of the execution"
                + " without waiting for its end; get_execution tells how it goes. 'running' is"
                + " false when it has ended already, such as when it couldn't start. Hop records it"
                + " in the execution information location its run configuration has to name. You can"
                + " have %d executions running at the same time, and this server stops them when it"
                    .formatted(McpRuns.MAX_RUNNING)
                + " ends.",
            """
            {"type": "object",
             "properties": {
               "path": {"type": "string",
                 "description": "The pipeline (.hpl) or workflow (.hwf), relative to the project home, such as pipelines/load.hpl"},
               "runConfiguration": {"type": "string",
                 "description": "The pipeline run configuration for a pipeline, the workflow run configuration for a workflow. Left out, the default one of the project"},
               "parameters": {"type": "object", "additionalProperties": {"type": "string"},
                 "description": "Values for parameters the file declares; the others keep their default"}},
             "required": ["path"]}
            """,
            McpTools.RUNS_PROJECT,
            null,
            redactor,
            this::startExecution),
        McpTools.projectSpecification(
            jsonMapper,
            STOP_EXECUTION,
            "Stop an execution you started with start_execution, as the stop button of Hop GUI"
                + " does. What it did until then stays done. Returns when it has stopped, or after"
                + " %d seconds with 'running' true when it takes longer."
                    .formatted(STOP_WAIT.toSeconds()),
            """
            {"type": "object",
             "properties": {
               "id": {"type": "string", "description": "The id start_execution returned"}},
             "required": ["id"]}
            """,
            McpTools.STOPS_RUN,
            null,
            redactor,
            this::stopExecution));
  }

  Map<String, Object> startExecution(Map<String, Object> arguments) throws HopException {
    String path = McpTools.text(arguments, PATH);
    boolean pipeline = Strings.CI.endsWith(path.trim(), McpProposeTools.PIPELINE_EXTENSION);
    if (!pipeline && !Strings.CI.endsWith(path.trim(), McpProposeTools.WORKFLOW_EXTENSION)) {
      throw new IllegalArgumentException(
          NOTHING_STARTED + "'" + path + "' is no pipeline (.hpl) or workflow (.hwf)");
    }
    McpProposeTools.ProjectFile file =
        McpProposeTools.projectFile(projectHome, excludedFiles, variables, path, null);
    try {
      if (!file.file().isFile()) {
        throw new IllegalArgumentException(
            NOTHING_STARTED + "the project has no file '" + file.path() + "'");
      }
    } catch (FileSystemException e) {
      throw new HopException("Unable to read '" + file.path() + "'", e);
    }
    Map<String, String> parameters = parameters(arguments);
    String filename = HopVfs.getFilename(file.file());
    RunConfiguration configuration;
    McpRuns.Engine engine;
    if (pipeline) {
      configuration =
          runConfiguration(
              arguments, PipelineRunConfiguration.class, McpRunTools::describe, "pipeline");
      engine = pipelineEngine(filename, configuration.name(), parameters);
    } else {
      configuration =
          runConfiguration(
              arguments, WorkflowRunConfiguration.class, McpRunTools::describe, "workflow");
      engine = workflowEngine(filename, configuration.name(), parameters);
    }

    String type = pipeline ? McpProposeTools.TYPE_PIPELINE : McpProposeTools.TYPE_WORKFLOW;
    try {
      // Hop runs a workflow without a word when it can't record it
      ask(
          configuration.location(),
          () -> {
            executionTools.requireLocation(configuration.location());
            return null;
          });
    } catch (HopException e) {
      throw new HopException(NOTHING_STARTED + e.getMessage().strip());
    }
    McpRuns.Run run =
        runs.start(
            owner,
            type + " '" + file.path() + "' with run configuration '" + configuration.name() + "'",
            engine);
    boolean recorded = run.awaitRecorded(startWait);
    if (run.id() == null) {
      // It hangs before Hop gave it an id, such as on a location that doesn't answer
      run.stop();
      throw new HopException(
          "The "
              + type
              + (recorded ? " couldn't be started" : " didn't get going, so it is stopped")
              + ": the log of this server says why");
    }
    log.logBasic("Started " + run);
    boolean shown = recorded && isShown(configuration.location(), run);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(ID, run.id());
    result.put("location", configuration.location());
    result.put("type", type);
    result.put(PATH, file.path());
    result.put(RUN_CONFIGURATION, configuration.name());
    result.put(RUNNING, !run.hasEnded());
    if (!recorded) {
      result.put(
          "note",
          "It is still getting ready, such as connecting to a database: get_execution finds it once"
              + " that is done");
    } else if (!shown) {
      result.put(
          "note",
          "Execution information location '"
              + configuration.location()
              + "' doesn't show it. Either that takes longer, or Hop can't record it there: then"
              + " the log of this server says why, and nothing else tells how it goes");
    }
    return result;
  }

  private boolean isShown(String location, McpRuns.Run run) {
    try {
      return ask(location, () -> executionTools.shows(location, run.id(), SHOW_WAIT));
    } catch (HopException e) {
      // It could be read just before, and why it can't be now is logged
      return false;
    }
  }

  /** Ask a location something, but not wait for minutes for one that is on a silent server. */
  private <T> T ask(String location, Callable<T> question) throws HopException {
    FutureTask<T> answer = new FutureTask<>(question);
    Thread thread = new Thread(answer, "mcp-location");
    thread.setDaemon(true);
    thread.start();
    try {
      return answer.get(startWait.toMillis(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new HopException(
          "Execution information location '"
              + location
              + "' didn't answer within "
              + startWait.toSeconds()
              + " seconds");
    } catch (ExecutionException e) {
      // It is logged: with the cause, the client would get the message twice
      throw new HopException(e.getCause().getMessage().strip());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("This server is ending");
    }
  }

  Map<String, Object> stopExecution(Map<String, Object> arguments) {
    String id = McpTools.text(arguments, ID).trim();
    McpRuns.Run run = runs.get(owner, id);
    if (run == null) {
      throw new IllegalArgumentException(
          "You have no execution running with id '"
              + id
              + "': it has ended, or you didn't start it"
              + " with "
              + START_EXECUTION);
    }
    run.stop();
    log.logBasic("Asked to stop " + run);
    boolean ended = run.awaitEnd(STOP_WAIT);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(ID, id);
    result.put(RUNNING, !ended);
    return result;
  }

  /** The values for parameters, as texts. */
  private static Map<String, String> parameters(Map<String, Object> arguments) {
    Map<String, String> parameters = new LinkedHashMap<>();
    Object given = arguments.get(PARAMETERS);
    if (given instanceof Map<?, ?> values) {
      values.forEach(
          (name, value) -> parameters.put(name.toString(), Objects.toString(value, null)));
    } else if (given != null) {
      throw new IllegalArgumentException(
          NOTHING_STARTED
              + "'"
              + PARAMETERS
              + "' has to be an object with the value of each parameter, such as {\"DAY\":"
              + " \"2026-12-31\"}");
    }
    if (McpProposeTools.holdsPlaceholder(parameters)) {
      throw new IllegalArgumentException(
          NOTHING_STARTED
              + "a parameter holds "
              + McpRedactor.REDACTED
              + ", which this server shows in place of a secret");
    }
    return parameters;
  }

  /** What matters here of a pipeline or workflow run configuration. */
  private record RunConfiguration(
      String name, String location, boolean isDefault, boolean isLocal) {}

  private static RunConfiguration describe(PipelineRunConfiguration configuration) {
    return new RunConfiguration(
        configuration.getName(),
        configuration.getExecutionInfoLocationName(),
        configuration.isDefaultSelection(),
        configuration.getEngineRunConfiguration() instanceof LocalPipelineRunConfiguration);
  }

  private static RunConfiguration describe(WorkflowRunConfiguration configuration) {
    return new RunConfiguration(
        configuration.getName(),
        configuration.getExecutionInfoLocationName(),
        configuration.isDefaultSelection(),
        configuration.getEngineRunConfiguration() instanceof LocalWorkflowRunConfiguration);
  }

  /** The run configuration to use, when executions with it can be started and followed. */
  private <T extends IHopMetadata> RunConfiguration runConfiguration(
      Map<String, Object> arguments,
      Class<T> metadataClass,
      Function<T, RunConfiguration> describe,
      String type)
      throws HopException {
    IHopMetadataSerializer<T> serializer = metadataProvider.getSerializer(metadataClass);
    List<String> locations =
        metadataProvider.getSerializer(ExecutionInfoLocation.class).listObjectNames();
    String asked = StringUtils.trimToNull(Objects.toString(arguments.get(RUN_CONFIGURATION), null));
    // By its name: loadAll() leaves out what it can't load, as when the engine isn't installed
    RunConfiguration found =
        (asked == null
                ? serializer.loadAll().stream()
                    .map(describe)
                    .filter(RunConfiguration::isDefault)
                    .findFirst()
                : Optional.ofNullable(serializer.load(asked)).map(describe))
            .orElse(null);
    String wrong;
    if (found == null) {
      wrong =
          asked == null
              ? "'" + RUN_CONFIGURATION + "' is required, as the project has no default one"
              : "the project has no " + type + " run configuration '" + asked + "'";
    } else if (!found.isLocal()) {
      wrong =
          type + " run configuration '" + found.name() + "' doesn't use the local engine of Hop";
    } else {
      String location = variables.resolve(found.location());
      if (locations.contains(location)) {
        return new RunConfiguration(found.name(), location, found.isDefault(), true);
      }
      wrong =
          type
              + " run configuration '"
              + found.name()
              + (StringUtils.isBlank(location)
                  ? "' names no execution information location, so nothing would tell how it went"
                  : "' names an execution information location that doesn't exist, '"
                      + location
                      + "'");
    }
    List<String> usable =
        serializer.loadAll().stream()
            .map(describe)
            .filter(c -> c.isLocal() && locations.contains(variables.resolve(c.location())))
            .map(RunConfiguration::name)
            .sorted()
            .toList();
    throw new IllegalArgumentException(
        NOTHING_STARTED
            + wrong
            + ". "
            + (usable.isEmpty()
                ? "The project has no "
                    + type
                    + " run configuration that can be used: one that uses"
                    + " the local engine and names an execution information location"
                : "These can be used: " + String.join(", ", usable)));
  }

  private McpRuns.Engine pipelineEngine(
      String filename, String runConfiguration, Map<String, String> parameters)
      throws HopException {
    PipelineMeta meta = new PipelineMeta(filename, metadataProvider, variables);
    refuseUndeclared(meta, parameters);
    IPipelineEngine<PipelineMeta> pipeline =
        PipelineEngineFactory.createPipelineEngine(
            variables, runConfiguration, metadataProvider, meta);
    pipeline.setLogLevel(LogLevel.BASIC);
    give(pipeline, parameters);
    pipeline.activateParameters(pipeline);
    return new PipelineRun(pipeline);
  }

  private McpRuns.Engine workflowEngine(
      String filename, String runConfiguration, Map<String, String> parameters)
      throws HopException {
    WorkflowMeta meta = new WorkflowMeta(variables, filename, metadataProvider);
    refuseUndeclared(meta, parameters);
    SimpleLoggingObject parent =
        new SimpleLoggingObject(START_EXECUTION, LoggingObjectType.GENERAL, null);
    parent.setLogLevel(LogLevel.BASIC);
    IWorkflowEngine<WorkflowMeta> workflow =
        WorkflowEngineFactory.createWorkflowEngine(
            variables, runConfiguration, metadataProvider, meta, parent);
    workflow.getWorkflowMeta().setInternalHopVariables(workflow);
    workflow.copyParametersFromDefinitions(meta);
    give(workflow, parameters);
    workflow.activateParameters(workflow);
    return new WorkflowRun(workflow);
  }

  private static void refuseUndeclared(
      INamedParameterDefinitions definitions, Map<String, String> parameters) {
    List<String> declared = Arrays.stream(definitions.listParameters()).sorted().toList();
    for (String name : parameters.keySet()) {
      if (!declared.contains(name)) {
        throw new IllegalArgumentException(
            NOTHING_STARTED
                + "the file declares no parameter '"
                + name
                + "'"
                + (declared.isEmpty() ? "" : ", only: " + String.join(", ", declared)));
      }
    }
  }

  private static void give(INamedParameters parameters, Map<String, String> values)
      throws HopException {
    for (Map.Entry<String, String> value : values.entrySet()) {
      parameters.setParameterValue(value.getKey(), value.getValue());
    }
  }

  private static final class PipelineRun implements McpRuns.Engine {
    private final IPipelineEngine<PipelineMeta> pipeline;
    private final String idBefore;
    private volatile boolean recorded;

    PipelineRun(IPipelineEngine<PipelineMeta> pipeline) {
      this.pipeline = pipeline;
      this.idBefore = pipeline.getLogChannelId();
    }

    @Override
    public String id() {
      String id = pipeline.getLogChannelId();
      return Objects.equals(id, idBefore) ? null : id;
    }

    @Override
    public void run() throws HopException {
      try {
        pipeline.prepareExecution();
      } finally {
        // Also one that can't be prepared
        recorded = true;
      }
      pipeline.startThreads();
      pipeline.waitUntilFinished();
    }

    @Override
    public boolean isRecorded() {
      return recorded;
    }

    @Override
    public void stop() {
      pipeline.stopAll();
    }
  }

  private static final class WorkflowRun implements McpRuns.Engine {
    private final IWorkflowEngine<WorkflowMeta> workflow;
    private final String idBefore;

    WorkflowRun(IWorkflowEngine<WorkflowMeta> workflow) {
      this.workflow = workflow;
      this.idBefore = workflow.getLogChannelId();
    }

    @Override
    public String id() {
      String id = workflow.getLogChannelId();
      return Objects.equals(id, idBefore) ? null : id;
    }

    @Override
    public void run() {
      workflow.startExecution();
    }

    @Override
    public boolean isRecorded() {
      // Active once the listeners that record it are done
      return workflow.isActive() || workflow.isFinished();
    }

    @Override
    public void stop() {
      workflow.stopExecution();
    }
  }
}
