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

package org.apache.hop.beam.engines;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.runners.core.metrics.DefaultMetricResults;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.PipelineRunner;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.metrics.MetricQueryResults;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricResults;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.util.ThrowingSupplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.pipeline.HopPipelineMetaToBeamPipelineConverter;
import org.apache.hop.beam.pipeline.IBeamPipelineTransformHandler;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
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
import org.apache.hop.core.plugins.EngineCompatibility;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateBuilder;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.sampler.IExecutionDataSampler;
import org.apache.hop.execution.sampler.IExecutionDataSamplerStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.IExecutionFinishedListener;
import org.apache.hop.pipeline.IExecutionStartedListener;
import org.apache.hop.pipeline.IExecutionStoppedListener;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineExecutionConfiguration;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformPrepareOnce;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.EngineComponent;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.engine.EngineMetrics;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineComponentRowsReceived;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineCapabilities;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.joda.time.Duration;

public abstract class BeamPipelineEngine extends Variables
    implements IPipelineEngine<PipelineMeta> {

  static MetricResults EMPTY_METRIC_RESULTS =
      new DefaultMetricResults(
          Collections.emptyList(),
          Collections.emptyList(),
          Collections.emptyList(),
          Collections.emptyList(),
          Collections.emptyList(),
          Collections.emptyList());

  /**
   * Constant specifying a filename containing XML to inject into a ZIP file created during resource
   * export.
   */
  private final PipelineEngineCapabilities engineCapabilities;

  protected PipelineMeta pipelineMeta;
  protected String pluginId;
  protected PipelineRunConfiguration pipelineRunConfiguration;
  protected boolean preparing;
  protected boolean readyToStart;
  protected boolean running;
  protected boolean finished;
  protected boolean stopped;
  protected boolean paused;

  /**
   * Set when the run starts and cleared once PipelineCompleted has fired, so waitUntilFinished()
   * does not return while the finished listeners and extension points are still running.
   */
  protected volatile boolean completionPending;

  /** Whether this run fired its end: the finished listeners, PipelineFinish, PipelineCompleted. */
  private final AtomicBoolean finishFired = new AtomicBoolean(false);

  protected boolean hasHaltedComponents;
  protected boolean preview;
  protected int errors;
  protected IHopMetadataProvider metadataProvider;
  protected ILogChannel logChannel;
  protected ILoggingObject loggingObject;
  protected String containerId;
  protected EngineMetrics engineMetrics;
  protected Result previousResult;

  protected ILoggingObject parent;
  protected IPipelineEngine<PipelineMeta> parentPipeline;
  protected IWorkflowEngine<WorkflowMeta> parentWorkflow;
  protected LogLevel logLevel;

  protected Date executionStartDate;
  protected Date executionEndDate;

  /** A list of started listeners attached to the pipeline. */
  protected List<IExecutionStartedListener<IPipelineEngine<PipelineMeta>>>
      executionStartedListeners;

  /** A list of finished listeners attached to the pipeline. */
  protected List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>>
      executionFinishedListeners;

  /** A list of stop-event listeners attached to the pipeline. */
  protected List<IExecutionStoppedListener<IPipelineEngine<PipelineMeta>>>
      executionStoppedListeners;

  /** The active sub-pipelines. */
  protected Map<String, IPipelineEngine> activeSubPipelines;

  /** The active sub workflows */
  protected Map<String, IWorkflowEngine<WorkflowMeta>> activeSubWorkflows;

  protected Map<String, Object> extensionDataMap;

  protected int lastLogLineNr;
  protected Timer refreshTimer;

  /** The named parameters. */
  protected INamedParameters namedParams = new NamedParameters();

  private String statusDescription;
  private ComponentExecutionStatus status;

  private HopPipelineMetaToBeamPipelineConverter converter;
  private org.apache.beam.sdk.Pipeline beamPipeline;

  private Thread beamThread;
  protected PipelineResult beamPipelineResults;
  private IBeamPipelineEngineRunConfiguration beamEngineRunConfiguration;

  private ExecutionInfoLocation executionInfoLocation;
  private Timer executionInfoTimer;
  private final AtomicInteger executionInfoLastLogLineNr = new AtomicInteger(0);

  /** Plugins can use this to add additional data samplers to the pipeline. */
  protected List<IExecutionDataSampler<? extends IExecutionDataSamplerStore>> dataSamplers;

  public BeamPipelineEngine() {
    super();
    logChannel = LogChannel.GENERAL;
    engineMetrics = new EngineMetrics();
    executionStartedListeners = Collections.synchronizedList(new ArrayList<>());
    executionFinishedListeners = Collections.synchronizedList(new ArrayList<>());
    executionStoppedListeners = Collections.synchronizedList(new ArrayList<>());
    activeSubPipelines = new HashMap<>();
    activeSubWorkflows = new HashMap<>();
    engineCapabilities = new BeamPipelineEngineCapabilities();
    extensionDataMap = Collections.synchronizedMap(new HashMap<>());
    statusDescription = Pipeline.STRING_WAITING;
    dataSamplers = Collections.synchronizedList(new ArrayList<>());
  }

  public BeamPipelineEngine(
      PipelineMeta pipelineMeta, ILoggingObject parent, IVariables variables) {
    this();
    this.pipelineMeta = pipelineMeta;
    this.loggingObject = new LoggingObject(this);
    setParent(parent);
    initializeFrom(variables);
    copyParametersFromDefinitions(pipelineMeta);
    activateParameters(this);
  }

  @Override
  public abstract IPipelineEngineRunConfiguration createDefaultPipelineEngineRunConfiguration();

  public abstract void validatePipelineRunConfigurationClass(
      IPipelineEngineRunConfiguration engineRunConfiguration) throws HopException;

  @Override
  public void prepareExecution() throws HopException {
    ClassLoader oldContextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      executionStartDate = new Date();
      status = ComponentExecutionStatus.STATUS_INIT;
      statusDescription = Pipeline.STRING_INITIALIZING;

      // Explain to various classes in the Beam API (@see org.apache.beam.sdk.io.FileSystems)
      // what the context classloader is.
      // Set it back when we're done here.
      //
      Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());

      setPreparing(true);
      IPipelineEngineRunConfiguration engineRunConfiguration =
          pipelineRunConfiguration.getEngineRunConfiguration();
      validatePipelineRunConfigurationClass(engineRunConfiguration);
      if (!(engineRunConfiguration instanceof IBeamPipelineEngineRunConfiguration)) {
        throw new HopException(
            "A beam pipeline needs a beam pipeline engine configuration to run, not '"
                + pipelineRunConfiguration.getName()
                + "'");
      }
      if (metadataProvider == null) {
        throw new HopException("The beam pipeline engine didn't receive a metadata");
      }

      beamEngineRunConfiguration = (IBeamPipelineEngineRunConfiguration) engineRunConfiguration;

      if (logLevel != null) {
        beamEngineRunConfiguration.setVariable(
            BeamConst.STRING_LOCAL_PIPELINE_FLAG_LOG_LEVEL, logLevel.getCode());
      }

      // Do the lookup of the execution information, then register the pipeline,
      // keep state updated regularly.  At the end of the pipeline, clean up shop
      //
      lookupExecutionInformationLocation();

      // As the local engine: plugins (projects, execution logging, lineage ...) see the run
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelinePrepareExecution.id, this);

      registerPipelineExecutionInformation();
      startExecutionInfoTimer();

      // The execution info timer is stopped in pipelineCompleted()

      converter =
          new HopPipelineMetaToBeamPipelineConverter(
              this,
              pipelineMeta,
              metadataProvider,
              pipelineRunConfiguration.getName(),
              dataSamplers,
              getLogChannelId());
      // Before anything is changed: a refused pipeline must leave its tables alone
      converter.validatePipeline();

      // The once-per-run work of the transforms (truncate a table, create it ...), here before the
      // job, so the bundles don't each do it; they flag the prepared transforms
      List<String> preparedOnce =
          TransformPrepareOnce.prepareOnDriver(
              pipelineMeta, this, metadataProvider, new LoggingObject("beam-prepare-once"));
      setVariable(
          Const.INTERNAL_VARIABLE_PIPELINE_PREPARED_ONCE_TRANSFORMS,
          TransformPrepareOnce.preparedOnDriverValue(preparedOnce));

      beamPipeline = converter.createPipeline();

      FileSystems.setDefaultPipelineOptions(beamPipeline.getOptions());

      // Create a new log channel when we start the action
      // It's only now that we use it
      //
      logChannel.logBasic(
          "Executing this pipeline using the Beam Pipeline Engine with run configuration '"
              + pipelineRunConfiguration.getName()
              + "'");

      PipelineExecutionConfiguration pipelineExecutionConfiguration =
          new PipelineExecutionConfiguration();
      pipelineExecutionConfiguration.setRunConfiguration(pipelineRunConfiguration.getName());
      if (logLevel != null) {
        pipelineExecutionConfiguration.setLogLevel(logLevel);
      }
      if (previousResult != null) {
        pipelineExecutionConfiguration.setPreviousResult(previousResult);
      }

      setRunning(false);
      setReadyToStart(true);
    } catch (Exception e) {
      setRunning(false);
      setReadyToStart(false);
      setStopped(true);
      setErrors(getErrors() + 1);
      setPaused(false);
      setPreparing(false);
      throw new HopException("Error preparing remote pipeline", e);
    } finally {
      setPreparing(false);
      Thread.currentThread().setContextClassLoader(oldContextClassLoader);
    }
  }

  private PipelineResult executePipeline(org.apache.beam.sdk.Pipeline pipeline)
      throws HopException {

    // The run configuration names its runner, so this code needs no runner class of its own: a
    // Beam plugin with only one runner installed must still load.
    //
    Class<? extends PipelineRunner<?>> runnerClass = beamEngineRunConfiguration.getRunnerClass();
    try {
      pipeline.getOptions().setRunner(runnerClass);
      return runPipeline(pipeline);
    } catch (Throwable e) {
      throw new HopException(
          "Error executing pipeline with runner " + runnerClass.getSimpleName(), e);
    }
  }

  /**
   * Run the pipeline on the runner its options name. An engine overrides this when its runner needs
   * more than that, see {@link #runEnded()}.
   */
  protected PipelineResult runPipeline(org.apache.beam.sdk.Pipeline pipeline) throws Exception {
    return PipelineRunner.fromOptions(pipeline.getOptions()).run(pipeline);
  }

  /**
   * Called once when the run has ended, also when it failed to start: to free what {@link
   * #runPipeline} set up for it.
   */
  protected void runEnded() {}

  @Override
  public void startThreads() throws HopException {
    ClassLoader oldContextClassLoader = Thread.currentThread().getContextClassLoader();
    final AtomicBoolean hasStartupErrors = new AtomicBoolean(false);

    try {
      // Explain to various classes in the Beam API (@see org.apache.beam.sdk.io.FileSystems)
      // what the context classloader is.
      // Set it back when we're done here.
      //
      Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());

      finishFired.set(false);
      completionPending = true;
      setRunning(true);
      setReadyToStart(false);

      status = ComponentExecutionStatus.STATUS_RUNNING;
      statusDescription = Pipeline.STRING_RUNNING;

      // As the local engine: before the pipeline runs, so plugins can attach their listeners
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineStartThreads.id, this);

      if (beamEngineRunConfiguration.isRunningAsynchronous()) {
        // Certain runners like Direct and DataFlow allow async execution
        //
        try {
          beamPipelineResults = executePipeline(beamPipeline);
          // Before the first look at the run's state: a runner that only returns once the run is
          // done (Flink [local]) ends it there, and the run must have started by then
          ExtensionPointHandler.callExtensionPoint(
              logChannel, this, HopExtensionPoint.PipelineStart.id, this);
          populateEngineMetrics();
        } catch (Throwable e) {
          hasStartupErrors.set(true);

          // Reset the flags so the user can correct and retry
          //
          setRunning(false);
          setStopped(true);
          setPreparing(false);
          setPaused(false);
          setReadyToStart(false);
          setErrors(getErrors() + 1);

          logChannel.logError("Error starting the Beam pipeline", e);
        }
        firePipelineExecutionStartedListeners();
        if (hasStartupErrors.get()) {
          // The run ended before it started: the listeners that saw it start see it end
          fireExecutionFinishedListeners();
        }

      } else {
        // The running pipeline will block
        //
        beamThread =
            new Thread(
                () -> {
                  try {
                    beamPipelineResults = executePipeline(beamPipeline);
                  } catch (Throwable e) {
                    logChannel.logError("Error starting the Beam pipeline", e);
                    // Reset the flags so the user can correct and retry
                    //
                    setRunning(false);
                    setStopped(true);
                    setPreparing(false);
                    setPaused(false);
                    setReadyToStart(true);
                    setErrors(getErrors() + 1);
                  }
                });
        beamThread.start();

        ExtensionPointHandler.callExtensionPoint(
            logChannel, this, HopExtensionPoint.PipelineStart.id, this);

        // Keep track of when this thread is done...
        //
        new Thread(
                () -> {
                  try {
                    // Wait for the execution thread to finish
                    //
                    beamThread.join();

                    // In any case, fire the finished listeners...
                    // This basically sets the finished flag in this pipeline
                    //
                    fireExecutionFinishedListeners();
                    populateEngineMetrics(); // get the final state
                    if (refreshTimer != null) {
                      ExecutorUtil.cleanup(refreshTimer);
                    }
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new HopRuntimeException("Error post-processing a beam pipeline", e);
                  } catch (Exception e) {
                    throw new HopRuntimeException("Error post-processing a beam pipeline", e);
                  }
                })
            .start();
      }

      // Keep track of progress while the pipeline is still running in the background.
      // Blocking runners (e.g. Flink with [local]) finish before this point; skip the timer then.
      boolean pipelineAlreadyFinished =
          beamPipelineResults != null
              && PipelineResult.State.DONE.equals(safelyCall(() -> beamPipelineResults.getState()));
      if (!pipelineAlreadyFinished) {
        refreshTimer = new Timer();
        refreshTimer.schedule(
            new TimerTask() {
              @Override
              public void run() {
                try {
                  populateEngineMetrics();

                  // Stop this timer in case of error (hardening in case of race condition)
                  //
                  if (hasStartupErrors.get()) {
                    ExecutorUtil.cleanup(refreshTimer);
                  }
                } catch (Throwable e) {
                  logChannel.logError(
                      "Error refreshing engine metrics in the Beam pipeline engine", e);
                }
              }
            },
            0L,
            1000L);
      }
    } catch (Throwable e) {
      throw new HopException("Unexpected error starting Beam pipeline", e);
    } finally {
      Thread.currentThread().setContextClassLoader(oldContextClassLoader);
    }
  }

  /** Grab the Beam pipeline results and convert it into engine metrics */
  protected synchronized void populateEngineMetrics() throws HopException {
    ClassLoader oldContextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());
      evaluatePipelineStatus();
    } finally {
      Thread.currentThread().setContextClassLoader(oldContextClassLoader);
    }
    collectEngineMetrics();
  }

  /**
   * Reads the metrics of the Beam run into the engine metrics, without looking at its state: the
   * end of the run takes them once more, so the plugins that see it end (lineage, execution
   * information) get the final counts rather than those of the last refresh.
   */
  protected synchronized void collectEngineMetrics() {
    ClassLoader oldContextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());

      EngineMetrics em = new EngineMetrics();

      em.setStartDate(getExecutionStartDate());
      em.setEndDate(getExecutionEndDate());

      if (beamPipelineResults != null) {
        Set<String> transformNames = new HashSet<>(Arrays.asList(pipelineMeta.getTransformNames()));
        Map<String, EngineComponent> componentsMap = new HashMap<>();
        MetricResults metrics =
            Objects.requireNonNullElse(
                safelyCall(() -> beamPipelineResults.metrics(), EMPTY_METRIC_RESULTS),
                EMPTY_METRIC_RESULTS);
        MetricQueryResults allResults = metrics.queryMetrics(MetricsFilter.builder().build());

        for (MetricResult<Long> result : allResults.getCounters()) {
          String metricsType = result.getName().getNamespace();
          String metricsName = result.getName().getName();
          long processed = result.getAttempted();

          // This is a transform executing in Beam
          //
          if (transformNames.contains(metricsName)) {
            EngineComponent engineComponent = componentsMap.get(metricsName);
            if (engineComponent == null) {
              engineComponent = new EngineComponent(metricsName, 0);
              componentsMap.put(metricsName, engineComponent);
            }
            if (Pipeline.METRIC_NAME_READ.equalsIgnoreCase(metricsType)) {
              engineComponent.setLinesRead(processed);
              em.setComponentMetric(engineComponent, Pipeline.METRIC_READ, processed);
            } else if (Pipeline.METRIC_NAME_WRITTEN.equalsIgnoreCase(metricsType)) {
              engineComponent.setLinesWritten(processed);
              em.setComponentMetric(engineComponent, Pipeline.METRIC_WRITTEN, processed);
            } else if (Pipeline.METRIC_NAME_INPUT.equalsIgnoreCase(metricsType)) {
              engineComponent.setLinesInput(processed);
              em.setComponentMetric(engineComponent, Pipeline.METRIC_INPUT, processed);
            } else if (Pipeline.METRIC_NAME_OUTPUT.equalsIgnoreCase(metricsType)) {
              engineComponent.setLinesOutput(processed);
              em.setComponentMetric(engineComponent, Pipeline.METRIC_OUTPUT, processed);
            } else if (Pipeline.METRIC_NAME_INIT.equalsIgnoreCase(metricsType)) {
              em.setComponentMetric(engineComponent, Pipeline.METRIC_INIT, processed);
            } else if (Pipeline.METRIC_NAME_FLUSH_BUFFER.equalsIgnoreCase(metricsType)) {
              em.setComponentMetric(engineComponent, Pipeline.METRIC_FLUSH_BUFFER, processed);
            }

            // Copy the execution start and end date from the pipeline
            //
            engineComponent.setExecutionStartDate(getExecutionStartDate());
            engineComponent.setExecutionEndDate(getExecutionEndDate());
            engineComponent.setExecutionDuration(
                calculateDuration(getExecutionStartDate(), getExecutionEndDate()));

            // Set the transform status to reflect the pipeline status.
            //
            switch (safelyCall(
                () -> beamPipelineResults.getState(), PipelineResult.State.UNKNOWN)) {
              case DONE:
                engineComponent.setRunning(false);
                engineComponent.setStatus(ComponentExecutionStatus.STATUS_FINISHED);
                break;
              case CANCELLED, DRAINED, FAILED, STOPPED:
                engineComponent.setStopped(true);
                engineComponent.setRunning(false);
                engineComponent.setStatus(ComponentExecutionStatus.STATUS_STOPPED);
                break;
              case DRAINING, RUNNING:
                engineComponent.setRunning(true);
                engineComponent.setStopped(false);
                engineComponent.setStatus(ComponentExecutionStatus.STATUS_RUNNING);
                break;
              case UNKNOWN:
                break;
              case UPDATED:
                break;
              default:
                break;
            }
          }
        }

        em.getComponents().clear();
        em.getComponents().addAll(componentsMap.values());
      }

      // Swap the engine metrics with the new value
      //
      synchronized (engineMetrics) {
        engineMetrics = em;
      }
    } finally {
      Thread.currentThread().setContextClassLoader(oldContextClassLoader);
    }
  }

  protected long calculateDuration(Date startTime, Date stopTime) {
    long lapsed;
    if (startTime != null && stopTime == null) {
      Calendar cal = Calendar.getInstance();
      long now = cal.getTimeInMillis();
      long st = startTime.getTime();
      lapsed = now - st;
    } else if (startTime != null && stopTime != null) {
      lapsed = stopTime.getTime() - startTime.getTime();
    } else {
      lapsed = 0;
    }

    return lapsed;
  }

  protected synchronized void evaluatePipelineStatus() throws HopException {
    // For pipelines that don't evaluate asynchronously we can't change the status
    //
    if (beamPipelineResults == null || safelyCall(() -> beamPipelineResults.getState()) == null) {
      return;
    }

    PipelineResult.State pipelineState = waitBrieflyForState();
    if (pipelineState != null) {
      boolean cancelPipeline = false;
      boolean cancelRefreshTimer = false;
      switch (pipelineState) {
        case DONE:
          if (isRunning()) {
            // First time we've hit this:
            setRunning(false);
            executionEndDate = new Date();
            if (beamEngineRunConfiguration.isRunningAsynchronous()) {
              fireExecutionFinishedListeners();
            }
            logChannel.logBasic("Beam pipeline execution has finished.");
          }
          setStatus(ComponentExecutionStatus.STATUS_FINISHED);
          cancelRefreshTimer = true;
          break;
        case STOPPED, CANCELLED, DRAINED:
          if (!isStopped()) {
            fireExecutionStoppedListeners();
            cancelRefreshTimer = true;
          }
          setStopped(true);
          setRunning(false);
          if (beamEngineRunConfiguration.isRunningAsynchronous()) {
            // A blocking runner fires the end once its thread returns
            fireExecutionFinishedListeners();
          }
          setStatus(ComponentExecutionStatus.STATUS_STOPPED);
          break;
        case FAILED:
          if (!finished) {
            // First time we've hit this: stopAll() and the refresh timer both get here
            setErrors(getErrors() + 1);
            logChannel.logBasic("Beam pipeline execution failed.");
          }
          setStopped(true);
          setFinished(true);
          setRunning(false);
          cancelRefreshTimer = true;
          if (beamEngineRunConfiguration.isRunningAsynchronous()) {
            fireExecutionFinishedListeners();
          }
          break;
        case UNKNOWN:
          break;
        case UPDATED, RUNNING, DRAINING:
          setRunning(true);
          setStopped(false);
          break;
        default:
          break;
      }

      if (cancelPipeline) {
        try {
          safelyCall(() -> beamPipelineResults.cancel());
          logChannel.logBasic("Pipeline execution cancelled");
        } catch (Exception e) {
          logChannel.logError("Cancellation of pipeline failed", e);
        }
      }
      if (cancelRefreshTimer) {
        ExecutorUtil.cleanup(refreshTimer);
      }
    }
  }

  /**
   * The state of the run after a short wait, the most reliable way to read it. A runner can throw
   * the failure of the run instead of returning FAILED: the Spark runner sets FAILED and then
   * throws it. Report FAILED then, and log the failure the first time, or the run never ends.
   *
   * @return the state of the run, or null when the runner can't tell
   */
  private PipelineResult.State waitBrieflyForState() {
    try {
      return safelyCall(() -> beamPipelineResults.waitUntilFinish(Duration.millis(1)));
    } catch (HopRuntimeException e) {
      Throwable failure = e.getCause() == null ? e : e.getCause();
      if (!(failure instanceof org.apache.beam.sdk.Pipeline.PipelineExecutionException)
          && !PipelineResult.State.FAILED.equals(
              safelyCall(() -> beamPipelineResults.getState()))) {
        throw e;
      }
      if (!finished) {
        logChannel.logError("The Beam pipeline failed", failure);
      }
      return PipelineResult.State.FAILED;
    }
  }

  @Override
  public String getStatusDescription() {
    return statusDescription;
  }

  @Override
  public void execute() throws HopException {
    prepareExecution();
    startThreads();
  }

  @Override
  public EngineMetrics getEngineMetrics(String componentName, int copyNr) {
    EngineMetrics em = new EngineMetrics();
    em.setStartDate(engineMetrics.getStartDate());
    em.setEndDate(engineMetrics.getEndDate());
    for (IEngineComponent component : engineMetrics.getComponents()) {
      if (component.getName().equalsIgnoreCase(componentName) && component.getCopyNr() == copyNr) {
        Boolean running = engineMetrics.getComponentRunningMap().get(component);
        if (running != null) {
          em.setComponentRunning(component, running);
        }
        String status = engineMetrics.getComponentStatusMap().get(component);
        if (status != null) {
          em.setComponentStatus(component, status);
        }
        String speed = engineMetrics.getComponentSpeedMap().get(component);
        if (speed != null) {
          em.setComponentSpeed(component, speed);
        }
      }
    }
    return em;
  }

  @Override
  public void cleanup() {}

  @Override
  public void waitUntilFinished() {
    while ((running || paused || readyToStart || completionPending) && !(stopped || finished)) {
      Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
    }
  }

  /** Stop the pipeline on the server */
  @Override
  public void stopAll() {
    try {
      if (beamPipelineResults != null) {
        safelyCall(() -> beamPipelineResults.cancel());
        evaluatePipelineStatus();
      }
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Stopping of pipeline '" + pipelineMeta.getName() + "' failed", e);
    }
  }

  @Override
  public boolean hasHaltedComponents() {
    return hasHaltedComponents;
  }

  @Override
  public void pauseExecution() {
    // Not supported
  }

  @Override
  public void resumeExecution() {
    // Not supported
  }

  @Override
  public void addExecutionStartedListener(IExecutionStartedListener executionStartedListener) {
    synchronized (executionStartedListener) {
      executionStartedListeners.add(executionStartedListener);
    }
  }

  @Override
  public void removeExecutionStartedListener(
      IExecutionStartedListener<IPipelineEngine<PipelineMeta>> listener) {
    synchronized (executionStartedListeners) {
      executionStartedListeners.remove(listener);
    }
  }

  @Override
  public void addExecutionFinishedListener(IExecutionFinishedListener executionFinishedListener) {
    synchronized (executionFinishedListener) {
      executionFinishedListeners.add(executionFinishedListener);
    }
  }

  @Override
  public void removeExecutionFinishedListener(
      IExecutionFinishedListener<IPipelineEngine<PipelineMeta>> listener) {
    synchronized (executionFinishedListeners) {
      executionFinishedListeners.remove(listener);
    }
  }

  @Override
  public String getComponentLogText(String componentName, int copyNr) {
    return ""; // TODO implement this
  }

  @Override
  public List<IEngineComponent> getComponents() {
    return engineMetrics.getComponents();
  }

  @Override
  public List<IEngineComponent> getComponentCopies(String name) {
    List<IEngineComponent> copies = new ArrayList<>();
    for (IEngineComponent component : engineMetrics.getComponents()) {
      if (component.getName().equalsIgnoreCase(name)) {
        copies.add(component);
      }
    }
    return copies;
  }

  @Override
  public IEngineComponent findComponent(String name, int copyNr) {
    for (IEngineComponent component : engineMetrics.getComponents()) {
      // We ignore CopyNr since it's the number of copies ever started in the Beam pipeline
      // So in essence the metrics are always just for "one" transform even though there might be
      // hundreds of copies.
      //
      if (component.getName().equalsIgnoreCase(name)) {
        return component;
      }
    }
    return null;
  }

  @Override
  public Result getResult() {
    Result result = new Result();
    result.setNrErrors(errors);
    result.setResult(errors == 0);

    for (IEngineComponent component : engineMetrics.getComponents()) {

      result.setNrErrors(result.getNrErrors() + component.getErrors());

      // For every transform metric, take the maximum amount
      //
      Long read = engineMetrics.getComponentMetric(component, Pipeline.METRIC_READ);
      result.setNrLinesRead(Math.max(result.getNrLinesRead(), read == null ? 0 : read));
      Long written = engineMetrics.getComponentMetric(component, Pipeline.METRIC_WRITTEN);
      result.setNrLinesWritten(Math.max(result.getNrLinesWritten(), written == null ? 0 : written));
      Long input = engineMetrics.getComponentMetric(component, Pipeline.METRIC_INPUT);
      result.setNrLinesInput(Math.max(result.getNrLinesInput(), input == null ? 0 : input));
      Long output = engineMetrics.getComponentMetric(component, Pipeline.METRIC_OUTPUT);
      result.setNrLinesOutput(Math.max(result.getNrLinesOutput(), output == null ? 0 : output));
      Long updated = engineMetrics.getComponentMetric(component, Pipeline.METRIC_UPDATED);
      result.setNrLinesUpdated(Math.max(result.getNrLinesUpdated(), updated == null ? 0 : updated));
      Long rejected = engineMetrics.getComponentMetric(component, Pipeline.METRIC_REJECTED);
      result.setNrLinesRejected(
          Math.max(result.getNrLinesRejected(), rejected == null ? 0 : rejected));
    }

    result.setStopped(isStopped());
    result.setLogChannelId(getLogChannelId());

    return result;
  }

  @Override
  public void retrieveComponentOutput(
      IVariables variables,
      String componentName,
      int copyNr,
      int nrRows,
      IPipelineComponentRowsReceived rowsReceived)
      throws HopException {
    throw new HopException(
        "Retrieving component output is not supported by the Beam pipeline engine");
  }

  @Override
  public boolean isSafeModeEnabled() {
    return false; // TODO: implement
  }

  @Override
  public IRowSet findRowSet(
      String fromTransformName,
      int fromTransformCopy,
      String toTransformName,
      int toTransformCopy) {
    return null; // TODO factor out
  }

  // Logging object methods...
  //

  @Override
  public String getObjectName() {
    return pipelineMeta.getName();
  }

  @Override
  public String getFilename() {
    // The plugin registry creates the engine without a pipeline; it is set later.
    if (pipelineMeta == null) {
      return null;
    }
    return pipelineMeta.getFilename();
  }

  @Override
  public LoggingObjectType getObjectType() {
    return LoggingObjectType.PIPELINE;
  }

  @Override
  public String getObjectCopy() {
    return null;
  }

  @Override
  public Date getRegistrationDate() {
    return null;
  }

  @Override
  public boolean isGatheringMetrics() {
    return logChannel != null && logChannel.isGatheringMetrics();
  }

  @Override
  public void setGatheringMetrics(boolean gatheringMetrics) {
    if (logChannel != null) {
      logChannel.setGatheringMetrics(gatheringMetrics);
    }
  }

  @Override
  public void setForcingSeparateLogging(boolean forcingSeparateLogging) {
    if (logChannel != null) {
      logChannel.setForcingSeparateLogging(forcingSeparateLogging);
    }
  }

  @Override
  public boolean isForcingSeparateLogging() {
    return logChannel == null ? false : logChannel.isForcingSeparateLogging();
  }

  @Override
  public String getLogChannelId() {
    return logChannel.getLogChannelId();
  }

  ////////////

  @Override
  public void addActiveSubPipeline(final String subPipelineName, IPipelineEngine subPipeline) {
    activeSubPipelines.put(subPipelineName, subPipeline);
  }

  @Override
  public IPipelineEngine<PipelineMeta> getActiveSubPipeline(final String subPipelineName) {
    return activeSubPipelines.get(subPipelineName);
  }

  @Override
  public void addActiveSubWorkflow(
      final String subWorkflowName, IWorkflowEngine<WorkflowMeta> subWorkflow) {
    activeSubWorkflows.put(subWorkflowName, subWorkflow);
  }

  @Override
  public IWorkflowEngine<WorkflowMeta> getActiveSubWorkflow(final String subWorkflowName) {
    return activeSubWorkflows.get(subWorkflowName);
  }

  @Override
  public void setInternalHopVariables(IVariables variables) {
    // The name of the pipeline
    variables.setVariable(
        Const.INTERNAL_VARIABLE_PIPELINE_NAME, Const.NVL(pipelineMeta.getName(), ""));

    // The ID of the pipeline (log channel ID)
    variables.setVariable(
        Const.INTERNAL_VARIABLE_PIPELINE_ID,
        logChannel != null ? logChannel.getLogChannelId() : "");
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
  public void setParentPipeline(IPipelineEngine<PipelineMeta> parentPipeline) {
    this.parentPipeline = parentPipeline;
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
   * @deprecated Gets executionStartedListeners
   * @return value of executionStartedListeners
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public List<IExecutionStartedListener<IPipelineEngine<PipelineMeta>>>
      getExecutionStartedListeners() {
    return executionStartedListeners;
  }

  /**
   * @deprecated
   * @param executionStartedListeners The executionStartedListeners to set
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public void setExecutionStartedListeners(
      List<IExecutionStartedListener<IPipelineEngine<PipelineMeta>>> executionStartedListeners) {
    this.executionStartedListeners = executionStartedListeners;
  }

  /**
   * @deprecated Gets executionFinishedListeners
   * @return value of executionFinishedListeners
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>>
      getExecutionFinishedListeners() {
    return executionFinishedListeners;
  }

  /**
   * @deprecated
   * @param executionFinishedListeners The executionFinishedListeners to set
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public void setExecutionFinishedListeners(
      List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>> executionFinishedListeners) {
    this.executionFinishedListeners = executionFinishedListeners;
  }

  @Override
  public void addExecutionStoppedListener(
      IExecutionStoppedListener<IPipelineEngine<PipelineMeta>> listener) {
    synchronized (executionStoppedListeners) {
      executionStoppedListeners.add(listener);
    }
  }

  @Override
  public void removeExecutionStoppedListener(
      IExecutionStoppedListener<IPipelineEngine<PipelineMeta>> listener) {
    synchronized (executionStoppedListeners) {
      executionStoppedListeners.remove(listener);
    }
  }

  /**
   * @deprecated
   * @throws HopException
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void firePipelineExecutionStartedListeners() throws HopException {
    fireExecutionStartedListeners();
  }

  @Override
  public void fireExecutionStartedListeners() throws HopException {
    synchronized (executionStartedListeners) {
      for (IExecutionStartedListener<IPipelineEngine<PipelineMeta>> listener :
          executionStartedListeners) {
        listener.started(this);
      }
    }
  }

  /**
   * @deprecated
   * @throws HopException
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void firePipelineExecutionFinishedListeners() throws HopException {
    fireExecutionFinishedListeners();
  }

  /**
   * The end of a run is fired once per run: a run that ends is seen by the refresh timer, by
   * stopAll() and, on a blocking runner, by the thread that waits for it.
   */
  @Override
  public void fireExecutionFinishedListeners() throws HopException {
    if (!finishFired.compareAndSet(false, true)) {
      return;
    }
    try {
      try {
        collectEngineMetrics();
      } catch (RuntimeException e) {
        // The run ended all the same: the plugins that see it end get the counts of the last
        // refresh
        logChannel.logError("Unable to read the final metrics of the Beam run: " + e.getMessage());
      }
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineFinish.id, this);

      synchronized (executionFinishedListeners) {
        for (IExecutionFinishedListener<IPipelineEngine<PipelineMeta>> listener :
            executionFinishedListeners) {
          listener.finished(this);
        }
      }

      // Make sure we capture this moment in time correctly.
      //
      setRunning(false);
      if (isStopped() && getErrors() == 0) {
        status = ComponentExecutionStatus.STATUS_STOPPED;
        statusDescription = Pipeline.STRING_STOPPED;
      } else {
        status = ComponentExecutionStatus.STATUS_FINISHED;
        if (getErrors() > 0) {
          statusDescription = Pipeline.STRING_FINISHED_WITH_ERRORS;
        } else {
          statusDescription = Pipeline.STRING_FINISHED;
        }
      }
      executionEndDate = new Date();

      // Now the status and everything else is set correctly. We've completed the pipeline.
      //
      pipelineCompleted();

      // Also call an extension point in case plugins want to play along
      //
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineCompleted.id, this);
    } finally {
      completionPending = false;
      runEnded();
    }
  }

  /**
   * @deprecated
   * @throws HopException
   */
  @Override
  @Deprecated(since = "2.9", forRemoval = true)
  public void firePipelineExecutionStoppedListeners() throws HopException {
    fireExecutionStoppedListeners();
  }

  @Override
  public void fireExecutionStoppedListeners() throws HopException {
    synchronized (executionStoppedListeners) {
      for (IExecutionStoppedListener<IPipelineEngine<PipelineMeta>> listener :
          executionStoppedListeners) {
        listener.stopped(this);
      }
    }
  }

  /**
   * If needed, register this pipeline at the specified execution information location. The name of
   * the location is specified in the run configuration.
   *
   * @throws HopException In case something goes wrong
   */
  public void registerPipelineExecutionInformation() throws HopException {
    if (executionInfoLocation != null) {
      // Register the execution at this locationExecutionBuilder.fromExecutor(this).build() =
      // {Execution@14702}
      // This adds metadata, variables, parameters, ...
      executionInfoLocation
          .getExecutionInfoLocation()
          .registerExecution(ExecutionBuilder.fromExecutor(this).build());
    }
  }

  /**
   * This method looks up the execution information location specified in the run configuration.
   *
   * @throws HopException In case something fundamental went wrong.
   */
  public void lookupExecutionInformationLocation() throws HopException {
    String locationName = resolve(pipelineRunConfiguration.getExecutionInfoLocationName());
    if (StringUtils.isNotEmpty(locationName)) {
      ExecutionInfoLocation location =
          metadataProvider.getSerializer(ExecutionInfoLocation.class).load(locationName);
      if (location != null) {
        executionInfoLocation = location;

        IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();

        // Initialize the location with a copy of the variables, not with this engine. A location
        // resolves with them while it holds its own lock, and resolve() on this engine locks the
        // engine. evaluatePipelineStatus() holds the engine lock when an asynchronous run ends and
        // saves the final state through the location from there: a timer tick in flight would
        // deadlock against it (issue #9713).
        IVariables locationVariables = new Variables();
        locationVariables.copyFrom(this);
        iLocation.initialize(locationVariables, metadataProvider);
        // Close shop when we're done
        addExecutionFinishedListener(l -> iLocation.close());
      } else {
        logChannel.logError(
            "Execution information location '"
                + locationName
                + "' could not be found in the metadata");
      }
    }
  }

  public void startExecutionInfoTimer() throws HopException {
    if (executionInfoLocation == null) {
      return;
    }

    long delay = Const.toLong(resolve(executionInfoLocation.getDataLoggingDelay()), 2000L);
    long interval = Const.toLong(resolve(executionInfoLocation.getDataLoggingInterval()), 5000L);

    final IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();

    // Update the pipeline execution state regularly.
    //
    TimerTask sampleTask =
        new TimerTask() {
          @Override
          public void run() {
            try {
              updatePipelineState(iLocation);
            } catch (Exception e) {
              throw new HopRuntimeException(
                  "Error registering execution info (data and state) at location "
                      + executionInfoLocation.getName(),
                  e);
            }
          }
        };

    // Schedule the task to run regularly
    //
    executionInfoTimer = new Timer();
    executionInfoTimer.schedule(sampleTask, delay, interval);
  }

  /**
   * Lines written since the previous tick. A full snapshot ({@code -1}) would be appended on top of
   * the lines already stored.
   */
  protected ExecutionState capturePipelineExecutionState() {
    ExecutionState executionState =
        ExecutionStateBuilder.fromExecutor(this, executionInfoLastLogLineNr.get()).build();
    if (executionState.getLastLogLineNr() != null) {
      executionInfoLastLogLineNr.set(executionState.getLastLogLineNr());
    }
    return executionState;
  }

  protected void updatePipelineState(IExecutionInfoLocation iLocation) throws HopException {
    ExecutionState executionState = capturePipelineExecutionState();
    iLocation.updateExecutionState(executionState);

    // Also update the state of the components
    //
    for (IEngineComponent component : getComponents()) {
      ExecutionState transformState = ExecutionStateBuilder.fromTransform(this, component).build();
      iLocation.updateExecutionState(transformState);
    }
  }

  @Override
  public void pipelineCompleted() throws HopException {
    stopExecutionInfoTimer();
  }

  public void stopExecutionInfoTimer() throws HopException {
    if (executionInfoLocation == null) {
      return;
    }

    ExecutorUtil.cleanup(executionInfoTimer);

    // Register one final last state of the pipeline
    //
    ExecutionState executionState = capturePipelineExecutionState();
    executionInfoLocation.getExecutionInfoLocation().updateExecutionState(executionState);

    // Also update the state of the components
    //
    for (IEngineComponent component : getComponents()) {
      ExecutionState transformState = ExecutionStateBuilder.fromTransform(this, component).build();
      executionInfoLocation.getExecutionInfoLocation().updateExecutionState(transformState);
    }

    // Close the location: close connections & temp files, empty memory structures.
    //
    executionInfoLocation.getExecutionInfoLocation().close();
  }

  /**
   * @deprecated Gets executionStoppedListeners
   * @return value of executionStoppedListeners
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public List<IExecutionStoppedListener<IPipelineEngine<PipelineMeta>>>
      getExecutionStoppedListeners() {
    return executionStoppedListeners;
  }

  /**
   * @deprecated
   * @param executionStoppedListeners The executionStoppedListeners to set
   */
  @Deprecated(since = "2.9", forRemoval = true)
  public void setExecutionStoppedListeners(
      List<IExecutionStoppedListener<IPipelineEngine<PipelineMeta>>> executionStoppedListeners) {
    this.executionStoppedListeners = executionStoppedListeners;
  }

  /**
   * Gets errors
   *
   * @return value of errors
   */
  @Override
  public int getErrors() {
    return errors;
  }

  /**
   * @param errors The errors to set
   */
  public void setErrors(int errors) {
    this.errors = errors;
  }

  /**
   * Gets pipelineRunConfiguration
   *
   * @return value of pipelineRunConfiguration
   */
  @Override
  public PipelineRunConfiguration getPipelineRunConfiguration() {
    return pipelineRunConfiguration;
  }

  /**
   * @param pipelineRunConfiguration The pipelineRunConfiguration to set
   */
  @Override
  public void setPipelineRunConfiguration(PipelineRunConfiguration pipelineRunConfiguration) {
    this.pipelineRunConfiguration = pipelineRunConfiguration;
  }

  /**
   * Gets subject
   *
   * @return value of subject
   */
  @Override
  public PipelineMeta getPipelineMeta() {
    return pipelineMeta;
  }

  /**
   * @param subject The subject to set
   */
  @Override
  public void setPipelineMeta(PipelineMeta subject) {
    this.pipelineMeta = subject;
  }

  /**
   * Gets pluginId
   *
   * @return value of pluginId
   */
  @Override
  public String getPluginId() {
    return pluginId;
  }

  /**
   * @param pluginId The pluginId to set
   */
  @Override
  public void setPluginId(String pluginId) {
    this.pluginId = pluginId;
  }

  /**
   * Gets preparing
   *
   * @return value of preparing
   */
  @Override
  public boolean isPreparing() {
    return preparing;
  }

  /**
   * @param preparing The preparing to set
   */
  public void setPreparing(boolean preparing) {
    this.preparing = preparing;
  }

  /**
   * Gets readyToStart
   *
   * @return value of readyToStart
   */
  @Override
  public boolean isReadyToStart() {
    return readyToStart;
  }

  /**
   * @param readyToStart The readyToStart to set
   */
  public void setReadyToStart(boolean readyToStart) {
    this.readyToStart = readyToStart;
  }

  /**
   * Gets running
   *
   * @return value of running
   */
  @Override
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
  public void setStopped(boolean stopped) {
    this.stopped = stopped;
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
   * @param log The logChannel to set
   */
  @Override
  public void setLogChannel(ILogChannel log) {
    this.logChannel = log;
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
   * Gets engineMetrics
   *
   * @return value of engineMetrics
   */
  @Override
  public EngineMetrics getEngineMetrics() {
    return engineMetrics;
  }

  /**
   * @param engineMetrics The engineMetrics to set
   */
  public void setEngineMetrics(EngineMetrics engineMetrics) {
    this.engineMetrics = engineMetrics;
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
  public void setFinished(boolean finished) {
    this.finished = finished;
  }

  /**
   * Gets paused
   *
   * @return value of paused
   */
  @Override
  public boolean isPaused() {
    return paused;
  }

  /**
   * @param paused The paused to set
   */
  public void setPaused(boolean paused) {
    this.paused = paused;
  }

  /**
   * Gets parent
   *
   * @return value of parent
   */
  @Override
  public ILoggingObject getParent() {
    return parent;
  }

  /**
   * @param parent The parent to set
   */
  @Override
  public void setParent(ILoggingObject parent) {
    this.parent = parent;

    this.logChannel = new LogChannel(this, parent);
    this.logLevel = logChannel.getLogLevel();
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
   * Gets preview
   *
   * @return value of preview
   */
  @Override
  public boolean isPreview() {
    return preview;
  }

  /**
   * @param preview The preview to set
   */
  @Override
  public void setPreview(boolean preview) {
    this.preview = preview;
  }

  /**
   * Gets hasHaltedComponents
   *
   * @return value of hasHaltedComponents
   */
  public boolean isHasHaltedComponents() {
    return hasHaltedComponents;
  }

  /**
   * @param hasHaltedComponents The hasHaltedComponents to set
   */
  public void setHasHaltedComponents(boolean hasHaltedComponents) {
    this.hasHaltedComponents = hasHaltedComponents;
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
   * Gets loggingObject
   *
   * @return value of loggingObject
   */
  public ILoggingObject getLoggingObject() {
    return loggingObject;
  }

  /**
   * @param loggingObject The loggingObject to set
   */
  public void setLoggingObject(ILoggingObject loggingObject) {
    this.loggingObject = loggingObject;
  }

  /**
   * Gets previousResult
   *
   * @return value of previousResult
   */
  @Override
  public Result getPreviousResult() {
    return previousResult;
  }

  /**
   * @param previousResult The previousResult to set
   */
  @Override
  public void setPreviousResult(Result previousResult) {
    this.previousResult = previousResult;
  }

  /**
   * Gets activeSubPipelines
   *
   * @return value of activeSubPipelines
   */
  public Map<String, IPipelineEngine> getActiveSubPipelines() {
    return activeSubPipelines;
  }

  /**
   * @param activeSubPipelines The activeSubPipelines to set
   */
  public void setActiveSubPipelines(Map<String, IPipelineEngine> activeSubPipelines) {
    this.activeSubPipelines = activeSubPipelines;
  }

  /**
   * Gets activeSubWorkflows
   *
   * @return value of activeSubWorkflows
   */
  public Map<String, IWorkflowEngine<WorkflowMeta>> getActiveSubWorkflows() {
    return activeSubWorkflows;
  }

  /**
   * @param activeSubWorkflows The activeSubWorkflows to set
   */
  public void setActiveSubWorkflows(Map<String, IWorkflowEngine<WorkflowMeta>> activeSubWorkflows) {
    this.activeSubWorkflows = activeSubWorkflows;
  }

  @Override
  public void addParameterDefinition(String key, String defValue, String description)
      throws DuplicateParamException {
    namedParams.addParameterDefinition(key, defValue, description);
  }

  @Override
  public String getParameterDescription(String key) throws UnknownParamException {
    return namedParams.getParameterDescription(key);
  }

  @Override
  public String getParameterDefault(String key) throws UnknownParamException {
    return namedParams.getParameterDefault(key);
  }

  @Override
  public String getParameterValue(String key) throws UnknownParamException {
    return namedParams.getParameterValue(key);
  }

  @Override
  public String[] listParameters() {
    return namedParams.listParameters();
  }

  @Override
  public void setParameterValue(String key, String value) throws UnknownParamException {
    namedParams.setParameterValue(key, value);
  }

  @Override
  public void removeAllParameters() {
    namedParams.removeAllParameters();
  }

  @Override
  public void clearParameterValues() {
    namedParams.clearParameterValues();
  }

  @Override
  public void copyParametersFromDefinitions(INamedParameterDefinitions definitions) {
    namedParams.copyParametersFromDefinitions(definitions);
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
  public boolean isFeedbackShown() {
    return false;
  }

  @Override
  public int getFeedbackSize() {
    return 0;
  }

  /**
   * Add specific data samplers to all the transforms in a running pipeline. This will cause data to
   * be sampled. We can't transfer classes to a remote location as a serialized function so we'll
   * simply serialize the class to JSON. In the Beam transforms, on the nodes, we'll inflate the
   * JSON to an object again.
   *
   * @param sampler The sampler to use
   * @param <Store>
   * @param <Sampler>
   * @throws HopException
   */
  @Override
  public <Store extends IExecutionDataSamplerStore, Sampler extends IExecutionDataSampler<Store>>
      void addExecutionDataSampler(Sampler sampler) throws HopException {
    dataSamplers.add(sampler);
  }

  /**
   * Gets engineCapabilities
   *
   * @return value of engineCapabilities
   */
  @Override
  public PipelineEngineCapabilities getEngineCapabilities() {
    return engineCapabilities;
  }

  /**
   * Authoritative compatibility verdict for the four Beam runners. Reads the same static metadata
   * the converter does, so the answer at design time matches what actually happens at run time.
   *
   * <ol>
   *   <li>Plugin id on the {@link HopPipelineMetaToBeamPipelineConverter#HARD_BANNED_PLUGIN_IDS}
   *       list → UNSUPPORTED with the canonical user-facing reason. This path does not load the
   *       transform class.
   *   <li>Plugin id in {@link HopPipelineMetaToBeamPipelineConverter#EXPLICIT_HANDLER_PLUGIN_IDS} →
   *       SUPPORTED.
   *   <li>Meta class implements {@link IBeamPipelineTransformHandler} → SUPPORTED (the
   *       transform-meta ships its own Beam handler).
   *   <li>Otherwise → UNKNOWN. The converter falls back to {@code BeamGenericTransformHandler}
   *       which wraps the transform in a {@code ParDo}; this works for most transforms but is not a
   *       guarantee.
   * </ol>
   *
   * Per-runner subclasses (Direct/Dataflow/Spark/Flink) may override to express runner-specific
   * exclusions — e.g. a Spark-only ban — but the default surfaces what is true today: all four
   * runners share one handler map.
   */
  @Override
  public EngineCompatibility supports(IPlugin transformPlugin) {
    if (transformPlugin == null) {
      return EngineCompatibility.unknown();
    }
    String[] ids = transformPlugin.getIds();
    if (ids != null) {
      for (String id : ids) {
        String ban = HopPipelineMetaToBeamPipelineConverter.HARD_BANNED_PLUGIN_IDS.get(id);
        if (ban != null) {
          return EngineCompatibility.unsupported(ban);
        }
      }
    }
    Class<?> mainType = transformPlugin.getMainType();
    // Registered plugins expose ITransformMeta as the main role, not their implementation.
    // Resolve the implementation without constructing metadata or initializing its runtime.
    if (mainType != null
        && transformPlugin.getClassMap() != null
        && transformPlugin.getClassMap().containsKey(mainType)) {
      try {
        mainType = PluginRegistry.getInstance().getClass(transformPlugin, mainType);
      } catch (HopException e) {
        return EngineCompatibility.unknown();
      }
    }
    if (mainType != null) {
      if (IBeamPipelineTransformHandler.class.isAssignableFrom(mainType)) {
        return EngineCompatibility.supported();
      }
    }
    if (ids != null) {
      for (String id : ids) {
        if (HopPipelineMetaToBeamPipelineConverter.EXPLICIT_HANDLER_PLUGIN_IDS.contains(id)) {
          return EngineCompatibility.supported();
        }
      }
    }
    return EngineCompatibility.unknown();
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
   * Gets status
   *
   * @return value of status
   */
  public ComponentExecutionStatus getStatus() {
    return status;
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
   * @param statusDescription The statusDescription to set
   */
  public void setStatusDescription(String statusDescription) {
    this.statusDescription = statusDescription;
  }

  /**
   * @param status The status to set
   */
  public void setStatus(ComponentExecutionStatus status) {
    this.status = status;
  }

  /**
   * @param extensionDataMap The extensionDataMap to set
   */
  public void setExtensionDataMap(Map<String, Object> extensionDataMap) {
    this.extensionDataMap = extensionDataMap;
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
   * Gets converter
   *
   * @return value of converter
   */
  public HopPipelineMetaToBeamPipelineConverter getConverter() {
    return converter;
  }

  /**
   * @param converter The converter to set
   */
  public void setConverter(HopPipelineMetaToBeamPipelineConverter converter) {
    this.converter = converter;
  }

  /**
   * Gets beamPipeline
   *
   * @return value of beamPipeline
   */
  public org.apache.beam.sdk.Pipeline getBeamPipeline() {
    return beamPipeline;
  }

  /**
   * @param beamPipeline The beamPipeline to set
   */
  public void setBeamPipeline(org.apache.beam.sdk.Pipeline beamPipeline) {
    this.beamPipeline = beamPipeline;
  }

  /**
   * Gets beamThread
   *
   * @return value of beamThread
   */
  public Thread getBeamThread() {
    return beamThread;
  }

  /**
   * @param beamThread The beamThread to set
   */
  public void setBeamThread(Thread beamThread) {
    this.beamThread = beamThread;
  }

  /**
   * Gets beamPipelineResults
   *
   * @return value of beamPipelineResults
   */
  public PipelineResult getBeamPipelineResults() {
    return beamPipelineResults;
  }

  /**
   * @param beamPipelineResults The beamPipelineResults to set
   */
  public void setBeamPipelineResults(PipelineResult beamPipelineResults) {
    this.beamPipelineResults = beamPipelineResults;
  }

  /**
   * Gets beamEngineRunConfiguration
   *
   * @return value of beamEngineRunConfiguration
   */
  public IBeamPipelineEngineRunConfiguration getBeamEngineRunConfiguration() {
    return beamEngineRunConfiguration;
  }

  /**
   * @param beamEngineRunConfiguration The beamEngineRunConfiguration to set
   */
  public void setBeamEngineRunConfiguration(
      IBeamPipelineEngineRunConfiguration beamEngineRunConfiguration) {
    this.beamEngineRunConfiguration = beamEngineRunConfiguration;
  }

  private <R> R safelyCall(ThrowingSupplier<R> supplier) {
    return safelyCall(supplier, null);
  }

  private <R> R safelyCall(ThrowingSupplier<R> supplier, R defaultValue) {
    try {
      return supplier.get();
    } catch (UnsupportedOperationException e) {
      logChannel.logBasic(e.getMessage());
    } catch (Exception e) {
      throw new HopRuntimeException(e);
    }
    return defaultValue;
  }
}
