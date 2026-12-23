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

package org.apache.hop.spark.engines;

import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.Result;
import org.apache.hop.core.cluster.SparkDriverStatus;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.fatjar.ContentStaging;
import org.apache.hop.core.fatjar.NativeSparkFatJar;
import org.apache.hop.core.fatjar.VfsStagingStore;
import org.apache.hop.core.json.HopJson;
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
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfsNamespace;
import org.apache.hop.core.vfs.HopVfsNamespaces;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDataSetMeta;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateBuilder;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.sampler.IExecutionDataSampler;
import org.apache.hop.execution.sampler.IExecutionDataSamplerStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.IExecutionFinishedListener;
import org.apache.hop.pipeline.IExecutionStartedListener;
import org.apache.hop.pipeline.IExecutionStoppedListener;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformPrepareOnce;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.EngineComponent;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.engine.EngineMetrics;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IEngineMetric;
import org.apache.hop.pipeline.engine.IPipelineComponentRowsReceived;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineCapabilities;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.SparkExecutionDataAccumulator;
import org.apache.hop.spark.core.SparkNativeMetricsListener;
import org.apache.hop.spark.core.SparkTransformMetricSlice;
import org.apache.hop.spark.core.SparkTransformMetricsAccumulator;
import org.apache.hop.spark.execution.SparkTransformExecutionSampling;
import org.apache.hop.spark.fs.HopWindowsLocalFileSystem;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.hop.spark.pipeline.SparkVerifiedTransforms;
import org.apache.hop.spark.pkg.SparkProjectPackage;
import org.apache.hop.spark.submit.SparkClusterRun;
import org.apache.hop.spark.table.LakeSessionPlan;
import org.apache.hop.spark.table.SparkLakeActionSupport;
import org.apache.hop.spark.util.SparkConst;
import org.apache.hop.spark.util.SparkHadoopConfiguration;
import org.apache.hop.spark.util.SparkJobNames;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.engine.IWorkflowEngine;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import scala.Option;

/**
 * Native Apache Spark 4.x pipeline engine. Converts Hop pipelines to Spark Dataset graphs and
 * executes Hop transforms via mapPartitions mini-pipelines.
 *
 * @see <a href="https://github.com/apache/hop/issues/7486">issue #7486</a>
 */
@PipelineEnginePlugin(
    id = SparkConst.PLUGIN_ID,
    name = SparkConst.PLUGIN_NAME,
    description =
        "Executes batch Hop pipelines natively on Apache Spark 4.x (mapPartitions + Dataset API)")
@Getter
@Setter
public class SparkPipelineEngine extends Variables implements IPipelineEngine<PipelineMeta> {
  private static final String CONST_SPARK_UI_ENABLED = "spark.ui.enabled";
  private static final String CONST_SPARK_SQL_SHUFFLE_PARTITIONS = "spark.sql.shuffle.partitions";
  private static final String CONST_SPARK_MASTER = "spark.master";

  private final PipelineEngineCapabilities engineCapabilities =
      new SparkPipelineEngineCapabilities();

  private PipelineMeta pipelineMeta;
  private String pluginId = SparkConst.PLUGIN_ID;
  private PipelineRunConfiguration pipelineRunConfiguration;
  private boolean preparing;
  private boolean readyToStart;
  private boolean running;
  private boolean finished;
  private boolean stopped;
  private boolean paused;
  private boolean hasHaltedComponents;
  private boolean preview;
  private int errors;
  private IHopMetadataProvider metadataProvider;
  private ILogChannel logChannel = LogChannel.GENERAL;
  private String containerId;
  private EngineMetrics engineMetrics = new EngineMetrics();
  private Result previousResult;

  private ILoggingObject parent;
  private IPipelineEngine<PipelineMeta> parentPipeline;
  private IWorkflowEngine<WorkflowMeta> parentWorkflow;
  private LogLevel logLevel;

  private Date executionStartDate;
  private Date executionEndDate;

  private final List<IExecutionStartedListener<IPipelineEngine<PipelineMeta>>>
      executionStartedListeners = Collections.synchronizedList(new ArrayList<>());
  private final List<IExecutionFinishedListener<IPipelineEngine<PipelineMeta>>>
      executionFinishedListeners = Collections.synchronizedList(new ArrayList<>());
  private final List<IExecutionStoppedListener<IPipelineEngine<PipelineMeta>>>
      executionStoppedListeners = Collections.synchronizedList(new ArrayList<>());

  private final Map<String, IPipelineEngine> activeSubPipelines = new HashMap<>();
  private final Map<String, IWorkflowEngine<WorkflowMeta>> activeSubWorkflows = new HashMap<>();
  private final Map<String, Object> extensionDataMap = Collections.synchronizedMap(new HashMap<>());

  private final INamedParameters namedParams = new NamedParameters();

  private String statusDescription = Pipeline.STRING_WAITING;
  private ComponentExecutionStatus status = ComponentExecutionStatus.STATUS_EMPTY;

  private HopPipelineMetaToSparkConverter converter;
  private ISparkPipelineEngineRunConfiguration sparkEngineRunConfiguration;
  private SparkSession sparkSession;

  /**
   * True when this engine created the {@link SparkSession} (and may stop it). False when reusing an
   * active/default session or nesting under a parent Spark engine — never stop/cancel the shared
   * context in that case.
   */
  private boolean sessionOwnedByThisEngine;

  private Dataset<Row> resultDataset;
  private Thread sparkThread;
  private SparkTransformMetricsAccumulator metricsAccumulator;
  private SparkNativeMetricsListener metricsListener;
  private SparkExecutionDataAccumulator sampleDataAccumulator;
  private Timer metricsRefreshTimer;

  /** Execution information location from the run configuration (optional). */
  private ExecutionInfoLocation executionInfoLocation;

  @Getter(AccessLevel.NONE)
  @Setter(AccessLevel.NONE)
  private final AtomicInteger executionInfoLastLogLineNr = new AtomicInteger(0);

  private Timer executionInfoTimer;
  private volatile boolean executionInfoClosed;

  /** The VFS namespace of this run, when its metadata is not the process metadata. */
  @SuppressWarnings("java:S3077") // replaced as a whole, never changed in place
  private volatile HopVfsNamespace vfsNamespace;

  /** The metadata the namespace was taken for, to let go of it by the same key. */
  private IHopMetadataProvider vfsNamespaceProvider;

  /** The submitted driver of a cluster-mode run, or null in client mode. */
  private SparkClusterRun clusterRun;

  /**
   * Kills the driver of a cluster-mode run after Stop. Off the thread that stops, which in Hop GUI
   * is the display thread: an unreachable cluster would hold it for the time-out of the call.
   */
  @Getter(AccessLevel.NONE)
  @Setter(AccessLevel.NONE)
  private Thread clusterStopThread;

  @Getter(AccessLevel.NONE)
  @Setter(AccessLevel.NONE)
  private final Object clusterStopLock = new Object();

  /** Stable log channel IDs per transform name + copy for execution info / GUI. */
  private final Map<String, String> componentLogChannelIds = new ConcurrentHashMap<>();

  private final List<IExecutionDataSampler<? extends IExecutionDataSamplerStore>> dataSamplers =
      Collections.synchronizedList(new ArrayList<>());

  public SparkPipelineEngine() {
    super();
  }

  public SparkPipelineEngine(
      PipelineMeta pipelineMeta, ILoggingObject parent, IVariables variables) {
    this();
    this.pipelineMeta = pipelineMeta;
    setParent(parent);
    initializeFrom(variables);
    copyParametersFromDefinitions(pipelineMeta);
    activateParameters(this);
  }

  @Override
  public IPipelineEngineRunConfiguration createDefaultPipelineEngineRunConfiguration() {
    return new SparkPipelineRunConfiguration();
  }

  public void validatePipelineRunConfigurationClass(
      IPipelineEngineRunConfiguration engineRunConfiguration) throws HopException {
    if (!(engineRunConfiguration instanceof SparkPipelineRunConfiguration)) {
      throw new HopException(
          "A native Spark pipeline engine needs a Spark run configuration, not of class "
              + engineRunConfiguration.getClass().getName());
    }
  }

  @SuppressWarnings("javabugs:S2259") // the run configuration is set before the engine is prepared
  @Override
  public void prepareExecution() throws HopException {
    // Like the local engine: resolve the named VFS connections of this run's metadata (a project's
    // MinIO, S3, ... connections) in a namespace of their own, not in the process wide manager.
    vfsNamespaceProvider = metadataProvider;
    vfsNamespace =
        HopVfsNamespaces.acquire(this, vfsNamespaceProvider, "pipeline " + pipelineMeta.getName());
    try {
      executionStartDate = new Date();
      status = ComponentExecutionStatus.STATUS_INIT;
      statusDescription = Pipeline.STRING_INITIALIZING;
      setPreparing(true);

      IPipelineEngineRunConfiguration engineRunConfiguration =
          pipelineRunConfiguration.getEngineRunConfiguration();
      validatePipelineRunConfigurationClass(engineRunConfiguration);
      sparkEngineRunConfiguration = (ISparkPipelineEngineRunConfiguration) engineRunConfiguration;

      if (metadataProvider == null) {
        throw new HopException("The Spark pipeline engine did not receive a metadata provider");
      }

      // Force a new log channel ID on every prepare/run (same as LocalPipelineEngine). Nested
      // Pipeline Executor runs of the same child HPL would otherwise reuse one LoggingRegistry
      // entry (same filename + parent transform) and overwrite a single execution-info file.
      logChannel = new LogChannel(this, parent, false, true);
      if (logLevel != null) {
        logChannel.setLogLevel(logLevel);
      }

      // Execution info location (optional): load + initialize for later register/update/close
      lookupExecutionInformationLocation();

      // As the local engine: plugins (projects, execution logging, lineage ...) see the run
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelinePrepareExecution.id, this);

      converter =
          new HopPipelineMetaToSparkConverter(
              this,
              pipelineMeta,
              metadataProvider,
              pipelineRunConfiguration.getName(),
              sparkEngineRunConfiguration);
      converter.validatePipeline();

      logChannel.logBasic(
          "Prepared native Spark pipeline engine with run configuration '"
              + pipelineRunConfiguration.getName()
              + "' (master="
              + resolve(sparkEngineRunConfiguration.getSparkMaster())
              + ")");

      setRunning(false);
      setReadyToStart(true);
    } catch (Exception e) {
      setRunning(false);
      setReadyToStart(false);
      setStopped(true);
      setErrors(getErrors() + 1);
      setPaused(false);
      setPreparing(false);
      releaseVfsNamespace();
      throw new HopException("Error preparing Spark pipeline", e);
    } finally {
      setPreparing(false);
    }
  }

  @Override
  public void startThreads() throws HopException {
    finishExtensionPointsFired.set(false);
    HopVfsNamespace previousNamespace = null;
    boolean sparkThreadStarted = false;
    ClassLoader pluginCl = getClass().getClassLoader();
    ClassLoader previousCl = Thread.currentThread().getContextClassLoader();
    try {
      // Spark 4 resolves classic.SparkSession via the context classloader / plugin CL
      Thread.currentThread().setContextClassLoader(pluginCl);
      previousNamespace = HopVfsNamespaces.bindThread(vfsNamespace);

      // Cluster mode: submit the driver. The driver on the cluster loads this same run
      // configuration and, running under a submit, executes the pipeline below instead. A
      // Databricks run is always submitted: the driver runs on the Databricks cluster.
      boolean underSubmit = isRunningUnderSparkSubmit();
      if (submitsTheDriver() && !underSubmit) {
        startOnCluster(pluginCl);
        return;
      }
      // Chosen, not derived from an empty master: older run configurations keep running locally
      if (sparkEngineRunConfiguration instanceof SparkPipelineRunConfiguration chosen
          && chosen.getClusterType() == SparkClusterType.SUBMITTED
          && !underSubmit) {
        throw new HopException(notStartedByThePlatform());
      }

      setRunning(true);
      setReadyToStart(false);
      status = ComponentExecutionStatus.STATUS_RUNNING;
      statusDescription = Pipeline.STRING_RUNNING;

      sparkSession = createSparkSession();
      requireClassicSparkContext(sparkSession);

      // Register metrics + sample-data accumulators for mapPartitions transforms
      metricsAccumulator = new SparkTransformMetricsAccumulator();
      sparkSession.sparkContext().register(metricsAccumulator, "hop-transform-metrics");
      converter.setMetricsAccumulator(metricsAccumulator);
      // Native Dataset stages: Spark's own SQL metrics → same accumulator, via a listener
      metricsListener = new SparkNativeMetricsListener(metricsAccumulator);
      metricsListener.addTo(sparkSession.sparkContext());
      converter.setMetricsListener(metricsListener);
      sampleDataAccumulator = new SparkExecutionDataAccumulator();
      sparkSession.sparkContext().register(sampleDataAccumulator, "hop-execution-sample-data");
      converter.setSampleDataAccumulator(sampleDataAccumulator);
      try {
        converter.setExecutionSamplingContext(
            getLogChannelId(), SparkTransformExecutionSampling.serializeDataSamplers(dataSamplers));
      } catch (HopException e) {
        logChannel.logError("Error serializing execution data samplers (non-fatal)", e);
        converter.setExecutionSamplingContext(getLogChannelId(), "[]");
      }
      seedEngineMetricsComponents();

      // Register at execution info location (if configured) and keep state updated
      try {
        registerPipelineExecutionInformation();
        startExecutionInfoTimer();
      } catch (HopException e) {
        logChannel.logError("Error starting execution information tracking (non-fatal)", e);
      }

      fireExecutionStartedListeners();
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineStartThreads.id, this);
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineStart.id, this);

      // Build + materialize Dataset graph on a worker thread so waitUntilFinished can poll
      sparkThread =
          new Thread(
              () -> {
                ClassLoader prev = Thread.currentThread().getContextClassLoader();
                HopVfsNamespaces.bindThread(vfsNamespace);
                try {
                  Thread.currentThread().setContextClassLoader(pluginCl);
                  prepareTransformsOnce();
                  // Name the jobs of this run in the Spark UI after the pipeline and transforms
                  SparkJobNames.forPipeline(
                      sparkSession,
                      SparkJobNames.groupId(getLogChannelId()),
                      pipelineMeta.getName());
                  resultDataset = converter.createDataset(sparkSession);
                  // Generic transforms (outputs included) are lazy: run an action on every leaf,
                  // or only the branch of the last one runs. Spark file and lake table outputs
                  // already wrote while the graph was built; their leaves are empty markers.
                  long rows = 0;
                  for (Map.Entry<String, Dataset<Row>> leaf :
                      converter.getLeafDatasets().entrySet()) {
                    if (SparkLakeActionSupport.isEmptyLeaf(leaf.getValue())) {
                      // An output that already wrote: counting it would start a job for no rows
                      logChannel.logDetailed("Transform '" + leaf.getKey() + "' finished");
                      continue;
                    }
                    TransformMeta leafTransform = pipelineMeta.findTransform(leaf.getKey());
                    SparkJobNames.forTransform(
                        sparkSession,
                        pipelineMeta.getName(),
                        leaf.getKey(),
                        leafTransform == null ? null : leafTransform.getTransformPluginId());
                    long leafRows = leaf.getValue().count();
                    logChannel.logDetailed(
                        "Transform '" + leaf.getKey() + "' finished, row count=" + leafRows);
                    rows += leafRows;
                  }
                  logChannel.logBasic("Spark pipeline finished, result row count=" + rows);
                  setErrors(0);
                } catch (Throwable e) {
                  logChannel.logError("Error executing Spark pipeline", e);
                  setErrors(getErrors() + 1);
                  setStopped(true);
                } finally {
                  SparkJobNames.clear(sparkSession);
                  Thread.currentThread().setContextClassLoader(prev);
                  converter.unpersistAll();
                  setRunning(false);
                  setFinished(true);
                  executionEndDate = new Date();
                  if (getErrors() == 0) {
                    status = ComponentExecutionStatus.STATUS_FINISHED;
                    statusDescription = Pipeline.STRING_FINISHED;
                  } else {
                    status = ComponentExecutionStatus.STATUS_STOPPED;
                    statusDescription = Pipeline.STRING_STOPPED;
                  }
                  ExecutorUtil.cleanup(metricsRefreshTimer);
                  try {
                    if (metricsListener != null && sparkSession != null) {
                      // Drain the listener bus so the last task events are in the accumulator
                      metricsListener.flush(sparkSession.sparkContext(), 5000L);
                    }
                    populateEngineMetrics();
                  } catch (Exception emEx) {
                    logChannel.logError("Error populating final engine metrics", emEx);
                  }
                  try {
                    stopExecutionInfoTimer();
                  } catch (Exception eiEx) {
                    logChannel.logError("Error finalizing execution information (non-fatal)", eiEx);
                  }
                  try {
                    fireExecutionFinishedListeners();
                  } catch (HopException ex) {
                    logChannel.logError("Error firing finished listeners", ex);
                  }
                  releaseVfsNamespace();
                }
              },
              "hop-spark-pipeline");
      sparkThread.setContextClassLoader(pluginCl);
      sparkThread.start();
      sparkThreadStarted = true;

      // Live progress for the Hop Metrics grid (same cadence as Beam)
      metricsRefreshTimer = new Timer("hop-spark-metrics-refresh", true);
      metricsRefreshTimer.schedule(
          new TimerTask() {
            @Override
            public void run() {
              try {
                if (isFinished() || isStopped()) {
                  ExecutorUtil.cleanup(metricsRefreshTimer);
                  return;
                }
                populateEngineMetrics();
              } catch (Throwable e) {
                if (logChannel != null) {
                  logChannel.logError("Error refreshing Spark engine metrics", e);
                }
              }
            }
          },
          0L,
          1000L);
    } catch (Throwable e) {
      setRunning(false);
      setStopped(true);
      setErrors(getErrors() + 1);
      ExecutorUtil.cleanup(metricsRefreshTimer);
      if (!sparkThreadStarted) {
        // Nothing will finish this run and let go of the namespace: no wrong master or unreachable
        // cluster may leak a file system manager on a server. A started thread releases it itself.
        releaseVfsNamespace();
      }
      throw new HopException("Unexpected error starting Spark pipeline", e);
    } finally {
      Thread.currentThread().setContextClassLoader(previousCl);
      HopVfsNamespaces.restoreThread(previousNamespace);
    }
  }

  /**
   * Build and stage the fat jar and the project package, submit the driver and follow it on a
   * thread, so {@link #waitUntilFinished()} and Stop work as in client mode. Per-transform metrics
   * of a cluster-mode run are not collected yet.
   */
  private void startOnCluster(ClassLoader pluginCl) throws HopException {
    setRunning(true);
    setReadyToStart(false);
    status = ComponentExecutionStatus.STATUS_RUNNING;
    statusDescription = Pipeline.STRING_RUNNING;
    clusterRun =
        new SparkClusterRun(
            logChannel,
            this,
            metadataProvider,
            pipelineMeta,
            pipelineRunConfiguration.getName(),
            sparkEngineRunConfiguration);

    // As in client mode: the execution information location and the plugins that follow a run
    // (execution logging, lineage, ...) see it start. The transforms run on the driver, so their
    // metrics don't come back yet.
    try {
      registerPipelineExecutionInformation();
      startExecutionInfoTimer();
    } catch (HopException e) {
      logChannel.logError("Error starting execution information tracking (non-fatal)", e);
    }
    fireExecutionStartedListeners();
    ExtensionPointHandler.callExtensionPoint(
        logChannel, this, HopExtensionPoint.PipelineStartThreads.id, this);
    ExtensionPointHandler.callExtensionPoint(
        logChannel, this, HopExtensionPoint.PipelineStart.id, this);

    sparkThread =
        new Thread(
            () -> {
              HopVfsNamespaces.bindThread(vfsNamespace);
              try {
                if (!clusterRun.submit()) {
                  logChannel.logBasic("Stopped before the driver was submitted");
                  return;
                }
                SparkDriverStatus driver = clusterRun.waitForDriver(this::isStopped);
                if (isStopped()) {
                  logChannel.logBasic("Stopped following driver " + clusterRun.getSubmissionId());
                } else if (driver != null && driver.isSuccess()) {
                  logChannel.logBasic(
                      "Driver " + clusterRun.getSubmissionId() + " finished successfully");
                  setErrors(0);
                } else {
                  logChannel.logError(
                      "Driver "
                          + clusterRun.getSubmissionId()
                          + " ended "
                          + (driver != null ? driver.state() : "in an unknown state")
                          + (driver != null && StringUtils.isNotEmpty(driver.message())
                              ? ": " + driver.message()
                              : "")
                          + (driver != null && StringUtils.isNotEmpty(driver.location())
                              ? ". See the driver log at " + driver.location() + "."
                              : ". See the driver log in the Spark master UI (Completed Drivers)"
                                  + " or the YARN application."));
                  setErrors(getErrors() + 1);
                }
              } catch (Throwable e) {
                if (clusterRun.isCancelled()) {
                  // Stop cancelled the submission: no error of the pipeline
                  logChannel.logBasic("Stopped while submitting the driver: " + e.getMessage());
                } else {
                  logChannel.logError("Error running the pipeline on the Spark cluster", e);
                  setErrors(getErrors() + 1);
                }
                setStopped(true);
              } finally {
                setRunning(false);
                setFinished(true);
                executionEndDate = new Date();
                if (getErrors() == 0 && !isStopped()) {
                  status = ComponentExecutionStatus.STATUS_FINISHED;
                  statusDescription = Pipeline.STRING_FINISHED;
                } else {
                  status = ComponentExecutionStatus.STATUS_STOPPED;
                  statusDescription = Pipeline.STRING_STOPPED;
                }
                try {
                  stopExecutionInfoTimer();
                } catch (Exception eiEx) {
                  logChannel.logError("Error finalizing execution information (non-fatal)", eiEx);
                }
                try {
                  fireExecutionFinishedListeners();
                } catch (HopException ex) {
                  logChannel.logError("Error firing finished listeners", ex);
                }
                // The kill of a Stop uses the clients that close() lets go of
                awaitClusterStop();
                clusterRun.close();
                releaseVfsNamespace();
              }
            },
            "hop-spark-cluster-run");
    sparkThread.setContextClassLoader(pluginCl);
    sparkThread.start();
  }

  /**
   * Seed the metrics grid with one placeholder component per transform so the UI lists them before
   * executor slices arrive.
   */
  private void seedEngineMetricsComponents() {
    EngineMetrics em = new EngineMetrics();
    em.setStartDate(executionStartDate);
    if (pipelineMeta != null) {
      for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
        EngineComponent component = new EngineComponent(transformMeta.getName(), 0);
        component.setRunning(true);
        component.setStatus(ComponentExecutionStatus.STATUS_RUNNING);
        component.setExecutionStartDate(executionStartDate);
        assignComponentIdentity(component);
        em.addComponent(component);
        em.setComponentRunning(component, true);
        em.setComponentStatus(component, ComponentExecutionStatus.STATUS_RUNNING.getDescription());
      }
    }
    synchronized (this) {
      engineMetrics = em;
    }
  }

  /** Stable log-channel id per transform copy for execution info + GUI. */
  private String componentLogChannelId(String transformName, int copyNr) {
    String key = transformName + '\0' + copyNr;
    return componentLogChannelIds.computeIfAbsent(
        key,
        k -> {
          String parent = getLogChannelId();
          if (StringUtils.isEmpty(parent)) {
            parent = "spark";
          }
          return parent + "|" + transformName + "|" + copyNr;
        });
  }

  private void assignComponentIdentity(EngineComponent component) {
    if (component == null) {
      return;
    }
    component.setLogChannelId(componentLogChannelId(component.getName(), component.getCopyNr()));
  }

  /**
   * Build {@link EngineMetrics} from Spark transform metric slices (mapPartitions) plus seeded
   * placeholders for transforms that only have native Dataset handlers.
   */
  protected synchronized void populateEngineMetrics() {
    EngineMetrics em = new EngineMetrics();
    em.setStartDate(getExecutionStartDate());
    em.setEndDate(getExecutionEndDate());

    Set<String> transformsWithSlices = new HashSet<>();
    Map<String, SparkTransformMetricSlice> slices =
        metricsAccumulator != null ? metricsAccumulator.value() : Collections.emptyMap();

    for (SparkTransformMetricSlice slice : slices.values()) {
      transformsWithSlices.add(slice.getTransformName());
      EngineComponent component = new EngineComponent(slice.getTransformName(), slice.getCopyNr());
      component.setLinesRead(slice.getLinesRead());
      component.setLinesWritten(slice.getLinesWritten());
      component.setLinesInput(slice.getLinesInput());
      component.setLinesOutput(slice.getLinesOutput());
      component.setErrors(slice.getErrors());
      applySliceTiming(component, slice);
      if (StringUtils.isNotEmpty(slice.getHost())) {
        component.setLogText("host=" + slice.getHost());
      }

      ComponentExecutionStatus componentStatus = resolveComponentStatus(slice);
      component.setStatus(componentStatus);
      component.setRunning(componentStatus == ComponentExecutionStatus.STATUS_RUNNING);
      component.setStopped(
          componentStatus == ComponentExecutionStatus.STATUS_STOPPED
              || componentStatus == ComponentExecutionStatus.STATUS_HALTING);
      assignComponentIdentity(component);

      em.addComponent(component);
      em.setComponentMetric(component, Pipeline.METRIC_READ, slice.getLinesRead());
      em.setComponentMetric(component, Pipeline.METRIC_WRITTEN, slice.getLinesWritten());
      em.setComponentMetric(component, Pipeline.METRIC_INPUT, slice.getLinesInput());
      em.setComponentMetric(component, Pipeline.METRIC_OUTPUT, slice.getLinesOutput());
      em.setComponentMetric(component, Pipeline.METRIC_ERROR, slice.getErrors());
      em.setComponentStatus(component, componentStatus.getDescription());
      em.setComponentRunning(component, component.isRunning());
      long speedRows =
          Math.max(
              Math.max(slice.getLinesRead(), slice.getLinesWritten()),
              Math.max(slice.getLinesInput(), slice.getLinesOutput()));
      if (speedRows > 0) {
        long durationMs = Math.max(1L, component.getExecutionDuration());
        double speed = (speedRows * 1000.0d) / durationMs;
        em.setComponentSpeed(component, String.format("%.1f", speed));
      }
    }

    // Transforms with no metric slices yet (not scheduled / no accumulator data)
    if (pipelineMeta != null) {
      ComponentExecutionStatus pipelineStatus = status;
      for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
        if (transformsWithSlices.contains(transformMeta.getName())) {
          continue;
        }
        EngineComponent component = new EngineComponent(transformMeta.getName(), 0);
        component.setExecutionStartDate(getExecutionStartDate());
        component.setExecutionEndDate(getExecutionEndDate());
        component.setExecutionDuration(
            calculateDuration(getExecutionStartDate(), getExecutionEndDate()));
        component.setStatus(pipelineStatus);
        component.setRunning(pipelineStatus == ComponentExecutionStatus.STATUS_RUNNING);
        component.setStopped(
            pipelineStatus == ComponentExecutionStatus.STATUS_STOPPED || isStopped());
        assignComponentIdentity(component);
        em.addComponent(component);
        em.setComponentStatus(component, pipelineStatus.getDescription());
        em.setComponentRunning(component, component.isRunning());
      }
    }

    engineMetrics = em;
  }

  // --- Execution information location (Beam/Local pattern, driver-side) ---

  /**
   * Load and initialize the execution information location named on the pipeline run configuration
   * (if any).
   */
  public void lookupExecutionInformationLocation() throws HopException {
    if (pipelineRunConfiguration == null || metadataProvider == null) {
      return;
    }
    String locationName = resolve(pipelineRunConfiguration.getExecutionInfoLocationName());
    if (StringUtils.isEmpty(locationName)) {
      return;
    }
    ExecutionInfoLocation location =
        metadataProvider.getSerializer(ExecutionInfoLocation.class).load(locationName);
    if (location == null) {
      logChannel.logError(
          "Execution information location '"
              + locationName
              + "' could not be found in the metadata");
      return;
    }
    // Clone so nested engines do not share timer/rootFolder state on the same instance
    executionInfoLocation = location.clone();
    executionInfoClosed = false;
    IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();
    if (iLocation == null) {
      logChannel.logError(
          "Execution information location '"
              + locationName
              + "' has no location plugin configured");
      return;
    }
    iLocation.initialize(this, metadataProvider);
    logChannel.logBasic(
        "Using execution information location '"
            + locationName
            + "' (logChannelId="
            + getLogChannelId()
            + ")");
  }

  /**
   * Register this pipeline execution at the configured location (metadata, variables, parameters).
   */
  public void registerPipelineExecutionInformation() throws HopException {
    if (executionInfoLocation == null) {
      return;
    }
    executionInfoLocation
        .getExecutionInfoLocation()
        .registerExecution(ExecutionBuilder.fromExecutor(this).build());
  }

  /** Periodically push pipeline + transform state to the execution information location. */
  public void startExecutionInfoTimer() {
    if (executionInfoLocation == null) {
      return;
    }
    long delay = Const.toLong(resolve(executionInfoLocation.getDataLoggingDelay()), 2000L);
    long interval = Const.toLong(resolve(executionInfoLocation.getDataLoggingInterval()), 5000L);
    final IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();

    executionInfoTimer = new Timer("hop-spark-execution-info", true);
    executionInfoTimer.schedule(
        new TimerTask() {
          @Override
          public void run() {
            try {
              if (isFinished() || isStopped() || executionInfoClosed) {
                return;
              }
              // Refresh metrics so component state includes latest Spark counters
              populateEngineMetrics();
              updatePipelineState(iLocation);
            } catch (Exception e) {
              if (logChannel != null) {
                logChannel.logError(
                    "Warning: unable to register execution info at location "
                        + executionInfoLocation.getName()
                        + " (non-fatal)",
                    e);
              }
            }
          }
        },
        delay,
        interval);
  }

  /**
   * Lines written since the previous tick. A full snapshot ({@code -1}) would be appended on top of
   * the lines already stored.
   */
  private ExecutionState capturePipelineExecutionState() {
    ExecutionState executionState =
        ExecutionStateBuilder.fromExecutor(this, executionInfoLastLogLineNr.get()).build();
    if (executionState.getLastLogLineNr() != null) {
      executionInfoLastLogLineNr.set(executionState.getLastLogLineNr());
    }
    return executionState;
  }

  protected void updatePipelineState(IExecutionInfoLocation iLocation) throws HopException {
    // Register sample rows collected on executors before updating parent/transform state
    registerSampleDataFromExecutors(iLocation);

    ExecutionState executionState = capturePipelineExecutionState();
    iLocation.updateExecutionState(executionState);

    // Transform Execution + state nodes under the parent pipeline (Beam does the same from workers;
    // we do it on the driver so caching locations keep hierarchy in one CacheEntry).
    for (IEngineComponent component : getComponents()) {
      registerTransformExecution(iLocation, component);
      ExecutionState transformState =
          ExecutionStateBuilder.fromTransform(SparkPipelineEngine.this, component).build();
      iLocation.updateExecutionState(transformState);
    }
  }

  /**
   * Register a transform {@link Execution} child of this pipeline so the GUI can resolve parent →
   * transform hierarchy (see {@code PipelineExecutionViewer.loadSelectedTransformData}).
   */
  protected void registerTransformExecution(
      IExecutionInfoLocation iLocation, IEngineComponent component) throws HopException {
    if (iLocation == null || component == null) {
      return;
    }
    String id = component.getLogChannelId();
    if (StringUtils.isEmpty(id)) {
      id = componentLogChannelId(component.getName(), component.getCopyNr());
    }
    Execution execution =
        ExecutionBuilder.of()
            .withId(id)
            .withParentId(getLogChannelId())
            .withName(component.getName())
            .withCopyNr(Integer.toString(component.getCopyNr()))
            .withExecutorType(ExecutionType.Transform)
            .withExecutionStartDate(
                component.getExecutionStartDate() != null
                    ? component.getExecutionStartDate()
                    : getExecutionStartDate())
            .build();
    iLocation.registerExecution(execution);
  }

  /**
   * Pull JSON {@link ExecutionData} samples from the Spark accumulator and register them on the
   * driver-side execution info location (where the parent pipeline CacheEntry lives).
   */
  protected void registerSampleDataFromExecutors(IExecutionInfoLocation iLocation) {
    if (iLocation == null || sampleDataAccumulator == null || sampleDataAccumulator.isZero()) {
      return;
    }
    try {
      Map<String, String> samples = sampleDataAccumulator.value();
      if (samples == null || samples.isEmpty()) {
        return;
      }
      var mapper = HopJson.newMapper();
      int registered = 0;
      for (Map.Entry<String, String> entry : samples.entrySet()) {
        try {
          ExecutionData data = mapper.readValue(entry.getValue(), ExecutionData.class);
          if (data != null) {
            // Ensure parent id points at this pipeline execution
            if (StringUtils.isEmpty(data.getParentId())) {
              data.setParentId(getLogChannelId());
            }
            // Ensure transform Execution child exists (ownerId is the child log channel id)
            registerTransformExecutionFromSample(iLocation, data);
            iLocation.registerData(data);
            registered++;
          }
        } catch (Exception e) {
          if (logChannel != null) {
            logChannel.logError(
                "Error registering executor sample data for owner '"
                    + entry.getKey()
                    + "' (non-fatal)",
                e);
          }
        }
      }
      if (registered > 0 && logChannel != null) {
        logChannel.logBasic(
            "Registered " + registered + " transform sample set(s) from Spark executors");
      }
    } catch (Exception e) {
      if (logChannel != null) {
        logChannel.logError("Error reading sample data accumulator (non-fatal)", e);
      }
    }
  }

  /**
   * Beam {@code TransformBaseFn.registerExecutingTransform}: child Execution id = sample owner id,
   * parent = pipeline log channel id.
   */
  private void registerTransformExecutionFromSample(
      IExecutionInfoLocation iLocation, ExecutionData data) throws HopException {
    if (StringUtils.isEmpty(data.getOwnerId())) {
      return;
    }
    String transformName = null;
    String copyNr = "0";
    if (data.getSetMetaData() != null) {
      for (ExecutionDataSetMeta setMeta : data.getSetMetaData().values()) {
        if (setMeta != null && StringUtils.isNotEmpty(setMeta.getName())) {
          transformName = setMeta.getName();
          if (StringUtils.isNotEmpty(setMeta.getCopyNr())) {
            copyNr = setMeta.getCopyNr();
          }
          break;
        }
      }
    }
    if (StringUtils.isEmpty(transformName)) {
      // ownerId format: parent|transformName|copyNr
      String ownerId = data.getOwnerId();
      int first = ownerId.indexOf('|');
      int last = ownerId.lastIndexOf('|');
      if (first > 0 && last > first) {
        transformName = ownerId.substring(first + 1, last);
        copyNr = ownerId.substring(last + 1);
      } else {
        transformName = ownerId;
      }
    }
    Execution execution =
        ExecutionBuilder.of()
            .withId(data.getOwnerId())
            .withParentId(
                StringUtils.isNotEmpty(data.getParentId()) ? data.getParentId() : getLogChannelId())
            .withName(transformName)
            .withCopyNr(copyNr)
            .withExecutorType(ExecutionType.Transform)
            .withExecutionStartDate(getExecutionStartDate())
            .build();
    iLocation.registerExecution(execution);
  }

  /** Final pipeline/transform state update and close the location. Safe to call multiple times. */
  public void stopExecutionInfoTimer() {
    if (executionInfoLocation == null || executionInfoClosed) {
      ExecutorUtil.cleanup(executionInfoTimer);
      return;
    }
    try {
      ExecutorUtil.cleanup(executionInfoTimer);
      executionInfoTimer = null;

      try {
        populateEngineMetrics();
      } catch (Exception e) {
        // ignore — still try to write state
      }

      IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();
      // Final sample flush from executors (after jobs complete, accumulator is fully merged)
      registerSampleDataFromExecutors(iLocation);

      ExecutionState executionState = capturePipelineExecutionState();
      iLocation.updateExecutionState(executionState);

      for (IEngineComponent component : getComponents()) {
        registerTransformExecution(iLocation, component);
        ExecutionState transformState =
            ExecutionStateBuilder.fromTransform(SparkPipelineEngine.this, component).build();
        iLocation.updateExecutionState(transformState);
      }

      iLocation.close();
    } catch (Throwable e) {
      if (logChannel != null) {
        logChannel.logError(
            "Error writing final execution state to location (non-fatal): "
                + (executionInfoLocation != null ? executionInfoLocation.getName() : "?"),
            e);
      }
    } finally {
      executionInfoClosed = true;
    }
  }

  /**
   * Map partition wall-clock times onto {@link EngineComponent} fields the GUI Metrics grid uses
   * for Duration ({@code firstRowReadDate} / {@code lastRowWrittenDate}).
   */
  private void applySliceTiming(EngineComponent component, SparkTransformMetricSlice slice) {
    long startMs = slice.getStartTimeMs();
    long endMs = slice.getEndTimeMs();
    if (startMs > 0) {
      Date start = new Date(startMs);
      component.setInitStartDate(start);
      component.setExecutionStartDate(start);
      component.setFirstRowReadDate(start);
    } else if (getExecutionStartDate() != null) {
      // Fallback for slices without timing
      component.setExecutionStartDate(getExecutionStartDate());
      component.setFirstRowReadDate(getExecutionStartDate());
    }

    if (slice.isFinished() && endMs > 0) {
      Date end = new Date(endMs);
      component.setExecutionEndDate(end);
      component.setLastRowWrittenDate(end);
    } else if (slice.isFinished() && getExecutionEndDate() != null) {
      component.setExecutionEndDate(getExecutionEndDate());
      component.setLastRowWrittenDate(getExecutionEndDate());
    }
    // While running, leave lastRowWrittenDate null so the grid ticks duration live

    long durationMs = slice.durationMs();
    if (durationMs <= 0 && startMs > 0) {
      durationMs =
          calculateDuration(component.getFirstRowReadDate(), component.getLastRowWrittenDate());
    }
    if (durationMs <= 0) {
      durationMs = calculateDuration(getExecutionStartDate(), getExecutionEndDate());
    }
    component.setExecutionDuration(durationMs);
  }

  private ComponentExecutionStatus resolveComponentStatus(SparkTransformMetricSlice slice) {
    if (isStopped() || getErrors() > 0) {
      if (slice.isFinished() || slice.getErrors() > 0) {
        return ComponentExecutionStatus.STATUS_STOPPED;
      }
    }
    if (slice.getErrors() > 0) {
      return ComponentExecutionStatus.STATUS_STOPPED;
    }
    if (slice.isFinished() || isFinished()) {
      return ComponentExecutionStatus.STATUS_FINISHED;
    }
    if (slice.isRunning() || isRunning()) {
      return ComponentExecutionStatus.STATUS_RUNNING;
    }
    return status != null ? status : ComponentExecutionStatus.STATUS_EMPTY;
  }

  protected long calculateDuration(Date startTime, Date stopTime) {
    if (startTime != null && stopTime == null) {
      return Calendar.getInstance().getTimeInMillis() - startTime.getTime();
    }
    if (startTime != null) {
      return stopTime.getTime() - startTime.getTime();
    }
    return 0L;
  }

  protected SparkSession createSparkSession() throws HopException {
    ClassLoader pluginCl = getClass().getClassLoader();
    ClassLoader previousCl = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(pluginCl);
      SparkSession session = buildSparkSession();
      // Ship project package zip to every executor (SparkFiles) when HOP_SPARK_PROJECT_PACKAGE set
      distributeProjectPackageIfConfigured(session);
      return session;
    } catch (IllegalStateException e) {
      // Surface a actionable message when classic SparkSession cannot be loaded
      throw new IllegalStateException(
          e.getMessage()
              + " Ensure the native Spark engine plugin ships spark-sql, hadoop-client-api/runtime,"
              + " and log4j under plugins/engines/spark/lib (Spark 4 loads"
              + " org.apache.spark.sql.classic.SparkSession reflectively).",
          e);
    } finally {
      Thread.currentThread().setContextClassLoader(previousCl);
    }
  }

  /**
   * Native Spark uses RDDs, accumulators, and {@code SparkContext} APIs. Databricks Spark Connect
   * sessions (cluster access mode <strong>Standard</strong> / shared, or Serverless) do not expose
   * a real SparkContext. Fail early with an actionable message.
   */
  static void requireClassicSparkContext(SparkSession session) throws HopException {
    if (session == null) {
      throw new HopException("SparkSession is null");
    }
    String sessionClass = session.getClass().getName();
    try {
      // Touches the real context; Connect client throws SparkUnsupportedOperationException.
      session.sparkContext().appName();
    } catch (Throwable t) {
      String msg = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
      if (isSparkConnectContextError(sessionClass, msg, t)) {
        throw new HopException(
            "Apache Hop Native Spark requires a classic SparkContext (RDD / accumulator APIs). "
                + "This session is Spark Connect ("
                + sessionClass
                + ") which does not expose SparkContext on Databricks "
                + "Standard access mode or Serverless compute. "
                + "Use a classic job cluster (Deploy & run with cluster field = new_cluster) or an "
                + "all-purpose cluster with access mode Dedicated (single user), not Standard/shared "
                + "or Serverless. Underlying error: "
                + msg,
            t);
      }
      throw new HopException("Unable to access SparkContext from SparkSession: " + msg, t);
    }
  }

  static boolean isSparkConnectContextError(String sessionClass, String message, Throwable t) {
    if (sessionClass != null && sessionClass.contains("connect")) {
      return true;
    }
    if (message != null) {
      String m = message.toLowerCase();
      if (m.contains("spark connect")
          || m.contains("unsupported_connect")
          || m.contains("session_spark_context")
          || m.contains("standard access mode")
          || m.contains("serverless")) {
        return true;
      }
    }
    String tn = t != null ? t.getClass().getName() : "";
    return tn.contains("SparkUnsupportedOperationException") || tn.contains("connect");
  }

  /**
   * When a Native Spark project package is configured, make it available on executors (shared path
   * or {@code SparkContext.addFile}) and re-materialize {@code PROJECT_HOME} on the driver.
   */
  private void distributeProjectPackageIfConfigured(SparkSession session) throws HopException {
    String packageUri = getVariable(SparkProjectPackage.VAR_PACKAGE_URI);
    if (StringUtils.isEmpty(packageUri)) {
      packageUri = exportProjectPackageForCluster(session);
      if (StringUtils.isEmpty(packageUri)) {
        return;
      }
      setVariable(SparkProjectPackage.VAR_PACKAGE_URI, packageUri);
      // Only for executors that do not see the project folder: the rest keep PROJECT_HOME
      setVariable(SparkProjectPackage.VAR_PACKAGE_FALLBACK, "Y");
    }
    SparkProjectPackage.distributeToCluster(session, this);
    SparkProjectPackage.ensureMaterializedOnWorker(this);
    if (logChannel != null) {
      String sparkFile = getVariable(SparkProjectPackage.VAR_PACKAGE_SPARK_FILE);
      String source = getVariable(SparkProjectPackage.VAR_PACKAGE_URI);
      if (StringUtils.isNotEmpty(sparkFile)) {
        logChannel.logBasic(
            "Distributed Spark project package for executors (SparkFiles="
                + sparkFile
                + ", source="
                + source
                + "); PROJECT_HOME="
                + getVariable("PROJECT_HOME"));
      } else {
        logChannel.logBasic(
            "Using Spark project package URI only (no SparkFiles basename): "
                + source
                + "; PROJECT_HOME="
                + getVariable("PROJECT_HOME")
                + " — workers must open this path directly");
      }
    }
  }

  /**
   * Executors on a cluster do not see the project folder of this client. When this engine created a
   * session on a cluster master for a project run, export the project (definitions and metadata) so
   * {@link SparkProjectPackage#distributeToCluster} can ship it to every executor.
   *
   * @return the exported package, or null when the executors run in this JVM, there is no project,
   *     or the session belongs to spark-submit or a parent pipeline (which ship their own package)
   */
  private String exportProjectPackageForCluster(SparkSession session) throws HopException {
    if (!sessionOwnedByThisEngine || !needsFatJar(session.sparkContext().master())) {
      return null;
    }
    String projectHome = getVariable("PROJECT_HOME");
    if (StringUtils.isEmpty(projectHome)) {
      return null;
    }
    return SparkProjectPackage.exportForCluster(projectHome, metadataProvider, this, logChannel);
  }

  private SparkSession buildSparkSession() throws HopException {
    LakeSessionPlan lakePlan = LakeSessionPlan.from(pipelineMeta, metadataProvider, this);
    if (!lakePlan.isEmpty()) {
      lakePlan.verifyClasspath(getClass().getClassLoader());
      logChannel.logBasic(
          "Lakehouse session plan formats="
              + lakePlan.getFormatsNeeded()
              + " catalogs="
              + lakePlan.getCatalogsByMetaName().keySet());
    }

    // Nested under another Native Spark pipeline: always reuse the parent's session when present.
    if (parentPipeline instanceof SparkPipelineEngine parentSpark
        && parentSpark.sparkSession != null) {
      sessionOwnedByThisEngine = false;
      SparkSession session = parentSpark.sparkSession;
      logChannel.logBasic(
          "Nested Native Spark pipeline reusing parent SparkSession (parent='"
              + (parentSpark.pipelineMeta != null ? parentSpark.pipelineMeta.getName() : "?")
              + "', version="
              + session.version()
              + ")");
      if (!lakePlan.isEmpty()) {
        lakePlan.verifyActiveSession(session, logChannel, this);
      }
      return session;
    }

    // spark-submit / existing driver: reuse the active session if present
    Option<SparkSession> active = SparkSession.getActiveSession();
    if (active.isDefined()) {
      sessionOwnedByThisEngine = false;
      SparkSession session = active.get();
      logChannel.logBasic(
          "Reusing active SparkSession (version="
              + session.version()
              + ", spark-submit or existing driver context)");
      warnIfReusedMasterDiffers(session);
      if (!lakePlan.isEmpty()) {
        lakePlan.verifyActiveSession(session, logChannel, this);
      }
      return session;
    }
    Option<SparkSession> def = SparkSession.getDefaultSession();
    if (def.isDefined()) {
      sessionOwnedByThisEngine = false;
      SparkSession session = def.get();
      logChannel.logBasic("Reusing default SparkSession (version=" + session.version() + ")");
      warnIfReusedMasterDiffers(session);
      if (!lakePlan.isEmpty()) {
        lakePlan.verifyActiveSession(session, logChannel, this);
      }
      return session;
    }

    boolean underSubmit = isRunningUnderSparkSubmit();
    String master = resolve(sparkEngineRunConfiguration.getSparkMaster());
    if (StringUtils.isEmpty(master)) {
      // Prefer master from spark-submit / SparkConf when run config leaves it blank
      String confMaster = System.getProperty(CONST_SPARK_MASTER);
      if (StringUtils.isEmpty(confMaster)) {
        try {
          SparkConf conf = new SparkConf(true);
          if (conf.contains(CONST_SPARK_MASTER)) {
            confMaster = conf.get(CONST_SPARK_MASTER);
          }
        } catch (Exception e) {
          // ignore — fall back to local
        }
      }
      if (StringUtils.isNotEmpty(confMaster)) {
        master = confMaster;
      } else {
        master = "local[*]";
        if (!underSubmit) {
          logChannel.logBasic(
              "WARNING: run configuration '"
                  + pipelineRunConfiguration.getName()
                  + "' has no Spark master and this pipeline does not run under spark-submit: it"
                  + " runs on local[*] inside this process, not on a cluster. Set the Spark master"
                  + " (for example spark://host:7077 or yarn) to run on a cluster.");
        }
      }
    }
    String appName = resolve(sparkEngineRunConfiguration.getSparkAppName());
    if (StringUtils.isEmpty(appName)) {
      appName = "Apache Hop - " + pipelineMeta.getName();
    }

    SparkSession.Builder builder = SparkSession.builder().appName(appName);

    // Under spark-submit, master is already in the conf; re-setting can still work but prefer
    // not fighting the launcher when blank was intended to inherit.
    if (!underSubmit
        || StringUtils.isNotEmpty(resolve(sparkEngineRunConfiguration.getSparkMaster()))) {
      builder = builder.master(master);
    } else if (StringUtils.isNotEmpty(master)) {
      builder = builder.master(master);
    }

    applySparkConfig(builder, "spark.driver.memory", sparkEngineRunConfiguration.getDriverMemory());
    applySparkConfig(
        builder, "spark.executor.memory", sparkEngineRunConfiguration.getExecutorMemory());
    applySparkConfig(
        builder, "spark.executor.cores", sparkEngineRunConfiguration.getExecutorCores());

    // What Hop puts in a list setting: a row of the Spark settings adds to it, see below
    Map<String, String> hopListSettings = new HashMap<>();
    // Do not set spark.jars under spark-submit — the application jar is already the fat jar.
    // Setting it again can confuse class loading.
    if (!underSubmit) {
      String fatJar = resolve(sparkEngineRunConfiguration.getFatJar());
      if (StringUtils.isEmpty(fatJar) && needsFatJar(master)) {
        // Executors on a cluster need the Hop classes: ship the cached native-provided fat jar of
        // this installation. The cluster provides Spark (on YARN: spark.yarn.archive below).
        fatJar = NativeSparkFatJar.getOrBuild(logChannel, this, true).toString();
      }
      if (StringUtils.isNotEmpty(fatJar) && needsFatJar(master)) {
        fatJar = stagedFatJar(fatJar);
        if (fatJar.startsWith(LOCAL_URL_PREFIX)) {
          // In spark.jars Spark would still copy a local: jar into every executor's work folder;
          // on the class path the executors read it where it is
          hopListSettings.put(
              "spark.executor.extraClassPath", fatJar.substring(LOCAL_URL_PREFIX.length()));
          fatJar = null;
        }
      }
      if (StringUtils.isNotEmpty(fatJar)) {
        hopListSettings.put("spark.jars", fatJar);
      }
      hopListSettings.forEach(builder::config);
    }

    // Hadoop client configuration and YARN defaults. Applied before the run configuration's Spark
    // config so explicit spark.hadoop.* / spark.yarn.* lines there still win. spark-submit already
    // puts HADOOP_CONF_DIR on the classpath and provides Spark on YARN.
    if (!underSubmit) {
      applyHadoopConfiguration(builder, master);
    }

    // Windows without winutils fails in FileOutputCommitter.setupJob when Hadoop
    // chmods the output directory. Apply before run-config extras so an explicit
    // spark.hadoop.fs.file.impl replaces this default.
    HopWindowsLocalFileSystem.applyIfNeeded(builder, logChannel);

    Set<String> configuredKeys = new HashSet<>();
    String extra = sparkEngineRunConfiguration.getSparkConfigs();
    if (StringUtils.isNotEmpty(extra)) {
      for (String line : extra.split("\\r?\\n")) {
        String trimmed = line.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("#")) {
          continue;
        }
        int eq = trimmed.indexOf('=');
        if (eq > 0) {
          String key = resolve(trimmed.substring(0, eq).trim());
          // A row replaces what Hop set, except a list such as spark.jars: that gets both
          builder.config(
              key,
              SparkSetting.merge(
                  key, hopListSettings.get(key), resolve(trimmed.substring(eq + 1).trim())));
          configuredKeys.add(key);
        }
      }
    }

    // Lakehouse: Delta/Iceberg extensions, hop_iceberg PATH catalog, LakeCatalog metadata.
    // Applied after run-config sparkConfigs so lake defaults fill gaps; explicit run-config
    // keys already set above win if the user overrode them (except catalog apply overwrites).
    if (!lakePlan.isEmpty()) {
      lakePlan.applyToBuilder(builder, this);
    }

    // Defaults for local/dev only when not already set by submit or run config extras
    if (!underSubmit
        && System.getProperty(CONST_SPARK_UI_ENABLED) == null
        && !configuredKeys.contains(CONST_SPARK_UI_ENABLED)) {
      builder.config(CONST_SPARK_UI_ENABLED, "false");
    }
    if (!underSubmit
        && System.getProperty(CONST_SPARK_SQL_SHUFFLE_PARTITIONS) == null
        && !configuredKeys.contains(CONST_SPARK_SQL_SHUFFLE_PARTITIONS)) {
      builder.config(CONST_SPARK_SQL_SHUFFLE_PARTITIONS, "4");
    }

    SparkSession session = builder.getOrCreate();
    // getOrCreate may still return a shared session under spark-submit; only claim ownership
    // when we are not nested and no prior active session existed (we already returned above).
    sessionOwnedByThisEngine = true;
    logChannel.logBasic(
        "Created SparkSession version=" + session.version() + " master=" + master + " (owned)");
    return session;
  }

  /** A path every Spark worker has, in Spark's notation. */
  private static final String LOCAL_URL_PREFIX = "local:";

  /**
   * With a staging folder, client mode stages the fat jar there too: named after its content, so it
   * is uploaded once, and the executors read it from the staging folder instead of downloading it
   * from this driver in every run. With a {@code local:} cluster URL (a folder every worker mounts)
   * Spark uses the jar where it is: no download and no copy per executor.
   */
  private String stagedFatJar(String fatJar) throws HopException {
    String stagingFolder = resolve(sparkEngineRunConfiguration.getStagingFolder());
    if (StringUtils.isEmpty(stagingFolder)) {
      return fatJar;
    }
    java.nio.file.Path jar = SparkClusterRun.localFile(fatJar);
    if (jar == null || !java.nio.file.Files.isRegularFile(jar)) {
      // Already a URL the cluster reads
      return fatJar;
    }
    ContentStaging staging =
        new ContentStaging(
            logChannel,
            new VfsStagingStore(
                this,
                sparkEngineRunConfiguration.getStagingFolder(),
                sparkEngineRunConfiguration.getStagingClusterUrl(),
                "No staging folder"));
    String url = staging.stageFatJar(jar);
    logChannel.logBasic("Executors read the fat jar from " + url);
    return url;
  }

  /**
   * Executors of {@code local} and {@code local[n]} run in this JVM and see the Hop classes. Every
   * other master, {@code local-cluster[...]} included, starts executor JVMs that need a fat jar.
   */
  static boolean needsFatJar(String master) {
    return StringUtils.isNotBlank(master) && !master.trim().matches("local(\\[[^\\]]*\\])?");
  }

  /**
   * Heuristic: spark-submit sets deploy mode / app id properties and loads SPARK_ENV / conf before
   * main().
   */
  /**
   * The cluster type says spark-submit starts the pipeline, but Hop started it: it would run on
   * local[*] in this process, where the paths of the platform don't exist.
   */
  String notStartedByThePlatform() {
    return "Run configuration '"
        + pipelineRunConfiguration.getName()
        + "' has the cluster type '"
        + SparkClusterType.SUBMITTED.getDescription()
        + "': it is for pipelines that you start with spark-submit, not Hop. To run this pipeline"
        + " on Databricks, choose the cluster type '"
        + SparkClusterType.DATABRICKS.getDescription()
        + "'; on another cluster, choose its type. To run it in this process, choose '"
        + SparkClusterType.LOCAL.getDescription()
        + "'.";
  }

  private boolean submitsTheDriver() {
    return submitsTheDriver(sparkEngineRunConfiguration, this);
  }

  /**
   * Whether a run with this configuration submits its driver to the cluster: cluster deploy mode on
   * a cluster type that has one, or Databricks. A master given as a variable says its type once it
   * is resolved.
   */
  static boolean submitsTheDriver(
      ISparkPipelineEngineRunConfiguration configuration, IVariables variables) {
    SparkClusterType type = configuration.getEffectiveClusterType();
    if (type == null) {
      type = SparkClusterType.fromMaster(variables.resolve(configuration.getSparkMaster()));
    }
    return SparkClusterType.submitsTheDriver(type, configuration.getDeployMode());
  }

  static boolean isRunningUnderSparkSubmit() {
    if (System.getProperty(SparkConst.MAIN_SPARK_DRIVER_PROPERTY) != null) {
      return true;
    }
    if (System.getenv("SPARK_ENV_LOADED") != null) {
      return true;
    }
    if (System.getProperty("spark.submit.deployMode") != null) {
      return true;
    }
    if (System.getProperty("spark.app.id") != null) {
      return true;
    }
    // spark-submit always sets spark.master before invoking main
    String master = System.getProperty(CONST_SPARK_MASTER);
    return StringUtils.isNotEmpty(master) && !master.startsWith("local");
  }

  /**
   * A session that an earlier run left in this process keeps the master, fat jar and Spark config
   * of that run. Say so when this run configuration asks for another master.
   */
  private void warnIfReusedMasterDiffers(SparkSession session) {
    String requested = resolve(sparkEngineRunConfiguration.getSparkMaster());
    String actual = session.sparkContext().master();
    if (StringUtils.isNotEmpty(requested) && !requested.trim().equals(actual)) {
      logChannel.logBasic(
          "WARNING: run configuration '"
              + pipelineRunConfiguration.getName()
              + "' asks for Spark master '"
              + requested.trim()
              + "', but this process already has a Spark session on '"
              + actual
              + "' from an earlier run. This pipeline runs on '"
              + actual
              + "' with that run's settings. Restart Hop GUI or Hop Server to switch.");
    }
  }

  /**
   * Passes the Hadoop client configuration to Spark as {@code spark.hadoop.*} and, on YARN, ships
   * the engine's own Spark jars to the containers so they run the Spark version Hop runs.
   */
  private void applyHadoopConfiguration(SparkSession.Builder builder, String master)
      throws HopException {
    boolean yarn = SparkHadoopConfiguration.isYarnMaster(master);
    List<String> folders =
        SparkHadoopConfiguration.resolveFolders(
            resolve(sparkEngineRunConfiguration.getHadoopConfDir()), yarn, System::getenv);
    if (!folders.isEmpty()) {
      Map<String, String> properties = SparkHadoopConfiguration.load(folders, logChannel);
      for (Map.Entry<String, String> property : properties.entrySet()) {
        builder.config(property.getKey(), property.getValue());
      }
    } else if (yarn) {
      logChannel.logBasic(
          "WARNING: Spark master is yarn, but no Hadoop configuration folder is set and"
              + " HADOOP_CONF_DIR / YARN_CONF_DIR are not set. The YARN client uses its defaults"
              + " (ResourceManager at 0.0.0.0:8032).");
    }
    if (yarn) {
      String configs = StringUtils.defaultString(sparkEngineRunConfiguration.getSparkConfigs());
      if (!configs.contains("spark.yarn.jars") && !configs.contains("spark.yarn.archive")) {
        java.nio.file.Path archive =
            SparkHadoopConfiguration.yarnRuntimeArchive(
                logChannel, this, SparkPipelineEngine.class);
        builder.config("spark.yarn.archive", archive.toString());
        logChannel.logBasic("YARN containers get the engine's Spark runtime from " + archive);
      }
    }
  }

  private void applySparkConfig(SparkSession.Builder builder, String key, String value) {
    String resolved = resolve(value);
    if (StringUtils.isNotEmpty(resolved)) {
      builder.config(key, resolved);
    }
  }

  @Override
  public void execute() throws HopException {
    prepareExecution();
    startThreads();
  }

  @Override
  public void waitUntilFinished() {
    while ((running || paused || readyToStart) && !(stopped || finished)) {
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    if (sparkThread != null) {
      try {
        sparkThread.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    // hop-run exits once the run is over: not before the driver it stopped is killed
    awaitClusterStop();
  }

  @Override
  public void stopAll() {
    SparkClusterRun run = clusterRun;
    synchronized (clusterStopLock) {
      setStopped(true);
      setRunning(false);
      if (run != null && clusterStopThread == null) {
        clusterStopThread = new Thread(run::kill, "hop-spark-cluster-stop");
        clusterStopThread.setDaemon(true);
        clusterStopThread.setContextClassLoader(SparkPipelineEngine.class.getClassLoader());
        clusterStopThread.start();
      }
    }
    ExecutorUtil.cleanup(metricsRefreshTimer);
    if (run != null) {
      try {
        fireExecutionStoppedListeners();
      } catch (HopException e) {
        logChannel.logError("Error firing stopped listeners", e);
      }
      return;
    }
    // Nested / reused sessions share the parent's SparkContext — never cancelAllJobs there.
    if (sparkSession != null && sessionOwnedByThisEngine) {
      try {
        sparkSession.sparkContext().cancelAllJobs();
      } catch (Exception e) {
        if (logChannel != null) {
          logChannel.logError("Error cancelling Spark jobs", e);
        }
      }
    } else if (sparkSession != null && logChannel != null) {
      logChannel.logBasic(
          "Skipping Spark job cancel for nested/reused session (pipeline='"
              + (pipelineMeta != null ? pipelineMeta.getName() : "?")
              + "')");
    }
    try {
      populateEngineMetrics();
    } catch (Exception e) {
      if (logChannel != null) {
        logChannel.logError("Error populating metrics after stop", e);
      }
    }
    stopExecutionInfoTimer();
    try {
      fireExecutionStoppedListeners();
    } catch (HopException e) {
      if (logChannel != null) {
        logChannel.logError("Error firing stopped listeners", e);
      }
    }
  }

  /** Wait for the kill of a Stop, when there is one. */
  private void awaitClusterStop() {
    Thread thread;
    synchronized (clusterStopLock) {
      thread = clusterStopThread;
    }
    if (thread == null) {
      return;
    }
    try {
      thread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Let go of the VFS namespace of this run, once and by the key it was taken with. */
  private synchronized void releaseVfsNamespace() {
    if (vfsNamespace != null) {
      HopVfsNamespaces.release(vfsNamespaceProvider);
      vfsNamespace = null;
      vfsNamespaceProvider = null;
    }
  }

  @Override
  public void cleanup() {
    releaseVfsNamespace();
    ExecutorUtil.cleanup(metricsRefreshTimer);
    ExecutorUtil.cleanup(executionInfoTimer);
    if (sparkSession != null && metricsListener != null) {
      // Shared / nested sessions keep running: never leave a stale listener behind
      metricsListener.removeFrom(sparkSession.sparkContext());
      metricsListener = null;
    }
    if (sparkSession != null) {
      try {
        // Only stop sessions this engine created. Nested Pipeline Executor children and
        // spark-submit drivers must leave the shared SparkSession alone.
        if (sessionOwnedByThisEngine) {
          String master =
              sparkEngineRunConfiguration != null
                  ? resolve(sparkEngineRunConfiguration.getSparkMaster())
                  : "";
          if (master != null && master.startsWith("local")) {
            logChannel.logBasic(
                "Stopping owned local SparkSession for pipeline '"
                    + (pipelineMeta != null ? pipelineMeta.getName() : "?")
                    + "'");
            sparkSession.stop();
          }
        } else if (logChannel != null) {
          logChannel.logDetailed(
              "Leaving shared SparkSession running after nested/reused pipeline '"
                  + (pipelineMeta != null ? pipelineMeta.getName() : "?")
                  + "'");
        }
      } catch (Exception e) {
        if (logChannel != null) {
          logChannel.logError("Error stopping SparkSession", e);
        }
      } finally {
        sparkSession = null;
      }
    }
  }

  /** Whether this engine owns (created) the SparkSession and may stop it. */
  boolean isSessionOwnedByThisEngine() {
    return sessionOwnedByThisEngine;
  }

  @Override
  public EngineCompatibility supports(IPlugin transformPlugin) {
    if (transformPlugin == null) {
      return EngineCompatibility.unknown();
    }
    String[] ids = transformPlugin.getIds();
    if (ids != null) {
      for (String id : ids) {
        String ban = HopPipelineMetaToSparkConverter.HARD_BANNED_PLUGIN_IDS.get(id);
        if (ban != null) {
          return EngineCompatibility.unsupported(ban);
        }
        if (HopPipelineMetaToSparkConverter.EXPLICIT_HANDLER_PLUGIN_IDS.contains(id)
            || SparkVerifiedTransforms.PLUGIN_IDS.contains(id)) {
          return EngineCompatibility.supported();
        }
      }
    }
    // Not verified either way: generic mapPartitions may still work
    return EngineCompatibility.unknown();
  }

  /**
   * The once-per-run work of the transforms (truncate a table, create or change it ...), on the
   * driver before the job starts, so the partitions don't each do it. Their names travel to the
   * partitions in {@link Const#INTERNAL_VARIABLE_PIPELINE_PREPARED_ONCE_TRANSFORMS}.
   */
  void prepareTransformsOnce() throws HopException {
    List<String> prepared =
        TransformPrepareOnce.prepareOnDriver(
            pipelineMeta,
            HopPipelineMetaToSparkConverter.collectActiveTransforms(pipelineMeta),
            this,
            metadataProvider,
            new LoggingObject("spark-prepare-once"));
    setVariable(
        Const.INTERNAL_VARIABLE_PIPELINE_PREPARED_ONCE_TRANSFORMS,
        TransformPrepareOnce.preparedOnDriverValue(prepared));
    if (!prepared.isEmpty()) {
      logChannel.logBasic("Prepared on the driver, once for the whole run: " + prepared);
    }
  }

  @Override
  public EngineMetrics getEngineMetrics() {
    return engineMetrics;
  }

  @Override
  public EngineMetrics getEngineMetrics(String componentName, int copyNr) {
    EngineMetrics em = new EngineMetrics();
    em.setStartDate(engineMetrics.getStartDate());
    em.setEndDate(engineMetrics.getEndDate());
    for (IEngineComponent component : engineMetrics.getComponents()) {
      if (componentName != null && !component.getName().equalsIgnoreCase(componentName)) {
        continue;
      }
      if (copyNr >= 0 && component.getCopyNr() != copyNr) {
        continue;
      }
      em.addComponent(component);
      for (IEngineMetric metric : engineMetrics.getMetricsList()) {
        Long value = engineMetrics.getComponentMetric(component, metric);
        if (value != null) {
          em.setComponentMetric(component, metric, value);
        }
      }
      Boolean running = engineMetrics.getComponentRunningMap().get(component);
      if (running != null) {
        em.setComponentRunning(component, running);
      }
      String componentStatus = engineMetrics.getComponentStatusMap().get(component);
      if (componentStatus != null) {
        em.setComponentStatus(component, componentStatus);
      }
      String speed = engineMetrics.getComponentSpeedMap().get(component);
      if (speed != null) {
        em.setComponentSpeed(component, speed);
      }
    }
    return em;
  }

  @Override
  public Result getResult() {
    Result result = new Result();
    result.setNrErrors(errors);
    result.setResult(errors == 0);
    result.setStopped(isStopped());
    result.setLogChannelId(getLogChannelId());
    // Roll up lines from engine metrics when available
    long linesRead = 0;
    long linesWritten = 0;
    long linesInput = 0;
    long linesOutput = 0;
    for (IEngineComponent component : engineMetrics.getComponents()) {
      linesRead += nullToZero(engineMetrics.getComponentMetric(component, Pipeline.METRIC_READ));
      linesWritten +=
          nullToZero(engineMetrics.getComponentMetric(component, Pipeline.METRIC_WRITTEN));
      linesInput += nullToZero(engineMetrics.getComponentMetric(component, Pipeline.METRIC_INPUT));
      linesOutput +=
          nullToZero(engineMetrics.getComponentMetric(component, Pipeline.METRIC_OUTPUT));
    }
    result.setNrLinesRead(linesRead);
    result.setNrLinesWritten(linesWritten);
    result.setNrLinesInput(linesInput);
    result.setNrLinesOutput(linesOutput);
    return result;
  }

  private static long nullToZero(Long value) {
    return value == null ? 0L : value;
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
  public boolean hasHaltedComponents() {
    return hasHaltedComponents;
  }

  @Override
  public String getComponentLogText(String componentName, int copyNr) {
    return "";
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
      if (component.getName().equalsIgnoreCase(name) && component.getCopyNr() == copyNr) {
        return component;
      }
    }
    return null;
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
        "Retrieving component output is not supported by the native Spark pipeline engine");
  }

  @Override
  public boolean isSafeModeEnabled() {
    return false;
  }

  @Override
  public IRowSet findRowSet(
      String fromTransformName,
      int fromTransformCopy,
      String toTransformName,
      int toTransformCopy) {
    return null;
  }

  @Override
  public void pipelineCompleted() throws HopException {
    stopExecutionInfoTimer();
    cleanup();
  }

  // --- listeners ---

  @Override
  public void addExecutionStartedListener(
      IExecutionStartedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionStartedListeners.add(listener);
  }

  @Override
  public void removeExecutionStartedListener(
      IExecutionStartedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionStartedListeners.remove(listener);
  }

  @Override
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

  @Override
  public void addExecutionFinishedListener(
      IExecutionFinishedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionFinishedListeners.add(listener);
  }

  @Override
  public void removeExecutionFinishedListener(
      IExecutionFinishedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionFinishedListeners.remove(listener);
  }

  @Override
  public void firePipelineExecutionFinishedListeners() throws HopException {
    fireExecutionFinishedListeners();
  }

  @Override
  public void fireExecutionFinishedListeners() throws HopException {
    synchronized (executionFinishedListeners) {
      for (IExecutionFinishedListener<IPipelineEngine<PipelineMeta>> listener :
          executionFinishedListeners) {
        listener.finished(this);
      }
    }
    // As the local engine: the end of the run, then its completion once everything is done.
    // Once per run, also when the listeners are fired again from outside
    if (finishExtensionPointsFired.compareAndSet(false, true)) {
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineFinish.id, this);
      ExtensionPointHandler.callExtensionPoint(
          logChannel, this, HopExtensionPoint.PipelineCompleted.id, this);
    }
  }

  /** Whether this run fired PipelineFinish and PipelineCompleted. */
  private final AtomicBoolean finishExtensionPointsFired = new AtomicBoolean(false);

  @Override
  public void addExecutionStoppedListener(
      IExecutionStoppedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionStoppedListeners.add(listener);
  }

  @Override
  public void removeExecutionStoppedListener(
      IExecutionStoppedListener<IPipelineEngine<PipelineMeta>> listener) {
    executionStoppedListeners.remove(listener);
  }

  @Override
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

  @Override
  public <Store extends IExecutionDataSamplerStore, Sampler extends IExecutionDataSampler<Store>>
      void addExecutionDataSampler(Sampler sampler) {
    dataSamplers.add(sampler);
  }

  // --- logging object ---

  @Override
  public String getObjectName() {
    return pipelineMeta != null ? pipelineMeta.getName() : SparkConst.PLUGIN_NAME;
  }

  @Override
  public String getFilename() {
    return pipelineMeta != null ? pipelineMeta.getFilename() : null;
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
    return logChannel != null && logChannel.isForcingSeparateLogging();
  }

  @Override
  public String getLogChannelId() {
    return logChannel != null ? logChannel.getLogChannelId() : null;
  }

  @Override
  public ILogChannel getLogChannel() {
    return logChannel;
  }

  @Override
  public void setLogChannel(ILogChannel log) {
    this.logChannel = log;
  }

  @Override
  public void setParent(ILoggingObject parent) {
    this.parent = parent;
  }

  @Override
  public ILoggingObject getParent() {
    return parent;
  }

  // --- parameters ---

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

  @Override
  public void activateParameters(IVariables variables) {
    namedParams.activateParameters(variables);
  }

  // --- getters / setters ---

  @Override
  public PipelineMeta getPipelineMeta() {
    return pipelineMeta;
  }

  @Override
  public void setPipelineMeta(PipelineMeta pipelineMeta) {
    this.pipelineMeta = pipelineMeta;
  }

  @Override
  public String getPluginId() {
    return pluginId;
  }

  @Override
  public void setPluginId(String pluginId) {
    this.pluginId = pluginId;
  }

  @Override
  public void setPipelineRunConfiguration(PipelineRunConfiguration pipelineRunConfiguration) {
    this.pipelineRunConfiguration = pipelineRunConfiguration;
  }

  @Override
  public PipelineRunConfiguration getPipelineRunConfiguration() {
    return pipelineRunConfiguration;
  }

  @Override
  public PipelineEngineCapabilities getEngineCapabilities() {
    return engineCapabilities;
  }

  @Override
  public boolean isPreparing() {
    return preparing;
  }

  @Override
  public boolean isReadyToStart() {
    return readyToStart;
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  @Override
  public boolean isFinished() {
    return finished;
  }

  @Override
  public boolean isStopped() {
    return stopped;
  }

  @Override
  public boolean isPaused() {
    return paused;
  }

  @Override
  public int getErrors() {
    return errors;
  }

  @Override
  public void setMetadataProvider(IHopMetadataProvider metadataProvider) {
    this.metadataProvider = metadataProvider;
  }

  @Override
  public IHopMetadataProvider getMetadataProvider() {
    return metadataProvider;
  }

  @Override
  public void setLogLevel(LogLevel logLevel) {
    this.logLevel = logLevel;
    if (logChannel != null) {
      logChannel.setLogLevel(logLevel);
    }
  }

  @Override
  public LogLevel getLogLevel() {
    return logLevel;
  }

  @Override
  public void setPreview(boolean preview) {
    this.preview = preview;
  }

  @Override
  public boolean isPreview() {
    return preview;
  }

  @Override
  public void setPreviousResult(Result previousResult) {
    this.previousResult = previousResult;
  }

  @Override
  public Result getPreviousResult() {
    return previousResult;
  }

  @Override
  public Date getExecutionStartDate() {
    return executionStartDate;
  }

  @Override
  public Date getExecutionEndDate() {
    return executionEndDate;
  }

  @Override
  public void addActiveSubPipeline(String transformName, IPipelineEngine executorPipeline) {
    activeSubPipelines.put(transformName, executorPipeline);
  }

  @Override
  public IPipelineEngine getActiveSubPipeline(String subPipelineName) {
    return activeSubPipelines.get(subPipelineName);
  }

  @Override
  public void addActiveSubWorkflow(
      String subWorkflowName, IWorkflowEngine<WorkflowMeta> subWorkflow) {
    activeSubWorkflows.put(subWorkflowName, subWorkflow);
  }

  @Override
  public IWorkflowEngine<WorkflowMeta> getActiveSubWorkflow(String subWorkflowName) {
    return activeSubWorkflows.get(subWorkflowName);
  }

  @Override
  public void setInternalHopVariables(IVariables var) {
    var.setVariable(
        Const.INTERNAL_VARIABLE_PIPELINE_NAME,
        Const.NVL(pipelineMeta != null ? pipelineMeta.getName() : "", ""));
    var.setVariable(
        Const.INTERNAL_VARIABLE_PIPELINE_ID,
        logChannel != null ? logChannel.getLogChannelId() : "");
  }

  @Override
  public void setContainerId(String containerId) {
    this.containerId = containerId;
  }

  @Override
  public String getContainerId() {
    return containerId;
  }

  @Override
  public String getStatusDescription() {
    return statusDescription;
  }

  @Override
  public Map<String, Object> getExtensionDataMap() {
    return extensionDataMap;
  }

  @Override
  public IPipelineEngine getParentPipeline() {
    return parentPipeline;
  }

  @Override
  public void setParentPipeline(IPipelineEngine parentPipeline) {
    this.parentPipeline = parentPipeline;
  }

  @Override
  public IWorkflowEngine<WorkflowMeta> getParentWorkflow() {
    return parentWorkflow;
  }

  @Override
  public void setParentWorkflow(IWorkflowEngine<WorkflowMeta> parentWorkflow) {
    this.parentWorkflow = parentWorkflow;
  }

  @Override
  public boolean isFeedbackShown() {
    return false;
  }

  @Override
  public int getFeedbackSize() {
    return 0;
  }

  public ComponentExecutionStatus getStatus() {
    return status;
  }

  /** Exposed for tests. */
  public Dataset<Row> getResultDataset() {
    return resultDataset;
  }
}
