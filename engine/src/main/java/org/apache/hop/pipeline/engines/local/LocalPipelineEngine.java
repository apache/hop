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

package org.apache.hop.pipeline.engines.local;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.Const;
import org.apache.hop.core.IExtensionData;
import org.apache.hop.core.Result;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.map.DatabaseConnectionMap;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.parameters.INamedParameters;
import org.apache.hop.core.util.ExecutorUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.ExecutionBuilder;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateBuilder;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.caching.BaseCachingExecutionInfoLocation;
import org.apache.hop.execution.caching.CacheEntry;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.execution.profiling.ExecutionDataProfile;
import org.apache.hop.execution.sampler.ExecutionDataSamplerMeta;
import org.apache.hop.execution.sampler.IExecutionDataSampler;
import org.apache.hop.execution.sampler.IExecutionDataSamplerStore;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.BufferDeadlockRisk;
import org.apache.hop.pipeline.analysis.PipelineBufferDeadlockAnalyzer;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineCapabilities;
import org.apache.hop.pipeline.engine.PipelineEnginePlugin;
import org.apache.hop.pipeline.source.ISplittableSource;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.transform.IRowListener;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;

@PipelineEnginePlugin(
    id = "Local",
    name = "Hop local pipeline engine",
    description = "Executes your pipeline locally in a multi-threaded fashion")
public class LocalPipelineEngine extends Pipeline implements IPipelineEngine<PipelineMeta> {
  private static final String CONST_NON_FATAL = " (non-fatal)";

  private PipelineEngineCapabilities engineCapabilities = new LocalPipelineEngineCapabilities();

  private ExecutionInfoLocation executionInfoLocation;

  void setExecutionInfoLocation(ExecutionInfoLocation executionInfoLocation) {
    this.executionInfoLocation = executionInfoLocation;
  }

  /**
   * Held while the execution information is written: by a timer tick and by the final save and
   * close. It is never the engine itself. A save can take as long as the location needs, and the
   * transforms (finished listeners) and the GUI (stop) wait on the engine.
   */
  private final Object executionInfoLock = new Object();

  /** Guards the timer fields only. It is never held while writing to the location. */
  private final Object executionInfoTimerLock = new Object();

  private Timer transformExecutionInfoTimer;
  private TimerTask transformExecutionInfoTimerTask;
  private final AtomicInteger executionInfoLastLogLineNr = new AtomicInteger(0);
  private boolean executionInfoStoppedListenerRegistered;

  private Map<String, List<IExecutionDataSamplerStore>> samplerStoresMap;

  public LocalPipelineEngine() {
    super();
    setDefaultRunConfiguration();
  }

  public LocalPipelineEngine(PipelineMeta pipelineMeta) {
    super(pipelineMeta);
    setDefaultRunConfiguration();
  }

  public LocalPipelineEngine(
      PipelineMeta pipelineMeta, IVariables variables, ILoggingObject parent) {
    super(pipelineMeta, variables, parent);
    setDefaultRunConfiguration();
  }

  public <Parent extends IVariables & INamedParameters> LocalPipelineEngine(
      Parent parent, String name, String filename, IHopMetadataProvider metadataProvider)
      throws HopException {
    super(parent, name, filename, metadataProvider);
    setDefaultRunConfiguration();
  }

  @Override
  public IPipelineEngineRunConfiguration createDefaultPipelineEngineRunConfiguration() {
    return new LocalPipelineRunConfiguration();
  }

  private void setDefaultRunConfiguration() {
    setPipelineRunConfiguration(
        new PipelineRunConfiguration(
            "local",
            "",
            "",
            new ArrayList<>(),
            createDefaultPipelineEngineRunConfiguration(),
            null,
            false));
  }

  /**
   * Risks found during configure; logged after {@code super.prepareExecution()} creates the log.
   */
  private List<BufferDeadlockRisk> pendingBufferDeadlockRisks = List.of();

  private boolean pendingBufferDeadlockMitigated;

  /**
   * Runs the buffer-deadlock analyzer when detection is enabled (default) and optionally configures
   * minimal spill hops when mitigation is enabled. Must run before {@code super.prepareExecution()}
   * so rowset allocation sees the spill hop set. Logging is deferred until the pipeline log channel
   * exists.
   */
  private void configureBufferDeadlockHandling(LocalPipelineRunConfiguration config) {
    // Reset so nested/reused engines do not keep a previous spill set
    setBufferDeadlockSpillHops(Set.of());
    completionSpillHops = Set.of();
    sharedBufferInputs = Map.of();
    setBufferDeadlockSpillDirectory(null);
    overflowLimits = null;
    pendingBufferDeadlockRisks = List.of();
    pendingBufferDeadlockMitigated = false;

    // Single-threaded execution uses unbounded queues, not bounded inter-thread buffers.
    if (getPipelineType() == PipelineMeta.PipelineType.SingleThreaded) {
      return;
    }

    boolean detect = config.isDetectBufferDeadlocks();
    boolean mitigate = config.isMitigateBufferDeadlocks();
    if (!detect && !mitigate) {
      return;
    }

    final var plan = PipelineBufferDeadlockAnalyzer.plan(getPipelineMeta(), this);
    if (detect) {
      pendingBufferDeadlockRisks = plan.risks();
    }
    if (mitigate) {
      if (config.isBufferDeadlockEagerSpill()) {
        setBufferDeadlockSpillHops(PipelineBufferDeadlockAnalyzer.collectSpillHops(plan.risks()));
      } else {
        overflowLimits =
            new AdaptiveRowSet.Limits(
                resolveBufferLimit(
                    config.getBufferDeadlockBatchRows(),
                    LocalPipelineRunConfiguration.DEFAULT_BUFFER_DEADLOCK_BATCH_ROWS,
                    1,
                    Integer.MAX_VALUE),
                resolveBufferLimit(
                    config.getBufferDeadlockMaxRows(),
                    LocalPipelineRunConfiguration.DEFAULT_BUFFER_DEADLOCK_MAX_ROWS,
                    0,
                    Integer.MAX_VALUE),
                resolveBufferLimit(
                    config.getBufferDeadlockCreditRows(),
                    LocalPipelineRunConfiguration.DEFAULT_BUFFER_DEADLOCK_CREDIT_ROWS,
                    0,
                    Integer.MAX_VALUE),
                resolveBufferLimit(
                    config.getBufferDeadlockLowWaterPercent(),
                    LocalPipelineRunConfiguration.DEFAULT_BUFFER_DEADLOCK_LOW_WATER_PERCENT,
                    0,
                    99));
        // A transform polling completion before its first read cannot register a row wait.
        completionSpillHops = plan.completionHops();
        sharedBufferInputs = plan.sharedInputs();
        setBufferDeadlockSpillHops(plan.observationHops());
      }
      pendingBufferDeadlockMitigated = !getBufferDeadlockSpillHops().isEmpty();
      String dir = resolve(Const.NVL(config.getBufferDeadlockSpillDirectory(), ""));
      setBufferDeadlockSpillDirectory(dir);
    }
  }

  private int resolveBufferLimit(
      final String expression, final int defaultValue, final int minimum, final int maximum) {
    final int value =
        Const.toInt(StringUtils.trim(resolve(Const.NVL(expression, ""))), defaultValue);
    return value >= minimum && value <= maximum ? value : defaultValue;
  }

  private void logPendingBufferDeadlockRisks(LocalPipelineRunConfiguration config) {
    if (!pendingBufferDeadlockRisks.isEmpty()) {
      log.logMinimal(
          "Detected " + pendingBufferDeadlockRisks.size() + " possible buffer deadlock risk(s).");
      for (BufferDeadlockRisk risk : pendingBufferDeadlockRisks) {
        log.logMinimal(risk.formatMessage());
      }
      if (!config.isMitigateBufferDeadlocks()) {
        log.logMinimal(
            "Mitigation is disabled: this pipeline may hang on large data. Enable 'Mitigate "
                + "buffer deadlocks' on the local run configuration to spill recommended hops to "
                + "disk automatically.");
      }
    }
    if (pendingBufferDeadlockMitigated) {
      final int selected = getBufferDeadlockSpillHops().size();
      final int eager = overflowLimits == null ? selected : completionSpillHops.size();
      log.logDetailed(
          "Buffer deadlock mitigation: watching "
              + (selected - eager)
              + " hop(s), eager spill enabled for "
              + eager
              + " hop(s).");
    }
    pendingBufferDeadlockRisks = List.of();
    pendingBufferDeadlockMitigated = false;
  }

  @Override
  @SuppressWarnings("deprecation")
  protected List<SourceSplit> planSourceSplits(TransformMeta transform, int copies)
      throws HopException {
    if (copies <= 1
        || isPreview()
        || getPipelineType() != PipelineMeta.PipelineType.Normal
        || transform.isPartitioned()
        || !(transform.getTransform() instanceof ISplittableSource source)
        || !getPipelineMeta().findPreviousTransforms(transform).isEmpty()) {
      return List.of();
    }
    final var splits = source.planSourceSplits(getPipelineMeta(), transform, this, copies);
    return splits.size() == copies ? splits : List.of();
  }

  @Override
  public void prepareExecution() throws HopException {
    if (!(pipelineRunConfiguration.getEngineRunConfiguration()
        instanceof LocalPipelineRunConfiguration config)) {
      throw new HopException(
          "A local pipeline execution expects a local pipeline configuration, not an instance of"
              + " class "
              + pipelineRunConfiguration.getEngineRunConfiguration().getClass().getName());
    }

    int sizeRowsSet = Const.toInt(resolve(config.getRowSetSize()), Const.ROWS_IN_ROWSET);
    setRowSetSize(sizeRowsSet);
    setSafeModeEnabled(config.isSafeModeEnabled());
    setSortingTransformsTopologically(config.isSortingTransformsTopologically());
    setGatheringMetrics(config.isGatheringMetrics());
    setFeedbackShown(config.isFeedbackShown());
    setFeedbackSize(Const.toInt(resolve(config.getFeedbackSize()), Const.ROWS_UPDATE));
    setLockFreeRowSets(config.isLockFreeRowSets());

    // Buffer deadlock detection / optional minimal spill (classic local engine only)
    //
    configureBufferDeadlockHandling(config);
    setInlineChainingEnabled(
        config.isEnableInlineChaining() && pendingBufferDeadlockRisks.isEmpty());
    setInlineHandoffBatchSize(config.getInlineHandoffBatchSize());

    // See if we need to enable transactions...
    //
    IExtensionData parentExtensionData = getParentPipeline();
    if (parentExtensionData == null) {
      parentExtensionData = getParentWorkflow();
    }
    String connectionGroup = null;
    if (parentExtensionData != null) {
      connectionGroup =
          (String) parentExtensionData.getExtensionDataMap().get(Const.CONNECTION_GROUP);
    }

    // Create a new transaction group?
    //
    if (config.isTransactional() && connectionGroup == null) {
      // Store a value in the parent...
      //
      connectionGroup = getPipelineMeta().getName() + " - " + UUID.randomUUID();

      // We also need to commit/rollback at the end of this pipeline...
      // We only do this when we created a new group.  Never in a child
      //
      addExecutionFinishedListener(
          pipeline -> {
            try {
              String group = (String) pipeline.getExtensionDataMap().get(Const.CONNECTION_GROUP);
              List<Database> databases = DatabaseConnectionMap.getInstance().getDatabases(group);
              Result result = pipeline.getResult();
              for (Database database : databases) {
                // All fine?  Commit!
                //
                try {
                  if (result.isResult() && !result.isStopped() && result.getNrErrors() == 0) {
                    try {
                      database.commit(true);
                      pipeline
                          .getLogChannel()
                          .logBasic(
                              "All transactions of database connection '"
                                  + database.getDatabaseMeta().getName()
                                  + "' were committed at the end of the pipeline!");
                    } catch (HopDatabaseException e) {
                      throw new HopException(
                          "Error committing database connection "
                              + database.getDatabaseMeta().getName(),
                          e);
                    }
                  } else {
                    try {
                      database.rollback(true);
                      pipeline
                          .getLogChannel()
                          .logBasic(
                              "All transactions of database connection '"
                                  + database.getDatabaseMeta().getName()
                                  + "' were rolled back at the end of the pipeline!");
                    } catch (HopDatabaseException e) {
                      throw new HopException(
                          "Error rolling back database connection "
                              + database.getDatabaseMeta().getName(),
                          e);
                    }
                  }
                } finally {
                  // Always close connection!
                  try {
                    database.closeConnectionOnly();
                    pipeline
                        .getLogChannel()
                        .logDebug(
                            "Database connection '"
                                + database.getDatabaseMeta().getName()
                                + "' closed successfully!");
                  } catch (HopDatabaseException hde) {
                    pipeline
                        .getLogChannel()
                        .logError(
                            "Error disconnecting from database - closeConnectionOnly failed:"
                                + Const.CR
                                + hde.getMessage());
                    pipeline.getLogChannel().logError(Const.getStackTracker(hde));
                  }
                }
                // Definitely remove the connection reference the connections map
                DatabaseConnectionMap.getInstance().removeConnection(group, null, database);
              }
            } catch (Exception e) {
              log.logError("Error finishing database handling of the transactional pipeline" + e);
            }
          });
    }

    // Signal that we're dealing with a connection group
    // We'll have extension points to pass the connection group down the hierarchy: workflow -
    // action - pipeline - transform - database
    //
    if (connectionGroup != null && getExtensionDataMap() != null) {
      // Set the connection group for this pipeline
      //
      getExtensionDataMap().put(Const.CONNECTION_GROUP, connectionGroup);
    }

    try {
      super.prepareExecution();
    } catch (Throwable e) {
      recordFailedPreparation();
      throw e;
    }

    // Preparation can still fail after transforms acquired their resources in init().
    try (final var scope = ExecutionContexts.activate(getLogChannelId())) {
      // The log channel is available now that super.prepareExecution() completed.
      logPendingBufferDeadlockRisks(config);
      lookupExecutionInformationLocation();
      registerPipelineExecutionInformation();
      addTransformExecutionSamplers();
    } catch (Throwable e) {
      // Record before notifying completion: listeners must see the failed result.
      try {
        flagPreparationFailure(e);
      } catch (Throwable cleanupFailure) {
        if (cleanupFailure != e) {
          e.addSuppressed(cleanupFailure);
        }
      }
      try {
        disposeInitializedTransforms();
      } catch (Throwable cleanupFailure) {
        if (cleanupFailure != e) {
          e.addSuppressed(cleanupFailure);
        }
      }
      try {
        fireExecutionFinishedListeners();
      } catch (Throwable listenerException) {
        if (listenerException != e) {
          e.addSuppressed(listenerException);
        }
        log.logError(
            "Error firing the execution finished listeners after a failed preparation",
            listenerException);
      } finally {
        setFinished(true);
      }
      throw e;
    }
  }

  /**
   * A pipeline that fails to prepare or to initialize its transforms never gets to the point where
   * it registers at its execution information location. Register it now, with its final state and
   * the failure, so the failed run can be found there too. Never throws.
   */
  private void recordFailedPreparation() {
    if (executionInfoLocation != null) {
      // Already registered: the failure came later than that
      return;
    }
    try {
      lookupExecutionInformationLocation();
      if (executionInfoLocation == null) {
        return;
      }
      registerPipelineExecutionInformation();
      if (getExecutionEndDate() == null) {
        // It's over: without an end date the state would look like a run that went quiet
        setExecutionEndDate(new Date());
      }
      synchronized (executionInfoLock) {
        saveFinalExecutionInfoAndClose();
      }
    } catch (Throwable e) {
      log.logError(
          "Unable to register the failed pipeline at the execution information location"
              + CONST_NON_FATAL,
          e);
      executionInfoLocation = null;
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
      // Register the execution at this location
      // This adds metadata, variables, parameters, ...
      executionInfoLocation
          .getExecutionInfoLocation()
          .registerExecution(ExecutionBuilder.fromExecutor(this).build());
      markSingleWriter(executionInfoLocation.getExecutionInfoLocation(), getLogChannelId());

      // Also register an execution node for every transform
      //
      if (getTransforms() != null) {
        for (TransformMetaDataCombi c : getTransforms()) {
          executionInfoLocation
              .getExecutionInfoLocation()
              .registerExecution(ExecutionBuilder.fromTransform(this, c.transform).build());
        }
      }
    }
  }

  public void addTransformExecutionSamplers() throws HopException {
    if (executionInfoLocation == null) {
      return;
    }
    // No data profile to work with
    //
    String profileName = resolve(pipelineRunConfiguration.getExecutionDataProfileName());
    if (StringUtils.isEmpty(profileName)) {
      return;
    }

    ExecutionDataProfile profile =
        metadataProvider.getSerializer(ExecutionDataProfile.class).load(profileName);
    if (profile == null) {
      log.logError("Unable to find data profile '" + profileName + "' (non-fatal)");
      return;
    }

    List<IExecutionDataSampler> samplers = new ArrayList<>();
    samplers.addAll(profile.getSamplers());
    samplers.addAll(dataSamplers);

    // Nothing to sample
    //
    if (samplers.isEmpty()) {
      return;
    }
    profile.applyLimits(samplers, this);

    samplerStoresMap = new HashMap<>();

    // Attach all the samplers to all the transform copies.
    //
    for (TransformMetaDataCombi combi : getTransforms()) {
      List<IExecutionDataSamplerStore> samplerStores = new ArrayList<>();
      samplerStoresMap.put(combi.transformName, samplerStores);

      for (IExecutionDataSampler<?> sampler : samplers) {
        // Create a sampler store for the sampler
        //
        boolean firstTransform = pipelineMeta.findPreviousTransforms(combi.transformMeta).isEmpty();
        boolean lastTransform = pipelineMeta.findNextTransforms(combi.transformMeta).isEmpty();

        ExecutionDataSamplerMeta samplerMeta =
            new ExecutionDataSamplerMeta(
                combi.transformName,
                Integer.toString(combi.copy),
                combi.transform.getLogChannelId(),
                firstTransform,
                lastTransform);

        IExecutionDataSamplerStore samplerStore = sampler.createSamplerStore(samplerMeta);

        // Don't ask the transforms for their fields: the samplers take the layout from the rows
        // they sample. Asking can run the work of a transform an extra time, for example the SQL
        // of a Table Input on SQL Server, inserts and procedure calls included. See #9036.
        //
        samplerStore.init(this, null, null);
        IRowListener rowListener = samplerStore.createRowListener(sampler);

        // Keep the stores and samplers safe. We'll need them later on.
        //
        samplerStores.add(samplerStore);

        combi.transform.addRowListener(rowListener);
      }
    }

    // The sampling buffers will fill up automatically now during execution
    // We start the timer tasks which periodically send the data to the location in execute().
  }

  @Override
  public void startThreads() throws HopException {
    // Add a timer to send sampler information to the execution info location
    //
    startTransformExecutionInfoTimer();

    // Start execution of the pipeline
    //
    try {
      super.startThreads();
    } catch (Exception e) {
      stopTransformExecutionInfoTimer();
      throw e;
    }

    // Make sure to kill the timer when this pipeline is finished.
    // We do this with an extension point.
  }

  @Override
  public void waitUntilFinished() {
    super.waitUntilFinished();
  }

  @Override
  public void stopAll() {
    super.stopAll();
    // safeStop() only cancels the timer. A single-threaded child (a mapping, the Kafka consumer,
    // a Beam or Spark worker) never reaches pipelineCompleted(), so the location is closed here.
    // A normal pipeline sets finished and the end date after its transforms stop, and
    // pipelineCompleted() stores that terminal state. Closing here would drop it.
    if (getPipelineType() == PipelineMeta.PipelineType.SingleThreaded) {
      stopTransformExecutionInfoTimer();
    }
  }

  public void startTransformExecutionInfoTimer() throws HopException {
    synchronized (executionInfoTimerLock) {
      scheduleTransformExecutionInfoTimer();
    }
  }

  private void scheduleTransformExecutionInfoTimer() throws HopException {
    if (executionInfoLocation == null) {
      return;
    }

    if (!executionInfoStoppedListenerRegistered) {
      addExecutionStoppedListener(e -> cancelTransformExecutionInfoTimer());
      executionInfoStoppedListenerRegistered = true;
    }
    cancelTransformExecutionInfoTimer();

    final ExecutionDataProfile dataProfile;

    // No data profile to work with
    //
    String profileName = resolve(pipelineRunConfiguration.getExecutionDataProfileName());
    if (StringUtils.isNotEmpty(profileName)) {
      dataProfile = metadataProvider.getSerializer(ExecutionDataProfile.class).load(profileName);
      if (dataProfile == null) {
        log.logError("Unable to find data profile '" + profileName + "' (non-fatal)");
      }
    } else {
      dataProfile = null;
    }

    long delay = Const.toLong(resolve(executionInfoLocation.getDataLoggingDelay()), 2000L);
    long interval = Const.toLong(resolve(executionInfoLocation.getDataLoggingInterval()), 5000L);

    final IExecutionInfoLocation iLocation = executionInfoLocation.getExecutionInfoLocation();
    transformExecutionInfoTimerTask =
        new TimerTask() {
          @Override
          public void run() {
            // Not the engine lock: a slow location would block the transforms from finishing
            // and the GUI from stopping the pipeline. stopTransformExecutionInfoTimer() waits on
            // this lock for a running tick before the final save and close.
            synchronized (executionInfoLock) {
              if (executionInfoLocation == null) {
                return;
              }
              // Sample rows and execution state are written independently so a conversion error
              // on sampled data cannot skip the state update (and hide the real exception).
              //
              if (dataProfile != null) {
                try {
                  ExecutionDataBuilder dataBuilder =
                      ExecutionDataBuilder.fromAllTransformData(
                          LocalPipelineEngine.this, samplerStoresMap, false);
                  iLocation.registerData(dataBuilder.build());
                } catch (Exception e) {
                  log.logError(
                      "Warning: unable to register execution data at location "
                          + executionInfoLocation.getName()
                          + CONST_NON_FATAL,
                      e);
                }
              }

              try {
                writeExecutionInfoState(iLocation);
              } catch (Exception e) {
                log.logError(
                    "Warning: unable to register execution state at location "
                        + executionInfoLocation.getName()
                        + CONST_NON_FATAL,
                    e);
              }
            }
          }
        };

    // Schedule the task to run regularly
    //
    transformExecutionInfoTimer = new Timer();
    transformExecutionInfoTimer.schedule(transformExecutionInfoTimerTask, delay, interval);
  }

  /** This local engine is the only writer, so later saves can leave the stored document alone. */
  private void markSingleWriter(IExecutionInfoLocation location, String executionId) {
    if (location instanceof BaseCachingExecutionInfoLocation caching) {
      synchronized (caching) {
        CacheEntry entry = caching.getCache().get(executionId);
        if (entry != null) {
          entry.setSingleWriter(true);
        }
      }
    }
  }

  /**
   * Sample rows live on the engine for the whole run. Drop the row buffers after they have been
   * copied onto the execution. The copy stays in the cache so the next save can publish it.
   */
  private void releasePublishedSamples() {
    if (samplerStoresMap == null) {
      return;
    }
    for (List<IExecutionDataSamplerStore> stores : samplerStoresMap.values()) {
      for (IExecutionDataSamplerStore store : stores) {
        store.clearSamples();
      }
    }
  }

  /**
   * Asks the location for the lines after the previous tick. The caching location appends that
   * delta and drops the oldest characters, so this state does not keep the whole log buffer.
   */
  private void writeExecutionInfoState(IExecutionInfoLocation iLocation) throws HopException {
    ExecutionState pipelineState =
        ExecutionStateBuilder.fromExecutor(this, executionInfoLastLogLineNr.get()).build();
    if (pipelineState.getLastLogLineNr() != null) {
      executionInfoLastLogLineNr.set(pipelineState.getLastLogLineNr());
    }
    iLocation.updateExecutionState(pipelineState);

    for (IEngineComponent component : getComponents()) {
      ExecutionState transformState = ExecutionStateBuilder.fromTransform(this, component).build();
      iLocation.updateExecutionState(transformState);
    }
  }

  /** Cancels the timer without waiting for a running tick: a stop in the GUI must return. */
  private void cancelTransformExecutionInfoTimer() {
    synchronized (executionInfoTimerLock) {
      if (transformExecutionInfoTimerTask != null) {
        transformExecutionInfoTimerTask.cancel();
        transformExecutionInfoTimerTask = null;
      }
      if (transformExecutionInfoTimer != null) {
        ExecutorUtil.cleanup(transformExecutionInfoTimer);
        transformExecutionInfoTimer = null;
      }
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

        // Initialize the location.
        // The location is closed when the last piece of information is saved.
        // See: stopTransformExecutionInfoTimer()
        //
        executionInfoLocation.getExecutionInfoLocation().initialize(this, metadataProvider);
      } else {
        log.logError(
            "Execution information location '"
                + locationName
                + "' could not be found in the metadata");
      }
    }
  }

  @Override
  public void pipelineCompleted() throws HopException {
    stopTransformExecutionInfoTimer();
    super.pipelineCompleted();
  }

  public void stopTransformExecutionInfoTimer() {
    try {
      cancelTransformExecutionInfoTimer();

      // Wait for a running tick, then save and close. The cancelled timer starts no new tick.
      //
      synchronized (executionInfoLock) {
        saveFinalExecutionInfoAndClose();
      }
    } catch (Throwable e) {
      log.logError("Error stopping transform execution info timer (non-fatal)", e);
    }
  }

  private void saveFinalExecutionInfoAndClose() {
    ExecutionInfoLocation location = executionInfoLocation;
    executionInfoLocation = null;
    if (location == null || location.getExecutionInfoLocation() == null) {
      return;
    }

    IExecutionInfoLocation iLocation = location.getExecutionInfoLocation();

    try {
      // Register one final last state of the pipeline
      //
      writeExecutionInfoState(iLocation);

      String dataProfileName = resolve(pipelineRunConfiguration.getExecutionDataProfileName());
      if (StringUtils.isNotEmpty(dataProfileName)) {
        // Register the collected transform data for the last time
        //
        ExecutionDataBuilder dataBuilder =
            ExecutionDataBuilder.fromAllTransformData(
                LocalPipelineEngine.this, samplerStoresMap, true);
        iLocation.registerData(dataBuilder.build());
      }
    } catch (Throwable e) {
      log.logError("Error handling writing final pipeline state to location (non-fatal)", e);
    } finally {
      // We're now certain all listeners fired. We can close the location.
      //
      try {
        iLocation.close();
      } catch (Exception e) {
        log.logError("Error closing execution information location: " + location.getName(), e);
      } finally {
        releasePublishedSamples();
      }
    }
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
   * @param engineCapabilities The engineCapabilities to set
   */
  public void setEngineCapabilities(PipelineEngineCapabilities engineCapabilities) {
    this.engineCapabilities = engineCapabilities;
  }

  @Override
  public String getStatusDescription() {
    return super.getStatus();
  }
}
