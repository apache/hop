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

package org.apache.hop.pipeline.transform;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.Closeable;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.Const;
import org.apache.hop.core.IExtensionData;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRowException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.BasePartitioner;
import org.apache.hop.pipeline.BufferWaitGraph;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.IPipelineEngineRunConfiguration;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;

/**
 * This class can be extended for the actual row processing of the implemented transform.
 *
 * <p>The implementing class can rely mostly on the base class, and has only three important methods
 * it implements itself. The three methods implement the transform lifecycle during pipeline
 * execution: initialization, row processing, and clean-up.
 *
 * <ul>
 *   <li>Transform Initialization<br>
 *       The init() method is called when a pipeline is preparing to start execution.
 *       <pre>
 * public boolean init(...)
 * </pre>
 *       <p>Every transform is given the opportunity to do one-time initialization tasks like
 *       opening files or establishing database connections. For any transforms derived from
 *       BaseTransform it is mandatory that super.init() is called to ensure correct behavior. The
 *       method must return true in case the transform initialized correctly, it must returned false
 *       if there was an initialization error. Apache Hop will abort the execution of a pipeline in
 *       case any transform returns false upon initialization.
 *   <li>Row Processing<br>
 *       Once the pipeline starts execution it enters a tight loop calling processRow() on each
 *       transform until the method returns false. Each transform typically reads a single row from
 *       the input stream, alters the row structure and fields and passes the row on to next
 *       transforms.
 *       <pre>
 * public boolean processRow(...)
 * </pre>
 *       <p>A typical implementation queries for incoming input rows by calling getRow(), which
 *       blocks and returns a row object or null in case there is no more input. If there was an
 *       input row, the transform does the necessary row processing and calls putRow() to pass the
 *       row on to the next transform. If there are no more rows, the transform must call
 *       setOutputDone() and return false.
 *       <p>Formally the method must conform to the following rules:
 *       <ul>
 *         <li>If the transform is done processing all rows, the method must call setOutputDone()
 *             and return false
 *         <li>If the transform is not done processing all rows, the method must return true. Hop
 *             will call processRow() again in this case.
 *       </ul>
 *   <li>Transform Clean-Up<br>
 *       Once the pipeline is complete, Hop calls dispose() on all transforms.
 *       <pre>
 * public void dispose(...)
 * </pre>
 *       <p>Transforms are required to deallocate resources allocated during init() or subsequent
 *       row processing. This typically means to clear all fields of the ITransformData object, and
 *       to ensure that all open files or connections are properly closed. For any transforms
 *       derived from BaseTransform it is mandatory that super.dispose() is called to ensure correct
 *       deallocation.
 * </ul>
 */
public class BaseTransform<Meta extends ITransformMeta, Data extends ITransformData>
    implements ITransform, IVariables, ILoggingObject, IExtensionData, IEngineComponent {

  private static final Class<?> PKG = BaseTransform.class;
  private static final String CONST_NUMBER_FORMAT_EXCEPTION =
      "BaseTransform.Log.NumberFormatException";

  protected IVariables variables = new Variables();

  private final PipelineMeta pipelineMeta;

  private final TransformMeta transformMeta;

  private String transformName;

  private final ILogChannel log;

  @Getter @Setter private String containerId;

  private final IPipelineEngine<PipelineMeta> pipeline;
  private BufferWaitGraph bufferWaitGraph;
  private volatile Thread executionThread;

  private final Object statusCountersLock = new Object();

  /**
   * Experimental lock-free row sets ({@link Pipeline#isLockFreeRowSets()}, an option of the local
   * run configuration): the row set lists are copy-on-write and read without a lock on the per-row
   * paths, the remaining line counters are updated atomically instead of under {@link
   * #statusCountersLock}, row sets that wait efficiently themselves skip the per-row size() check
   * and sleep, and inputs are read without the run configuration's wait times: the transform parks
   * on all its inputs at once and any of them wakes it (see {@link #getRowLockFree(IRowSet)}).
   */
  private final boolean lockFreeRowSets;

  /** The longest a transform parks waiting on its lock-free inputs before it checks them again. */
  private static final long LOCK_FREE_MAX_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

  /** The longest a transform parks once its lock-free inputs have been idle for a while. */
  private static final long LOCK_FREE_MAX_IDLE_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

  private static final long STALLED_INPUT_NANOS = TimeUnit.SECONDS.toNanos(1);
  private static final long REPEATED_STALL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  private static final VarHandle LINES_READ;
  private static final VarHandle LINES_WRITTEN;
  private static final VarHandle LINES_INPUT;
  private static final VarHandle LINES_OUTPUT;
  private static final VarHandle LINES_UPDATED;
  private static final VarHandle LINES_SKIPPED;
  private static final VarHandle LINES_REJECTED;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      LINES_READ = lookup.findVarHandle(BaseTransform.class, "linesRead", long.class);
      LINES_WRITTEN = lookup.findVarHandle(BaseTransform.class, "linesWritten", long.class);
      LINES_INPUT = lookup.findVarHandle(BaseTransform.class, "linesInput", long.class);
      LINES_OUTPUT = lookup.findVarHandle(BaseTransform.class, "linesOutput", long.class);
      LINES_UPDATED = lookup.findVarHandle(BaseTransform.class, "linesUpdated", long.class);
      LINES_SKIPPED = lookup.findVarHandle(BaseTransform.class, "linesSkipped", long.class);
      LINES_REJECTED = lookup.findVarHandle(BaseTransform.class, "linesRejected", long.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  protected Date initStartDate;
  protected Date executionStartDate;
  protected Date firstRowReadDate;
  protected Date lastRowWrittenDate;
  protected Date executionEndDate;

  // Use one atomic access protocol before and after inline binding. Public counter setters and
  // increments can race with monitoring or each other, even though row delivery has one worker.

  /** Number of lines read from previous transform(s) */
  private long linesRead;

  /** Number of lines written to next transform(s) */
  private long linesWritten;

  /** Number of lines read from file or database */
  private long linesInput;

  /** Number of lines written to file or database */
  private long linesOutput;

  /** Number of updates in a database table or file */
  private long linesUpdated;

  /** Number of lines skipped */
  private long linesSkipped;

  /** Number of lines rejected to an error handling transform */
  private long linesRejected;

  /**
   * Data volume: estimated bytes from rows on getRow. Only updated when {@link
   * Const#HOP_METRIC_DATA_VOLUME} is enabled. Null when not tracked.
   */
  private volatile Long dataVolume;

  /**
   * Data volume in: bytes read from actual InputStream. Set by input transforms. Null for others.
   */
  protected volatile Long dataVolumeIn;

  /**
   * Data volume out: bytes written to actual OutputStream. Set by output transforms. Null for
   * others.
   */
  protected volatile Long dataVolumeOut;

  /**
   * Whether {@link Const#HOP_METRIC_DATA_VOLUME} byte counting is on. Resolved once in {@link
   * #init()} rather than per row: it is a configuration flag, so looking it up in the variable map
   * on every row is pointless work on the hottest path in the engine.
   */
  private boolean dataVolumeMetricEnabled;

  private boolean distributed;

  private final IRowDistribution rowDistribution;

  private long errors;

  private TransformMeta[] nextTransforms;

  private TransformMeta[] prevTransforms;

  private int currentInputRowSetNr;
  private int currentOutputRowSetNr;

  /** The rowsets on the input, size() == nr of source transforms */
  private List<IRowSet> inputRowSets;

  private final ReentrantReadWriteLock inputRowSetsLock = new ReentrantReadWriteLock();

  /** the rowsets on the output, size() == nr of target transforms */
  private List<IRowSet> outputRowSets;

  private DynamicWaitTimes.SingleStreamStatus waitingTime;

  private final ReadWriteLock outputRowSetsLock = new ReentrantReadWriteLock();

  /** the rowset for the error rows */
  private IRowSet errorRowSet;

  private volatile InlineTransformChain.Link inlineInput;
  private volatile InlineTransformChain.Link inlineOutput;
  // Set before publishing the links; overridden getters must still see ordinary row calls.
  private boolean directInlineInput;
  private boolean directInlineOutput;

  boolean allowsInlineChaining() {
    return (rowHandler == null || rowHandler instanceof BaseTransform<?, ?>.DefaultRowHandler)
        && rowDistribution == null
        && errorRowSet == null
        && repartitioning == TransformPartitioningMeta.PARTITIONING_METHOD_NONE
        && rowListeners.isEmpty()
        && rowToListeners.isEmpty();
  }

  boolean inlineOutputIsDone() {
    final var output = inlineOutput;
    return output != null && output.binding().isDone();
  }

  void bindInlineOutput(InlineTransformChain.Link link) {
    directInlineOutput = usesOwnDefaultRowHandler();
    inlineOutput = link;
  }

  void bindInlineInput(InlineTransformChain.Link link) {
    directInlineInput = usesOwnDefaultRowHandler();
    inlineInput = link;
  }

  private boolean usesOwnDefaultRowHandler() {
    if (rowHandler != null
        && !(rowHandler instanceof BaseTransform<?, ?>.DefaultRowHandler handler
            && handler.isOwnedBy(this))) {
      return false;
    }
    try {
      return getClass().getMethod("getRowHandler").getDeclaringClass() == BaseTransform.class;
    } catch (NoSuchMethodException | SecurityException e) {
      return false;
    }
  }

  private final AtomicBoolean running;

  private final AtomicBoolean stopped;

  protected AtomicBoolean safeStopped;

  private AtomicBoolean paused;

  private final boolean init;

  /** the copy number of this thread */
  private int copyNr;

  private Date startTime;

  private Date stopTime;

  /** if true then the row being processed is the first row */
  public boolean first;

  /** */
  public boolean terminator;

  public List<Object[]> terminatorRows;

  protected final Meta meta;
  protected final Data data;

  /** The list of IRowListener interfaces */
  protected List<IRowListener> rowListeners;

  /** Read-only view of {@link #rowListeners}, created once: getRowListeners() runs per row. */
  private List<IRowListener> rowListenersView;

  /** The list of destination-aware IRowToListener interfaces (target hops / putRowTo) */
  protected List<IRowToListener> rowToListeners;

  /**
   * Map of files that are generated or used by this transform. After execution, these can be added
   * to result. The entry to the map is the filename
   */
  private final Map<String, ResultFile> resultFiles;

  private final ReentrantReadWriteLock resultFilesLock;

  /**
   * This contains the first row received and will be the reference row. We used it to perform extra
   * checking: see if we don't get rows with "mixed" contents.
   */
  private IRowMeta inputReferenceRow;

  /** This field tells the putRow() method that we are in partitioned mode */
  private boolean partitioned;

  /**
   * The partition ID at which this transform copy runs, or null if this transform is not running
   * partitioned.
   */
  private String partitionId;

  /**
   * This field tells the putRow() method to re-partition the incoming data, See also
   * TransformPartitioningMeta.PARTITIONING_METHOD_*
   */
  private int repartitioning;

  /** The partition ID to rowset mapping */
  private Map<String, BlockingRowSet> partitionTargets;

  private IRowMeta inputRowMeta;

  /** transform partitioning information of the NEXT transform */
  private TransformPartitioningMeta nextTransformPartitioningMeta;

  /**
   * The metadata information of the error output row. There is only one per transform so we cache
   * it
   */
  private IRowMeta errorRowMeta = null;

  private IRowMeta previewRowMeta;

  private boolean checkPipelineRunning;

  private static final int NR_OF_ROWS_IN_BLOCK = 500;

  private int blockPointer;

  private List<ITransformFinishedListener> transformFinishedListeners;
  private List<ITransformStartedListener> transformStartedListeners;

  /**
   * The upper buffer size boundary after which we manage the thread priority a little bit to
   * prevent excessive locking
   */
  private final int upperBufferBoundary;

  /**
   * The lower buffer size boundary after which we manage the thread priority a little bit to
   * prevent excessive locking
   */
  private final int lowerBufferBoundary;

  // Only the execution thread sets this, and only after the fallback moved rows.
  private boolean stalledInputRelieved;

  /** maximum number of errors to allow */
  private Long maxErrors = -1L;

  /** maximum percent of errors to allow */
  private int maxPercentErrors = -1;

  /** minumum number of rows to process before using maxPercentErrors in calculation */
  private long minRowsForMaxErrorPercent = -1L;

  /** set this flag to true to allow empty field names and types to output */
  private boolean allowEmptyFieldNamesAndTypes = true;

  /** Keeps track of the number of rows read for input deadlock verification. */
  protected long deadLockCounter;

  /** The metadata that the transform uses to load external elements from */
  protected IHopMetadataProvider metadataProvider;

  protected Map<String, Object> extensionDataMap;

  /**
   * rowHandler handles getting/putting rows and putting errors. Default implementation defers to
   * corresponding methods in this class.
   */
  private IRowHandler rowHandler;

  private final AtomicBoolean markStopped;

  /**
   * This is the base transform that forms that basis for all transforms. You can derive from this
   * class to implement your own transforms.
   *
   * @param transformMeta The TransformMeta object to run.
   * @param data the data object to store temporary data, database connections, caches, result sets,
   *     hashtables etc.
   * @param copyNr The copynumber for this transform.
   * @param pipelineMeta The PipelineMeta of which the transform transformMeta is part of.
   * @param pipeline The (running) pipeline to obtain information shared among the transforms.
   */
  public BaseTransform(
      TransformMeta transformMeta,
      Meta meta,
      Data data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    this.transformMeta = transformMeta;
    this.meta = meta;
    this.data = data;
    this.copyNr = copyNr;
    this.pipelineMeta = pipelineMeta;
    this.pipeline = pipeline;
    this.transformName = transformMeta.getName();
    this.lockFreeRowSets = pipeline != null && pipeline.isLockFreeRowSets();

    // Sanity check
    //
    if (transformMeta.getName() == null) {
      throw new HopRuntimeException(
          "A transform in pipeline ["
              + pipelineMeta.toString()
              + "] doesn't have a name.  A transform should always have a name to identify it by.");
    }

    if (pipeline != null) {
      // We need a full copy of the variables to take into account internal variables
      // Like Internal.Transform.CopyNr, Internal.Transform.Partition.ID, ...
      //
      initializeFrom(pipeline);
    }

    log = HopLogStore.getLogChannelFactory().create(this, pipeline);

    first = true;

    running = new AtomicBoolean(false);
    stopped = new AtomicBoolean(false);
    safeStopped = new AtomicBoolean(false);
    paused = new AtomicBoolean(false);

    init = false;

    synchronized (statusCountersLock) {
      linesRead = 0L;
      linesWritten = 0L;
      linesUpdated = 0L;
      linesSkipped = 0L;
      linesRejected = 0L;
      linesInput = 0L;
      linesOutput = 0L;
    }
    dataVolume = null;

    // copy-on-write with lock-free row sets: the lists only change while the pipeline is wired
    // (or when an input is done, on this transform's own thread), so the per-row paths read them
    // without taking the read lock
    inputRowSets = lockFreeRowSets ? new CopyOnWriteArrayList<>() : new ArrayList<>();
    outputRowSets = lockFreeRowSets ? new CopyOnWriteArrayList<>() : new ArrayList<>();
    nextTransforms = null;

    terminator = transformMeta.hasTerminator();
    if (terminator) {
      terminatorRows = new ArrayList<>();
    } else {
      terminatorRows = null;
    }

    startTime = null;
    stopTime = null;

    distributed = transformMeta.isDistributes();
    rowDistribution = transformMeta.getRowDistribution();

    rowListeners = new CopyOnWriteArrayList<>();
    rowListenersView = Collections.unmodifiableList(rowListeners);
    rowToListeners = new CopyOnWriteArrayList<>();
    resultFiles = new HashMap<>();
    resultFilesLock = new ReentrantReadWriteLock();

    repartitioning = TransformPartitioningMeta.PARTITIONING_METHOD_NONE;
    partitionTargets = new Hashtable<>();

    extensionDataMap = new HashMap<>();

    checkPipelineRunning = false;

    blockPointer = 0;

    transformFinishedListeners = Collections.synchronizedList(new ArrayList<>());
    transformStartedListeners = Collections.synchronizedList(new ArrayList<>());

    markStopped = new AtomicBoolean(false);

    dispatch();

    if (pipeline != null) {
      upperBufferBoundary = (int) (pipeline.getRowSetSize() * 0.99);
      lowerBufferBoundary = (int) (pipeline.getRowSetSize() * 0.01);
    } else {
      upperBufferBoundary = 100;
      lowerBufferBoundary = 10;
    }

    setInternalVariables();
  }

  @Override
  public boolean init() {

    initStartDate = new Date();

    data.setStatus(ComponentExecutionStatus.STATUS_INIT);

    if (transformMeta.isPartitioned()) {
      // This is a locally partitioned transform...
      //
      int partitionNr = copyNr;
      String partitionNrString = new DecimalFormat("000").format(partitionNr);
      setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_NR, partitionNrString);
      final List<String> partitionIdList =
          transformMeta
              .getTransformPartitioningMeta()
              .getPartitionSchema()
              .calculatePartitionIds(this);

      if (!partitionIdList.isEmpty()) {
        String partitionId = partitionIdList.get(partitionNr);
        setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID, partitionId);
      } else {
        logError(
            BaseMessages.getString(
                PKG,
                "BaseTransform.Log.UnableToRetrievePartitionId",
                transformMeta.getTransformPartitioningMeta().getPartitionSchema().getName()));
        return false;
      }
    } else if (!Utils.isEmpty(partitionId)) {
      setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID, partitionId);
    }

    setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, Integer.toString(copyNr));

    dataVolumeMetricEnabled =
        Const.toBoolean(getPipeline().getVariable(Const.HOP_METRIC_DATA_VOLUME, "N"));

    // See if fields and types are not null when running.
    // Since this is expensive we're only going to enable it when safe mode checking is on.
    //
    IPipelineEngineRunConfiguration engineRunConfiguration =
        pipeline.getPipelineRunConfiguration().getEngineRunConfiguration();
    if (engineRunConfiguration
            instanceof LocalPipelineRunConfiguration localPipelineRunConfiguration
        && localPipelineRunConfiguration.isSafeModeEnabled()) {
      allowEmptyFieldNamesAndTypes =
          ValueMetaBase.convertStringToBoolean(
              System.getProperties().getProperty(Const.HOP_ALLOW_EMPTY_FIELD_NAMES_AND_TYPES, "Y"));
    }

    // Getting ans setting the error handling values
    // first, get the transform meta
    TransformErrorMeta transformErrorMeta = transformMeta.getTransformErrorMeta();
    if (transformErrorMeta != null) {

      // do an environment substitute for transformErrorMeta.getMaxErrors(),
      // transformErrorMeta.getMinPercentRows()
      // and transformErrorMeta.getMaxPercentErrors()
      // Catch NumberFormatException since the user can enter anything in the dialog- the value
      // they enter must be a number or a variable set to a number

      // We will use a boolean to indicate failure so that we can log all errors - not just the
      // first one caught
      boolean envSubFailed = false;
      try {
        maxErrors =
            (!Utils.isEmpty(transformErrorMeta.getMaxErrors())
                ? Long.parseLong(pipeline.resolve(transformErrorMeta.getMaxErrors()))
                : -1L);
      } catch (NumberFormatException nfe) {
        log.logError(
            BaseMessages.getString(
                PKG,
                CONST_NUMBER_FORMAT_EXCEPTION,
                BaseMessages.getString(PKG, "BaseTransform.Property.MaxErrors.Name"),
                this.transformName,
                (transformErrorMeta.getMaxErrors() != null
                    ? transformErrorMeta.getMaxErrors()
                    : "")));
        envSubFailed = true;
      }

      try {
        minRowsForMaxErrorPercent =
            (!Utils.isEmpty(transformErrorMeta.getMinPercentRows())
                ? Long.parseLong(pipeline.resolve(transformErrorMeta.getMinPercentRows()))
                : -1L);
      } catch (NumberFormatException nfe) {
        log.logError(
            BaseMessages.getString(
                PKG,
                CONST_NUMBER_FORMAT_EXCEPTION,
                BaseMessages.getString(
                    PKG, "BaseTransform.Property.MinRowsForErrorsPercentCalc.Name"),
                this.transformName,
                (transformErrorMeta.getMinPercentRows() != null
                    ? transformErrorMeta.getMinPercentRows()
                    : "")));
        envSubFailed = true;
      }

      try {
        maxPercentErrors =
            (!Utils.isEmpty(transformErrorMeta.getMaxPercentErrors())
                ? Integer.parseInt(pipeline.resolve(transformErrorMeta.getMaxPercentErrors()))
                : -1);
      } catch (NumberFormatException nfe) {
        log.logError(
            BaseMessages.getString(
                PKG,
                CONST_NUMBER_FORMAT_EXCEPTION,
                BaseMessages.getString(PKG, "BaseTransform.Property.MaxPercentErrors.Name"),
                this.transformName,
                (transformErrorMeta.getMaxPercentErrors() != null
                    ? transformErrorMeta.getMaxPercentErrors()
                    : "")));
        envSubFailed = true;
      }

      // if we failed and environment substitute
      if (envSubFailed) {
        return false;
      }
    }

    return !hasDisallowedMainInputHops();
  }

  @Override
  public void dispose() {
    data.setStatus(ComponentExecutionStatus.STATUS_DISPOSED);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#cleanup()
   */
  @Override
  public void cleanup() {
    // Do nothing
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getProcessed()
   */
  @Override
  public long getProcessed() {
    if (getLinesRead() > getLinesWritten()) {
      return getLinesRead();
    } else {
      return getLinesWritten();
    }
  }

  /**
   * Sets the copy.
   *
   * @param cop the new copy
   */
  public void setCopy(int cop) {
    copyNr = cop;
  }

  /**
   * @return The transforms copy number (default 0)
   */
  @Override
  public int getCopy() {
    return copyNr;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getErrors()
   */
  @Override
  public long getErrors() {
    return errors;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#setErrors(long)
   */
  @Override
  public void setErrors(long e) {
    errors = e;
  }

  /**
   * @return Returns the number of lines read from previous transforms
   * @see #setLinesRead(long)
   * @see #incrementLinesRead()
   * @see #decrementLinesRead()
   */
  @Override
  public long getLinesRead() {
    return (long) LINES_READ.getVolatile(this);
  }

  /**
   * Increments the number of lines read from previous transforms by one
   *
   * @see #getLinesRead()
   * @see #setLinesRead(long)
   * @see #decrementLinesRead()
   * @return Returns the new value
   */
  public long incrementLinesRead() {
    return (long) LINES_READ.getAndAdd(this, 1L) + 1L;
  }

  /**
   * Decrements the number of lines read from previous transforms by one
   *
   * @return Returns the new value
   */
  public long decrementLinesRead() {
    return (long) LINES_READ.getAndAdd(this, -1L) - 1L;
  }

  /**
   * @param newLinesReadValue the new number of lines read from previous transforms
   * @see #getLinesRead()
   * @see #incrementLinesRead()
   * @see #decrementLinesRead()
   */
  public void setLinesRead(long newLinesReadValue) {
    LINES_READ.setVolatile(this, newLinesReadValue);
  }

  /**
   * @see #incrementLinesInput()
   * @return Returns the number of lines read from an input source: database, file, socket, etc.
   */
  @Override
  public long getLinesInput() {
    if (lockFreeRowSets) {
      return (long) LINES_INPUT.getVolatile(this);
    }
    synchronized (statusCountersLock) {
      return linesInput;
    }
  }

  /**
   * Increments the number of lines read from an input source: database, file, socket, etc.
   *
   * @see #getLinesInput()
   * @see #setLinesInput(long)
   * @return the new incremented value
   */
  public long incrementLinesInput() {
    if (lockFreeRowSets) {
      return (long) LINES_INPUT.getAndAdd(this, 1L) + 1L;
    }
    synchronized (statusCountersLock) {
      return ++linesInput;
    }
  }

  /**
   * @param newLinesInputValue the new number of lines read from an input source: database, file,
   *     socket, etc.
   * @see #getLinesInput()
   * @see #incrementLinesInput()
   */
  public void setLinesInput(long newLinesInputValue) {
    if (lockFreeRowSets) {
      LINES_INPUT.setVolatile(this, newLinesInputValue);
      return;
    }
    synchronized (statusCountersLock) {
      linesInput = newLinesInputValue;
    }
  }

  /**
   * @return Returns the number of lines written to an output target: database, file, socket, etc.
   * @see #setLinesOutput(long)
   * @see #incrementLinesOutput()
   */
  @Override
  public long getLinesOutput() {
    if (lockFreeRowSets) {
      return (long) LINES_OUTPUT.getVolatile(this);
    }
    synchronized (statusCountersLock) {
      return linesOutput;
    }
  }

  /**
   * Increments the number of lines written to an output target: database, file, socket, etc.
   *
   * @return the new incremented value
   * @see #getLinesOutput()
   * @see #setLinesOutput(long)
   */
  public long incrementLinesOutput() {
    if (lockFreeRowSets) {
      return (long) LINES_OUTPUT.getAndAdd(this, 1L) + 1L;
    }
    synchronized (statusCountersLock) {
      return ++linesOutput;
    }
  }

  /**
   * @param newLinesOutputValue the new number of lines written to an output target: database, file,
   *     socket, etc.
   * @see #getLinesOutput()
   * @see #incrementLinesOutput()
   */
  public void setLinesOutput(long newLinesOutputValue) {
    if (lockFreeRowSets) {
      LINES_OUTPUT.setVolatile(this, newLinesOutputValue);
      return;
    }
    synchronized (statusCountersLock) {
      linesOutput = newLinesOutputValue;
    }
  }

  /**
   * Get the number of lines written to next transforms
   *
   * @see #incrementLinesWritten()
   * @see #decrementLinesWritten()
   * @return Returns the linesWritten.
   */
  @Override
  public long getLinesWritten() {
    return (long) LINES_WRITTEN.getVolatile(this);
  }

  /**
   * Increments the number of lines written to next transforms by one
   *
   * @see #getLinesWritten()
   * @see #decrementLinesWritten()
   * @return Returns the new value
   */
  public long incrementLinesWritten() {
    return (long) LINES_WRITTEN.getAndAdd(this, 1L) + 1L;
  }

  /**
   * Decrements the number of lines written to next transforms by one
   *
   * @see #getLinesWritten()
   * @see #incrementLinesWritten()
   * @return Returns the new value
   */
  public long decrementLinesWritten() {
    return (long) LINES_WRITTEN.getAndAdd(this, -1L) - 1L;
  }

  /**
   * Set the number of lines written to next transforms
   *
   * @param newLinesWrittenValue the new number of lines written to next transforms
   * @see #getLinesWritten()
   * @see #incrementLinesWritten()
   * @see #decrementLinesWritten()
   */
  public void setLinesWritten(long newLinesWrittenValue) {
    LINES_WRITTEN.setVolatile(this, newLinesWrittenValue);
  }

  /**
   * @return Returns the number of lines updated in an output target: database, file, socket, etc.
   * @see #setLinesUpdated(long)
   * @see #incrementLinesUpdated()
   */
  @Override
  public long getLinesUpdated() {
    if (lockFreeRowSets) {
      return (long) LINES_UPDATED.getVolatile(this);
    }
    synchronized (statusCountersLock) {
      return linesUpdated;
    }
  }

  /**
   * Increments the number of lines updated in an output target: database, file, socket, etc.
   *
   * @return the new incremented value
   * @see #getLinesUpdated()
   * @see #setLinesUpdated(long)
   */
  public long incrementLinesUpdated() {
    if (lockFreeRowSets) {
      return (long) LINES_UPDATED.getAndAdd(this, 1L) + 1L;
    }
    synchronized (statusCountersLock) {
      return ++linesUpdated;
    }
  }

  /**
   * @param newLinesUpdatedValue the new number of lines updated in an output target: database,
   *     file, socket, etc.
   * @see #getLinesUpdated()
   * @see #incrementLinesUpdated()
   */
  public void setLinesUpdated(long newLinesUpdatedValue) {
    if (lockFreeRowSets) {
      LINES_UPDATED.setVolatile(this, newLinesUpdatedValue);
      return;
    }
    synchronized (statusCountersLock) {
      linesUpdated = newLinesUpdatedValue;
    }
  }

  /**
   * Get the number of lines rejected to an error handling transform
   *
   * @see #setLinesRejected(long)
   * @see #incrementLinesRejected()
   * @return the number of lines rejected to an error handling transform
   */
  @Override
  public long getLinesRejected() {
    if (lockFreeRowSets) {
      return (long) LINES_REJECTED.getVolatile(this);
    }
    synchronized (statusCountersLock) {
      return linesRejected;
    }
  }

  /**
   * Data volume: estimated bytes from rows on getRow. Non-null only when {@link
   * Const#HOP_METRIC_DATA_VOLUME} is set to Y or true.
   *
   * @return estimated data volume in bytes, or null if not tracked
   */
  @Override
  public Long getDataVolume() {
    if (!dataVolumeMetricEnabled) {
      return null;
    }
    return dataVolume;
  }

  /**
   * When HOP_METRIC_DATA_VOLUME is enabled, adds the estimated size of the given input row to
   * dataVolume. Size is estimated from the raw row objects only (no row meta needed). Defensive:
   * never throws; skips calculation on any error so byte counting cannot break transforms.
   *
   * @param row The row to count (may be null)
   */
  private void addDataVolumeInIfEnabled(Object[] row) {
    if (!dataVolumeMetricEnabled || row == null) {
      return;
    }
    try {
      if (getPipeline() == null) {
        return;
      }
      Long size = RowMeta.getRowSizeEstimateFromRow(row);
      long add = (size != null ? size : 0L);
      synchronized (statusCountersLock) {
        dataVolume = (dataVolume != null ? dataVolume : 0L) + add;
      }
    } catch (Exception e) {
      // Skip calculation only; never throw so byte counting cannot break transforms
      if (log != null) {
        try {
          log.logDebug(getLogChannelId(), "Data volume estimate skipped: " + e.getMessage());
        } catch (Exception ignored) {
          // ignore
        }
      }
    }
  }

  /**
   * Data volume in: bytes read from actual InputStream. Gated by {@link
   * Const#HOP_METRIC_DATA_VOLUME}; returns null when that variable is disabled.
   *
   * @return bytes read from InputStream, or null if not tracked / not applicable
   */
  @Override
  public Long getDataVolumeIn() {
    if (!dataVolumeMetricEnabled) {
      return null;
    }
    return dataVolumeIn;
  }

  /**
   * Data volume out: bytes written to actual OutputStream. Gated by {@link
   * Const#HOP_METRIC_DATA_VOLUME}; returns null when that variable is disabled.
   *
   * @return bytes written to OutputStream, or null if not tracked / not applicable
   */
  @Override
  public Long getDataVolumeOut() {
    if (!dataVolumeMetricEnabled) {
      return null;
    }
    return dataVolumeOut;
  }

  /**
   * Adds bytes read from an actual InputStream to {@link #getDataVolumeIn()}. Use this rather than
   * updating the field: a read-modify-write of a volatile field loses updates when two threads add
   * at the same time.
   *
   * @param bytes the number of bytes read
   */
  public void addDataVolumeIn(long bytes) {
    synchronized (statusCountersLock) {
      dataVolumeIn = (dataVolumeIn != null ? dataVolumeIn : 0L) + bytes;
    }
  }

  /**
   * Adds bytes written to an actual OutputStream to {@link #getDataVolumeOut()}. Use this rather
   * than updating the field: a read-modify-write of a volatile field loses updates when two threads
   * add at the same time.
   *
   * @param bytes the number of bytes written
   */
  public void addDataVolumeOut(long bytes) {
    synchronized (statusCountersLock) {
      dataVolumeOut = (dataVolumeOut != null ? dataVolumeOut : 0L) + bytes;
    }
  }

  /**
   * Increments the number of lines rejected to an error handling transform
   *
   * @see #getLinesRejected()
   * @see #setLinesRejected(long)
   * @return the new incremented value
   */
  public long incrementLinesRejected() {
    if (lockFreeRowSets) {
      return (long) LINES_REJECTED.getAndAdd(this, 1L) + 1L;
    }
    synchronized (statusCountersLock) {
      return ++linesRejected;
    }
  }

  /**
   * @param newLinesRejectedValue lines number of lines rejected to an error handling transform
   * @see #getLinesRejected()
   * @see #incrementLinesRejected()
   */
  @Override
  public void setLinesRejected(long newLinesRejectedValue) {
    if (lockFreeRowSets) {
      LINES_REJECTED.setVolatile(this, newLinesRejectedValue);
      return;
    }
    synchronized (statusCountersLock) {
      linesRejected = newLinesRejectedValue;
    }
  }

  /**
   * @return the number of lines skipped
   * @see #setLinesSkipped(long)
   * @see #incrementLinesSkipped()
   */
  public long getLinesSkipped() {
    if (lockFreeRowSets) {
      return (long) LINES_SKIPPED.getVolatile(this);
    }
    synchronized (statusCountersLock) {
      return linesSkipped;
    }
  }

  /**
   * Increments the number of lines skipped
   *
   * @return the new incremented value
   * @see #getLinesSkipped()
   * @see #setLinesSkipped(long)
   */
  public long incrementLinesSkipped() {
    if (lockFreeRowSets) {
      return (long) LINES_SKIPPED.getAndAdd(this, 1L) + 1L;
    }
    synchronized (statusCountersLock) {
      return ++linesSkipped;
    }
  }

  /**
   * @param newLinesSkippedValue lines number of lines skipped
   * @see #getLinesSkipped()
   * @see #incrementLinesSkipped()
   */
  public void setLinesSkipped(long newLinesSkippedValue) {
    if (lockFreeRowSets) {
      LINES_SKIPPED.setVolatile(this, newLinesSkippedValue);
      return;
    }
    synchronized (statusCountersLock) {
      linesSkipped = newLinesSkippedValue;
    }
  }

  @Override
  public boolean isSelected() {
    return transformMeta != null && transformMeta.isSelected();
  }

  @Override
  public String getTransformName() {
    return transformName;
  }

  /**
   * Sets the transformName.
   *
   * @param transformName the new transformName
   */
  public void setTransformName(String transformName) {
    this.transformName = transformName;
  }

  /**
   * Gets the dispatcher.
   *
   * @return the dispatcher
   */
  public IPipelineEngine<PipelineMeta> getDispatcher() {
    return pipeline;
  }

  /**
   * Gets the status description.
   *
   * @return the status description
   */
  @Override
  public String getStatusDescription() {
    return getStatus().getDescription();
  }

  /**
   * @return Returns the transformMeta.
   */
  @Override
  public Meta getMeta() {
    return meta;
  }

  /**
   * Gets data
   *
   * @return value of data
   */
  @Override
  public Data getData() {
    return data;
  }

  /**
   * @return Returns the transformMeta.
   */
  @Override
  public TransformMeta getTransformMeta() {
    return transformMeta;
  }

  /**
   * @return Returns the pipelineMeta.
   */
  public PipelineMeta getPipelineMeta() {
    return pipelineMeta;
  }

  /**
   * @return Returns the pipeline.
   */
  @Override
  public IPipelineEngine<PipelineMeta> getPipeline() {
    return pipeline;
  }

  /**
   * Whether this transform runs in a bundle of a parallel engine: the engine set {@code
   * Pipeline.getEngineBundleNr()} on its pipeline, and runs several copies of it, each with bundles
   * of its own (see {@link ITransformData#getBeamBundleNr()}). A writer then writes a file of its
   * own for every copy and bundle. Native Spark marks the transforms of a partition with {@link
   * ITransformData#isBeamContext()} itself, also the ones it runs on one partition, so this is
   * false there.
   *
   * @return true in a bundle of a parallel engine
   */
  public boolean isInEngineBundle() {
    return pipeline instanceof Pipeline runningPipeline
        && runningPipeline.getEngineBundleNr() != null;
  }

  /**
   * putRow is used to copy a row, to the alternate rowset(s) This should get priority over
   * everything else! (synchronized) If distribute is true, a row is copied only once to the output
   * rowsets, otherwise copies are sent to each rowset!
   *
   * @param row The row to put to the destination rowset(s).
   * @throws HopTransformException
   */
  @Override
  public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    if (rowMeta != null && !allowEmptyFieldNamesAndTypes) {
      // check row meta for empty field name (BACKLOG-18004)
      for (IValueMeta vmi : rowMeta.getValueMetaList()) {
        if (StringUtils.isBlank(vmi.getName())) {
          throw new HopTransformException(
              "Please set a field name for all field(s) that have 'null'.");
        }
        if (vmi.getType() <= 0) {
          throw new HopTransformException(
              "Please set a value for the missing field(s) type for field: '"
                  + vmi.getName()
                  + "'");
        }
      }
    }
    final var output = inlineOutput;
    if (output != null && directInlineOutput) {
      putInline(output, rowMeta, row);
    } else {
      getRowHandler().putRow(rowMeta, row);
    }

    // This transform is not reading data, only writing
    //
    if (firstRowReadDate == null) {
      firstRowReadDate = new Date();
    }
  }

  private boolean preparePutRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    // Are we pausing the transform? If so, stall forever...
    //
    while (paused.get() && !stopped.get()) {
      try {
        Thread.sleep(1);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopTransformException(e);
      }
    }

    // Right after the pause loop we have to check if this thread is stopped or
    // not.
    //
    if (stopped.get() && !safeStopped.get()) {
      if (log.isDebug()) {
        logDebug(BaseMessages.getString(PKG, "BaseTransform.Log.StopPuttingARow"));
      }
      stopAll();
      return false;
    }

    // Have all threads started?
    // Are we running yet? If not, wait a bit until all threads have been
    // started.
    //
    if (!this.checkPipelineRunning) {
      int counter = 0;
      while (!pipeline.isRunning() && !stopped.get()) {
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        counter++;
        // wait 3s max
        if (counter >= 3) {
          break;
        }
      }
      this.checkPipelineRunning = true;
    }

    // call all row listeners...
    //
    if (!rowListeners.isEmpty()) {
      for (IRowListener listener : rowListeners) {
        listener.rowWrittenEvent(rowMeta, row);
      }
    }

    // Keep adding to terminator_rows buffer...
    //
    if (terminator && terminatorRows != null) {
      try {
        terminatorRows.add(rowMeta.cloneRow(row));
      } catch (HopValueException e) {
        throw new HopTransformException(
            "Unable to clone row while adding rows to the terminator rows.", e);
      }
    }

    return true;
  }

  private void putInline(InlineTransformChain.Link output, IRowMeta rowMeta, Object[] row)
      throws HopTransformException {
    if (!preparePutRow(rowMeta, row)) {
      return;
    }
    if (outputRowSets.size() != 1) {
      throw new HopTransformException("Mixed inline outputs require targeted row delivery");
    }
    // A downstream call can block at a chain boundary. Never hold a rowset lock across it.
    final var outgoingMeta = output.binding().getRowMeta();
    writeInline(output, outgoingMeta == null ? rowMeta.clone() : outgoingMeta, row);
  }

  private void handlePutRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    final var output = inlineOutput;
    if (output != null) {
      putInline(output, rowMeta, row);
      return;
    }
    if (!preparePutRow(rowMeta, row)) {
      return;
    }

    if (!lockFreeRowSets) {
      outputRowSetsLock.readLock().lock();
    }
    try {
      if (outputRowSets.isEmpty()) {
        // No more output rowsets!
        // Still update the nr of lines written.
        //
        incrementLinesWritten();

        return; // we're done here!
      }

      // Repartitioning happens when the current transform is not partitioned, but the next one is.
      // That means we need to look up the partitioning information in the next transform..
      // If there are multiple transforms, we need to look at the first (they should be all the
      // same)
      //
      switch (repartitioning) {
        case TransformPartitioningMeta.PARTITIONING_METHOD_NONE:
          noPartitioning(rowMeta, row);
          break;

        case TransformPartitioningMeta.PARTITIONING_METHOD_SPECIAL:
          specialPartitioning(rowMeta, row);
          break;
        case TransformPartitioningMeta.PARTITIONING_METHOD_MIRROR:
          mirrorPartitioning(rowMeta, row);
          break;
        default:
          throw new HopTransformException(
              "Internal error: invalid repartitioning type: " + repartitioning);
      }
    } finally {
      if (!lockFreeRowSets) {
        outputRowSetsLock.readLock().unlock();
      }
    }
  }

  /** Copy always to all target transforms/copies */
  private void mirrorPartitioning(IRowMeta rowMeta, Object[] row) {
    for (IRowSet rowSet : outputRowSets) {
      putRowToRowSet(rowSet, rowMeta, row);
    }
  }

  private void specialPartitioning(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    if (nextTransformPartitioningMeta == null) {
      // Look up the partitioning of the next transform.
      // This is the case for non-clustered partitioning...
      //
      List<TransformMeta> nextTransforms = pipelineMeta.findNextTransforms(transformMeta);
      if (!nextTransforms.isEmpty()) {
        nextTransformPartitioningMeta = nextTransforms.get(0).getTransformPartitioningMeta();
      }

      // TODO: throw exception if we're not partitioning yet.
      // For now it throws a NP Exception.
    }

    int partitionNr;
    try {
      partitionNr = nextTransformPartitioningMeta.getPartition(this, rowMeta, row);
    } catch (HopException e) {
      throw new HopTransformException(
          "Unable to work out the partition of a row for the next transform: " + e.getMessage(), e);
    }

    IRowSet selectedRowSet;

    // Local partitioning...
    // Put the row forward to the next transform according to the partition rule.
    //

    // Count of partitioned row at one transform
    int partCount =
        ((BasePartitioner) nextTransformPartitioningMeta.getPartitioner()).getNrPartitions();

    for (int i = 0; i < nextTransforms.length; i++) {

      selectedRowSet = outputRowSets.get(partitionNr + i * partCount);

      if (selectedRowSet == null) {
        logBasic(
            BaseMessages.getString(PKG, "BaseTransform.TargetRowsetIsNotAvailable", partitionNr));
      } else {

        // Wait
        putRowToRowSet(selectedRowSet, rowMeta, row);
        incrementLinesWritten();

        if (log.isRowLevel()) {
          try {
            logRowlevel(
                BaseMessages.getString(
                    PKG,
                    "BaseTransform.PartitionedToRow",
                    partitionNr,
                    selectedRowSet,
                    rowMeta.getString(row)));
          } catch (HopValueException e) {
            throw new HopTransformException(e);
          }
        }
      }
    }
  }

  private void noPartitioning(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    if (distributed) {
      if (rowDistribution != null) {
        // Plugin defined row distribution!
        //
        rowDistribution.distributeRow(rowMeta, row, this);
        incrementLinesWritten();
      } else {
        // ROUND ROBIN DISTRIBUTION:
        // --------------------------
        // Copy the row to the "next" output rowset.
        // We keep the next one in out_handling
        //
        IRowSet rs = outputRowSets.get(currentOutputRowSetNr);

        // To reduce stress on the locking system we are NOT going to allow
        // the buffer to grow to its full capacity.

        if ((!lockFreeRowSets || rs.needsThrottling())
            && !rs.isDone()
            && rs.size() >= upperBufferBoundary
            && !isStopped()) {
          Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
        }

        // Loop until we find room in the target rowset
        //
        putRowToRowSet(rs, rowMeta, row);
        incrementLinesWritten();

        // Now determine the next output rowset!
        // Only if we have more then one output...
        //
        if (outputRowSets.size() > 1) {
          currentOutputRowSetNr++;
          if (currentOutputRowSetNr >= outputRowSets.size()) {
            currentOutputRowSetNr = 0;
          }
        }
      }
    } else {

      // Copy the row to all output rowsets
      //

      // Copy to the row in the other output rowsets...
      for (int i = 1; i < outputRowSets.size(); i++) { // start at 1

        IRowSet rs = outputRowSets.get(i);

        // To reduce stress on the locking system we are NOT going to allow
        // the buffer to grow to its full capacity.

        if ((!lockFreeRowSets || rs.needsThrottling())
            && !rs.isDone()
            && rs.size() >= upperBufferBoundary
            && !isStopped()) {
          Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
        }

        try {
          // Loop until we find room in the target rowset
          //
          putRowToRowSet(rs, rowMeta, rowMeta.cloneRow(row));
          incrementLinesWritten();
        } catch (HopValueException e) {
          throw new HopTransformException(
              "Unable to clone row while copying rows to multiple target transforms", e);
        }
      }

      // set row in first output rowset
      //
      IRowSet rs = outputRowSets.get(0);
      putRowToRowSet(rs, rowMeta, row);
      incrementLinesWritten();
    }
  }

  private void putRowToRowSet(IRowSet rs, IRowMeta rowMeta, Object[] row) {
    IRowMeta toBeSent;
    IRowMeta metaFromRs = rs.getRowMeta();
    if (metaFromRs == null) {
      // IRowSet is not initialised so far
      toBeSent = rowMeta.clone();
    } else {
      // use the existing
      toBeSent = metaFromRs;
    }

    putWithBackpressure(rs, toBeSent, row, true);
  }

  private BufferWaitGraph currentWaitGraph() {
    return Thread.currentThread() == executionThread ? bufferWaitGraph : null;
  }

  private void putWithBackpressure(IRowSet output, IRowMeta meta, Object[] row, boolean drain) {
    final var graph = currentWaitGraph();
    final boolean adaptive = graph != null && output instanceof AdaptiveRowSet;
    if (adaptive
        ? output.putRowWait(meta, row, 0, TimeUnit.MILLISECONDS)
        : output.putRow(meta, row)) {
      return;
    }

    try (final var wait =
        graph == null ? null : graph.writing(getTransformName(), getCopy(), output)) {
      while (!isStopped() || (drain && safeStopped.get())) {
        if (adaptive) {
          wait.checkCycle();
        }
        if (output.putRow(meta, row)) {
          return;
        }
      }
    }
  }

  /**
   * putRowTo is used to put a row in a certain specific IRowSet.
   *
   * @param rowMeta The row meta-data to put to the destination IRowSet.
   * @param row the data to put in the IRowSet
   * @param rowSet the RoWset to put the row into.
   * @throws HopTransformException In case something unexpected goes wrong
   */
  public void putRowTo(IRowMeta rowMeta, Object[] row, IRowSet rowSet)
      throws HopTransformException {
    getRowHandler().putRowTo(rowMeta, row, rowSet);

    // This transform is not reading data, only writing
    //
    if (firstRowReadDate == null) {
      firstRowReadDate = new Date();
    }
  }

  public void handlePutRowTo(IRowMeta rowMeta, Object[] row, IRowSet rowSet)
      throws HopTransformException {

    // Are we pausing the transform? If so, stall forever...
    //
    while (paused.get() && !stopped.get()) {
      try {
        Thread.sleep(1);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopTransformException(e);
      }
    }

    // Do not call IRowListener for targeted rows: mixed layouts can arrive without a way to keep
    // them apart. Use IRowToListener instead — it includes the destination IRowSet.
    //
    for (IRowToListener listener : rowToListeners) {
      listener.rowWrittenTo(rowMeta, row, rowSet);
    }

    // Keep adding to terminator_rows buffer...
    if (terminator && terminatorRows != null) {
      try {
        terminatorRows.add(rowMeta.cloneRow(row));
      } catch (HopValueException e) {
        throw new HopTransformException(
            "Unable to clone row while adding rows to the terminator buffer", e);
      }
    }

    if (stopped.get()) {
      if (log.isDebug()) {
        logDebug(BaseMessages.getString(PKG, "BaseTransform.Log.StopPuttingARow"));
      }
      stopAll();
      return;
    }

    // Don't distribute or anything, only go to this rowset!
    //
    final var output = inlineOutput;
    if (output != null) {
      if (rowSet == output.binding()) {
        writeInline(output, rowMeta, row);
        return;
      }
      if (!outputRowSets.contains(rowSet)) {
        throw new HopTransformException("Invalid targeted output in inline chain: " + rowSet);
      }
    }
    putWithBackpressure(rowSet, rowMeta, row, false);
    incrementLinesWritten();
  }

  /**
   * Put error.
   *
   * @param rowMeta the row meta
   * @param row the row
   * @param nrErrors the nr errors
   * @param errorDescriptions the error descriptions
   * @param fieldNames the field names
   * @param errorCodes the error codes
   * @throws HopTransformException the hop transform exception
   */
  public void putError(
      IRowMeta rowMeta,
      Object[] row,
      long nrErrors,
      String errorDescriptions,
      String fieldNames,
      String errorCodes)
      throws HopTransformException {
    getRowHandler().putError(rowMeta, row, nrErrors, errorDescriptions, fieldNames, errorCodes);
  }

  public void handlePutError(
      IVariables variables,
      IRowMeta rowMeta,
      Object[] row,
      long nrErrors,
      String errorDescriptions,
      String fieldNames,
      String errorCodes)
      throws HopTransformException {
    if (pipeline.isSafeModeEnabled() && (row == null || rowMeta.size() > row.length)) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Exception.MetadataDoesntMatchDataRowSize",
              Integer.toString(rowMeta.size()),
              Integer.toString(row != null ? row.length : 0)));
    }

    TransformErrorMeta transformErrorMeta = transformMeta.getTransformErrorMeta();

    if (errorRowMeta == null) {
      errorRowMeta = rowMeta.clone();

      IRowMeta add = transformErrorMeta.getErrorRowMeta(variables);
      errorRowMeta.addRowMeta(add);
    }

    Object[] errorRowData = RowDataUtil.allocateRowData(errorRowMeta.size());
    if (row != null) {
      System.arraycopy(row, 0, errorRowData, 0, rowMeta.size());
    }

    // Also add the error fields...
    transformErrorMeta.addErrorRowData(
        this, errorRowData, rowMeta.size(), nrErrors, errorDescriptions, fieldNames, errorCodes);

    // call all row listeners...
    for (IRowListener listener : rowListeners) {
      listener.errorRowWrittenEvent(rowMeta, row);
    }

    if (errorRowSet != null) {
      putWithBackpressure(errorRowSet, errorRowMeta, errorRowData, false);
      // Nothing is logged here on purpose. The row was handled: it went down the error handling
      // hop that is by definition connected in this branch, carrying the description as a field,
      // so anyone who wants it in the log routes that hop to a "Write to log" transform. An error
      // hop is a hop, and the engine does not log the rows travelling down an ordinary one either.
      // The unhandled case below is the one that is genuinely an error.
      incrementLinesRejected();
    } else if (transformErrorMeta.isEnabled()) {
      String name =
          Objects.nonNull(transformErrorMeta.getTargetTransform())
              ? transformErrorMeta.getTargetTransform().getName()
              : "targetTransform is null";
      logError(
          BaseMessages.getString(
              PKG, "BaseTransform.Exception.ErrorHandlingRouteUnavailable", name));
      setErrors(1);
      stopAll();
    }

    verifyRejectionRates();
  }

  /** Verify rejection rates. */
  private void verifyRejectionRates() {
    TransformErrorMeta transformErrorMeta = transformMeta.getTransformErrorMeta();
    if (transformErrorMeta == null) {
      return; // nothing to verify.
    }

    // Was this one error too much?
    if (maxErrors > 0 && getLinesRejected() > maxErrors) {
      logError(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Log.TooManyRejectedRows",
              Long.toString(maxErrors),
              Long.toString(getLinesRejected())));
      setErrors(1L);
      stopAll();
    }

    if (maxPercentErrors > 0
        && getLinesRejected() > 0
        && (minRowsForMaxErrorPercent <= 0 || getLinesRead() >= minRowsForMaxErrorPercent)) {
      int pct = (int) Math.ceil(100 * (double) getLinesRejected() / getLinesRead());
      if (pct > maxPercentErrors) {
        logError(
            BaseMessages.getString(
                PKG,
                "BaseTransform.Log.MaxPercentageRejectedReached",
                Integer.toString(pct),
                Long.toString(getLinesRejected()),
                Long.toString(getLinesRead())));
        setErrors(1L);
        stopAll();
      }
    }
  }

  /**
   * Current input stream.
   *
   * @return the row set
   */
  @VisibleForTesting
  IRowSet currentInputStream() {
    if (lockFreeRowSets) {
      return inputRowSets.get(currentInputRowSetNr);
    }
    inputRowSetsLock.readLock().lock();
    try {
      return inputRowSets.get(currentInputRowSetNr);
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
  }

  /** Find the next not-finished input-stream... in_handling says which one... */
  private void nextInputStream() {
    blockPointer = 0;

    int streams = inputRowSets.size();

    // No more streams left: exit!
    if (streams == 0) {
      return;
    }

    // Just the one rowSet (common case)
    if (streams == 1) {
      currentInputRowSetNr = 0;
    }

    // If we have some left: take the next!
    currentInputRowSetNr++;
    if (currentInputRowSetNr >= streams) {
      currentInputRowSetNr = 0;
    }
  }

  /** Wait until the pipeline is completely running and all threads have been started. */
  protected void waitUntilPipelineIsStarted() {
    // Have all threads started?
    // Are we running yet? If not, wait a bit until all threads have been
    // started.
    //
    if (!this.checkPipelineRunning) {
      while (!pipeline.isRunning() && !stopped.get()) {
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
      }
      this.checkPipelineRunning = true;
    }
  }

  /**
   * In case of getRow, we receive data from previous transforms through the input rowset. In case
   * we split the stream, we have to copy the data to the alternate splits: rowsets 1 through n.
   */
  @Override
  public Object[] getRow() throws HopException {
    final var input = inlineInput;
    final var row =
        input != null && directInlineInput ? readInline(input) : getRowHandler().getRow();

    if (firstRowReadDate == null) {
      firstRowReadDate = new Date();
    }

    return row;
  }

  private void writeInline(InlineTransformChain.Link output, IRowMeta rowMeta, Object[] row)
      throws HopTransformException {
    incrementLinesWritten();
    output.deliver(rowMeta, row);
  }

  private boolean prepareGetRow() throws HopException {
    // Are we pausing the transform? If so, stall forever...
    //
    while (paused.get() && !stopped.get()) {
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopTransformException(e);
      }
    }

    if (stopped.get()) {
      if (log.isDebug()) {
        logDebug(BaseMessages.getString(PKG, "BaseTransform.Log.StopLookingForMoreRows"));
      }
      stopAll();
      return false;
    }

    // Small startup check
    //
    waitUntilPipelineIsStarted();
    return true;
  }

  private Object[] readInline(InlineTransformChain.Link input) throws HopException {
    if (!prepareGetRow()) {
      return null;
    }
    final Object[] row = input.read();
    if (row == null) {
      // Only EOF changes the rowset list; keep it synchronized with monitoring and lookup.
      inputRowSetsLock.writeLock().lock();
      try {
        removeRowSetFromInputRowSets(input.binding());
      } finally {
        inputRowSetsLock.writeLock().unlock();
      }
    } else {
      obtainInputRowMeta(row, input.binding());
      incrementLinesRead();
      addDataVolumeInIfEnabled(row);
    }
    return completeRead(row);
  }

  private Object[] handleGetRow() throws HopException {
    final var input = inlineInput;
    if (input != null) {
      return readInline(input);
    }
    if (!prepareGetRow()) {
      return null;
    }

    IRowSet inputRowSet = null;
    Object[] row = null;

    if (!lockFreeRowSets) {
      inputRowSetsLock.readLock().lock();
    }
    try {

      // If everything is finished, we can stop immediately!
      //
      if (inputRowSets.isEmpty()) {
        return null;
      }

      // Do we need to switch to the next input stream?
      if (blockPointer >= NR_OF_ROWS_IN_BLOCK) {

        // Take a peek at the next input stream.
        // If there is no data, process another NR_OF_ROWS_IN_BLOCK on the next
        // input stream.
        //
        for (int r = 0; r < inputRowSets.size() && row == null; r++) {
          nextInputStream();
          inputRowSet = currentInputStream();
          row = inputRowSet.getRowImmediate();
        }
        if (row != null) {
          obtainInputRowMeta(row, inputRowSet);
          incrementLinesRead();
          addDataVolumeInIfEnabled(row);
        }
      } else {
        // What's the current input stream?
        inputRowSet = currentInputStream();
      }

      // To reduce stress on the locking system we are going to allow
      // The buffer to grow beyond "a few" entries.
      // We'll only do that if the previous transform has not ended...

      if ((!lockFreeRowSets || inputRowSet.needsThrottling())
          && !inputRowSet.isDone()
          && inputRowSet.size() <= lowerBufferBoundary
          && !isStopped()) {
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
      }

      // See if this transform is receiving partitioned data...
      // In that case it might be the case that one input row set is receiving
      // all data and
      // the other rowsets nothing. (repartitioning on the same key would do
      // that)
      //
      // We never guaranteed that the input rows would be read one by one
      // alternatively.
      // So in THIS particular case it is safe to just read 100 rows from one
      // rowset, then switch to another etc.
      // We can use timeouts to switch from one to another...
      //
      if (lockFreeRowSets) {
        if (row == null) {
          row = getRowLockFree(inputRowSet);
          if (row == null && inputRowSets.isEmpty()) {
            return null; // We're completely done.
          }
        }
      } else {
        if (waitingTime == null) {
          waitingTime = buildWaitingTime();
        }
        final var graph = currentWaitGraph();
        BufferWaitGraph.Wait readWait = null;
        try {
          while (row == null && !isStopped()) {
            if (graph != null && readWait == null) {
              row = inputRowSet.getRowImmediate();
              if (row == null && !inputRowSet.isDone()) {
                readWait = graph.reading(getTransformName(), getCopy(), inputRowSets);
              }
            }
            if (row == null) {
              row = inputRowSet.getRowWait(waitingTime.get(), TimeUnit.MILLISECONDS);
            }
            // Keep the all-alternatives wait visible across timed polls, but never across
            // consuming a row or changing the set of inputs at EOF.
            if (readWait != null && (row != null || inputRowSet.isDone())) {
              readWait.close();
              readWait = null;
            }
            boolean timeout = false;
            if (row != null) {
              obtainInputRowMeta(row, inputRowSet);
              incrementLinesRead();
              addDataVolumeInIfEnabled(row);
              blockPointer++;
              waitingTime.reset();
            } else {
              // Try once more...
              // If row is still empty and the row set is done, we remove the row
              // set from
              // the input stream and move on to the next one...
              //
              if (inputRowSet.isDone()) {
                row = inputRowSet.getRowWait(1, TimeUnit.MILLISECONDS);
                if (row == null) {

                  // Must release the read lock before acquisition of the write lock to prevent
                  // deadlocks.
                  inputRowSetsLock.readLock().unlock();

                  // Another thread might acquire the write lock before we do,
                  // and invalidate the data we have just read.
                  //
                  // This is actually fine, until we only want to remove the current rowSet -
                  // ArrayList ignores non-existing elements when removing.
                  inputRowSetsLock.writeLock().lock();
                  try {
                    removeRowSetFromInputRowSets(inputRowSet);
                    if (inputRowSets.isEmpty()) {
                      return null; // We're completely done.
                    }
                  } finally {
                    inputRowSetsLock.readLock().lock(); // downgrade to read lock
                    inputRowSetsLock.writeLock().unlock();
                  }
                } else {
                  obtainInputRowMeta(row, inputRowSet);
                  incrementLinesRead();
                  addDataVolumeInIfEnabled(row);
                }
              } else {
                timeout = true;
              }
              nextInputStream();
              inputRowSet = currentInputStream();
              // only change delay time when input stream don't switch.
              // else switch active stream and reset min delay time
              waitingTime.adjust(timeout, inputRowSet);
            }
          }
        } finally {
          if (readWait != null) {
            readWait.close();
          }
        }
      }

      // This rowSet is perhaps no longer giving back rows?
      //
      while (row == null && !stopped.get()) {
        // Try the next input row set(s) until we find a row set that still has
        // rows...
        // The getRowFrom() method removes row sets from the input row sets
        // list.
        //
        if (inputRowSets.isEmpty()) {
          return null; // We're done.
        }

        nextInputStream();
        inputRowSet = currentInputStream();
        row = getRowFrom(inputRowSet);
        obtainInputRowMeta(row, inputRowSet);
      }
    } finally {
      if (!lockFreeRowSets) {
        inputRowSetsLock.readLock().unlock();
      }
    }

    return completeRead(row);
  }

  private Object[] completeRead(Object[] row) throws HopException {
    if (row != null) {
      // OK, before we return the row, let's see if we need to check on mixing
      // row compositions...
      //
      if (pipeline.isSafeModeEnabled()) {
        pipelineMeta.checkRowMixingStatically(this, transformMeta, null);
      }

      if (!rowListeners.isEmpty()) {
        for (IRowListener listener : rowListeners) {
          listener.rowReadEvent(inputRowMeta, row);
        }
      }
    }

    // Check the rejection rates etc. as well.
    verifyRejectionRates();

    return row;
  }

  /**
   * Reads the next row with lock-free row sets, without the wait times of {@link DynamicWaitTimes}:
   * the current input first, then the next ones, without waiting. When a whole round over the
   * inputs finds nothing, the transform parks until one of them has a batch of rows or is done (see
   * {@link LockFreeRowSet#awaitAny(List, long)}), so rows on any input wake it. While nothing
   * arrives the park grows from 1 ms to 20 ms, and the next row then wakes the transform, so an
   * idle transform costs little CPU.
   *
   * @return the row, or null when every input is done (and removed) or the transform is stopped
   */
  private Object[] getRowLockFree(IRowSet inputRowSet) {
    int emptyInputs = 0;
    long idleWait = LOCK_FREE_MAX_WAIT_NANOS;
    final var graph = currentWaitGraph();
    BufferWaitGraph.Wait readWait = null;
    try {
      while (!isStopped()) {
        Object[] row = inputRowSet.getRowImmediate();
        if (row == null && inputRowSet.isDone()) {
          // rows put before the row set was done are visible now: try once more
          row = inputRowSet.getRowImmediate();
          if (row == null) {
            if (readWait != null) {
              readWait.close();
              readWait = null;
            }
            inputRowSetsLock.writeLock().lock();
            try {
              removeRowSetFromInputRowSets(inputRowSet);
            } finally {
              inputRowSetsLock.writeLock().unlock();
            }
            if (inputRowSets.isEmpty()) {
              return null;
            }
            emptyInputs = 0;
            inputRowSet = currentInputStream();
            continue;
          }
        }
        if (row != null) {
          if (readWait != null) {
            readWait.close();
            readWait = null;
          }
          obtainInputRowMeta(row, inputRowSet);
          incrementLinesRead();
          addDataVolumeInIfEnabled(row);
          blockPointer++;
          return row;
        }
        if (++emptyInputs >= inputRowSets.size()) {
          // back off while nothing arrives: lock-free inputs then wake us on their next row
          if (graph != null && readWait == null) {
            readWait = graph.reading(getTransformName(), getCopy(), inputRowSets);
          }
          if (LockFreeRowSet.awaitAny(inputRowSets, idleWait)) {
            idleWait = Math.min(idleWait * 2, LOCK_FREE_MAX_IDLE_NANOS);
          }
          emptyInputs = 0;
        }
        nextInputStream();
        inputRowSet = currentInputStream();
      }
    } finally {
      if (readWait != null) {
        readWait.close();
      }
    }
    return null;
  }

  /**
   * The first non-null row we get we'll lock in the row metadata. For scenarios with multiple
   * inputs, we move the metadata around (e.g. Merge Rows).
   *
   * @param row The input row (not null!)
   * @param inputRowSet The row set we're reading from right now
   */
  private void obtainInputRowMeta(Object[] row, IRowSet inputRowSet) {
    if (row == null) {
      return;
    }

    // Set the row metadata on the first occurrence.
    // If prevTransforms.length > 1, inputRowMeta can be changed as well.
    //
    if (inputRowMeta == null || prevTransforms.length > 1) {
      inputRowMeta = inputRowSet.getRowMeta();
    }

    // Extra sanity check
    //
    if (inputRowMeta == null) {
      int nr = 0;
      for (IRowSet rowSet : inputRowSets) {
        log.logMinimal(
            "===> Input row set #"
                + nr
                + ", done? "
                + rowSet.isDone()
                + ", size="
                + rowSet.size()
                + ", metadata? "
                + (rowSet.getRowMeta() != null));
        nr++;
      }
      log.logMinimal("===> Current input row set nr=" + currentInputRowSetNr);

      throw new HopRuntimeException(
          "No row metadata obtained for row "
              + Arrays.toString(row)
              + Const.CR
              + "inputRowSet.getRowMeta()="
              + inputRowSet.getRowMeta()
              + ", inputRowSets.size()="
              + inputRowSets.size());
    }
  }

  /**
   * IRowHandler controls how getRow/putRow are handled. The default IRowHandler will simply call
   * {@link #handleGetRow()} and {@link #handlePutRow(IRowMeta, Object[])}
   */
  public void setRowHandler(IRowHandler rowHandler) {
    Preconditions.checkNotNull(rowHandler);
    if (inlineInput != null || inlineOutput != null) {
      throw new IllegalStateException("Cannot change the row handler of a chained transform");
    }
    this.rowHandler = rowHandler;
  }

  public IRowHandler getRowHandler() {
    if (rowHandler == null) {
      rowHandler = new DefaultRowHandler();
    }
    return this.rowHandler;
  }

  /**
   * Safe mode checking.
   *
   * @param row the row
   * @throws HopRowException the hop row exception
   */
  protected void safeModeChecking(IRowMeta row) throws HopRowException {
    if (row == null) {
      return;
    }

    if (inputReferenceRow == null) {
      inputReferenceRow = row.clone(); // copy it!

      // Check for double field names.
      //
      String[] fieldnames = row.getFieldNames();
      Arrays.sort(fieldnames);
      for (int i = 0; i < fieldnames.length - 1; i++) {
        if (fieldnames[i].equals(fieldnames[i + 1])) {
          throw new HopRowException(
              BaseMessages.getString(
                  PKG, "BaseTransform.SafeMode.Exception.DoubleFieldnames", fieldnames[i]));
        }
      }
    } else {
      safeModeChecking(inputReferenceRow, row);
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#identifyErrorOutput()
   */
  @Override
  public void identifyErrorOutput() {
    if (transformMeta.isDoingErrorHandling()) {
      TransformErrorMeta transformErrorMeta = transformMeta.getTransformErrorMeta();
      outputRowSetsLock.writeLock().lock();
      try {
        for (int rowsetNr = 0; rowsetNr < outputRowSets.size(); rowsetNr++) {
          IRowSet outputRowSet = outputRowSets.get(rowsetNr);
          if (outputRowSet
              .getDestinationTransformName()
              .equalsIgnoreCase(transformErrorMeta.getTargetTransform().getName())) {
            // This is the rowset to move!
            //
            errorRowSet = outputRowSet;
            outputRowSets.remove(rowsetNr);
            return;
          }
        }
      } finally {
        outputRowSetsLock.writeLock().unlock();
      }
    }
  }

  /**
   * Safe mode checking.
   *
   * @param referenceRowMeta the reference row meta
   * @param rowMeta the row meta
   * @throws HopRowException the hop row exception
   */
  public static void safeModeChecking(IRowMeta referenceRowMeta, IRowMeta rowMeta)
      throws HopRowException {
    // See if the row we got has the same layout as the reference row.
    // First check the number of fields
    //
    if (referenceRowMeta.size() != rowMeta.size()) {
      throw new HopRowException(
          BaseMessages.getString(
              PKG,
              "BaseTransform.SafeMode.Exception.VaryingSize",
              "" + referenceRowMeta.size(),
              "" + rowMeta.size(),
              rowMeta.toString()));
    } else {
      // Check field by field for the position of the names...
      for (int i = 0; i < referenceRowMeta.size(); i++) {
        IValueMeta referenceValue = referenceRowMeta.getValueMeta(i);
        IValueMeta compareValue = rowMeta.getValueMeta(i);

        if (!referenceValue.getName().equalsIgnoreCase(compareValue.getName())) {
          throw new HopRowException(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.SafeMode.Exception.MixingLayout",
                  "" + (i + 1),
                  referenceValue.getName() + " " + referenceValue.toStringMeta(),
                  compareValue.getName() + " " + compareValue.toStringMeta()));
        }

        if (referenceValue.getType() != compareValue.getType()) {
          throw new HopRowException(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.SafeMode.Exception.MixingTypes",
                  "" + (i + 1),
                  referenceValue.getName() + " " + referenceValue.toStringMeta(),
                  compareValue.getName() + " " + compareValue.toStringMeta()));
        }

        if (referenceValue.getStorageType() != compareValue.getStorageType()) {
          throw new HopRowException(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.SafeMode.Exception.MixingStorageTypes",
                  "" + (i + 1),
                  referenceValue.getName() + " " + referenceValue.toStringMeta(),
                  compareValue.getName() + " " + compareValue.toStringMeta()));
        }
      }
    }
  }

  /**
   * Gets the row from.
   *
   * @param rowSet the row set
   * @return the row from
   * @throws HopTransformException the hop transform exception
   */
  public Object[] getRowFrom(IRowSet rowSet) throws HopTransformException {
    if (inlineInput != null) {
      throw new HopTransformException("Inline consumers must use getRow()");
    }
    Object[] row = getRowHandler().getRowFrom(rowSet);
    if (firstRowReadDate == null) {
      firstRowReadDate = new Date();
    }
    return row;
  }

  private boolean relieveStalledInputs(final BufferWaitGraph graph, final IRowSet requiredInput) {
    boolean relieved = false;
    inputRowSetsLock.readLock().lock();
    try {
      for (final var input : inputRowSets) {
        // Only consider sibling queues: the required input needs more rows, not more room.
        if (input != requiredInput
            && input instanceof AdaptiveRowSet adaptive
            && adaptive.isFull()
            && graph.shareUpstream(
                input.getOriginTransformName(), requiredInput.getOriginTransformName())
            && adaptive.relieveStalledReader()) {
          relieved = true;
        }
      }
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
    return relieved;
  }

  public Object[] handleGetRowFrom(IRowSet rowSet) throws HopTransformException {
    // Are we pausing the transform? If so, stall forever...
    //
    while (paused.get() && !stopped.get()) {
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopTransformException(e);
      }
    }

    // Have all threads started?
    // Are we running yet? If not, wait a bit until all threads have been
    // started.
    if (!this.checkPipelineRunning) {
      while (!pipeline.isRunning() && !stopped.get()) {
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
      }
      this.checkPipelineRunning = true;
    }
    Object[] rowData = null;

    // To reduce stress on the locking system we are going to allow
    // The buffer to grow beyond "a few" entries.
    // We'll only do that if the previous transform has not ended...

    if ((!lockFreeRowSets || rowSet.needsThrottling())
        && !rowSet.isDone()
        && rowSet.size() <= lowerBufferBoundary
        && !isStopped()) {
      Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
    }

    // Grab a row... If nothing received after a timeout, try again.
    //
    final var graph = currentWaitGraph();
    rowData = graph == null ? rowSet.getRow() : rowSet.getRowImmediate();
    if (rowData == null && !rowSet.isDone()) {
      try (final var wait =
          graph == null ? null : graph.reading(getTransformName(), getCopy(), List.of(rowSet))) {
        long nextStallCheck =
            wait == null
                ? 0
                : System.nanoTime()
                    + (stalledInputRelieved ? REPEATED_STALL_NANOS : STALLED_INPUT_NANOS);
        while (rowData == null && !rowSet.isDone() && !stopped.get()) {
          if (wait != null && System.nanoTime() - nextStallCheck >= 0 && rowSet.size() == 0) {
            stalledInputRelieved |= relieveStalledInputs(graph, rowSet);
            // Rate-limit speculative relief even when it moved rows successfully.
            nextStallCheck = System.nanoTime() + REPEATED_STALL_NANOS;
          }
          rowData = rowSet.getRow();
        }
      }
    }

    // Still nothing: no more rows to be had?
    //
    if (rowData == null && rowSet.isDone()) {
      // Try one more time to get a row to make sure we don't get a
      // race-condition between the get and the isDone()
      //
      rowData = rowSet.getRow();
    }

    if (stopped.get()) {
      if (log.isDebug()) {
        logDebug(BaseMessages.getString(PKG, "BaseTransform.Log.StopLookingForMoreRows"));
      }
      stopAll();
      return null;
    }

    if (rowData == null && rowSet.isDone()) {
      // Try one more time...
      //
      rowData = rowSet.getRow();
      if (rowData == null) {
        // lock-free row sets do not use wait times
        if (!lockFreeRowSets && waitingTime == null) {
          Integer waitTime = 20;
          if (pipeline.getPipelineRunConfiguration().getEngineRunConfiguration()
              instanceof LocalPipelineRunConfiguration runconfig) {
            waitTime = Integer.parseInt(runconfig.getWaitTime());
          }
          if (waitTime == null) waitTime = 20;

          waitingTime =
              DynamicWaitTimes.build(inputRowSets, this::getCurrentInputRowSetNr, waitTime);
        }
        // Must release the read lock before acquisition of the write lock to prevent deadlocks.
        //
        // But #handleGetRowFrom() can be called either from outside or from handleGetRow().
        // So a current thread might hold the read lock (possibly reentrantly) and might not.
        // We therefore must release it conditionally.
        int holdCount = inputRowSetsLock.getReadHoldCount();
        for (int i = 0; i < holdCount; i++) {
          inputRowSetsLock.readLock().unlock();
        }
        // Just like in handleGetRow() method, an another thread might acquire the write lock before
        // we do.
        // Here this is also fine, until we only want to remove the given rowSet - ArrayList ignores
        // non-existing
        // elements when removing.
        inputRowSetsLock.writeLock().lock();
        try {
          removeRowSetFromInputRowSets(rowSet);

          // Downgrade to read lock by restoring to the previous state before releasing the write
          // lock
          for (int i = 0; i < holdCount; i++) {
            inputRowSetsLock.readLock().lock();
          }

          return null;
        } finally {
          inputRowSetsLock.writeLock().unlock();
        }
      }
    }
    incrementLinesRead();
    addDataVolumeInIfEnabled(rowData);

    // call all rowlisteners...
    //
    for (IRowListener listener : rowListeners) {
      listener.rowReadEvent(rowSet.getRowMeta(), rowData);
    }

    return rowData;
  }

  /**
   * Find input row set.
   *
   * @param sourceTransformName the source transform
   * @return the row set
   * @throws HopTransformException the hop transform exception
   */
  public IRowSet findInputRowSet(String sourceTransformName) throws HopTransformException {
    // Check to see that "sourceTransform" only runs in a single copy
    // Otherwise you'll see problems during execution.
    //
    TransformMeta sourceTransformMeta = pipelineMeta.findTransform(sourceTransformName);
    if (sourceTransformMeta == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Exception.SourceTransformToReadFromDoesntExist",
              sourceTransformName));
    }

    // If this transform is partitioned but the source isn't, throw an error
    //
    if (transformMeta.isPartitioned() && !sourceTransformMeta.isPartitioned()) {
      throw new HopTransformException(
          "When reading from info transforms and running partitioned the source transform needs to be partitioned in the same way");
    }

    // If the source transform is partitioned but this one isn't, throw an error
    //
    if (!transformMeta.isPartitioned() && sourceTransformMeta.isPartitioned()) {
      throw new HopTransformException(
          "The info transform to read data from called ["
              + sourceTransformMeta.getName()
              + "] is partitioned when transform ["
              + getTransformName()
              + "] isn't.  Make sure both are partitioned or neither.");
    }

    // If both transforms are partitioned it's OK to run in parallel...
    //
    if (sourceTransformMeta.isPartitioned()
        && !sourceTransformMeta.isRepartitioning()
        && transformMeta.isPartitioned()) {
      if (!sourceTransformMeta
          .getTransformPartitioningMeta()
          .equals(transformMeta.getTransformPartitioningMeta())) {
        throw new HopTransformException(
            "When reading from info transforms and running partitioned the source transform needs to be partitioned in the same way");
      }
      return findInputRowSet(sourceTransformName, getCopy(), getTransformName(), getCopy());
    }

    if (sourceTransformMeta.getCopies(this) > 1) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Exception.SourceTransformToReadFromCantRunInMultipleCopies",
              sourceTransformName,
              Integer.toString(sourceTransformMeta.getCopies(this))));
    }

    return findInputRowSet(sourceTransformName, 0, getTransformName(), getCopy());
  }

  /**
   * Find input row set.
   *
   * @param from the from
   * @param fromCopy the fromcopy
   * @param to the to
   * @param toCopy the tocopy
   * @return the row set
   */
  public IRowSet findInputRowSet(String from, int fromCopy, String to, int toCopy) {
    inputRowSetsLock.readLock().lock();
    try {
      for (IRowSet rs : inputRowSets) {
        if (rs.getOriginTransformName().equalsIgnoreCase(from)
            && rs.getDestinationTransformName().equalsIgnoreCase(to)
            && rs.getOriginTransformCopy() == fromCopy
            && rs.getDestinationTransformCopy() == toCopy) {
          return rs;
        }
      }
    } finally {
      inputRowSetsLock.readLock().unlock();
    }

    return null;
  }

  /**
   * Find output row set.
   *
   * @param targetTransform the target transform
   * @return the row set
   * @throws HopTransformException the hop transform exception
   */
  public IRowSet findOutputRowSet(String targetTransform) throws HopTransformException {

    // Check to see that "targetTransform" only runs in a single copy
    // Otherwise you'll see problems during execution.
    //
    TransformMeta targetTransformMeta = pipelineMeta.findTransform(targetTransform);
    if (targetTransformMeta == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "BaseTransform.Exception.TargetTransformToWriteToDoesntExist", targetTransform));
    }

    if (targetTransformMeta.getCopies(this) > 1) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Exception.TargetTransformToWriteToCantRunInMultipleCopies",
              targetTransform,
              Integer.toString(targetTransformMeta.getCopies(this))));
    }

    return findOutputRowSet(getTransformName(), getCopy(), targetTransform, 0);
  }

  /**
   * Find an output rowset in a running pipeline. It will also look at the "to" transform to see if
   * this is a mapping. If it is, it will find the appropriate rowset in that pipeline.
   *
   * @param from
   * @param fromcopy
   * @param to
   * @param tocopy
   * @return The rowset or null if none is found.
   */
  public IRowSet findOutputRowSet(String from, int fromcopy, String to, int tocopy) {
    outputRowSetsLock.readLock().lock();
    try {
      for (IRowSet rs : outputRowSets) {
        if (rs.getOriginTransformName().equalsIgnoreCase(from)
            && rs.getDestinationTransformName().equalsIgnoreCase(to)
            && rs.getOriginTransformCopy() == fromcopy
            && rs.getDestinationTransformCopy() == tocopy) {
          return rs;
        }
      }
    } finally {
      outputRowSetsLock.readLock().unlock();
    }

    // Still nothing found!
    //
    return null;
  }

  //
  // We have to tell the next transform we're finished with
  // writing to output rowset(s)!
  //
  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#setOutputDone()
   */
  @Override
  public void setOutputDone() {
    RuntimeException failure = null;
    outputRowSetsLock.readLock().lock();
    try {
      if (log.isDebug()) {
        logDebug(
            BaseMessages.getString(
                PKG, "BaseTransform.Log.OutputDone", String.valueOf(outputRowSets.size())));
      }
      for (IRowSet rs : outputRowSets) {
        failure = markOutputDone(rs, failure);
      }
      if (errorRowSet != null) {
        failure = markOutputDone(errorRowSet, failure);
      }
    } finally {
      lastRowWrittenDate = new Date();
      outputRowSetsLock.readLock().unlock();
    }
    if (failure != null) {
      throw failure;
    }

    if (!isStopped() && !isUnconsumedMainInputAllowed() && hasUnreadMainInput()) {
      logDisallowedMainInput();
      stopAll();
    }
  }

  private static RuntimeException markOutputDone(IRowSet output, RuntimeException failure) {
    try {
      output.setDone();
    } catch (RuntimeException e) {
      if (failure == null) {
        return e;
      }
      if (failure != e) {
        failure.addSuppressed(e);
      }
    }
    return failure;
  }

  /**
   * @return true if this transform is configured not to drain main input but has main predecessor
   *     hops. Logs the error and increments the error count.
   */
  private boolean hasDisallowedMainInputHops() {
    if (isUnconsumedMainInputAllowed() || !hasMainPredecessorsThatAreNotConsumed()) {
      return false;
    }
    logDisallowedMainInput();
    return true;
  }

  private boolean hasMainPredecessorsThatAreNotConsumed() {
    if (meta == null || meta.consumesMainInput() || pipelineMeta == null || transformMeta == null) {
      return false;
    }
    List<TransformMeta> mainPrev = pipelineMeta.findPreviousMainTransforms(transformMeta);
    return mainPrev != null && !mainPrev.isEmpty();
  }

  private boolean isUnconsumedMainInputAllowed() {
    return Const.toBoolean(getVariable(Const.HOP_ALLOW_UNCONSUMED_MAIN_INPUT, "N"));
  }

  private void logDisallowedMainInput() {
    List<TransformMeta> mainPrev = pipelineMeta.findPreviousMainTransforms(transformMeta);
    String fromNames = "";
    if (mainPrev != null && !mainPrev.isEmpty()) {
      StringBuilder builder = new StringBuilder();
      for (int i = 0; i < mainPrev.size(); i++) {
        if (i > 0) {
          builder.append(", ");
        }
        builder.append(mainPrev.get(i).getName());
      }
      fromNames = builder.toString();
    }
    String hint = meta.getMainInputRequirementHint();
    if (Utils.isEmpty(hint)) {
      logError(
          BaseMessages.getString(
              PKG, "BaseTransform.Log.DoesNotConsumeMainInput", getTransformName(), fromNames));
    } else {
      logError(
          BaseMessages.getString(
              PKG,
              "BaseTransform.Log.DoesNotConsumeMainInput.Hint",
              getTransformName(),
              fromNames,
              hint));
    }
    setErrors(getErrors() + 1);
  }

  @VisibleForTesting
  boolean hasUnreadMainInput() {
    if (!hasMainPredecessorsThatAreNotConsumed()) {
      return false;
    }
    Set<String> names = new HashSet<>();
    for (TransformMeta prev : pipelineMeta.findPreviousMainTransforms(transformMeta)) {
      if (prev != null && prev.getName() != null) {
        names.add(prev.getName());
      }
    }
    inputRowSetsLock.readLock().lock();
    try {
      for (IRowSet rs : inputRowSets) {
        if (rs == null || !names.contains(rs.getOriginTransformName())) {
          continue;
        }
        if (rs.size() > 0 || !rs.isDone()) {
          return true;
        }
      }
      return false;
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
  }

  /**
   * This method finds the surrounding transforms and rowsets for this base transform. This
   * transforms keeps it's own list of rowsets (etc.) to prevent it from having to search every
   * time.
   *
   * <p>Note that all rowsets input and output is already created by pipeline itself. So in this
   * place we will look and choose which rowsets will be used by this particular transform.
   *
   * <p>We will collect all input rowsets and output rowsets so transform will be able to read input
   * data, and write to the output.
   *
   * <p>Transforms can run in multiple copies, on in partitioned fashion. For this case we should
   * take in account that in different cases we should take in account one to one, one to many and
   * other cases properly.
   */
  public void dispatch() {
    if (pipelineMeta == null) { // for preview reasons, no dispatching is done!
      return;
    }

    TransformMeta transformMeta = pipelineMeta.findTransform(transformName);

    if (log.isDetailed()) {
      logDetailed(BaseMessages.getString(PKG, "BaseTransform.Log.StartingBuffersAllocation"));
    }

    // How many next transforms are there? 0, 1 or more??
    // How many transforms do we send output to?
    List<TransformMeta> previousTransforms =
        pipelineMeta.findPreviousTransforms(transformMeta, true);
    List<TransformMeta> succeedingTransforms = pipelineMeta.findNextTransforms(transformMeta);

    int nrInput = previousTransforms.size();
    int nrOutput = succeedingTransforms.size();

    inputRowSetsLock.writeLock().lock();
    outputRowSetsLock.writeLock().lock();
    try {
      errorRowSet = null;
      prevTransforms = new TransformMeta[nrInput];
      nextTransforms = new TransformMeta[nrOutput];

      currentInputRowSetNr = 0; // we start with input[0]

      if (log.isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG,
                "BaseTransform.Log.TransformMeta",
                String.valueOf(nrInput),
                String.valueOf(nrOutput)));
      }
      // populate input rowsets.
      for (int i = 0; i < previousTransforms.size(); i++) {
        prevTransforms[i] = previousTransforms.get(i);
        if (log.isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.Log.GotPreviousTransform",
                  transformName,
                  String.valueOf(i),
                  prevTransforms[i].getName()));
        }

        // Looking at the previous transform, you can have either 1 rowset to look at or more then
        // one.
        int prevCopies = prevTransforms[i].getCopies(this);
        int nextCopies = transformMeta.getCopies(this);
        if (log.isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.Log.InputRowInfo",
                  String.valueOf(prevCopies),
                  String.valueOf(nextCopies)));
        }

        int nrCopies;
        int dispatchType;
        boolean repartitioning;
        if (prevTransforms[i].isPartitioned()) {
          repartitioning =
              !prevTransforms[i]
                  .getTransformPartitioningMeta()
                  .equals(transformMeta.getTransformPartitioningMeta());
        } else {
          repartitioning = transformMeta.isPartitioned();
        }

        if (prevCopies == 1 && nextCopies == 1) {
          // normal hop
          dispatchType = Pipeline.TYPE_DISP_1_1;
          nrCopies = 1;
        } else if (prevCopies == 1 && nextCopies > 1) {
          // one to many hop
          dispatchType = Pipeline.TYPE_DISP_1_N;
          nrCopies = 1;
        } else if (prevCopies > 1 && nextCopies == 1) {
          // from many to one hop
          dispatchType = Pipeline.TYPE_DISP_N_1;
          nrCopies = prevCopies;
        } else if (prevCopies == nextCopies && !repartitioning) {
          // this may be many-to-many or swim-lanes hop
          dispatchType = Pipeline.TYPE_DISP_N_N;
          nrCopies = 1;
        } else { // > 1!
          dispatchType = Pipeline.TYPE_DISP_N_M;
          nrCopies = prevCopies;
        }

        for (int c = 0; c < nrCopies; c++) {
          IRowSet rowSet = null;
          switch (dispatchType) {
            case Pipeline.TYPE_DISP_1_1:
              rowSet = pipeline.findRowSet(prevTransforms[i].getName(), 0, transformName, 0);
              break;
            case Pipeline.TYPE_DISP_1_N:
              rowSet =
                  pipeline.findRowSet(prevTransforms[i].getName(), 0, transformName, getCopy());
              break;
            case Pipeline.TYPE_DISP_N_1:
              rowSet = pipeline.findRowSet(prevTransforms[i].getName(), c, transformName, 0);
              break;
            case Pipeline.TYPE_DISP_N_N:
              rowSet =
                  pipeline.findRowSet(
                      prevTransforms[i].getName(), getCopy(), transformName, getCopy());
              break;
            case Pipeline.TYPE_DISP_N_M:
              rowSet =
                  pipeline.findRowSet(prevTransforms[i].getName(), c, transformName, getCopy());
              break;
            default:
              break;
          }
          if (rowSet != null) {
            inputRowSets.add(rowSet);
            if (log.isDetailed()) {
              logDetailed(
                  BaseMessages.getString(
                      PKG, "BaseTransform.Log.FoundInputRowset", rowSet.getName()));
            }
          } else {
            if (!prevTransforms[i].isMapping() && !transformMeta.isMapping()) {
              logError(BaseMessages.getString(PKG, "BaseTransform.Log.UnableToFindInputRowset"));
              setErrors(1);
              stopAll();
              return;
            }
          }
        }
      }
      // And now the output part!
      for (int i = 0; i < nrOutput; i++) {
        nextTransforms[i] = succeedingTransforms.get(i);

        int prevCopies = transformMeta.getCopies(this);
        int nextCopies = nextTransforms[i].getCopies(this);

        if (log.isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "BaseTransform.Log.OutputRowInfo",
                  String.valueOf(prevCopies),
                  String.valueOf(nextCopies)));
        }

        int nrCopies;
        int dispatchType;
        boolean repartitioning;
        if (transformMeta.isPartitioned()) {
          repartitioning =
              !transformMeta
                  .getTransformPartitioningMeta()
                  .equals(nextTransforms[i].getTransformPartitioningMeta());
        } else {
          repartitioning = nextTransforms[i].isPartitioned();
        }

        if (prevCopies == 1 && nextCopies == 1) {
          dispatchType = Pipeline.TYPE_DISP_1_1;
          nrCopies = 1;
        } else if (prevCopies == 1 && nextCopies > 1) {
          dispatchType = Pipeline.TYPE_DISP_1_N;
          nrCopies = nextCopies;
        } else if (prevCopies > 1 && nextCopies == 1) {
          dispatchType = Pipeline.TYPE_DISP_N_1;
          nrCopies = 1;
        } else if (prevCopies == nextCopies && !repartitioning) {
          dispatchType = Pipeline.TYPE_DISP_N_N;
          nrCopies = 1;
        } else { // > 1!
          dispatchType = Pipeline.TYPE_DISP_N_M;
          nrCopies = nextCopies;
        }

        for (int c = 0; c < nrCopies; c++) {
          IRowSet rowSet = null;
          switch (dispatchType) {
            case Pipeline.TYPE_DISP_1_1:
              rowSet = pipeline.findRowSet(transformName, 0, nextTransforms[i].getName(), 0);
              break;
            case Pipeline.TYPE_DISP_1_N:
              rowSet = pipeline.findRowSet(transformName, 0, nextTransforms[i].getName(), c);
              break;
            case Pipeline.TYPE_DISP_N_1:
              rowSet =
                  pipeline.findRowSet(transformName, getCopy(), nextTransforms[i].getName(), 0);
              break;
            case Pipeline.TYPE_DISP_N_N:
              rowSet =
                  pipeline.findRowSet(
                      transformName, getCopy(), nextTransforms[i].getName(), getCopy());
              break;
            case Pipeline.TYPE_DISP_N_M:
              rowSet =
                  pipeline.findRowSet(transformName, getCopy(), nextTransforms[i].getName(), c);
              break;
            default:
              break;
          }
          if (rowSet != null) {
            outputRowSets.add(rowSet);
            if (log.isDetailed()) {
              logDetailed(
                  BaseMessages.getString(
                      PKG, "BaseTransform.Log.FoundOutputRowset", rowSet.getName()));
            }
          } else {
            if (!transformMeta.isMapping() && !nextTransforms[i].isMapping()) {
              logError(BaseMessages.getString(PKG, "BaseTransform.Log.UnableToFindOutputRowset"));
              setErrors(1);
              stopAll();
              return;
            }
          }
        }
      }
    } finally {
      inputRowSetsLock.writeLock().unlock();
      outputRowSetsLock.writeLock().unlock();
    }

    if (transformMeta.getTargetTransformPartitioningMeta() != null) {
      nextTransformPartitioningMeta = transformMeta.getTargetTransformPartitioningMeta();
    }

    if (log.isDetailed()) {
      logDetailed(BaseMessages.getString(PKG, "BaseTransform.Log.FinishedDispatching"));
    }
  }

  /**
   * Checks if is basic.
   *
   * @return true, if is basic
   */
  public boolean isBasic() {
    return log.isBasic();
  }

  /**
   * Checks if is detailed.
   *
   * @return true, if is detailed
   */
  public boolean isDetailed() {
    return log.isDetailed();
  }

  /**
   * Checks if is debug.
   *
   * @return true, if is debug
   */
  public boolean isDebug() {
    return log.isDebug();
  }

  /**
   * Checks if is row level.
   *
   * @return true, if is row level
   */
  public boolean isRowLevel() {
    return log.isRowLevel();
  }

  /**
   * Log minimal.
   *
   * @param message the message
   */
  public void logMinimal(String message) {
    log.logMinimal(message);
  }

  /**
   * Log minimal.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logMinimal(String message, Object... arguments) {
    log.logMinimal(message, arguments);
  }

  /**
   * Log basic.
   *
   * @param message the message
   */
  public void logBasic(String message) {
    log.logBasic(message);
  }

  /**
   * Log basic.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logBasic(String message, Object... arguments) {
    log.logBasic(message, arguments);
  }

  /**
   * Log detailed.
   *
   * @param message the message
   */
  public void logDetailed(String message) {
    log.logDetailed(message);
  }

  /**
   * Log detailed.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logDetailed(String message, Object... arguments) {
    log.logDetailed(message, arguments);
  }

  /**
   * Log debug.
   *
   * @param message the message
   */
  public void logDebug(String message) {
    log.logDebug(message);
  }

  /**
   * Log debug.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logDebug(String message, Object... arguments) {
    log.logDebug(message, arguments);
  }

  /**
   * Log rowlevel.
   *
   * @param message the message
   */
  public void logRowlevel(String message) {
    log.logRowlevel(message);
  }

  /**
   * Log rowlevel.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logRowlevel(String message, Object... arguments) {
    log.logRowlevel(message, arguments);
  }

  /**
   * Log error.
   *
   * @param message the message
   */
  public void logError(String message) {
    log.logError(message);
  }

  /**
   * Log error.
   *
   * @param message the message
   * @param e the e
   */
  public void logError(String message, Throwable e) {
    log.logError(message, e);
  }

  /**
   * Log error.
   *
   * @param message the message
   * @param arguments the arguments
   */
  public void logError(String message, Object... arguments) {
    log.logError(message, arguments);
  }

  /**
   * Output is done.
   *
   * @return true, if successful
   */
  public boolean outputIsDone() {
    int nrstopped = 0;

    outputRowSetsLock.readLock().lock();
    try {
      for (IRowSet rs : outputRowSets) {
        if (rs.isDone()) {
          nrstopped++;
        }
      }
      return nrstopped >= outputRowSets.size();
    } finally {
      outputRowSetsLock.readLock().unlock();
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#stopAll()
   */
  @Override
  public void stopAll() {
    stopped.set(true);
    pipeline.stopAll();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#isStopped()
   */
  @Override
  public boolean isStopped() {
    return stopped.get();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#isRunning()
   */
  @Override
  public boolean isRunning() {
    return running.get();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#isPaused()
   */
  @Override
  public boolean isPaused() {
    return paused.get();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#setStopped(boolean)
   */
  @Override
  public void setStopped(boolean stopped) {
    this.stopped.set(stopped);
  }

  @Override
  public void setSafeStopped(boolean stopped) {
    this.safeStopped.set(stopped);
  }

  @Override
  public boolean isSafeStopped() {
    return safeStopped.get();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#setRunning(boolean)
   */
  @Override
  public void setRunning(boolean running) {
    if (running && pipeline instanceof Pipeline local) {
      bufferWaitGraph = local.getBufferWaitGraph();
      executionThread = bufferWaitGraph == null ? null : Thread.currentThread();
    } else {
      executionThread = null;
    }
    this.running.set(running);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#pauseRunning()
   */
  @Override
  public void pauseRunning() {
    setPaused(true);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#resumeRunning()
   */
  @Override
  public void resumeRunning() {
    setPaused(false);
  }

  /**
   * Sets the paused.
   *
   * @param paused the new paused
   */
  public void setPaused(boolean paused) {
    this.paused.set(paused);
  }

  /**
   * Sets the paused.
   *
   * @param paused the new paused
   */
  public void setPaused(AtomicBoolean paused) {
    this.paused = paused;
  }

  /**
   * Checks if is initialising.
   *
   * @return true, if is initialising
   */
  public boolean isInitialising() {
    return init;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#markStart()
   */
  @Override
  public void markStart() {
    Calendar cal = Calendar.getInstance();
    startTime = cal.getTime();
  }

  /** Sets the internal variables. */
  public void setInternalVariables() {
    setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_NAME, transformName);
    setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, Integer.toString(getCopy()));
    // The log channel isn't created yet when the constructor initializes the variables.
    //
    if (log != null) {
      setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_ID, log.getLogChannelId());
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#markStop()
   */
  @Override
  public void markStop() {
    synchronized (this) {
      // Publish the terminal state once, but never call external listeners under this monitor.
      // A listener can stop the pipeline and acquire another transform's monitor.
      if (!markStopped.compareAndSet(false, true)) {
        return;
      }
      stopTime = Calendar.getInstance().getTime();
      setRunning(false);
    }
    fireTransformFinishedListeners();
  }

  private void fireTransformFinishedListeners() {
    final List<ITransformFinishedListener> listeners;
    synchronized (transformFinishedListeners) {
      listeners = new ArrayList<>(transformFinishedListeners);
    }
    for (ITransformFinishedListener transformListener : listeners) {
      transformListener.transformFinished(pipeline, transformMeta, this);
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getRuntime()
   */
  @Override
  public long getExecutionDuration() {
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

  @Override
  public long getInputBufferSize() {
    long total = 0L;
    for (IRowSet inputRowSet : getInputRowSets()) {
      total += inputRowSet.size();
    }
    return total;
  }

  @Override
  public long getOutputBufferSize() {
    long total = 0L;
    for (IRowSet outputRowSet : getOutputRowSets()) {
      total += outputRowSet.size();
    }
    return total;
  }

  /*
   * (non-Javadoc)
   *
   * @see java.lang.Object#toString()
   */
  @Override
  public String toString() {
    StringBuilder string = new StringBuilder(50);

    if (!Utils.isEmpty(partitionId)) {
      string.append(transformName).append('.').append(partitionId);
    } else {
      string.append(transformName).append('.').append(getCopy());
    }

    return string.toString();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#rowsetOutputSize()
   */
  @Override
  public int rowsetOutputSize() {
    int size = 0;

    outputRowSetsLock.readLock().lock();
    try {
      for (IRowSet outputRowSet : outputRowSets) {
        size += outputRowSet.size();
      }
    } finally {
      outputRowSetsLock.readLock().unlock();
    }

    return size;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#rowsetInputSize()
   */
  @Override
  public int rowsetInputSize() {
    int size = 0;

    inputRowSetsLock.readLock().lock();
    try {
      for (IRowSet inputRowSet : inputRowSets) {
        size += inputRowSet.size();
      }
    } finally {
      inputRowSetsLock.readLock().unlock();
    }

    return size;
  }

  /**
   * Perform actions to stop a running transform. This can be stopping running Sql queries (cancel),
   * etc. Default it doesn't do anything.
   *
   * @throws HopException in case something goes wrong
   */
  @Override
  public void stopRunning() throws HopException {
    // Nothing by default
  }

  /** Log summary. */
  public void logSummary() {
    synchronized (statusCountersLock) {
      long li = getLinesInput();
      long lo = getLinesOutput();
      long lr = getLinesRead();
      long lw = getLinesWritten();
      long lu = getLinesUpdated();
      long lj = getLinesRejected();
      if (li > 0 || lo > 0 || lr > 0 || lw > 0 || lu > 0 || lj > 0 || errors > 0) {
        logBasic(
            BaseMessages.getString(
                PKG,
                "BaseTransform.Log.SummaryInfo",
                String.valueOf(li),
                String.valueOf(lo),
                String.valueOf(lr),
                String.valueOf(lw),
                String.valueOf(lw),
                String.valueOf(errors + lj)));
      } else {
        logDetailed(
            BaseMessages.getString(
                PKG,
                "BaseTransform.Log.SummaryInfo",
                String.valueOf(li),
                String.valueOf(lo),
                String.valueOf(lr),
                String.valueOf(lw),
                String.valueOf(lw),
                String.valueOf(errors + lj)));
      }
    }
  }

  @Override
  public String getTransformPluginId() {
    if (transformMeta != null) {
      return transformMeta.getTransformPluginId();
    }
    return null;
  }

  /**
   * @return Returns the inputRowSets.
   */
  @Override
  public List<IRowSet> getInputRowSets() {
    inputRowSetsLock.readLock().lock();
    try {
      return new ArrayList<>(inputRowSets);
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
  }

  @Override
  public void addRowSetToInputRowSets(IRowSet rowSet) {
    inputRowSetsLock.writeLock().lock();
    try {
      if (inlineInput != null || inlineOutput != null) {
        throw new IllegalStateException("Cannot add an input to a chained transform");
      }
      inputRowSets.add(rowSet);
      // The wait times track one entry per input: rebuild them so they include this row set.
      // Rebuild in place, a reader must never see null once they were built.
      if (waitingTime != null) {
        waitingTime = buildWaitingTime();
      }
    } finally {
      inputRowSetsLock.writeLock().unlock();
    }
  }

  /** Wait times for reading from {@link #inputRowSets} with blocking row sets. */
  private DynamicWaitTimes.SingleStreamStatus buildWaitingTime() {
    Integer waitTime =
        Const.toInt(EnvUtil.getSystemProperty(Const.HOP_DEFAULT_BUFFER_POLLING_WAITTIME), 20);
    if (pipeline.getPipelineRunConfiguration().getEngineRunConfiguration()
        instanceof LocalPipelineRunConfiguration runconfig) {
      waitTime = Const.toInt(runconfig.getWaitTime(), waitTime);
    }
    return DynamicWaitTimes.build(inputRowSets, this::getCurrentInputRowSetNr, waitTime);
  }

  private void removeRowSetFromInputRowSets(IRowSet rowSet) {
    inputRowSets.remove(rowSet);
    if (waitingTime != null) {
      waitingTime.remove(rowSet); // null when lock-free row sets do not use wait times
    }
    if (currentInputRowSetNr > 0) {
      currentInputRowSetNr--;
    }
  }

  protected IRowSet getFirstInputRowSet() {
    inputRowSetsLock.readLock().lock();
    try {
      return inputRowSets.get(0);
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
  }

  protected void clearInputRowSets() {
    inputRowSetsLock.writeLock().lock();
    try {
      inputRowSets.clear();
    } finally {
      inputRowSetsLock.writeLock().unlock();
    }
  }

  protected void swapFirstInputRowSetIfExists(String transformName) {
    inputRowSetsLock.writeLock().lock();
    try {
      for (int i = 0; i < inputRowSets.size(); i++) {
        IRowSet rs = inputRowSets.get(i);
        if (rs.getOriginTransformName().equalsIgnoreCase(transformName)) {
          // swap this one and position 0...that means, the main stream is always stream 0 --> easy!
          //
          IRowSet zero = inputRowSets.get(0);
          inputRowSets.set(0, rs);
          inputRowSets.set(i, zero);
        }
      }
    } finally {
      inputRowSetsLock.writeLock().unlock();
    }
  }

  /**
   * @param inputRowSets The inputRowSets to set.
   */
  public void setInputRowSets(List<IRowSet> inputRowSets) {
    inputRowSetsLock.writeLock().lock();
    try {
      if (inlineInput != null || inlineOutput != null) {
        throw new IllegalStateException("Cannot replace inputs of a chained transform");
      }
      this.inputRowSets = lockFreeRowSets ? new CopyOnWriteArrayList<>(inputRowSets) : inputRowSets;
    } finally {
      inputRowSetsLock.writeLock().unlock();
    }
  }

  /**
   * @return Returns the outputRowSets.
   */
  @Override
  public List<IRowSet> getOutputRowSets() {
    outputRowSetsLock.readLock().lock();
    try {
      return new ArrayList<>(outputRowSets);
    } finally {
      outputRowSetsLock.readLock().unlock();
    }
  }

  @Override
  public void addRowSetToOutputRowSets(IRowSet rowSet) {
    outputRowSetsLock.writeLock().lock();
    try {
      if (inlineInput != null || inlineOutput != null) {
        throw new IllegalStateException("Cannot add an output to a chained transform");
      }
      outputRowSets.add(rowSet);
    } finally {
      outputRowSetsLock.writeLock().unlock();
    }
  }

  protected void clearOutputRowSets() {
    outputRowSetsLock.writeLock().lock();
    try {
      outputRowSets.clear();
    } finally {
      outputRowSetsLock.writeLock().unlock();
    }
  }

  /**
   * @param outputRowSets The outputRowSets to set.
   */
  public void setOutputRowSets(List<IRowSet> outputRowSets) {
    outputRowSetsLock.writeLock().lock();
    try {
      if (inlineInput != null || inlineOutput != null) {
        throw new IllegalStateException("Cannot replace outputs of a chained transform");
      }
      this.outputRowSets =
          lockFreeRowSets ? new CopyOnWriteArrayList<>(outputRowSets) : outputRowSets;
    } finally {
      outputRowSetsLock.writeLock().unlock();
    }
  }

  /**
   * @return Returns the distributed.
   */
  public boolean isDistributed() {
    return distributed;
  }

  /**
   * @param distributed The distributed to set.
   */
  public void setDistributed(boolean distributed) {
    this.distributed = distributed;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#addRowListener(org.apache.hop.pipeline.transform.IRowListener)
   */
  @Override
  public void addRowListener(IRowListener rowListener) {
    rowListeners.add(rowListener);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#removeRowListener(org.apache.hop.pipeline.transform.IRowListener)
   */
  @Override
  public void removeRowListener(IRowListener rowListener) {
    rowListeners.remove(rowListener);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getRowListeners()
   */
  @Override
  public List<IRowListener> getRowListeners() {
    if (rowListenersView == null) {
      rowListenersView = Collections.unmodifiableList(rowListeners);
    }
    return rowListenersView;
  }

  @Override
  public void addRowToListener(IRowToListener rowToListener) {
    rowToListeners.add(rowToListener);
  }

  @Override
  public void removeRowToListener(IRowToListener rowToListener) {
    rowToListeners.remove(rowToListener);
  }

  @Override
  public List<IRowToListener> getRowToListeners() {
    return Collections.unmodifiableList(rowToListeners);
  }

  /**
   * Adds the result file.
   *
   * @param resultFile the result file
   */
  public void addResultFile(ResultFile resultFile) {
    ReentrantReadWriteLock.WriteLock lock = resultFilesLock.writeLock();
    lock.lock();
    try {
      resultFiles.put(resultFile.getFile().toString(), resultFile);
    } finally {
      lock.unlock();
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getResultFiles()
   */
  @Override
  public Map<String, ResultFile> getResultFiles() {
    ReentrantReadWriteLock.ReadLock lock = resultFilesLock.readLock();
    lock.lock();
    try {
      return new HashMap<>(this.resultFiles);
    } finally {
      lock.unlock();
    }
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getStatus()
   */
  @Override
  public ComponentExecutionStatus getStatus() {
    // Is this thread alive or not?
    //
    if (isRunning()) {
      if (isStopped()) {
        return ComponentExecutionStatus.STATUS_HALTING;
      } else {
        if (isPaused()) {
          return ComponentExecutionStatus.STATUS_PAUSED;
        } else {
          return ComponentExecutionStatus.STATUS_RUNNING;
        }
      }
    } else {
      // Transform is not running... What are we doing?
      //
      // An init thread is running...
      //
      if (pipeline.isPreparing()) {
        if (isInitialising()) {
          return ComponentExecutionStatus.STATUS_INIT;
        } else {
          // Done initializing, but other threads are still busy.
          // So this transform is idle
          //
          return ComponentExecutionStatus.STATUS_IDLE;
        }
      } else {
        // It's not running, it's not initializing, so what is it doing?
        //
        if (isStopped()) {
          return ComponentExecutionStatus.STATUS_STOPPED;
        } else {
          // To be sure (race conditions and all), get the rest in ITransformData object:
          //
          if (data.getStatus() == ComponentExecutionStatus.STATUS_DISPOSED) {
            return ComponentExecutionStatus.STATUS_FINISHED;
          } else {
            return data.getStatus();
          }
        }
      }
    }
  }

  /**
   * @return the partitionId
   */
  @Override
  public String getPartitionId() {
    return partitionId;
  }

  /**
   * @param partitionId the partitionId to set
   */
  @Override
  public void setPartitionId(String partitionId) {
    this.partitionId = partitionId;
  }

  /**
   * @return the partitionTargets
   */
  public Map<String, BlockingRowSet> getPartitionTargets() {
    return partitionTargets;
  }

  /**
   * @param partitionTargets the partitionTargets to set
   */
  public void setPartitionTargets(Map<String, BlockingRowSet> partitionTargets) {
    this.partitionTargets = partitionTargets;
  }

  /**
   * @return the repartitioning type
   */
  public int getRepartitioning() {
    return repartitioning;
  }

  /**
   * @param repartitioning the repartitioning type to set
   */
  @Override
  public void setRepartitioning(int repartitioning) {
    this.repartitioning = repartitioning;
  }

  /**
   * @return the partitioned
   */
  @Override
  public boolean isPartitioned() {
    return partitioned;
  }

  /**
   * @param partitioned the partitioned to set
   */
  @Override
  public void setPartitioned(boolean partitioned) {
    this.partitioned = partitioned;
  }

  /**
   * Check feedback.
   *
   * @param lines the lines
   * @return true, if successful
   */
  protected boolean checkFeedback(long lines) {
    return getPipeline().isFeedbackShown()
        && (lines > 0)
        && (getPipeline().getFeedbackSize() > 0)
        && (lines % getPipeline().getFeedbackSize()) == 0;
  }

  /**
   * @return the rowMeta
   */
  public IRowMeta getInputRowMeta() {
    return inputRowMeta;
  }

  /**
   * @param rowMeta the rowMeta to set
   */
  public void setInputRowMeta(IRowMeta rowMeta) {
    this.inputRowMeta = rowMeta;
  }

  /**
   * @return the errorRowMeta
   */
  public IRowMeta getErrorRowMeta() {
    return errorRowMeta;
  }

  /**
   * @param errorRowMeta the errorRowMeta to set
   */
  public void setErrorRowMeta(IRowMeta errorRowMeta) {
    this.errorRowMeta = errorRowMeta;
  }

  /**
   * @return the previewRowMeta
   */
  public IRowMeta getPreviewRowMeta() {
    return previewRowMeta;
  }

  /**
   * @param previewRowMeta the previewRowMeta to set
   */
  public void setPreviewRowMeta(IRowMeta previewRowMeta) {
    this.previewRowMeta = previewRowMeta;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#copyVariablesFrom(org.apache.hop.core.variables.IVariables)
   */
  @Override
  public void copyFrom(IVariables variables) {
    this.variables.copyFrom(variables);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#environmentSubstitute(java.lang.String)
   */
  @Override
  public String resolve(String aString) {
    return variables.resolve(aString);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#environmentSubstitute(java.lang.String[])
   */
  @Override
  public String[] resolve(String[] aString) {
    return variables.resolve(aString);
  }

  @Override
  public String resolve(String aString, IRowMeta rowMeta, Object[] rowData)
      throws HopValueException {
    return variables.resolve(aString, rowMeta, rowData);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#getParentVariableSpace()
   */
  @Override
  public IVariables getParentVariables() {
    if (pipeline != null) {
      return pipeline;
    }
    return variables.getParentVariables();
  }

  /*
   * (non-Javadoc)
   *
   * @see
   * org.apache.hop.core.variables.IVariables#setParentVariableSpace(org.apache.hop.core.variables.IVariables)
   */
  @Override
  public void setParentVariables(IVariables parent) {
    variables.setParentVariables(parent);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#getVariable(java.lang.String, java.lang.String)
   */
  @Override
  public String getVariable(String variableName, String defaultValue) {
    return variables.getVariable(variableName, defaultValue);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#getVariable(java.lang.String)
   */
  @Override
  public String getVariable(String variableName) {
    return variables.getVariable(variableName);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#getBooleanValueOfVariable(java.lang.String, boolean)
   */
  @Override
  public boolean getVariableBoolean(String variableName, boolean defaultValue) {
    if (!Utils.isEmpty(variableName)) {
      String value = getVariable(variableName);
      if (!Utils.isEmpty(value)) {
        return ValueMetaBase.convertStringToBoolean(value);
      }
    }
    return defaultValue;
  }

  /*
   * (non-Javadoc)
   *
   * @see
   * org.apache.hop.core.variables.IVariables#initializeFrom(org.apache.hop.core.variables.IVariables)
   */
  @Override
  public void initializeFrom(IVariables parent) {
    variables.initializeFrom(parent);

    // The Internal.Transform.* variables belong to this transform. The parent space can carry
    // values of another transform (a nested execution started from e.g. a Pipeline or Workflow
    // Executor passes them down), so re-apply ours after copying the parent's.
    //
    setInternalVariables();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#listVariables()
   */
  @Override
  public String[] getVariableNames() {
    return variables.getVariableNames();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#setVariable(java.lang.String, java.lang.String)
   */
  @Override
  public void setVariable(String variableName, String variableValue) {
    variables.setVariable(variableName, variableValue);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#shareVariablesWith(org.apache.hop.core.variables.IVariables)
   */
  @Override
  public void shareWith(IVariables variables) {
    this.variables = variables;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.variables.IVariables#injectVariables(java.util.Map)
   */
  @Override
  public void setVariables(Map<String, String> map) {
    variables.setVariables(map);
  }

  /**
   * This method is executed by Pipeline right before the threads start and right after
   * initialization.
   *
   * <p>More to the point: here we open remote output transform sockets.
   *
   * @throws HopTransformException In case there is an error
   */
  @Override
  public void initBeforeStart() throws HopTransformException {
    // Do nothing
  }

  /** True when the engine did the once-per-run preparation of this transform. */
  private boolean preparedOnce;

  @Override
  public boolean isPreparedOnce() {
    return preparedOnce;
  }

  @Override
  public void setPreparedOnce(boolean preparedOnce) {
    this.preparedOnce = preparedOnce;
  }

  @Override
  public boolean processRow() throws HopException {
    return false;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#canProcessOneRow()
   */
  @Override
  public boolean canProcessOneRow() {
    inputRowSetsLock.readLock().lock();
    try {
      switch (inputRowSets.size()) {
        case 0:
          return false;
        case 1:
          IRowSet set = inputRowSets.get(0);
          if (set.isDone()) {
            return false;
          }
          return set.size() > 0;
        default:
          boolean allDone = true;
          for (IRowSet rowSet : inputRowSets) {
            if (!rowSet.isDone()) {
              allDone = false;
            }
            if (rowSet.size() > 0) {
              return true;
            }
          }
          return !allDone;
      }
    } finally {
      inputRowSetsLock.readLock().unlock();
    }
  }

  @Override
  public void addTransformFinishedListener(ITransformFinishedListener transformFinishedListener) {
    transformFinishedListeners.add(transformFinishedListener);
  }

  @Override
  public void addTransformStartedListener(ITransformStartedListener transformStartedListener) {
    transformStartedListeners.add(transformStartedListener);
  }

  /**
   * Gets transformFinishedListeners
   *
   * @return value of transformFinishedListeners
   */
  public List<ITransformFinishedListener> getTransformFinishedListeners() {
    return transformFinishedListeners;
  }

  /**
   * @param transformFinishedListeners The transformFinishedListeners to set
   */
  public void setTransformFinishedListeners(
      List<ITransformFinishedListener> transformFinishedListeners) {
    this.transformFinishedListeners = transformFinishedListeners;
  }

  /**
   * Gets transformStartedListeners
   *
   * @return value of transformStartedListeners
   */
  public List<ITransformStartedListener> getTransformStartedListeners() {
    return transformStartedListeners;
  }

  /**
   * @param transformStartedListeners The transformStartedListeners to set
   */
  public void setTransformStartedListeners(
      List<ITransformStartedListener> transformStartedListeners) {
    this.transformStartedListeners = transformStartedListeners;
  }

  @Override
  public boolean isMapping() {
    return transformMeta.isMapping();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getObjectName()
   */
  @Override
  public String getObjectName() {
    return getTransformName();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.pipeline.transform.ITransform#getLogChannel()
   */
  @Override
  public ILogChannel getLogChannel() {
    return log;
  }

  @Override
  public String getName() {
    return transformName;
  }

  /**
   * Gets copyNr
   *
   * @return value of copyNr
   */
  @Override
  public int getCopyNr() {
    return copyNr;
  }

  /**
   * @param copyNr The copyNr to set
   */
  public void setCopyNr(int copyNr) {
    this.copyNr = copyNr;
  }

  @Override
  public String getLogText() {
    StringBuffer buffer = HopLogStore.getAppender().getBuffer(log.getLogChannelId(), false);
    if (buffer == null) {
      return null;
    }
    return buffer.toString();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getFilename()
   */
  @Override
  public String getFilename() {
    return null;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getLogChannelId()
   */
  @Override
  public String getLogChannelId() {
    return log.getLogChannelId();
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getObjectType()
   */
  @Override
  public LoggingObjectType getObjectType() {
    return LoggingObjectType.TRANSFORM;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getParent()
   */
  @Override
  public ILoggingObject getParent() {
    return pipeline;
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getObjectCopy()
   */
  @Override
  public String getObjectCopy() {
    return Integer.toString(copyNr);
  }

  /*
   * (non-Javadoc)
   *
   * @see org.apache.hop.core.logging.ILoggingObject#getLogLevel()
   */
  @Override
  public LogLevel getLogLevel() {
    return log != null ? log.getLogLevel() : null;
  }

  /**
   * Sets the log level.
   *
   * @param logLevel the new log level
   */
  @Override
  public void setLogLevel(LogLevel logLevel) {
    log.setLogLevel(logLevel);
  }

  /**
   * Close quietly.
   *
   * @param cl the object that can be closed.
   */
  public static void closeQuietly(Closeable cl) {
    if (cl != null) {
      try {
        cl.close();
      } catch (IOException ignored) {
        // Ignore IOException on close
      }
    }
  }

  /**
   * Sets the container object ID.
   *
   * @param containerObjectId the containerObjectId to set
   * @deprecated Use {@code setContainerId(String)} instead
   */
  @Deprecated(since = "2.19.0")
  public void setCarteObjectId(String containerObjectId) {
    setContainerId(containerObjectId);
  }

  /**
   * @see org.apache.hop.pipeline.transform.ITransform#batchComplete()
   */
  @Override
  public void batchComplete() throws HopException {
    // Do nothing
  }

  @Override
  public void startBundle() throws HopException {
    // Do nothing
  }

  @Override
  public void finishBundle() throws HopException {
    // Do nothing
  }

  /**
   * Returns the registration date
   *
   * @return the registration date
   */
  @Override
  public Date getRegistrationDate() {
    return null;
  }

  @Override
  public boolean isGatheringMetrics() {
    return log != null && log.isGatheringMetrics();
  }

  @Override
  public void setGatheringMetrics(boolean gatheringMetrics) {
    if (log != null) {
      log.setGatheringMetrics(gatheringMetrics);
    }
  }

  @Override
  public boolean isForcingSeparateLogging() {
    return log != null && log.isForcingSeparateLogging();
  }

  @Override
  public void setForcingSeparateLogging(boolean forcingSeparateLogging) {
    if (log != null) {
      log.setForcingSeparateLogging(forcingSeparateLogging);
    }
  }

  @Override
  public IHopMetadataProvider getMetadataProvider() {
    return metadataProvider;
  }

  @Override
  public void setMetadataProvider(IHopMetadataProvider metadataProvider) {
    this.metadataProvider = metadataProvider;
  }

  @Override
  public int getCurrentOutputRowSetNr() {
    return currentOutputRowSetNr;
  }

  @Override
  public void setCurrentOutputRowSetNr(int index) {
    currentOutputRowSetNr = index;
  }

  @Override
  public int getCurrentInputRowSetNr() {
    return currentInputRowSetNr;
  }

  @Override
  public void setCurrentInputRowSetNr(int index) {
    currentInputRowSetNr = index;
  }

  @Override
  public Map<String, Object> getExtensionDataMap() {
    return extensionDataMap;
  }

  private class DefaultRowHandler implements IRowHandler {
    private boolean isOwnedBy(BaseTransform<?, ?> transform) {
      return BaseTransform.this == transform;
    }

    @Override
    public Object[] getRow() throws HopException {
      return handleGetRow();
    }

    @Override
    public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
      handlePutRow(rowMeta, row);
    }

    @Override
    public void putError(
        IRowMeta rowMeta,
        Object[] row,
        long nrErrors,
        String errorDescriptions,
        String fieldNames,
        String errorCodes)
        throws HopTransformException {
      handlePutError(variables, rowMeta, row, nrErrors, errorDescriptions, fieldNames, errorCodes);
    }

    @Override
    public Object[] getRowFrom(IRowSet rowSet) throws HopTransformException {
      return handleGetRowFrom(rowSet);
    }

    @Override
    public void putRowTo(IRowMeta rowMeta, Object[] row, IRowSet rowSet)
        throws HopTransformException {
      handlePutRowTo(rowMeta, row, rowSet);
    }
  }

  /**
   * Gets initStartDate
   *
   * @return value of initStartDate
   */
  @Override
  public Date getInitStartDate() {
    return initStartDate;
  }

  /**
   * @param initStartDate The initStartDate to set
   */
  @Override
  public void setInitStartDate(Date initStartDate) {
    this.initStartDate = initStartDate;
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
  @Override
  public void setExecutionStartDate(Date executionStartDate) {
    this.executionStartDate = executionStartDate;
  }

  /**
   * Gets firstRowReadDate
   *
   * @return value of firstRowReadDate
   */
  @Override
  public Date getFirstRowReadDate() {
    return firstRowReadDate;
  }

  /**
   * @param firstRowReadDate The firstRowReadDate to set
   */
  @Override
  public void setFirstRowReadDate(Date firstRowReadDate) {
    this.firstRowReadDate = firstRowReadDate;
  }

  /**
   * Gets lastRowWrittenDate
   *
   * @return value of lastRowWrittenDate
   */
  @Override
  public Date getLastRowWrittenDate() {
    return lastRowWrittenDate;
  }

  /**
   * @param lastRowWrittenDate The lastRowWrittenDate to set
   */
  @Override
  public void setLastRowWrittenDate(Date lastRowWrittenDate) {
    this.lastRowWrittenDate = lastRowWrittenDate;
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
  @Override
  public void setExecutionEndDate(Date executionEndDate) {
    this.executionEndDate = executionEndDate;
  }

  /**
   * Sets allowEmptyFieldNamesAndTypes
   *
   * @param allowEmptyFieldNamesAndTypes value of allowEmptyFieldNamesAndTypes
   */
  public void setAllowEmptyFieldNamesAndTypes(boolean allowEmptyFieldNamesAndTypes) {
    this.allowEmptyFieldNamesAndTypes = allowEmptyFieldNamesAndTypes;
  }

  /**
   * Gets allowEmptyFieldNamesAndTypes
   *
   * @return value of allowEmptyFieldNamesAndTypes
   */
  public boolean isAllowEmptyFieldNamesAndTypes() {
    return allowEmptyFieldNamesAndTypes;
  }
}
