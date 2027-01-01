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
 *
 */

package org.apache.hop.beam.core.transform;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.Serial;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.List;
import lombok.Setter;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.shared.VariableValue;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.beam.engines.HopPipelineExecutionOptions;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.DeclaredRowLayout;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.RowProducer;
import org.apache.hop.pipeline.SingleThreadedPipelineExecutor;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.IRowListener;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.RowAdapter;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.pipeline.transforms.injector.InjectorField;
import org.apache.hop.pipeline.transforms.injector.InjectorMeta;
import org.joda.time.Instant;
import org.json.simple.parser.ParseException;

public class TransformFn extends TransformBaseFn {
  @Serial private static final long serialVersionUID = 95700000000000001L;

  public static final String INJECTOR_TRANSFORM_NAME = "_INJECTOR_";

  protected List<VariableValue> variableValues;
  protected String metastoreJson;
  protected String transformPluginId;
  protected String transformMetaInterfaceXml;
  protected String inputRowMetaJson;
  protected String dataSamplersJson;
  protected List<String> targetTransforms;
  protected List<String> infoTransforms;
  protected List<String> infoRowMetaJsons;
  protected boolean inputTransform;
  protected boolean initialize;

  /**
   * Run the transform once per bundle: it reads the rows of the bundle one by one, and at the end
   * of the bundle it sees the end of its input, writes what it still owes and is disposed. The next
   * bundle starts a new one. For the readers fed by a field, which write several rows per input
   * row.
   */
  @Setter protected boolean perBundle;

  /**
   * The transform reads all its input rows before it writes a row, as Text file input reads every
   * file name first. Once per bundle the rows of the bundle wait in its input until the bundle
   * ends; on the whole stream they all wait until the end of the input.
   */
  @Setter protected boolean readingAhead;

  /** Count the rows the transform reads, unless a step in front of it does. */
  @Setter protected boolean countingRead = true;

  /** Count the rows the transform writes, and its starts, unless another step does. */
  @Setter protected boolean countingWritten = true;

  protected List<PCollectionView<List<HopRow>>> infoCollectionViews;
  protected List<PCollection<HopRow>> infoCollections;

  // Log and count parse errors.
  private final Counter numErrors = Metrics.counter("main", "TransformProcessErrors");

  private transient PipelineMeta pipelineMeta;
  private transient TransformMeta transformMeta;
  private transient IRowMeta inputRowMeta;
  private transient List<TransformMetaDataCombi> transformCombis;
  private transient LocalPipelineEngine pipeline;
  private transient RowProducer rowProducer;
  private transient List<HopRow> resultRows;
  private transient List<List<Object[]>> targetResultRowsList;

  private transient TupleTag<HopRow> mainTupleTag;
  private transient List<TupleTag<HopRow>> tupleTagList;

  private transient Counter readCounter;
  private transient Counter writtenCounter;

  /** The row handler of the transform, which notes when it read past the waiting rows. */
  private transient BeamRowHandler mainRowHandler;

  /** The window of the last row of the bundle: rows written at its end go to the same window. */
  private transient BoundedWindow lastWindow;

  /** The timestamp of the last row of the bundle: rows written at its end get the same one. */
  private transient Instant lastTimestamp;

  /** In {@link #processWholeStream}: run an iteration after this many rows, to bound the queue. */
  static final int WHOLE_STREAM_ITERATION_SIZE = 1000;

  /**
   * In {@link #processPartition}: the partition the mini-pipeline runs, null when not partitioned.
   */
  private transient String partitionId;

  private transient int partitionNr;

  /**
   * In {@link #processGroup}: the rows waiting since the last iteration, counted over the groups of
   * a run. Small groups would never trigger an iteration otherwise, and wait in memory until the
   * bundle ends.
   */
  private transient int pendingGroupRows;

  /** In {@link #processGroup}: the rows the transform got since its run started. */
  private transient long runRows;

  /**
   * Where the rows of the transform go while it writes them, null to collect them per iteration. On
   * the whole stream, a partition, groups of rows or a bundle one iteration can write any number of
   * rows: Blocking transform writes them all in its last one.
   */
  private transient TupleOutputContext<HopRow> directOutput;

  /** Why a row could not be passed on to {@link #directOutput}. */
  private transient Throwable outputFailure;

  public TransformFn() {
    super(null, null, null);
  }

  // I created a private class because instances of this one need access to infoCollectionViews
  //

  public TransformFn(
      List<VariableValue> variableValues,
      String metastoreJson,
      String transformName,
      String transformPluginId,
      String transformMetaInterfaceXml,
      String inputRowMetaJson,
      boolean inputTransform,
      List<String> targetTransforms,
      List<String> infoTransforms,
      List<String> infoRowMetaJsons,
      String dataSamplersJson,
      String runConfigName,
      String parentLogChannelId,
      List<PCollectionView<List<HopRow>>> infoCollectionViews) {
    super(parentLogChannelId, runConfigName, dataSamplersJson);
    this.variableValues = variableValues;
    this.metastoreJson = metastoreJson;
    this.transformName = transformName;
    this.transformPluginId = transformPluginId;
    this.transformMetaInterfaceXml = transformMetaInterfaceXml;
    this.inputRowMetaJson = inputRowMetaJson;
    this.inputTransform = inputTransform;
    this.targetTransforms = targetTransforms;
    this.infoTransforms = infoTransforms;
    this.infoRowMetaJsons = infoRowMetaJsons;
    this.dataSamplersJson = dataSamplersJson;
    this.infoCollectionViews = infoCollectionViews;
    this.initialize = true;
  }

  @Setup
  public void setup() {
    // Do nothing
  }

  /**
   * Reset the row buffer every time we start a new bundle to prevent the output of double rows
   *
   * @param startBundleContext
   */
  @StartBundle
  public void startBundle(StartBundleContext startBundleContext) {
    try {
      // TODO: create a test to see if this is still needed
      //
      //      if ("ScriptValueMod".equals(transformPluginId) && pipeline != null) {
      //        // Force re-initialization for this specific transform plugin
      //        initialize = true;
      //      }
      //

      // Call start of the bundle on the transform
      //
      if (executor != null) {
        // Increment the bundle number before calling the next startBundle() method in the Hop
        // transforms.
        //
        executor
            .getPipeline()
            .getTransforms()
            .forEach(combi -> combi.data.setBundleNr(combi.data.getBundleNr() + 1));

        executor.startBundle();
      }
    } catch (HopException e) {
      throw new HopRuntimeException("Error at start of bundle!", e);
    }
  }

  @ProcessElement
  public void processElement(ProcessContext context, BoundedWindow window) {
    try {
      if (initialize) {
        initializeTransformPipeline(new ProcessInitContext(context));
      }
      lastWindow = window;
      lastTimestamp = context.timestamp();

      // Get one row from the context main input and make a copy, so we can change it.
      //
      HopRow originalInputRow = context.element();
      HopRow inputRow = HopBeamUtil.copyHopRow(originalInputRow, inputRowMeta);
      count(readCounter);

      if (perBundle && readingAhead) {
        // The transform reads all rows of the bundle at its end
        rowProducer.putRow(inputRowMeta, inputRow.getRow(), false);
        return;
      }
      emptyRowBuffer(new TransformProcessContext(context), inputRow);
    } catch (Exception e) {
      numErrors.inc();
      LOG.error("Transform execution error :" + e.getMessage());
      throw new HopRuntimeException("Error executing TransformFn", e);
    }
  }

  /**
   * Runs the transform on the rows of one partition, in a mini-pipeline of its own: every partition
   * starts afresh, as every copy of a partitioned transform does on the local engine.
   */
  void processPartition(
      int partitionNr,
      String partitionId,
      Iterable<HopRow> rows,
      InitContext initContext,
      TupleOutputContext<HopRow> output)
      throws HopException, ParseException, JsonProcessingException {
    // processWholeStream disposes the mini-pipeline at the end: the next partition starts afresh
    this.partitionNr = partitionNr;
    this.partitionId = partitionId;
    processWholeStream(rows, initContext, output);
  }

  /**
   * All rows of the transform at once: the whole stream, for a transform that needs to see the end
   * of its input once ({@code BeamGenericTransformHandler#WHOLE_STREAM_PLUGIN_IDS}). The rows go
   * into the transform, the input is marked done, and the transform runs until it is finished.
   *
   * @param rows every row of the transform's input
   * @param initContext the side inputs and pipeline options of the calling function
   * @param output where the rows of the transform and its targets go
   */
  void processWholeStream(
      Iterable<HopRow> rows, InitContext initContext, TupleOutputContext<HopRow> output)
      throws HopException, ParseException, JsonProcessingException {
    if (initialize) {
      initializeTransformPipeline(initContext);
    }
    directOutput = output;
    int pending = 0;
    for (HopRow row : rows) {
      rowProducer.putRow(inputRowMeta, HopBeamUtil.copyHopRow(row, inputRowMeta).getRow(), false);
      count(readCounter);
      // A transform that reads ahead would take the empty queue after these rows for the end of
      // its input: it gets them all at once
      if (!readingAhead && ++pending == WHOLE_STREAM_ITERATION_SIZE) {
        iterate(output);
        pending = 0;
      }
    }
    // No more rows: the transform sees the end of its input once, and writes what it held back
    finishInput(output);
    // The transform is done: dispose it now, so that it closes its files and commits. Dataflow
    // doesn't promise to call @Teardown, where the transform would be disposed otherwise. In
    // windows the next element is the whole stream of another window: it gets a new transform.
    directOutput = null;
    disposeTransformPipeline();
    initialize = true;
  }

  /**
   * The rows of one group, all with the same key, after a {@code GroupByKey} on the key fields of
   * the transform. They go into the transform one after the other, as rows sorted on the key arrive
   * on the local engine. The groups of a bundle share one run of the transform, which ends with the
   * bundle: see {@link #finishRun}.
   *
   * @param rows the rows of the group
   * @param initContext the side inputs and pipeline options of the calling function
   * @param output where the rows of the transform and its targets go
   * @param window the window of the group
   * @param timestamp the timestamp of the group
   */
  void processGroup(
      Iterable<HopRow> rows,
      InitContext initContext,
      TupleOutputContext<HopRow> output,
      BoundedWindow window,
      Instant timestamp)
      throws HopException, ParseException, JsonProcessingException {
    if (initialize) {
      initializeTransformPipeline(initContext);
    }
    lastWindow = window;
    lastTimestamp = timestamp;
    directOutput = output;
    for (HopRow row : rows) {
      rowProducer.putRow(inputRowMeta, HopBeamUtil.copyHopRow(row, inputRowMeta).getRow(), false);
      count(readCounter);
      runRows++;
      if (++pendingGroupRows == WHOLE_STREAM_ITERATION_SIZE) {
        iterate(output);
        pendingGroupRows = 0;
      }
    }
    directOutput = null;
  }

  /** The rows the transform got in {@link #processGroup} since its run started. */
  long getRunRows() {
    return runRows;
  }

  /**
   * Ends a run of the transform that lasts one bundle, see {@link #finishRun(TupleOutputContext)}.
   * The rows it writes get the timestamp and window of the last group.
   *
   * @param context the finish bundle context of the calling function
   */
  void finishRun(DoFn.FinishBundleContext context) throws HopException {
    finishRun(new TransformFinishBundleContext(context, lastWindow, lastTimestamp));
  }

  /**
   * Ends a run of the transform that lasts one bundle: it reads the rows of the bundle, sees the
   * end of its input, writes what it owes and is disposed, so that it closes what it opened. The
   * next bundle starts a new run.
   */
  void finishRun(TupleOutputContext<HopRow> output) throws HopException {
    pendingGroupRows = 0;
    runRows = 0;
    if (executor == null) {
      return;
    }
    directOutput = output;
    finishInput(output);
    executor.finishBundle();
    // A transform can fail at the end of the bundle without throwing: it only sets its errors
    checkForErrors();
    outputResults(output);
    directOutput = null;
    disposeTransformPipeline();
    initialize = true;
  }

  /**
   * Marks the input of the transform done and runs the transform until it is finished: it reads the
   * rows still waiting and writes what it held back. The rows go to the output as they come.
   */
  private void finishInput(TupleOutputContext<HopRow> output) throws HopException {
    rowProducer.finished();
    boolean more = true;
    while (more) {
      more = executor.oneIteration();
      checkForErrors();
      outputResults(output);
    }
  }

  /** Runs one iteration of the rows in the queue and passes on what the transform wrote. */
  private void iterate(TupleOutputContext<HopRow> output) throws HopException {
    executor.oneIteration();
    checkForErrors();
    outputResults(output);
  }

  /** Counts a row, unless another step counts it: see {@link #countingRead}. */
  private static void count(Counter counter) {
    if (counter != null) {
      counter.inc();
    }
  }

  /**
   * Passes a row on while the transform writes it. The transforms further on can run in the same
   * call, and fail there. The transform that writes can catch that, and take it for an error in its
   * own row: {@link #checkForErrors} then still ends the run.
   */
  private void passOn(TupleTag<HopRow> tupleTag, HopRow row) {
    try {
      directOutput.output(tupleTag, row);
    } catch (RuntimeException | Error e) {
      outputFailure = e;
      throw e;
    }
  }

  private void checkForErrors() throws HopException {
    if (outputFailure != null) {
      throw new HopException(
          "A row of transform '" + transformName + "' could not be passed on", outputFailure);
    }
    if (executor.getErrors() > 0) {
      throw new HopException("Transform '" + transformName + "' failed");
    }
    if (mainRowHandler.isReadPastWaitingRows()
        && executor.isDone(executor.getPipeline().getTransform(transformName, 0))) {
      throw new HopException(
          "Transform '"
              + transformName
              + "' asked for a row before the next one arrived, and took that for the end of its"
              + " input. Beam runs it row by row, so the rows that come later would be lost: it is"
              + " not supported on Beam with these settings.");
    }
  }

  private void initializeTransformPipeline(InitContext context)
      throws HopException, ParseException, JsonProcessingException {
    initialize = false;
    // Initialize Hop and load extra plugins as well
    //
    BeamHop.init();

    // The content of the metadata is JSON serialized and inflated below.
    //
    IHopMetadataProvider metadataProvider = new SerializableMetadataProvider(metastoreJson);
    IVariables variables = new Variables();
    for (VariableValue variableValue : variableValues) {
      if (StringUtils.isNotEmpty(variableValue.getVariable())) {
        variables.setVariable(variableValue.getVariable(), variableValue.getValue());
      }
    }
    if (partitionId != null) {
      // A partitioned transform: the variables of the partition, as the local engine sets them
      variables.setVariable(
          Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_NR,
          new DecimalFormat("000").format(partitionNr));
      variables.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID, partitionId);
    }

    // Create a very simple new transformation to run single threaded...
    // Single threaded...
    //
    pipelineMeta = new PipelineMeta();
    pipelineMeta.setName(transformName);
    pipelineMeta.setMetadataProvider(metadataProvider);

    // Input row metadata...
    //
    inputRowMeta = JsonRowMeta.fromJson(inputRowMetaJson);
    List<IRowMeta> infoRowMetas = new ArrayList<>();
    for (String infoRowMetaJson : infoRowMetaJsons) {
      IRowMeta infoRowMeta = JsonRowMeta.fromJson(infoRowMetaJson);
      infoRowMetas.add(infoRowMeta);
    }

    // Create an Injector transform with the right row layout...
    // This will help all transforms see the row layout statically...
    //
    TransformMeta mainInjectorTransformMeta = null;
    if (!inputTransform) {
      mainInjectorTransformMeta =
          createInjectorTransform(pipelineMeta, INJECTOR_TRANSFORM_NAME, inputRowMeta, 200, 200);
    }

    // Our main transform writes to a bunch of targets
    // Add a dummy transform for each one so the transform can target them
    //
    int targetLocationY = 200;
    List<TransformMeta> targetTransformMetas = new ArrayList<>();
    for (String targetTransform : targetTransforms) {
      DummyMeta dummyMeta = new DummyMeta();
      TransformMeta targetTransformMeta = new TransformMeta(targetTransform, dummyMeta);
      targetTransformMeta.setLocation(600, targetLocationY);
      targetLocationY += 150;

      targetTransformMetas.add(targetTransformMeta);
      pipelineMeta.addTransform(targetTransformMeta);
    }

    // The transform might read information from info transforms
    // like "Stream Lookup" or "Validator".
    // They read all the data on input from a side input.
    //
    List<List<HopRow>> infoDataSets = new ArrayList<>();
    List<TransformMeta> infoTransformMetas = new ArrayList<>();
    for (int i = 0; i < infoTransforms.size(); i++) {
      String infoTransform = infoTransforms.get(i);
      PCollectionView<List<HopRow>> cv = infoCollectionViews.get(i);

      // Get the data from the side input, from the info transform(s)
      //
      List<HopRow> infoDataSet = context.sideInput(cv);
      infoDataSets.add(infoDataSet);

      IRowMeta infoRowMeta = infoRowMetas.get(i);

      // Add an Injector transform for every info transform so the transform can read from it
      //
      TransformMeta infoTransformMeta =
          createInjectorTransform(pipelineMeta, infoTransform, infoRowMeta, 200, 350 + 150 * i);
      infoTransformMetas.add(infoTransformMeta);
    }

    transformCombis = new ArrayList<>();

    // The main transform inflated from XML metadata...
    //
    PluginRegistry registry = PluginRegistry.getInstance();
    ITransformMeta iTransformMeta =
        registry.loadClass(TransformPluginType.class, transformPluginId, ITransformMeta.class);
    if (iTransformMeta == null) {
      throw new HopException(
          "Unable to load transform plugin with ID "
              + transformPluginId
              + ", this plugin isn't in the plugin registry or classpath");
    }

    HopBeamUtil.loadTransformMetadataFromXml(
        transformName,
        iTransformMeta,
        transformMetaInterfaceXml,
        pipelineMeta.getMetadataProvider());

    transformMeta = new TransformMeta(transformName, iTransformMeta);
    transformMeta.setTransformPluginId(transformPluginId);
    transformMeta.setLocation(400, 200);
    pipelineMeta.addTransform(transformMeta);
    if (!inputTransform) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(mainInjectorTransformMeta, transformMeta));
    }
    // The target hops as well
    //
    for (TransformMeta targetTransformMeta : targetTransformMetas) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(transformMeta, targetTransformMeta));
    }
    applyErrorHandling(pipelineMeta, transformMeta);

    // And the info hops...
    //
    for (TransformMeta infoTransformMeta : infoTransformMetas) {
      pipelineMeta.addPipelineHop(new PipelineHopMeta(infoTransformMeta, transformMeta));
    }

    // If we are sending execution information to a location, see if we have any extra data
    // samplers.  The data samplers list is composed of those in the data profile along with the set
    // from
    // the extra ones in the parent pipeline.
    //
    lookupExecutionInformation(variables, metadataProvider);

    iTransformMeta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());

    // Create the transformation...
    //
    // Attach the per-transform pipeline's log channel to the parent Beam pipeline channel so that
    // messages logged by the wrapped transform (e.g. the "Write to log" transform) show up in the
    // pipeline log instead of a detached channel. Fall back to a standalone logging object when the
    // parent isn't in the local registry (e.g. on a distributed runner running in another JVM).
    ILoggingObject parentLoggingObject =
        LoggingRegistry.getInstance().getLoggingObject(parentLogChannelId);
    if (parentLoggingObject == null) {
      parentLoggingObject = new LoggingObject("apache-beam-transform");
    }
    pipeline = new LocalPipelineEngine(pipelineMeta, variables, parentLoggingObject);
    // The run on the client reports this transform: this bundle's pipeline reports nothing
    LineageSinkRoutes.reportedByEngine(pipeline);
    pipeline.setPipelineType(PipelineMeta.PipelineType.SingleThreaded);
    pipeline.setLogLevel(
        context.getPipelineOptions().as(HopPipelineExecutionOptions.class).getLogLevel());
    pipeline.setMetadataProvider(pipelineMeta.getMetadataProvider());
    // The engine did the once-per-run work before the job: only flag the prepared transforms
    pipeline.setPreparingTransformsOnce(false);

    // Change the name to make the logging less confusing.
    //
    pipeline.getPipelineRunConfiguration().setName("beam-transform-local (" + transformName + ")");

    // The transforms run in a Beam bundle, counted from 1, already when they initialize: a writer
    // opens its file in init(), and they are initialized only once
    pipeline.setEngineBundleNr(1);
    pipeline.prepareExecution();

    // Create producers so we can efficiently pass data
    //
    rowProducer = null;
    if (!inputTransform) {
      rowProducer = pipeline.addRowProducer(INJECTOR_TRANSFORM_NAME, 0);
    }
    List<RowProducer> infoRowProducers = new ArrayList<>();
    for (String infoTransform : infoTransforms) {
      RowProducer infoRowProducer = pipeline.addRowProducer(infoTransform, 0);
      infoRowProducers.add(infoRowProducer);
    }

    // Find the right interfaces for execution later...
    //
    if (!inputTransform) {
      TransformMetaDataCombi injectorCombi = findCombi(pipeline, INJECTOR_TRANSFORM_NAME);
      transformCombis.add(injectorCombi);
    }

    TransformMetaDataCombi transformCombi = findCombi(pipeline, transformName);
    transformCombis.add(transformCombi);

    if (capturesMainOutput(targetTransforms)) {
      DeclaredRowLayout mainLayout =
          new DeclaredRowLayout(
              transformName,
              "its main output",
              pipelineMeta.getTransformFields(variables, transformName),
              true,
              transformCombi.transform.getLogChannel());
      IRowListener rowListener =
          new RowAdapter() {
            @Override
            public void rowWrittenEvent(IRowMeta rowMeta, Object[] row)
                throws HopTransformException {
              HopRow resultRow =
                  new HopRow(
                      mainLayout.toDeclared(rowMeta, HopBeamUtil.toNormalStorage(rowMeta, row)),
                      mainLayout.size());
              if (directOutput == null) {
                resultRows.add(resultRow);
              } else {
                passOn(mainTupleTag, resultRow);
                count(writtenCounter);
              }
            }
          };
      transformCombi.transform.addRowListener(rowListener);
    }

    // Create a list of TupleTag to direct the target rows
    //
    mainTupleTag = new TupleTag<>(HopBeamUtil.createMainOutputTupleId(transformName)) {};
    tupleTagList = new ArrayList<>();

    // The lists in here will contain all the rows that ended up in the various target
    // transforms (if any)
    //
    targetResultRowsList = new ArrayList<>();

    for (String targetTransform : targetTransforms) {
      TransformMetaDataCombi targetCombi = findCombi(pipeline, targetTransform);
      transformCombis.add(targetCombi);

      String tupleId = HopBeamUtil.createTargetTupleId(transformName, targetTransform);
      TupleTag<HopRow> tupleTag = new TupleTag<>(tupleId) {};
      tupleTagList.add(tupleTag);
      final List<Object[]> targetResultRows = new ArrayList<>();
      targetResultRowsList.add(targetResultRows);
      DeclaredRowLayout targetLayout =
          new DeclaredRowLayout(
              transformName,
              "'" + targetTransform + "'",
              pipelineMeta.getTransformFields(
                  variables,
                  pipelineMeta.findTransform(transformName),
                  pipelineMeta.findTransform(targetTransform),
                  null),
              true,
              transformCombi.transform.getLogChannel());

      targetCombi.transform.addRowListener(
          new RowAdapter() {
            @Override
            public void rowReadEvent(IRowMeta rowMeta, Object[] row) throws HopTransformException {
              // We send the target row to a specific list...
              //
              Object[] targetRow =
                  targetLayout.toDeclared(rowMeta, HopBeamUtil.toNormalStorage(rowMeta, row));
              if (directOutput == null) {
                targetResultRows.add(targetRow);
              } else {
                passOn(tupleTag, new HopRow(targetRow));
              }
            }
          });
    }

    attachExecutionSamplersToOutput(
        variables,
        transformName,
        pipeline.getLogChannelId(),
        inputRowMeta,
        pipelineMeta.getTransformFields(variables, transformName),
        pipeline.getTransform(transformName, 0));

    registerExecutingTransform(pipeline);

    // Change the row handler
    //
    for (TransformMetaDataCombi c : pipeline.getTransforms()) {
      BeamRowHandler rowHandler = new BeamRowHandler((BaseTransform) c.transform);
      ((BaseTransform) c.transform).setRowHandler(rowHandler);
      if (c == transformCombi) {
        mainRowHandler = rowHandler;
      }
    }

    executor = new SingleThreadedPipelineExecutor(pipeline);
    // Rows arrive one at a time: complete the batch at the end of the bundle, not after every
    // row. Otherwise a transform that groups ends its group, and one that writes flushes, per row.
    executor.setBatchCompleteAfterIteration(false);

    // Initialize the transforms...
    //
    executor.init();

    readCounter = countingRead ? Metrics.counter(Pipeline.METRIC_NAME_READ, transformName) : null;
    writtenCounter =
        countingWritten ? Metrics.counter(Pipeline.METRIC_NAME_WRITTEN, transformName) : null;
    if (countingWritten) {
      Metrics.counter(Pipeline.METRIC_NAME_INIT, transformName).inc();
    }

    // Doesn't really start the threads in single threaded mode
    // Just sets some flags all over the place
    //
    pipeline.startThreads();

    resultRows = new ArrayList<>();

    // Copy the info data sets to the info transforms...
    // We do this only once so all subsequent rows can use this.
    //
    for (int i = 0; i < infoTransforms.size(); i++) {
      RowProducer infoRowProducer = infoRowProducers.get(i);
      List<HopRow> infoDataSet = infoDataSets.get(i);
      TransformMetaDataCombi combi = findCombi(pipeline, infoTransforms.get(i));
      IRowMeta infoRowMeta = infoRowMetas.get(i);

      // Pass and process the rows in the info transforms
      //
      for (HopRow infoRowData : infoDataSet) {
        infoRowProducer.putRow(infoRowMeta, infoRowData.getRow());
        combi.transform.processRow();
      }

      // By calling finished() transforms like Stream Lookup know no more rows are going to
      // come, and they can start to work with the info data set
      //
      infoRowProducer.finished();

      // Call once more to flag input as done, transform as finished.
      //
      combi.transform.processRow();
    }

    // Flag the start of a bundle for the first time.
    //
    executor.startBundle();
  }

  /**
   * Attempt to empty the row buffer
   *
   * @param context
   * @param inputRow
   * @throws HopException
   */
  private synchronized void emptyRowBuffer(TupleOutputContext<HopRow> context, HopRow inputRow)
      throws HopException {

    // Empty all the row buffers for another iteration
    //
    resultRows.clear();
    for (int t = 0; t < targetTransforms.size(); t++) {
      targetResultRowsList.get(t).clear();
    }

    // Pass the rows in the rowBuffer to the input RowSet
    //
    if (!inputTransform) {
      rowProducer.putRow(inputRowMeta, inputRow.getRow(), false);
    }

    iterate(context);
  }

  /**
   * Passes the rows the transform wrote, and the rows that reached its target transforms, to Beam,
   * and empties the buffers.
   */
  private void outputResults(TupleOutputContext<HopRow> context) {
    // Pass all rows in the output to the process context
    //
    for (HopRow resultRow : resultRows) {

      // Pass the row to the process context
      //
      context.output(mainTupleTag, resultRow);
      count(writtenCounter);
    }

    // Pass whatever ended up on the target nodes
    //
    for (int t = 0; t < targetResultRowsList.size(); t++) {
      List<Object[]> targetRowsList = targetResultRowsList.get(t);
      TupleTag<HopRow> tupleTag = tupleTagList.get(t);

      for (Object[] targetRow : targetRowsList) {
        context.output(tupleTag, new HopRow(targetRow));
      }
      targetRowsList.clear();
    }
    resultRows.clear();
  }

  private TransformMeta createInjectorTransform(
      PipelineMeta pipelineMeta,
      String injectorTransformName,
      IRowMeta injectorRowMeta,
      int x,
      int y) {
    InjectorMeta injectorMeta = new InjectorMeta();

    for (IValueMeta valueMeta : injectorRowMeta.getValueMetaList()) {
      injectorMeta
          .getInjectorFields()
          .add(
              new InjectorField(
                  valueMeta.getName(),
                  valueMeta.getTypeDesc(),
                  Integer.toString(valueMeta.getLength()),
                  Integer.toString(valueMeta.getPrecision())));
    }

    TransformMeta injectorTransformMeta = new TransformMeta(injectorTransformName, injectorMeta);
    injectorTransformMeta.setLocation(x, y);
    pipelineMeta.addTransform(injectorTransformMeta);

    return injectorTransformMeta;
  }

  private TransformMetaDataCombi findCombi(Pipeline pipeline, String transformName) {
    for (TransformMetaDataCombi combi : pipeline.getTransforms()) {
      if (combi.transformName.equals(transformName)) {
        return combi;
      }
    }
    throw new HopRuntimeException(
        "Configuration error, transform '" + transformName + "' not found in transformation");
  }

  String getTransformName() {
    return transformName;
  }

  /** What setting up the transform needs from the calling Beam function. */
  interface InitContext {
    <T> T sideInput(PCollectionView<T> view);

    PipelineOptions getPipelineOptions();
  }

  /** The {@link InitContext} of a {@link DoFn.ProcessContext}. */
  static class ProcessInitContext implements InitContext {
    private final DoFn<?, ?>.ProcessContext context;

    ProcessInitContext(DoFn<?, ?>.ProcessContext context) {
      this.context = context;
    }

    @Override
    public <T> T sideInput(PCollectionView<T> view) {
      return context.sideInput(view);
    }

    @Override
    public PipelineOptions getPipelineOptions() {
      return context.getPipelineOptions();
    }
  }

  private class TransformProcessContext implements TupleOutputContext<HopRow> {

    private final DoFn.ProcessContext context;

    public TransformProcessContext(DoFn.ProcessContext processContext) {
      this.context = processContext;
    }

    @Override
    public void output(TupleTag<HopRow> tupleTag, HopRow output) {
      context.output(tupleTag, output);
    }
  }

  interface TupleOutputContext<T> {
    void output(TupleTag<T> tupleTag, T output);
  }

  /**
   * Passes on the rows written at the end of a bundle, with the window and timestamp of the last
   * input row of the bundle. A timestamp outside that window would put a row in another window
   * further on, or fail a grouping in that window.
   */
  private class TransformFinishBundleContext implements TupleOutputContext<HopRow> {

    private final DoFn.FinishBundleContext context;
    private final BoundedWindow window;
    private final Instant timestamp;

    /**
     * @param context the finish bundle context
     * @param window the window of the last input row, the global window without one
     * @param timestamp the timestamp of the last input row, now without one
     */
    TransformFinishBundleContext(
        DoFn.FinishBundleContext context, BoundedWindow window, Instant timestamp) {
      this.context = context;
      this.window = window != null ? window : GlobalWindow.INSTANCE;
      this.timestamp = timestamp != null ? timestamp : Instant.now();
    }

    @Override
    public void output(TupleTag<HopRow> tupleTag, HopRow output) {
      context.output(tupleTag, output, timestamp, window);
    }
  }

  @FinishBundle
  public void finishBundle(FinishBundleContext context) {
    try {
      // Complete the batch of rows of this bundle: transforms write and flush what they hold.
      // Then signal the end of the bundle on the transform, which can write rows too (JSON output
      // writes its last block), and pass on everything written: rows left behind would be
      // cleared by the next element
      //
      if (executor != null && perBundle) {
        // The transform ends with the bundle: it reads the rows still waiting, writes what it owes
        // and is disposed, so that it closes what it opened. The next bundle starts a new one.
        finishRun(new TransformFinishBundleContext(context, lastWindow, lastTimestamp));
      } else if (executor != null) {
        executor.batchComplete();
        checkForErrors();
        executor.finishBundle();
        checkForErrors();
        outputResults(new TransformFinishBundleContext(context, lastWindow, lastTimestamp));
      }
    } catch (Exception e) {
      numErrors.inc();
      LOG.error("Transform finishing bundle error :" + e.getMessage());
      throw new HopRuntimeException(
          "Error finalizing bundle of transform '" + transformName + "'", e);
    }
  }

  @Teardown
  public void tearDown() {
    disposeTransformPipeline();
  }

  /** Disposes the transforms of the mini-pipeline and sends the last execution information. */
  private void disposeTransformPipeline() {
    try {
      if (executor != null) {
        executor.dispose();
      }

      // Send last data from the data samplers over to the location (if any)
      //
      if (executionInfoLocation != null) {
        if (executionInfoTimer != null) {
          executionInfoTimer.cancel();
        }
        sendSamplesToLocation(true);

        // Close the location
        //
        executionInfoLocation.getExecutionInfoLocation().close();
      }
    } catch (Exception e) {
      LOG.error(
          "Error sending row samples to execution info location for transform "
              + transformName
              + " (non-fatal)",
          e);
    } finally {
      executor = null;
      executionInfoLocation = null;
    }
  }
}
