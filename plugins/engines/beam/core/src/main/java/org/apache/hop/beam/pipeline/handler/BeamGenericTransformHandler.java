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

package org.apache.hop.beam.pipeline.handler;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.fn.StringToHopRowFn;
import org.apache.hop.beam.core.shared.VariableValue;
import org.apache.hop.beam.core.transform.TransformBatchTransform;
import org.apache.hop.beam.core.transform.TransformTransform;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.beam.engines.IBeamPipelineEngineRunConfiguration;
import org.apache.hop.beam.pipeline.IBeamPipelineTransformHandler;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.DistributedPartitioning;
import org.apache.hop.pipeline.IPartitioner;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.w3c.dom.Node;

public class BeamGenericTransformHandler extends BeamBaseTransformHandler
    implements IBeamPipelineTransformHandler {

  /**
   * Transforms that need all rows of their input to give the local engine's result: they hold rows
   * back until the input ends (Blocking transform, Identify last row, Detect empty stream), or they
   * count or sample the whole stream (Sample rows, Reservoir sampling). On a bounded input they get
   * every row at once, on one worker, and see the end of their input once. Row by row, as other
   * transforms run, each worker saw only its own rows and none saw the end.
   *
   * <p>So do transforms that only write their result when the input ends (Rule accumulator, Closure
   * generator, Output transform metadata structure, DDL, Surefire report output, Neo4j import,
   * Generate graph CSVs, Google Sheets output), transforms that write all rows into one file (Data
   * stream, Property, Cube, Data set and Advanced XML output), and a transform that must run in one
   * place to stay unique (Snowflake id): row by row every worker wrote its own file or ids, or
   * nothing at all.
   *
   * <p>Combination lookup/update is not one of them: it runs in the fact stream, which can be more
   * than one worker holds, and a sequence or auto increment field keeps its keys unique (keys from
   * the table maximum are refused, see {@link org.apache.hop.beam.pipeline.BeamSettingRefusals}).
   *
   * <p>Group by joins them when it has no group fields: it then aggregates the whole stream. With
   * group fields Beam groups its rows on them first, see {@link BeamKeyedTransforms}.
   *
   * <p>So does Add sequence with a counter, see {@link #countsRows}. Unique rows (HashSet) does
   * not: groups of rows with the same key are enough for it, see {@link
   * BeamKeyedTransforms#rowGroupFields}.
   *
   * <p>One worker is the last resort: it has to handle every row. The transforms in {@link
   * BeamSpreadTransforms} need the whole stream as well, but the work is spread over the workers,
   * unless they are set to run once.
   */
  public static final Set<String> WHOLE_STREAM_PLUGIN_IDS =
      Set.of(
          "BlockingTransform",
          "DetectEmptyStream",
          "DetectLastRow",
          "ReservoirSampling",
          "SampleRows",
          // Write their result when the input ends
          "RuleAccumulator",
          "ClosureGenerator",
          "TransformMetaStructure",
          "DDL",
          "SurefireReportOutput",
          "Neo4jImport",
          "Neo4jLoad",
          "GoogleSheetsOutput",
          // Write all rows into one file
          "DataStreamOutput",
          "PropertyOutput",
          "CubeOutput",
          "DataSetOutput",
          "AdvancedXMLOutput",
          // Unique only in one place
          "SnowflakeId");

  /**
   * Whether the transform runs on all rows of its input at once, see {@link
   * #WHOLE_STREAM_PLUGIN_IDS}, and a reader fed by a field that numbers or limits its rows, see
   * {@link BeamFieldFedReaders}.
   */
  public static boolean needsWholeStream(TransformMeta transformMeta) throws HopException {
    return needsWholeStream(transformMeta, true);
  }

  /**
   * Whether the transform runs on all rows of its input at once.
   *
   * @param transformMeta the transform
   * @param bounded false when its input is a stream (unbounded): a reader fed by a field that
   *     numbers or limits its rows then runs once per bundle, and Add sequence on every worker
   */
  public static boolean needsWholeStream(TransformMeta transformMeta, boolean bounded)
      throws HopException {
    String pluginId = transformMeta.getTransformPluginId();
    if (GROUP_BY_PLUGIN_ID.equals(pluginId)
        || BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID.equals(pluginId)) {
      return !hasGroupFields(transformMeta);
    }
    if (BeamKeyedTransforms.ENHANCED_JSON_OUTPUT_PLUGIN_ID.equals(pluginId)) {
      return makesOneJsonItem(transformMeta);
    }
    if (BeamConst.STRING_ADD_SEQUENCE_PLUGIN_ID.equals(pluginId)) {
      return bounded && countsRows(transformMeta);
    }
    return WHOLE_STREAM_PLUGIN_IDS.contains(pluginId)
        || BeamFieldFedReaders.mode(transformMeta, bounded)
            == BeamFieldFedReaders.Mode.WHOLE_STREAM;
  }

  /**
   * Whether the transform runs once per bundle: a reader fed by a field, see {@link
   * BeamFieldFedReaders}.
   */
  public static boolean runsPerBundle(TransformMeta transformMeta) throws HopException {
    return runsPerBundle(transformMeta, true);
  }

  /**
   * Whether the transform runs once per bundle.
   *
   * @param transformMeta the transform
   * @param bounded false when its input is a stream (unbounded)
   */
  public static boolean runsPerBundle(TransformMeta transformMeta, boolean bounded)
      throws HopException {
    return BeamFieldFedReaders.mode(transformMeta, bounded) == BeamFieldFedReaders.Mode.PER_BUNDLE;
  }

  /**
   * Whether an Add sequence numbers its rows with a counter: one counter needs all the rows in one
   * place, or every worker starts at the same value. A database sequence hands out unique values to
   * every worker. Read from the transform XML, as {@link #hasGroupFields} does.
   */
  private static boolean countsRows(TransformMeta transformMeta) throws HopException {
    Node transformNode =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    return !"Y".equalsIgnoreCase(XmlHandler.getTagValue(transformNode, "use_database"));
  }

  private static final String DUMMY_PLUGIN_ID = "Dummy";

  /** The plugin id of Group by. */
  public static final String GROUP_BY_PLUGIN_ID = "GroupBy";

  /**
   * Whether a Group by groups on fields. Read from the transform XML: the meta class of an
   * installed transform comes from its own plugin class loader, so the Beam plugin cannot cast it.
   */
  public static boolean hasGroupFields(TransformMeta transformMeta) throws HopException {
    Node transformNode =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    Node groupNode = XmlHandler.getSubNode(transformNode, "group");
    return groupNode != null && XmlHandler.countNodes(groupNode, "field") > 0;
  }

  /**
   * Whether an Enhanced JSON output puts all its rows in one JSON value: without key fields, when
   * it passes the value on or merges all rows into a single item. Writing the rows to a file as an
   * item each works per worker.
   */
  private static boolean makesOneJsonItem(TransformMeta transformMeta) throws HopException {
    Node transformNode =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
    Node keysNode = XmlHandler.getSubNode(transformNode, "key_fields");
    if (keysNode != null && XmlHandler.countNodes(keysNode, "key_field") > 0) {
      return false;
    }
    return !"writetofile".equals(XmlHandler.getTagValue(transformNode, "operation_type"))
        || "Y".equalsIgnoreCase(XmlHandler.getTagValue(transformNode, "use_single_item_per_group"));
  }

  @Override
  public boolean isInput() {
    return false;
  }

  @Override
  public boolean isOutput() {
    return false;
  }

  @Override
  public void handleTransform(
      ILogChannel log,
      IVariables variables,
      String runConfigurationName,
      IBeamPipelineEngineRunConfiguration runConfiguration,
      String dataSamplersJson,
      IHopMetadataProvider metadataProvider,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      Map<String, PCollection<HopRow>> transformCollectionMap,
      Pipeline pipeline,
      IRowMeta rowMeta,
      List<TransformMeta> previousTransforms,
      PCollection<HopRow> input,
      String parentLogChannelId)
      throws HopException {

    // If we have no previous transform, it's an input transform.  We need to start from pipeline
    //
    boolean inputTransform = input == null;

    String transformMetaInterfaceXml =
        XmlHandler.openTag(TransformMeta.XML_TAG)
            + transformMeta.getTransform().getXml()
            + XmlHandler.closeTag(TransformMeta.XML_TAG);
    if (!inputTransform) {
      transformMetaInterfaceXml = BeamFieldFedReaders.acceptFromInjector(transformMetaInterfaceXml);
    }

    // See if the transform has Info transforms
    //
    List<TransformMeta> infoTransformMetas =
        pipelineMeta.findPreviousTransforms(transformMeta, true);
    List<String> infoTransforms = new ArrayList<>();
    List<String> infoRowMetaJsons = new ArrayList<>();
    List<PCollectionView<List<HopRow>>> infoCollectionViews = new ArrayList<>();
    for (TransformMeta infoTransformMeta : infoTransformMetas) {
      if (previousTransforms.contains(infoTransformMeta)) {
        continue;
      }
      infoTransforms.add(infoTransformMeta.getName());
      infoRowMetaJsons.add(
          JsonRowMeta.toJson(pipelineMeta.getTransformFields(variables, infoTransformMeta)));
      // An info transform that sends rows here as a target (Filter rows, Switch / case ...) keeps
      // them under a target key of its own
      PCollection<HopRow> infoCollection =
          lookupPreviousCollection(transformCollectionMap, infoTransformMeta, transformMeta);
      if (infoCollection == null) {
        throw new HopException(
            "Unable to find collection for transform '"
                + infoTransformMeta.getName()
                + " providing info for '"
                + transformMeta.getName()
                + "'");
      }
      infoCollectionViews.add(infoCollection.apply(View.asList()));
    }

    // Get the list of variables from the PipelineMeta variable variables:
    //
    List<VariableValue> variableValues = getVariableValues(variables);

    // Find out all the target transforms for this transform...
    //
    List<String> targetTransforms = outputTransformNames(transformMeta);
    String errorHandlingXml = null;
    if (transformMeta.isDoingErrorHandling()) {
      errorHandlingXml = transformMeta.getTransformErrorMeta().getXml();
    }

    // For streaming pipelines we need to flush the rows in the buffer of a generic transform (Table
    // Output, Neo4j Output, ...)
    // This is what the BeamJobConfig option "Streaming Hop Transforms Flush Interval" is for...
    // Without a valid value we default to -1 to disable flushing.
    //
    int sizeRowSet = Const.toInt(runConfiguration.getStreamingHopTransformsBufferSize(), 5000);
    int flushIntervalMs =
        Const.toInt(runConfiguration.getStreamingHopTransformsFlushInterval(), -1);

    // Serialize the whole metastore to JSON...
    //
    String metaStoreJson = new SerializableMetadataProvider(metadataProvider).toJson();

    // Send all the information on their way to the right nodes
    //
    boolean bounded = input == null || input.isBounded() == PCollection.IsBounded.BOUNDED;
    String placement = null;
    List<String> partitionIds = null;
    if (transformMeta.isPartitioned()) {
      if (inputTransform) {
        log.logBasic(
            "WARNING: transform '"
                + transformMeta.getName()
                + "' reads input: Beam runs it once, not once per partition of its schema");
      } else {
        placement = DistributedPartitioning.placement(transformMeta, "Beam");
        if (!bounded) {
          throw new HopException(
              "Transform '"
                  + transformMeta.getName()
                  + "' is partitioned, which needs all the rows of a partition at once: an"
                  + " unbounded (streaming) Beam pipeline does not have them.");
        }
        partitionIds = partitionIds(transformMeta, variables);
      }
    }
    boolean partitioned = partitionIds != null;

    // A partitioned transform sees the end of its input per partition, not once for all rows
    boolean wholeStream =
        !inputTransform && !partitioned && needsWholeStream(transformMeta, bounded);

    // Unique rows (HashSet) needs the rows of a key in one place: in groups spread over the
    // workers, or all on one worker when it is set to run once
    List<String> rowGroupFields =
        inputTransform || partitioned
            ? null
            : BeamKeyedTransforms.rowGroupFields(transformMeta, rowMeta);
    if (rowGroupFields != null && runsOnce(transformMeta)) {
      wholeStream = true;
      rowGroupFields = null;
    }
    boolean inRowGroups = rowGroupFields != null;
    if ((wholeStream || inRowGroups) && !bounded) {
      throw new HopException(
          "Transform '"
              + transformMeta.getName()
              + "' needs all the rows of its input at once, which an unbounded (streaming) Beam"
              + " pipeline does not have.");
    }

    // Group by, Unique rows and Row denormaliser read the rows of a key one after the other, also
    // within a partition
    BeamKeyedTransforms.Key key =
        inputTransform || wholeStream ? null : BeamKeyedTransforms.key(transformMeta, rowMeta);
    if (key != null && !bounded) {
      throw new HopException(
          "Transform '"
              + transformMeta.getName()
              + "' needs all the rows of a key at once, which an unbounded (streaming) Beam"
              + " pipeline does not have.");
    }

    // A partitioned reader sees the end of its input per partition: it writes what it owes there
    boolean perBundle =
        !inputTransform
            && !wholeStream
            && !inRowGroups
            && !partitioned
            && key == null
            && runsPerBundle(transformMeta, bounded);

    if (wholeStream && !runsOnce(transformMeta)) {
      // One worker is the last resort: some of these transforms can use all of them
      PCollection<HopRow> output =
          BeamSpreadTransforms.spread(
              transformMeta,
              variables,
              input,
              rowMeta,
              infoTransforms,
              infoRowMetaJsons,
              infoCollectionViews);
      if (output != null) {
        if (collectsRows(metadataProvider, runConfigurationName)) {
          output =
              showRows(
                  output,
                  JsonRowMeta.toJson(pipelineMeta.getTransformFields(variables, transformMeta)),
                  transformMeta.getName(),
                  variableValues,
                  metaStoreJson,
                  runConfigurationName,
                  dataSamplersJson,
                  parentLogChannelId);
        }
        transformCollectionMap.put(transformMeta.getName(), output);
        log.logBasic(
            "Handled generic transform (TRANSFORM) : "
                + transformMeta.getName()
                + ", gets data from "
                + previousTransforms.size()
                + " previous transform(s), spread over the workers");
        return;
      }
    }

    PTransform<PCollection<HopRow>, PCollectionTuple> transformTransform;
    // A reader fed by a field runs once per bundle: batches would feed it row by row again, and
    // it would lose the rows it still owes at the end
    if (!wholeStream
        && !inRowGroups
        && !partitioned
        && !perBundle
        && key == null
        && needsBatching(variables, transformMeta)) {
      transformTransform =
          new TransformBatchTransform(
              variableValues,
              metaStoreJson,
              sizeRowSet,
              flushIntervalMs,
              transformMeta.getName(),
              transformMeta.getTransformPluginId(),
              transformMetaInterfaceXml,
              JsonRowMeta.toJson(rowMeta),
              inputTransform,
              targetTransforms,
              infoTransforms,
              infoRowMetaJsons,
              infoCollectionViews,
              runConfigurationName,
              dataSamplersJson,
              parentLogChannelId);
    } else {
      transformTransform =
          new TransformTransform(
              variableValues,
              metaStoreJson,
              sizeRowSet,
              flushIntervalMs,
              transformMeta.getName(),
              transformMeta.getTransformPluginId(),
              transformMetaInterfaceXml,
              JsonRowMeta.toJson(rowMeta),
              inputTransform,
              targetTransforms,
              infoTransforms,
              infoRowMetaJsons,
              infoCollectionViews,
              runConfigurationName,
              dataSamplersJson,
              parentLogChannelId);
      ((TransformTransform) transformTransform).setWholeStream(wholeStream);
      ((TransformTransform) transformTransform)
          .setOneRowPerBundle(wholeStream && BeamSpreadTransforms.needsOneRow(transformMeta));
      ((TransformTransform) transformTransform).setPerBundle(perBundle);
      if (inRowGroups) {
        ((TransformTransform) transformTransform).setRowGroupFields(rowGroupFields);
      }
      ((TransformTransform) transformTransform)
          .setReadingAhead(!inputTransform && BeamFieldFedReaders.readsAhead(transformMeta));
      if (key != null) {
        ((TransformTransform) transformTransform)
            .setGroupKey(key.fields(), key.caseInsensitiveFields());
        // One run for all the groups, where the rows of another transform go to a single thread
        ((TransformTransform) transformTransform).setSingleRun(runsOnce(transformMeta));
      }
      if (partitioned) {
        IPartitioner partitioner = transformMeta.getTransformPartitioningMeta().getPartitioner();
        ((TransformTransform) transformTransform)
            .setPartitioning(partitioner.getId(), partitioner.getXml(), partitionIds);
      }
    }

    ((TransformTransform) transformTransform).setErrorHandlingXml(errorHandlingXml);

    if (input == null) {
      // Start from a dummy row and group over it.
      // Trick Beam into only running a single thread of the transform that comes next.
      //
      input =
          pipeline
              .apply(Create.of(List.of("hop-single-value")))
              .setCoder(StringUtf8Coder.of())
              .apply(WithKeys.of((Void) null))
              .apply(GroupByKey.create())
              .apply(Values.create())
              .apply(Flatten.iterables())
              .apply(
                  ParDo.of(
                      new StringToHopRowFn(transformMeta.getName(), JsonRowMeta.toJson(rowMeta))));

      // Store this new collection so we can hook up other transforms...
      //
      String tupleId = HopBeamUtil.createMainInputTupleId(transformMeta.getName());
      transformCollectionMap.put(tupleId, input);
    } else if (!wholeStream && key == null && !partitioned && runsOnce(transformMeta)) {
      PCollection.IsBounded isBounded = input.isBounded();
      if (isBounded == PCollection.IsBounded.BOUNDED) {
        // group across all fields to get down to a single thread...
        //
        input =
            input
                .apply(WithKeys.of((Void) null))
                .setCoder(KvCoder.of(VoidCoder.of(), input.getCoder()))
                .apply(GroupByKey.create())
                .apply(Values.create())
                .apply(Flatten.iterables());
      } else {
        throw new HopException(
            "Hop is unable to reduce the parallelism of transform '"
                + transformMeta.getName()
                + "' in an unbounded (streaming) pipeline.");
      }
    }

    // Apply the transform transform to the previous io transform PCollection(s)
    //
    PCollectionTuple tuple = input.apply(transformMeta.getName(), transformTransform);

    // The main collection
    //
    PCollection<HopRow> mainPCollection =
        tuple.get(new TupleTag<>(HopBeamUtil.createMainOutputTupleId(transformMeta.getName())));

    // Save this in the map
    //
    transformCollectionMap.put(transformMeta.getName(), mainPCollection);

    // Were there any targeted transforms in this transform?
    //
    for (String targetTransform : targetTransforms) {
      String tupleId = HopBeamUtil.createTargetTupleId(transformMeta.getName(), targetTransform);
      PCollection<HopRow> targetPCollection = tuple.get(new TupleTag<>(tupleId));

      // Store this in the map as well
      //
      transformCollectionMap.put(tupleId, targetPCollection);
    }

    log.logBasic(
        "Handled generic transform (TRANSFORM) : "
            + transformMeta.getName()
            + ", gets data from "
            + previousTransforms.size()
            + " previous transform(s), targets="
            + targetTransforms.size()
            + ", infos="
            + infoTransforms.size()
            + (key != null ? ", grouped on " + key.fields() : "")
            + (wholeStream ? ", all rows on one worker" : "")
            + (inRowGroups ? ", in groups of rows with the same " + rowGroupFields : "")
            + (partitioned ? ", partitioned " + placement + " in " + partitionIds.size() : ""));
  }

  /** Whether the run keeps rows of its transforms in an execution information location. */
  private static boolean collectsRows(
      IHopMetadataProvider metadataProvider, String runConfigurationName) throws HopException {
    PipelineRunConfiguration runConfiguration =
        metadataProvider.getSerializer(PipelineRunConfiguration.class).load(runConfigurationName);
    return runConfiguration != null
        && !Utils.isEmpty(runConfiguration.getExecutionInfoLocationName())
        && !Utils.isEmpty(runConfiguration.getExecutionDataProfileName());
  }

  /**
   * Shows the rows of a transform that Beam ran itself to the execution information of the run:
   * they pass through a Dummy with the name of the transform.
   */
  private static PCollection<HopRow> showRows(
      PCollection<HopRow> rows,
      String rowMetaJson,
      String transformName,
      List<VariableValue> variableValues,
      String metaStoreJson,
      String runConfigurationName,
      String dataSamplersJson,
      String parentLogChannelId) {
    TransformTransform dummy =
        new TransformTransform(
            variableValues,
            metaStoreJson,
            0,
            -1,
            transformName,
            DUMMY_PLUGIN_ID,
            XmlHandler.openTag(TransformMeta.XML_TAG) + XmlHandler.closeTag(TransformMeta.XML_TAG),
            rowMetaJson,
            false,
            List.of(),
            List.of(),
            List.of(),
            List.of(),
            runConfigurationName,
            dataSamplersJson,
            parentLogChannelId);
    dummy.setShowingRows(true);
    return rows.apply(transformName + " (execution information)", dummy)
        .get(new TupleTag<HopRow>(HopBeamUtil.createMainOutputTupleId(transformName)))
        .setCoder(rows.getCoder());
  }

  /**
   * The partition ids of a partitioned transform.
   *
   * @throws HopException when its partition schema has none
   */
  public static List<String> partitionIds(TransformMeta transformMeta, IVariables variables)
      throws HopException {
    List<String> ids =
        transformMeta
            .getTransformPartitioningMeta()
            .getPartitionSchema()
            .calculatePartitionIds(variables);
    if (ids.isEmpty()) {
      throw new HopException(
          "The partition schema of transform '" + transformMeta.getName() + "' has no partitions");
    }
    return ids;
  }

  /** Whether the transform is set to run once: {@code SINGLE_BEAM} in its number of copies. */
  private boolean runsOnce(TransformMeta transformMeta) {
    return checkTransformCopiesForReducedParallelism(transformMeta)
        || needsSingleThreading(transformMeta);
  }

  public static boolean needsBatching(IVariables variables, TransformMeta transformMeta) {
    String value =
        transformMeta.getAttribute(
            BeamConst.STRING_HOP_BEAM, BeamConst.STRING_TRANSFORM_FLAG_BATCH);

    // If the copies string contains "BATCH" we'll batch the records...
    //
    String copiesString = variables.resolve(transformMeta.getCopiesString());

    return Const.toBoolean(value)
        || copiesString != null && copiesString.toUpperCase().contains("BATCH");
  }

  public static boolean needsSingleThreading(TransformMeta transformMeta) {
    String value =
        transformMeta.getAttribute(
            BeamConst.STRING_HOP_BEAM, BeamConst.STRING_TRANSFORM_FLAG_SINGLE_THREADED);
    return Const.toBoolean(value);
  }

  private boolean checkTransformCopiesForReducedParallelism(TransformMeta transformMeta) {
    if (transformMeta.getCopiesString() == null) {
      return false;
    }
    String copiesString = transformMeta.getCopiesString();

    String[] keyWords = {"BEAM_SINGLE", "SINGLE_BEAM", "BEAM_OUTPUT", "OUTPUT"};

    for (String keyWord : keyWords) {
      if (copiesString.contains(keyWord)) {
        return true;
      }
    }
    return false;
  }

  private List<VariableValue> getVariableValues(IVariables variables) {

    List<VariableValue> variableValues = new ArrayList<>();
    for (String variable : variables.getVariableNames()) {
      String value = variables.getVariable(variable);
      variableValues.add(new VariableValue(variable, value));
    }
    return variableValues;
  }

  /**
   * The transforms the target streams of a transform lead to, each once, in their order. Several
   * target streams can lead to one transform, such as two Switch / case values with the same target
   * transform, or a default target that is also the target of a case: their rows go to the one
   * output of that transform, as on the local engine.
   */
  static List<String> targetTransformNames(ITransformIOMeta ioMeta) {
    Set<String> names = new LinkedHashSet<>();
    for (IStream targetStream : ioMeta.getTargetStreams()) {
      if (targetStream.getTransformMeta() != null) {
        names.add(targetStream.getTransformMeta().getName());
      }
    }
    return new ArrayList<>(names);
  }

  /**
   * The outputs of a transform: its target transforms, each once, then the error hop's transform.
   * Rows with errors are the last output, with the layout of an error row, so the error hop can't
   * lead to a transform that is also a target: the two kinds of rows can't share one output.
   */
  static List<String> outputTransformNames(TransformMeta transformMeta) throws HopException {
    List<String> names = targetTransformNames(transformMeta.getTransform().getTransformIOMeta());
    if (transformMeta.isDoingErrorHandling()) {
      String errorTarget = transformMeta.getTransformErrorMeta().getTargetTransform().getName();
      if (names.contains(errorTarget)) {
        throw new HopException(
            "The error hop of transform '"
                + transformMeta.getName()
                + "' leads to '"
                + errorTarget
                + "', which is also one of its target transforms: a Beam engine can't send rows"
                + " and error rows to one transform. Send the errors to another transform.");
      }
      names.add(errorTarget);
    }
    return names;
  }
}
