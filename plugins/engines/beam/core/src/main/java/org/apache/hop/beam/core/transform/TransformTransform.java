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

package org.apache.hop.beam.core.transform;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VoidCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.fn.GroupKeyFn;
import org.apache.hop.beam.core.fn.RowKey;
import org.apache.hop.beam.core.shared.VariableValue;
import org.apache.hop.beam.core.util.HopBeamUtil;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.pipeline.RebalancePartitioner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransformTransform extends PTransform<PCollection<HopRow>, PCollectionTuple> {

  protected List<VariableValue> variableValues;
  protected String metastoreJson;
  protected int batchSize;
  protected String transformName;
  protected String transformPluginId;
  protected String inputRowMetaJson;
  protected boolean inputTransform;
  protected String transformMetaInterfaceXml;
  protected List<String> targetTransforms;
  protected List<String> infoTransforms;
  protected List<String> infoRowMetaJsons;
  protected int flushIntervalMs;

  /**
   * Run the transform on all rows of its input at once, on one worker, so it sees the end of its
   * input once: for transforms that need the whole stream. Only for a bounded input.
   */
  @Getter @Setter protected boolean wholeStream;

  /**
   * On the whole stream: the transform only needs one of its rows, so the worker that runs it gets
   * one row per bundle. See {@link OneRowPerBundleFn}.
   */
  @Getter @Setter protected boolean oneRowPerBundle;

  /**
   * The rows were made and counted by another step: this one only shows them to the execution
   * information of the run.
   */
  @Getter @Setter protected boolean showingRows;

  /**
   * The fields that place the rows in groups, or null: the transform runs on groups of rows, spread
   * over the workers, and rows with the same values in these fields are in one group. Unlike {@link
   * #groupKeyFields} the rows of a key are not next to each other.
   */
  @Getter protected List<String> rowGroupFields;

  /**
   * The largest number of groups of rows. More groups make each of them smaller: a runner can hold
   * one in memory, and so can the transform. A worker fills a block of rows for each of them.
   */
  static final int ROW_GROUPS = 1024;

  /** Runs the transform on groups of rows with the same values in these fields. */
  public void setRowGroupFields(List<String> fields) {
    this.rowGroupFields = new ArrayList<>(fields);
  }

  /**
   * Run the transform once per bundle: it gets all rows of the bundle, then the end of its input,
   * and writes what it owes before the bundle ends. For the readers fed by a field.
   */
  @Getter @Setter protected boolean perBundle;

  /**
   * The transform reads all its input rows before it writes a row, as Text file input reads every
   * file name first: once per bundle it gets the rows of the bundle at its end, on the whole stream
   * all rows at once.
   */
  @Getter @Setter protected boolean readingAhead;

  /**
   * The fields Beam groups the rows on before the transform reads them, or null to read them as
   * they come. See {@code BeamKeyedTransforms}.
   */
  @Getter protected List<String> groupKeyFields;

  /** The key fields the transform compares without case. */
  @Getter protected List<String> groupCaseInsensitiveFields;

  /** Run the transform once for all the groups of rows, see {@link #setGroupKey}. */
  @Getter @Setter protected boolean singleRun;

  /**
   * Groups the rows on key fields before the transform reads them: the rows of a key reach the
   * transform one after the other.
   *
   * @param keyFields the key fields; none puts every row in one group
   * @param caseInsensitiveFields the key fields the transform compares without case
   */
  public void setGroupKey(List<String> keyFields, List<String> caseInsensitiveFields) {
    this.groupKeyFields = new ArrayList<>(keyFields);
    this.groupCaseInsensitiveFields = new ArrayList<>(caseInsensitiveFields);
  }

  /**
   * A partitioned transform: the partitioner's id and XML, and the partition ids of its schema by
   * partition number. Null when the transform is not partitioned.
   */
  protected String partitionerId;

  protected String partitionerXml;
  protected List<String> partitionIds;

  /**
   * Run the transform per partition, as its copies on the local engine: the rows of a partition
   * together, with the end of the input after the last one. Only for a bounded input.
   */
  public void setPartitioning(String partitionerId, String partitionerXml, List<String> ids) {
    this.partitionerId = partitionerId;
    this.partitionerXml = partitionerXml;
    this.partitionIds = ids;
  }

  // Execution information vectors
  protected String runConfigName;
  protected String dataSamplersJson;
  protected String parentLogChannelId;

  // Used in the private TransformFn class below
  //
  protected List<PCollectionView<List<HopRow>>> infoCollectionViews;

  // Log and count errors.
  protected static final Logger LOG = LoggerFactory.getLogger(TransformTransform.class);
  protected static final Counter numErrors = Metrics.counter("main", "TransformErrors");

  /**
   * The error handling of the transform ({@code TransformErrorMeta} XML), null without an error
   * hop. Its target is the last of the target transforms.
   */
  protected String errorHandlingXml;

  public void setErrorHandlingXml(String errorHandlingXml) {
    this.errorHandlingXml = errorHandlingXml;
  }

  public TransformTransform() {
    variableValues = new ArrayList<>();
  }

  public TransformTransform(
      List<VariableValue> variableValues,
      String metastoreJson,
      int batchSize,
      int flushIntervalMs,
      String transformName,
      String transformPluginId,
      String transformMetaInterfaceXml,
      String inputRowMetaJson,
      boolean inputTransform,
      List<String> targetTransforms,
      List<String> infoTransforms,
      List<String> infoRowMetaJsons,
      List<PCollectionView<List<HopRow>>> infoCollectionViews,
      String runConfigName,
      String dataSamplersJson,
      String parentLogChannelId) {
    this.variableValues = variableValues;
    this.metastoreJson = metastoreJson;
    this.batchSize = batchSize;
    this.flushIntervalMs = flushIntervalMs;
    this.transformName = transformName;
    this.transformPluginId = transformPluginId;
    this.transformMetaInterfaceXml = transformMetaInterfaceXml;
    this.inputRowMetaJson = inputRowMetaJson;
    this.inputTransform = inputTransform;
    this.targetTransforms = targetTransforms;
    this.infoTransforms = infoTransforms;
    this.infoRowMetaJsons = infoRowMetaJsons;
    this.infoCollectionViews = infoCollectionViews;
    this.runConfigName = runConfigName;
    this.dataSamplersJson = dataSamplersJson;
    this.parentLogChannelId = parentLogChannelId;
  }

  @Override
  public PCollectionTuple expand(PCollection<HopRow> input) {
    try {
      // Only initialize once on this node/vm
      //
      BeamHop.init();

      // Similar for the output : treat a TupleTag list for the target transforms...
      //
      TupleTag<HopRow> mainOutputTupleTag =
          new TupleTag<>(HopBeamUtil.createMainOutputTupleId(transformName)) {};
      TupleTagList targetTupleTagList = null;
      for (String targetTransform : targetTransforms) {
        String tupleId = HopBeamUtil.createTargetTupleId(transformName, targetTransform);
        TupleTag<HopRow> tupleTag = new TupleTag<>(tupleId) {};
        if (targetTupleTagList == null) {
          targetTupleTagList = TupleTagList.of(tupleTag);
        } else {
          targetTupleTagList = targetTupleTagList.and(tupleTag);
        }
      }
      if (targetTupleTagList == null) {
        targetTupleTagList = TupleTagList.empty();
      }

      // Create a new transform function, initializes the transform
      //
      TransformFn transformFn =
          new TransformFn(
              variableValues,
              metastoreJson,
              transformName,
              transformPluginId,
              transformMetaInterfaceXml,
              inputRowMetaJson,
              inputTransform,
              targetTransforms,
              infoTransforms,
              infoRowMetaJsons,
              dataSamplersJson,
              runConfigName,
              parentLogChannelId,
              infoCollectionViews);

      transformFn.setReadingAhead(readingAhead);
      // Rows with errors go to the error hop, also on the whole stream
      transformFn.setErrorHandlingXml(errorHandlingXml);
      transformFn.setCountingRead(!oneRowPerBundle && !showingRows);
      transformFn.setCountingWritten(!showingRows);

      if (partitionIds != null) {
        return expandPartitioned(
            input, transformFn, infoCollectionViews, mainOutputTupleTag, targetTupleTagList);
      }

      if (wholeStream) {
        // Every row in one element, on one worker: the transform sees the end of its input once
        //
        ParDo.SingleOutput<KV<Integer, Iterable<byte[]>>, HopRow> wholeStreamFn =
            ParDo.of(new TransformWholeStreamFn(transformFn, input.getCoder()));
        if (!infoCollectionViews.isEmpty()) {
          wholeStreamFn = wholeStreamFn.withSideInputs(infoCollectionViews);
        }
        PCollection<HopRow> rows = input;
        if (oneRowPerBundle) {
          rows =
              input
                  .apply(
                      transformName + " (one row per bundle)",
                      ParDo.of(new OneRowPerBundleFn(transformName)))
                  .setCoder(input.getCoder());
        }
        return rows.apply(transformName + " (all rows)", new RowBlocks())
            .apply(wholeStreamFn.withOutputTags(mainOutputTupleTag, targetTupleTagList));
      }

      if (rowGroupFields != null) {
        // The rows with the same key values in one group, the groups spread over the workers
        //
        ParDo.SingleOutput<KV<Integer, Iterable<byte[]>>, HopRow> rowGroupsFn =
            ParDo.of(new TransformRowGroupsFn(transformFn, input.getCoder()));
        if (!infoCollectionViews.isEmpty()) {
          rowGroupsFn = rowGroupsFn.withSideInputs(infoCollectionViews);
        }
        return input
            .apply(
                transformName + " (rows in groups)",
                RowBlocks.inGroups(ROW_GROUPS, indexes(rowGroupFields)))
            .apply(rowGroupsFn.withOutputTags(mainOutputTupleTag, targetTupleTagList));
      }

      // The actual transform functionality
      //
      if (groupKeyFields != null) {
        // The rows of a key together, one group after the other: as sorted rows on the local
        // engine
        //
        PCollection<KV<String, Iterable<HopRow>>> groups =
            input
                .apply(
                    transformName + " (key)",
                    ParDo.of(
                        new GroupKeyFn(
                            transformName,
                            inputRowMetaJson,
                            new RowKey(groupKeyFields, groupCaseInsensitiveFields))))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), input.getCoder()))
                .apply(transformName + " (rows by key)", GroupByKey.create());
        if (singleRun) {
          // All groups in one element: the runner can't spread them over several runs
          ParDo.SingleOutput<KV<Void, Iterable<Iterable<HopRow>>>, HopRow> allGroupsFn =
              ParDo.of(new TransformAllGroupsFn(transformFn));
          if (!infoCollectionViews.isEmpty()) {
            allGroupsFn = allGroupsFn.withSideInputs(infoCollectionViews);
          }
          return groups
              .apply(transformName + " (groups)", Values.create())
              .apply(transformName + " (single run)", WithKeys.of((Void) null))
              .setCoder(KvCoder.of(VoidCoder.of(), IterableCoder.of(input.getCoder())))
              .apply(transformName + " (all groups)", GroupByKey.create())
              .apply(allGroupsFn.withOutputTags(mainOutputTupleTag, targetTupleTagList));
        }
        ParDo.SingleOutput<KV<String, Iterable<HopRow>>, HopRow> groupsFn =
            ParDo.of(new TransformGroupsFn(transformFn));
        if (!infoCollectionViews.isEmpty()) {
          groupsFn = groupsFn.withSideInputs(infoCollectionViews);
        }
        return groups.apply(groupsFn.withOutputTags(mainOutputTupleTag, targetTupleTagList));
      }

      transformFn.setPerBundle(perBundle);

      ParDo.SingleOutput<HopRow, HopRow> parDoTransformFn = ParDo.of(transformFn);

      // Add optional side inputs...
      //
      if (!infoCollectionViews.isEmpty()) {
        parDoTransformFn = parDoTransformFn.withSideInputs(infoCollectionViews);
      }

      // Specify the main output and targeted outputs
      //
      ParDo.MultiOutput<HopRow, HopRow> multiOutput =
          parDoTransformFn.withOutputTags(mainOutputTupleTag, targetTupleTagList);

      // Apply the multi output parallel do transform function to the main input stream
      //

      // In the tuple is everything we need to find.
      // Just make sure to retrieve the PCollections using the correct Tuple ID
      // Use HopBeamUtil.createTargetTupleId()... to make sure
      //
      return input.apply(multiOutput);
    } catch (Exception e) {
      numErrors.inc();
      LOG.error("Error transforming data in transform '" + transformName + "'", e);
      throw new HopRuntimeException("Error transforming data in transform", e);
    }
  }

  /** Where fields are in the input rows. */
  private int[] indexes(List<String> fields) throws HopException {
    IRowMeta inputRowMeta = JsonRowMeta.fromJson(inputRowMetaJson);
    int[] indexes = new int[fields.size()];
    for (int i = 0; i < indexes.length; i++) {
      indexes[i] = inputRowMeta.indexOfValue(fields.get(i));
      if (indexes[i] < 0) {
        throw new HopException(
            "Field '"
                + fields.get(i)
                + "' of transform '"
                + transformName
                + "' is not in its input");
      }
    }
    return indexes;
  }

  /**
   * Every partition's rows together, on one worker: a copy of the transform per partition. The rows
   * are grouped on the partition and a key first, so that the rows of a key reach the transform one
   * after the other, as a sorted input gives them to a copy on the local engine. Beam keeps no
   * order of rows, so without that the rows of a key would be spread over the partition. The key is
   * that of the transform, see {@link #setGroupKey}, and otherwise the partitioning fields of
   * Remainder of division and Hash on fields.
   */
  private PCollectionTuple expandPartitioned(
      PCollection<HopRow> input,
      TransformFn transformFn,
      List<PCollectionView<List<HopRow>>> infoCollectionViews,
      TupleTag<HopRow> mainOutputTupleTag,
      TupleTagList targetTupleTagList)
      throws HopException {
    if (!(input.getWindowingStrategy().getWindowFn() instanceof GlobalWindows)) {
      throw new HopException(
          "Transform '"
              + transformName
              + "' is partitioned, which Beam does not run on rows in windows: remove the window"
              + " or the partitioning");
    }
    Coder<HopRow> rowCoder = input.getCoder();
    PCollection<KV<KV<Integer, String>, HopRow>> placed =
        input
            .apply(
                transformName + " (partition)",
                ParDo.of(
                    new AssignPartitionFn(
                        transformName,
                        partitionerId,
                        partitionerXml,
                        partitionIds.size(),
                        inputRowMetaJson,
                        groupKeyFields == null
                            ? null
                            : new RowKey(groupKeyFields, groupCaseInsensitiveFields))))
            .setCoder(KvCoder.of(KvCoder.of(VarIntCoder.of(), StringUtf8Coder.of()), rowCoder));

    // One element per partition number, so that a partition without rows runs too and sees the
    // end of its input, as its copy does on the local engine
    List<KV<Integer, Integer>> numbers = new ArrayList<>();
    for (int nr = 0; nr < partitionIds.size(); nr++) {
      numbers.add(KV.of(nr, nr));
    }
    PCollection<KV<Integer, Integer>> partitions =
        input
            .getPipeline()
            .apply(
                transformName + " (partitions)",
                Create.of(numbers).withCoder(KvCoder.of(VarIntCoder.of(), VarIntCoder.of())));
    TupleTag<Integer> partitionTag = new TupleTag<>("partition") {};

    TransformPartitionFn fn;
    KeyedPCollectionTuple<Integer> grouped;
    if (groupKeyFields == null && RebalancePartitioner.ID.equals(partitionerId)) {
      TupleTag<HopRow> rowsTag = new TupleTag<>("rows") {};
      PCollection<KV<Integer, HopRow>> rows =
          placed
              .apply(transformName + " (rows)", MapElements.via(new ToPartition<HopRow>()))
              .setCoder(KvCoder.of(VarIntCoder.of(), rowCoder));
      grouped = KeyedPCollectionTuple.of(rowsTag, rows);
      fn = new TransformPartitionFn(transformFn, partitionIds, rowsTag, null);
    } else {
      TupleTag<Iterable<HopRow>> keysTag = new TupleTag<>("keys") {};
      PCollection<KV<Integer, Iterable<HopRow>>> keys =
          placed
              .apply(transformName + " (rows by key)", GroupByKey.create())
              .apply(
                  transformName + " (keys)", MapElements.via(new ToPartition<Iterable<HopRow>>()))
              .setCoder(KvCoder.of(VarIntCoder.of(), IterableCoder.of(rowCoder)));
      grouped = KeyedPCollectionTuple.of(keysTag, keys);
      fn = new TransformPartitionFn(transformFn, partitionIds, null, keysTag);
    }

    ParDo.SingleOutput<KV<Integer, CoGbkResult>, HopRow> partitionFn = ParDo.of(fn);
    if (!infoCollectionViews.isEmpty()) {
      partitionFn = partitionFn.withSideInputs(infoCollectionViews);
    }
    return grouped
        .and(partitionTag, partitions)
        .apply(transformName + " (rows by partition)", CoGroupByKey.create())
        .apply(partitionFn.withOutputTags(mainOutputTupleTag, targetTupleTagList));
  }

  /** Drops the key values from a (partition number, key values) key. */
  private static final class ToPartition<V>
      extends SimpleFunction<KV<KV<Integer, String>, V>, KV<Integer, V>> {
    @Override
    public KV<Integer, V> apply(KV<KV<Integer, String>, V> element) {
      return KV.of(element.getKey().getKey(), element.getValue());
    }
  }
}
