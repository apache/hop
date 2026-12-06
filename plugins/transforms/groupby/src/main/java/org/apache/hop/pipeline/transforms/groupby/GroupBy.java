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

package org.apache.hop.pipeline.transforms.groupby;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.StringJoiner;
import java.util.TreeSet;
import org.apache.commons.math3.stat.descriptive.rank.Percentile;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.io.CountingInputStream;
import org.apache.hop.core.io.CountingOutputStream;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNone;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Groups data based on aggregation rules. (sum, count, ...) */
public class GroupBy extends BaseTransform<GroupByMeta, GroupByData> {

  private static final Class<?> PKG = GroupByMeta.class;

  private boolean allNullsAreZero = false;
  private boolean minNullIsValued = false;

  public GroupBy(
      TransformMeta transformMeta,
      GroupByMeta meta,
      GroupByData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // get row!

    if (first) {

      // do we have any row at start processing?
      if (!meta.isAlwaysGivingBackOneRow() && r == null) {
        // seems that we don't
        this.setOutputDone();
        return false;
      }

      allNullsAreZero = getVariableBoolean(Const.HOP_AGGREGATION_ALL_NULLS_ARE_ZERO, false);
      minNullIsValued = getVariableBoolean(Const.HOP_AGGREGATION_MIN_NULL_IS_VALUED, false);

      // What is the output looking like?
      //
      data.inputRowMeta = getInputRowMeta();

      // In case we have 0 input rows, we still want to send out a single row aggregate
      // However... the problem then is that we don't know the layout from receiving it from the
      // previous transform over the
      // row set.
      // So we need to calculated based on the metadata...
      //
      if (data.inputRowMeta == null) {
        data.inputRowMeta = getPipelineMeta().getPrevTransformFields(this, getTransformMeta());
      }

      data.outputRowMeta = data.inputRowMeta.clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      // Do all the work we can beforehand
      // Calculate indexes, loop up fields, etc.
      //
      data.counts = new long[meta.getAggregations().size()];
      data.subjectnrs = new int[meta.getAggregations().size()];

      data.cumulativeSumSourceIndexes = new ArrayList<>();
      data.cumulativeSumTargetIndexes = new ArrayList<>();

      data.cumulativeAvgSourceIndexes = new ArrayList<>();
      data.cumulativeAvgTargetIndexes = new ArrayList<>();

      data.movingAvgSourceIndexes = new ArrayList<>();
      data.movingAvgTargetIndexes = new ArrayList<>();
      data.movingAvgWidths = new ArrayList<>();
      data.movingAvgIndexes = new ArrayList<>();

      for (int i = 0; i < meta.getAggregations().size(); i++) {
        Aggregation aggregation = meta.getAggregations().get(i);
        if (aggregation.getType() == Aggregation.TYPE_GROUP_COUNT_ANY) {
          data.subjectnrs[i] = 0;
        } else {
          data.subjectnrs[i] = data.inputRowMeta.indexOfValue(aggregation.getSubject());
        }
        if ((r != null) && (data.subjectnrs[i] < 0)) {
          logError(
              BaseMessages.getString(
                  PKG, "GroupBy.Log.AggregateSubjectFieldCouldNotFound", aggregation.getSubject()));
          setErrors(1);
          stopAll();
          return false;
        }

        if (aggregation.getType() == Aggregation.TYPE_GROUP_CUMULATIVE_SUM) {
          data.cumulativeSumSourceIndexes.add(data.subjectnrs[i]);

          // The position of the target in the output row is the input row size + i
          //
          data.cumulativeSumTargetIndexes.add(data.inputRowMeta.size() + i);
        }
        if (aggregation.getType() == Aggregation.TYPE_GROUP_CUMULATIVE_AVERAGE) {
          data.cumulativeAvgSourceIndexes.add(data.subjectnrs[i]);

          // The position of the target in the output row is the input row size + i
          //
          data.cumulativeAvgTargetIndexes.add(data.inputRowMeta.size() + i);
        }
        if (aggregation.getType() == Aggregation.TYPE_GROUP_MOVING_AVERAGE) {
          data.movingAvgSourceIndexes.add(data.subjectnrs[i]);
          data.movingAvgTargetIndexes.add(data.inputRowMeta.size() + i);
          data.movingAvgIndexes.add(i);
          int windowSize = 1;
          if (!Utils.isEmpty(aggregation.getValue())) {
            try {
              windowSize = Math.max(1, Integer.parseInt(resolve(aggregation.getValue())));
            } catch (NumberFormatException e) {
              // default to 1
            }
          }
          data.movingAvgWidths.add(windowSize);
        }
      }

      data.previousSums = new Object[data.cumulativeSumTargetIndexes.size()];

      data.previousAvgSum = new Object[data.cumulativeAvgTargetIndexes.size()];
      data.previousAvgCount = new long[data.cumulativeAvgTargetIndexes.size()];

      // Initialise per-aggregation sliding windows for MOVING_AVERAGE
      //
      @SuppressWarnings("unchecked")
      java.util.ArrayDeque<Double>[] windows =
          new java.util.ArrayDeque[meta.getAggregations().size()];
      data.movingAvgWindows = windows;
      for (int i = 0; i < meta.getAggregations().size(); i++) {
        if (meta.getAggregations().get(i).getType() == Aggregation.TYPE_GROUP_MOVING_AVERAGE) {
          data.movingAvgWindows[i] = new java.util.ArrayDeque<>();
        }
      }

      data.groupnrs = new int[meta.getGroupingFields().size()];
      for (int i = 0; i < meta.getGroupingFields().size(); i++) {
        data.groupnrs[i] =
            data.inputRowMeta.indexOfValue(meta.getGroupingFields().get(i).getName());
        if ((r != null) && (data.groupnrs[i] < 0)) {
          logError(
              BaseMessages.getString(
                  PKG,
                  "GroupBy.Log.GroupFieldCouldNotFound",
                  meta.getGroupingFields().get(i).getName()));
          setErrors(1);
          stopAll();
          return false;
        }
      }

      data.aggregateIgnoredFieldIndex = -1;
      if (meta.isAggregateIgnored()) {
        if (Utils.isEmpty(meta.getAggregateIgnoredField())) {
          logError(BaseMessages.getString(PKG, "GroupBy.Log.AggregateIgnoredFieldMissing"));
          setErrors(1);
          stopAll();
          return false;
        }
        String ignoreField = resolve(meta.getAggregateIgnoredField());
        data.aggregateIgnoredFieldIndex = data.inputRowMeta.indexOfValue(ignoreField);
        if (data.aggregateIgnoredFieldIndex < 0) {
          logError(
              BaseMessages.getString(
                  PKG, "GroupBy.Log.AggregateIgnoredFieldCouldNotFound", ignoreField));
          setErrors(1);
          stopAll();
          return false;
        }
        IValueMeta ignoreMeta = data.inputRowMeta.getValueMeta(data.aggregateIgnoredFieldIndex);
        if (!ignoreMeta.isBoolean()) {
          logError(
              BaseMessages.getString(
                  PKG, "GroupBy.Log.AggregateIgnoredFieldNotBoolean", ignoreField));
          setErrors(1);
          stopAll();
          return false;
        }
      }

      // Create a metadata value for the counter Integers
      //
      data.valueMetaInteger = new ValueMetaInteger("count");
      data.valueMetaNumber = new ValueMetaNumber("sum");

      // Initialize the group metadata
      //
      initGroupMeta(data.inputRowMeta);
    }

    if (first || data.newBatch) {
      // Create a new group aggregate (init)
      //
      newAggregate(r);
    }

    if (first) {
      // for speed: groupMeta+aggMeta
      //
      data.groupAggMeta = new RowMeta();
      data.groupAggMeta.addRowMeta(data.groupMeta);
      data.groupAggMeta.addRowMeta(data.aggMeta);
    }

    if (r == null) { // no more input to be expected... (or none received in the first place)
      handleLastOfGroup();
      setOutputDone();
      return false;
    }

    if (first || data.newBatch) {
      first = false;
      data.newBatch = false;

      data.previous = data.inputRowMeta.cloneRow(r); // copy the row to previous
    } else {
      if (!isRowAggregateIgnored(data.previous)) {
        calcAggregate(data.previous);
      }

      if (meta.isPassAllRows()) {
        addToBuffer(data.previous);
      }
    }

    if (!sameGroup(data.previous, r)) {
      if (meta.isPassAllRows()) {
        // Not the same group: close output (if any)
        closeOutput();
        // Get all rows from the buffer!
        data.groupResult = getAggregateResult();
        Object[] row = getRowFromBuffer();

        long lineNr = 0;
        while (row != null) {
          int size = data.inputRowMeta.size();

          row = RowDataUtil.addRowData(row, size, data.groupResult);
          size += data.groupResult.length;

          lineNr++;

          if (meta.isAddingLineNrInGroup() && !Utils.isEmpty(meta.getLineNrInGroupField())) {
            Object lineNrValue = lineNr;
            row = RowDataUtil.addValueData(row, size, lineNrValue);
          }

          addCumulativeSums(row);
          addCumulativeAverages(row);
          addMovingAverages(row);

          putRow(data.outputRowMeta, row);
          row = getRowFromBuffer();
        }
        closeInput();
      } else {
        Object[] result = buildResult(data.previous);
        if (result != null) {
          putRow(data.groupAggMeta, result); // copy row to possible alternate rowset(s).
        }
      }
      newAggregate(r); // Create a new group aggregate (init)
    }

    data.previous = data.inputRowMeta.cloneRow(r);

    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "GroupBy.LineNumber") + getLinesRead());
    }

    return true;
  }

  private void handleLastOfGroup() throws HopException {
    if (meta.isPassAllRows()) {
      // ALL ROWS

      if (data.previous != null) {
        if (!isRowAggregateIgnored(data.previous)) {
          calcAggregate(data.previous);
        }
        addToBuffer(data.previous);
      }
      data.groupResult = getAggregateResult();

      Object[] row = getRowFromBuffer();

      long lineNr = 0;
      while (row != null) {
        int size = data.inputRowMeta.size();
        row = RowDataUtil.addRowData(row, size, data.groupResult);
        size += data.groupResult.length;
        lineNr++;

        if (meta.isAddingLineNrInGroup() && !Utils.isEmpty(meta.getLineNrInGroupField())) {
          Object lineNrValue = lineNr;
          row = RowDataUtil.addValueData(row, size, lineNrValue);
        }

        addCumulativeSums(row);
        addCumulativeAverages(row);
        addMovingAverages(row);

        putRow(data.outputRowMeta, row);
        row = getRowFromBuffer();
      }
      closeInput();
    } else {
      // JUST THE GROUP + AGGREGATE

      // Don't forget the last set of rows...
      if (data.previous != null) {
        if (!isRowAggregateIgnored(data.previous)) {
          calcAggregate(data.previous);
        }
      }
      Object[] result = buildResult(data.previous);
      if (result != null) {
        putRow(data.groupAggMeta, result);
      }
    }
  }

  private void addCumulativeSums(Object[] row) throws HopValueException {
    if (isRowAggregateIgnored(row)) {
      for (int i = 0; i < data.cumulativeSumSourceIndexes.size(); i++) {
        row[data.cumulativeSumTargetIndexes.get(i)] = data.previousSums[i];
      }
      return;
    }

    // We need to adjust this row with cumulative averages?
    //
    for (int i = 0; i < data.cumulativeSumSourceIndexes.size(); i++) {
      int sourceIndex = data.cumulativeSumSourceIndexes.get(i);
      Object previousTarget = data.previousSums[i];
      Object sourceValue = row[sourceIndex];

      int targetIndex = data.cumulativeSumTargetIndexes.get(i);

      IValueMeta sourceMeta = data.inputRowMeta.getValueMeta(sourceIndex);
      IValueMeta targetMeta = data.outputRowMeta.getValueMeta(targetIndex);

      // If the first values where null, or this is the first time around, just take the source
      // value...
      //
      if (targetMeta.isNull(previousTarget)) {
        row[targetIndex] = sourceMeta.convertToNormalStorageType(sourceValue);
      } else {
        // If the source value is null, just take the previous target value
        //
        if (sourceMeta.isNull(sourceValue)) {
          row[targetIndex] = previousTarget;
        } else {
          row[targetIndex] =
              ValueDataUtil.plus(targetMeta, data.previousSums[i], sourceMeta, row[sourceIndex]);
        }
      }
      data.previousSums[i] = row[targetIndex];
    }
  }

  private void addCumulativeAverages(Object[] row) throws HopValueException {
    if (isRowAggregateIgnored(row)) {
      for (int i = 0; i < data.cumulativeAvgSourceIndexes.size(); i++) {
        int targetIndex = data.cumulativeAvgTargetIndexes.get(i);
        IValueMeta targetMeta = data.outputRowMeta.getValueMeta(targetIndex);
        Object sum = data.previousAvgSum[i];
        if (sum == null || data.previousAvgCount[i] == 0L) {
          row[targetIndex] = null;
        } else if (data.inputRowMeta
            .getValueMeta(data.cumulativeAvgSourceIndexes.get(i))
            .isInteger()) {
          row[targetIndex] = ((Long) sum).doubleValue() / data.previousAvgCount[i];
        } else {
          row[targetIndex] =
              ValueDataUtil.divide(
                  targetMeta, sum, data.valueMetaInteger, data.previousAvgCount[i]);
        }
      }
      return;
    }

    // We need to adjust this row with cumulative sums
    //
    for (int i = 0; i < data.cumulativeAvgSourceIndexes.size(); i++) {
      int sourceIndex = data.cumulativeAvgSourceIndexes.get(i);
      Object previousTarget = data.previousAvgSum[i];
      Object sourceValue = row[sourceIndex];

      int targetIndex = data.cumulativeAvgTargetIndexes.get(i);

      IValueMeta sourceMeta = data.inputRowMeta.getValueMeta(sourceIndex);
      IValueMeta targetMeta = data.outputRowMeta.getValueMeta(targetIndex);

      // If the first values where null, or this is the first time around, just take the source
      // value...
      //
      Object sum = null;

      if (targetMeta.isNull(previousTarget)) {
        sum = sourceMeta.convertToNormalStorageType(sourceValue);
      } else {
        // If the source value is null, just take the previous target value
        //
        if (sourceMeta.isNull(sourceValue)) {
          sum = previousTarget;
        } else {
          if (sourceMeta.isInteger()) {
            sum =
                ValueDataUtil.plus(
                    data.valueMetaInteger, data.previousAvgSum[i], sourceMeta, row[sourceIndex]);
          } else {
            sum =
                ValueDataUtil.plus(
                    targetMeta, data.previousAvgSum[i], sourceMeta, row[sourceIndex]);
          }
        }
      }
      data.previousAvgSum[i] = sum;

      if (!sourceMeta.isNull(sourceValue)) {
        data.previousAvgCount[i]++;
      }

      if (sourceMeta.isInteger()) {
        // Change to number as the exception
        //
        if (sum == null) {
          row[targetIndex] = null;
        } else {
          row[targetIndex] = ((Long) sum).doubleValue() / data.previousAvgCount[i];
        }
      } else {
        row[targetIndex] =
            ValueDataUtil.divide(targetMeta, sum, data.valueMetaInteger, data.previousAvgCount[i]);
      }
    }
  }

  void addMovingAverages(Object[] row) throws HopValueException {
    for (int i = 0; i < data.movingAvgSourceIndexes.size(); i++) {
      int sourceIndex = data.movingAvgSourceIndexes.get(i);
      int targetIndex = data.movingAvgTargetIndexes.get(i);
      int windowSize = data.movingAvgWidths.get(i);
      int aggIndex = data.movingAvgIndexes.get(i);

      if (isRowAggregateIgnored(row)) {
        java.util.ArrayDeque<Double> window = data.movingAvgWindows[aggIndex];
        if (window != null && window.size() == windowSize) {
          double sum = 0.0;
          for (double val : window) {
            sum += val;
          }
          row[targetIndex] = sum / windowSize;
        } else {
          row[targetIndex] = null;
        }
        continue;
      }

      Object sourceValue = row[sourceIndex];
      IValueMeta sourceMeta = data.inputRowMeta.getValueMeta(sourceIndex);

      if (!sourceMeta.isNull(sourceValue)) {
        java.util.ArrayDeque<Double> window = data.movingAvgWindows[aggIndex];
        window.addLast(sourceMeta.getNumber(sourceValue));
        while (window.size() > windowSize) {
          window.pollFirst();
        }
        if (window.size() == windowSize) {
          double sum = 0.0;
          for (double val : window) {
            sum += val;
          }
          row[targetIndex] = sum / windowSize;
        } else {
          row[targetIndex] = null;
        }
      } else {
        row[targetIndex] = null;
      }
    }
  }

  // Is the row r of the same group as previous?
  boolean sameGroup(Object[] previous, Object[] r) throws HopValueException {
    return data.inputRowMeta.compare(previous, r, data.groupnrs) == 0;
  }

  /**
   * Returns true when the row should be excluded from aggregation because {@code ignore_aggregate}
   * is enabled and the configured boolean field is true.
   */
  boolean isRowAggregateIgnored(Object[] row) throws HopValueException {
    if (data.aggregateIgnoredFieldIndex < 0 || row == null) {
      return false;
    }
    Boolean ignore = data.inputRowMeta.getBoolean(row, data.aggregateIgnoredFieldIndex);
    return ignore != null && ignore;
  }

  /**
   * used for junits in GroupByAggregationNullsTest
   *
   * @param row
   * @throws HopValueException
   */
  void calcAggregate(Object[] row) throws HopValueException {
    for (int i = 0; i < data.subjectnrs.length; i++) {
      Aggregation aggregation = meta.getAggregations().get(i);

      Object subj = row[data.subjectnrs[i]];
      IValueMeta subjMeta = data.inputRowMeta.getValueMeta(data.subjectnrs[i]);
      Object value = data.agg[i];
      IValueMeta valueMeta = data.aggMeta.getValueMeta(i);

      switch (aggregation.getType()) {
        case Aggregation.TYPE_GROUP_SUM:
          data.agg[i] = ValueDataUtil.sum(valueMeta, value, subjMeta, subj);
          break;
        case Aggregation.TYPE_GROUP_AVERAGE:
          if (!subjMeta.isNull(subj)) {
            data.agg[i] = ValueDataUtil.sum(valueMeta, value, subjMeta, subj);
            data.counts[i]++;
          }
          break;
        case Aggregation.TYPE_GROUP_MEDIAN,
        Aggregation.TYPE_GROUP_PERCENTILE,
        Aggregation.TYPE_GROUP_PERCENTILE_NEAREST_RANK:
          if (!subjMeta.isNull(subj)) {
            ((List<Double>) data.agg[i]).add(subjMeta.getNumber(subj));
          }
          break;
        case Aggregation.TYPE_GROUP_STANDARD_DEVIATION,
        Aggregation.TYPE_GROUP_STANDARD_DEVIATION_SAMPLE:
          if (!subjMeta.isNull(subj)) {
            data.counts[i]++;
            double n = data.counts[i];
            double x = subjMeta.getNumber(subj);
            // for standard deviation null is exact 0
            double sum = value == null ? Double.valueOf(0) : (Double) value;
            double mean = data.mean[i];

            double delta = x - mean;
            mean = mean + (delta / n);
            sum = sum + delta * (x - mean);

            data.mean[i] = mean;
            data.agg[i] = sum;
          }
          break;
        case Aggregation.TYPE_GROUP_COUNT_DISTINCT:
          if (!subjMeta.isNull(subj)) {
            if (data.distinctObjs == null) {
              data.distinctObjs = new Set[meta.getAggregations().size()];
            }
            if (data.distinctObjs[i] == null) {
              data.distinctObjs[i] = new TreeSet<>();
            }
            Object obj = subjMeta.convertToNormalStorageType(subj);
            if (!data.distinctObjs[i].contains(obj)) {
              data.distinctObjs[i].add(obj);
              // null is exact 0, or we will not be able to ++.
              value = value == null ? Long.valueOf(0) : value;
              data.agg[i] = (Long) value + 1;
            }
          }
          break;
        case Aggregation.TYPE_GROUP_COUNT_ALL:
          if (!subjMeta.isNull(subj)) {
            data.counts[i]++;
          }
          break;
        case Aggregation.TYPE_GROUP_COUNT_ANY:
          data.counts[i]++;
          break;
        case Aggregation.TYPE_GROUP_MIN:
          {
            if (subj == null && !minNullIsValued) {
              // do not compare null
              break;
            }
            // set the initial value for further comparing
            if (value == null && subj != null && !minNullIsValued) {
              data.agg[i] = subj;
              break;
            }

            if (subjMeta.isSortedDescending()) {
              // Account for negation in ValueMeta.compare()
              if (subjMeta.compare(value, valueMeta, subj) < 0) {
                data.agg[i] = subj;
              }
            } else {
              if (subjMeta.compare(subj, valueMeta, value) < 0) {
                data.agg[i] = subj;
              }
            }
            break;
          }
        case Aggregation.TYPE_GROUP_MAX:
          if (subjMeta.isSortedDescending()) {
            // Account for negation in ValueMeta.compare()
            if (subjMeta.compare(value, valueMeta, subj) > 0) {
              data.agg[i] = subj;
            }
          } else {
            if (subjMeta.compare(subj, valueMeta, value) > 0) {
              data.agg[i] = subj;
            }
          }
          break;
        case Aggregation.TYPE_GROUP_FIRST:
          if (subj != null && value == null) {
            data.agg[i] = subj;
          }
          break;
        case Aggregation.TYPE_GROUP_LAST:
          if (subj != null) {
            data.agg[i] = subj;
          }
          break;
        case Aggregation.TYPE_GROUP_FIRST_INCL_NULL:
          // First non-ignored row of the group, including a null subject value.
          if (data.firstInclNullSet == null || !data.firstInclNullSet[i]) {
            data.agg[i] = subj;
            if (data.firstInclNullSet != null) {
              data.firstInclNullSet[i] = true;
            }
          }
          break;
        case Aggregation.TYPE_GROUP_LAST_INCL_NULL:
          data.agg[i] = subj;
          break;
        case Aggregation.TYPE_GROUP_CONCAT_COMMA:
          if (subj != null) {
            StringBuilder sb = (StringBuilder) value;
            if (!sb.isEmpty()) {
              sb.append(", ");
            }
            sb.append(subjMeta.getString(subj));
          }
          break;
        case Aggregation.TYPE_GROUP_CONCAT_STRING_CRLF:
          if (subj != null) {
            StringBuilder sb = (StringBuilder) value;
            if (!sb.isEmpty()) {
              sb.append(Const.CR);
            }
            sb.append(subjMeta.getString(subj));
          }
          break;
        case Aggregation.TYPE_GROUP_CONCAT_STRING:
          if (subj != null) {
            String separator = "";
            if (!Utils.isEmpty(aggregation.getValue())) {
              separator = resolve(aggregation.getValue());
            }

            StringBuilder sb = (StringBuilder) value;
            if (!sb.isEmpty()) {
              sb.append(separator);
            }
            sb.append(subjMeta.getString(subj));
          }
          break;
        case Aggregation.TYPE_GROUP_CONCAT_DISTINCT:
          if (subj != null) {
            SortedSet<Object> set = (SortedSet<Object>) value;
            set.add(subj);
          }
          break;
        case Aggregation.TYPE_GROUP_MOVING_AVERAGE:
          break;
        default:
          break;
      }
    }
  }

  /**
   * used for junits in GroupByAggregationNullsTest
   *
   * @param r
   */
  void newAggregate(Object[] r) throws HopException {
    // Put all the counters at 0
    for (int i = 0; i < data.counts.length; i++) {
      data.counts[i] = 0;
    }
    data.distinctObjs = null;
    data.agg = new Object[data.subjectnrs.length];
    data.mean = new double[data.subjectnrs.length]; // sets all doubles to 0.0
    data.aggMeta = new RowMeta();
    data.firstInclNullSet = new boolean[data.subjectnrs.length];

    boolean seedFromRow = r != null && !isRowAggregateIgnored(r);

    for (int i = 0; i < data.subjectnrs.length; i++) {
      Aggregation aggregation = meta.getAggregations().get(i);
      IValueMeta subjMeta = data.inputRowMeta.getValueMeta(data.subjectnrs[i]);
      Object v = null;
      IValueMeta vMeta = null;
      int aggType = aggregation.getType();
      String fieldName = aggregation.getField();

      switch (aggType) {
        case Aggregation.TYPE_GROUP_SUM,
        Aggregation.TYPE_GROUP_AVERAGE,
        Aggregation.TYPE_GROUP_CUMULATIVE_SUM,
        Aggregation.TYPE_GROUP_CUMULATIVE_AVERAGE:
          if (subjMeta.isNumeric()) {
            try {
              vMeta = ValueMetaFactory.createValueMeta(fieldName, subjMeta.getType());
            } catch (HopPluginException e) {
              vMeta = new ValueMetaNone(fieldName);
            }
          } else {
            vMeta = new ValueMetaNumber(fieldName);
          }
          break;
        case Aggregation.TYPE_GROUP_MEDIAN,
        Aggregation.TYPE_GROUP_PERCENTILE,
        Aggregation.TYPE_GROUP_PERCENTILE_NEAREST_RANK:
          vMeta = new ValueMetaNumber(fieldName);
          v = new ArrayList<Double>();
          break;
        case Aggregation.TYPE_GROUP_STANDARD_DEVIATION,
        Aggregation.TYPE_GROUP_STANDARD_DEVIATION_SAMPLE:
          vMeta = new ValueMetaNumber(fieldName);
          break;
        case Aggregation.TYPE_GROUP_COUNT_DISTINCT,
        Aggregation.TYPE_GROUP_COUNT_ANY,
        Aggregation.TYPE_GROUP_COUNT_ALL:
          vMeta = GroupByMeta.newCountValueMeta(fieldName);
          break;
        case Aggregation.TYPE_GROUP_FIRST,
        Aggregation.TYPE_GROUP_LAST,
        Aggregation.TYPE_GROUP_FIRST_INCL_NULL,
        Aggregation.TYPE_GROUP_LAST_INCL_NULL,
        Aggregation.TYPE_GROUP_MIN,
        Aggregation.TYPE_GROUP_MAX:
          vMeta = subjMeta.clone();
          vMeta.setName(fieldName);
          // Do not seed from an ignored row; leave null so calcAggregate initializes
          // from the first non-ignored row of the group.
          v = seedFromRow ? r[data.subjectnrs[i]] : null;
          if (aggType == Aggregation.TYPE_GROUP_FIRST_INCL_NULL) {
            data.firstInclNullSet[i] = seedFromRow;
          }
          break;
        case Aggregation.TYPE_GROUP_CONCAT_STRING_CRLF, Aggregation.TYPE_GROUP_CONCAT_COMMA:
          vMeta = new ValueMetaString(fieldName);
          v = new StringBuilder();
          break;
        case Aggregation.TYPE_GROUP_CONCAT_STRING:
          vMeta = new ValueMetaString(fieldName);
          v = new StringBuilder();
          break;
        case Aggregation.TYPE_GROUP_CONCAT_DISTINCT:
          vMeta = new ValueMetaString(fieldName);
          v = new TreeSet<>();
          break;
        case Aggregation.TYPE_GROUP_MOVING_AVERAGE:
          vMeta = new ValueMetaNumber(fieldName);
          // agg[i] is null until the first full window is seen; set by calcAggregate per row
          v = null;
          // Reset (clear) the sliding window for this aggregation within the new group
          if (data.movingAvgWindows != null && data.movingAvgWindows[i] != null) {
            data.movingAvgWindows[i].clear();
          }
          break;
        default:
          // TODO raise an error here because we cannot continue successfully maybe the UI should
          // validate this
          throw new HopException(
              "Please specify an aggregation type for field '" + fieldName + "'");
      }

      if ((subjMeta != null)
          && (aggType != Aggregation.TYPE_GROUP_COUNT_ALL
              && aggType != Aggregation.TYPE_GROUP_COUNT_DISTINCT
              && aggType != Aggregation.TYPE_GROUP_COUNT_ANY)) {
        vMeta.setLength(subjMeta.getLength(), subjMeta.getPrecision());
      }
      data.agg[i] = v;
      data.aggMeta.addValueMeta(vMeta);
    }

    // Also clear the cumulative data...
    //
    for (int i = 0; i < data.previousSums.length; i++) {
      data.previousSums[i] = null;
    }
    for (int i = 0; i < data.previousAvgCount.length; i++) {
      data.previousAvgCount[i] = 0L;
      data.previousAvgSum[i] = null;
    }
  }

  private Object[] buildResult(Object[] r) throws HopValueException {
    Object[] result = null;
    if (r != null || meta.isAlwaysGivingBackOneRow()) {
      result = RowDataUtil.allocateRowData(data.groupnrs.length);
      if (r != null) {
        for (int i = 0; i < data.groupnrs.length; i++) {
          result[i] = r[data.groupnrs[i]];
        }
      }

      result = RowDataUtil.addRowData(result, data.groupnrs.length, getAggregateResult());
    }

    return result;
  }

  private void initGroupMeta(IRowMeta previousRowMeta) throws HopValueException {
    data.groupMeta = new RowMeta();
    for (int i = 0; i < data.groupnrs.length; i++) {
      data.groupMeta.addValueMeta(previousRowMeta.getValueMeta(data.groupnrs[i]));
    }
  }

  /**
   * Used for junits in GroupByAggregationNullsTest
   *
   * @return
   * @throws HopValueException
   */
  Object[] getAggregateResult() throws HopValueException {

    if (data.subjectnrs == null) {
      return new Object[0];
    }

    Object[] result = new Object[data.subjectnrs.length];

    for (int i = 0; i < data.subjectnrs.length; i++) {
      Aggregation aggregation = meta.getAggregations().get(i);
      Object ag = data.agg[i];
      int aggType = aggregation.getType();
      String fieldName = aggregation.getField();
      switch (aggType) {
        case Aggregation.TYPE_GROUP_SUM:
          break;
        case Aggregation.TYPE_GROUP_AVERAGE:
          ag =
              ValueDataUtil.divide(
                  data.aggMeta.getValueMeta(i), ag, new ValueMetaInteger("c"), data.counts[i]);
          break;
        case Aggregation.TYPE_GROUP_MEDIAN, Aggregation.TYPE_GROUP_PERCENTILE:
          double percentile = 50.0;
          if (aggType == Aggregation.TYPE_GROUP_PERCENTILE) {
            percentile = Double.parseDouble(aggregation.getValue());
          }
          List<Double> valuesList = (List<Double>) data.agg[i];
          double[] values = new double[valuesList.size()];
          for (int v = 0; v < values.length; v++) {
            values[v] = valuesList.get(v);
          }
          ag = new Percentile().evaluate(values, percentile);
          break;
        case Aggregation.TYPE_GROUP_PERCENTILE_NEAREST_RANK:
          double percentileValue = 50.0;
          if (aggType == Aggregation.TYPE_GROUP_PERCENTILE_NEAREST_RANK) {
            percentileValue = Double.parseDouble(aggregation.getValue());
          }
          List<Double> latenciesList = (List<Double>) data.agg[i];
          Collections.sort(latenciesList);
          Double[] latencies = new Double[latenciesList.size()];
          latencies = latenciesList.toArray(latencies);
          int index = (int) Math.ceil((percentileValue / 100) * latencies.length);
          // No values in the group (all null, or no rows at all): no percentile. The 0th
          // percentile is the smallest value.
          ag = latencies.length == 0 ? null : latencies[Math.max(index, 1) - 1];
          break;
        case Aggregation.TYPE_GROUP_COUNT_ANY, Aggregation.TYPE_GROUP_COUNT_ALL:
          ag = data.counts[i];
          break;
        case Aggregation.TYPE_GROUP_COUNT_DISTINCT:
          break;
        case Aggregation.TYPE_GROUP_MIN:
          break;
        case Aggregation.TYPE_GROUP_MAX:
          break;
        case Aggregation.TYPE_GROUP_STANDARD_DEVIATION:
          {
            if (ag == null) {
              // PMD-1037 - when all input data is null ag is null, npe on access ag
              break;
            }
            double sum = (Double) ag / data.counts[i];
            ag = Math.sqrt(sum);
            break;
          }
        case Aggregation.TYPE_GROUP_STANDARD_DEVIATION_SAMPLE:
          {
            if (ag == null) {
              break;
            }
            double sum = (Double) ag / (data.counts[i] - 1);
            ag = Math.sqrt(sum);
            break;
          }
        case Aggregation.TYPE_GROUP_CONCAT_COMMA,
        Aggregation.TYPE_GROUP_CONCAT_STRING,
        Aggregation.TYPE_GROUP_CONCAT_STRING_CRLF:
          ag = ((StringBuilder) ag).toString();
          break;
        case Aggregation.TYPE_GROUP_MOVING_AVERAGE:
          // The result is already computed per-row in calcAggregate; pass through as-is.
          break;
        case Aggregation.TYPE_GROUP_CONCAT_DISTINCT:
          IValueMeta subjMeta = data.inputRowMeta.getValueMeta(data.subjectnrs[i]);
          String separator = "";
          if (!Utils.isEmpty(aggregation.getValue())) {
            separator = resolve(aggregation.getValue());
          }
          StringJoiner joiner = new StringJoiner(separator);
          for (Object value : (SortedSet<Object>) ag) {
            joiner.add(subjMeta.getString(value));
          }
          ag = joiner.toString();
          break;
        default:
          break;
      }
      if (ag == null && allNullsAreZero) {
        // seems all rows for min function was nulls...
        // get output subject meta based on original subject meta calculation
        IValueMeta vm = data.aggMeta.getValueMeta(i);
        ag = ValueDataUtil.getZeroForValueMetaType(vm);
      }
      result[i] = ag;
    }

    return result;
  }

  // Method is defined as package-protected in order to be accessible by unit tests
  void addToBuffer(Object[] row) throws HopFileException {
    data.bufferList.add(row);
    if (data.bufferList.size() > 5000 && data.rowsOnFile == 0) {
      String pathToTmp = resolve(getMeta().getDirectory());
      try {
        File ioFile = new File(pathToTmp);
        if (!ioFile.exists()) {
          // try to resolve as Apache VFS file
          pathToTmp = retrieveVfsPath(pathToTmp);
        }
        data.tempFile = File.createTempFile(getMeta().getPrefix(), ".tmp", new File(pathToTmp));
        data.fosToTempFile = new CountingOutputStream(new FileOutputStream(data.tempFile));
        data.dosToTempFile = new DataOutputStream(data.fosToTempFile);
        data.firstRead = true;
      } catch (IOException e) {
        throw new HopFileException(
            BaseMessages.getString(PKG, "GroupBy.Exception.UnableToCreateTemporaryFile"), e);
      }
      // OK, save the oldest rows to disk!
      Object[] oldest = data.bufferList.get(0);
      data.inputRowMeta.writeData(data.dosToTempFile, oldest);
      data.bufferList.remove(0);
      data.rowsOnFile++;
    }
  }

  // Method is defined as public in order to be accessible by unit tests
  public String retrieveVfsPath(String pathToTmp) throws HopFileException {
    FileObject vfsFile = HopVfs.getFileObject(pathToTmp);
    return vfsFile.getName().getPath();
  }

  private Object[] getRowFromBuffer() throws HopFileException {
    if (data.rowsOnFile > 0) {
      if (data.firstRead) {
        // Open the inputstream first...
        try {
          data.fisToTmpFile = new CountingInputStream(new FileInputStream(data.tempFile));
          data.disToTmpFile = new DataInputStream(data.fisToTmpFile);
          data.firstRead = false;
        } catch (IOException e) {
          throw new HopFileException(
              BaseMessages.getString(PKG, "GroupBy.Exception.UnableToReadBackRowFromTemporaryFile"),
              e);
        }
      }

      // Read one row from the file!
      Object[] row;
      try {
        row = data.inputRowMeta.readData(data.disToTmpFile);
      } catch (SocketTimeoutException e) {
        throw new HopFileException(e); // Shouldn't happen on files
      }
      data.rowsOnFile--;

      return row;
    } else {
      if (!data.bufferList.isEmpty()) {
        Object[] row = data.bufferList.get(0);
        data.bufferList.remove(0);
        return row;
      } else {
        return null; // Nothing left!
      }
    }
  }

  private void closeOutput() throws HopFileException {
    try {
      if (data.dosToTempFile != null) {
        data.dosToTempFile.close();
        data.dosToTempFile = null;
      }
      if (data.fosToTempFile != null) {
        if (data.fosToTempFile instanceof CountingOutputStream cos) {
          dataVolumeOut = (dataVolumeOut != null ? dataVolumeOut : 0L) + cos.getCount();
        }
        data.fosToTempFile.close();
        data.fosToTempFile = null;
      }
      data.firstRead = true;
    } catch (IOException e) {
      throw new HopFileException(
          BaseMessages.getString(
              PKG, "GroupBy.Exception.UnableToCloseInputStream", data.tempFile.getPath()),
          e);
    }
  }

  private void closeInput() throws HopFileException {
    try {
      if (data.fisToTmpFile != null) {
        if (data.fisToTmpFile instanceof CountingInputStream cis) {
          dataVolumeIn = (dataVolumeIn != null ? dataVolumeIn : 0L) + cis.getCount();
        }
        data.fisToTmpFile.close();
        data.fisToTmpFile = null;
      }
      if (data.disToTmpFile != null) {
        data.disToTmpFile.close();
        data.disToTmpFile = null;
      }
    } catch (IOException e) {
      throw new HopFileException(
          BaseMessages.getString(
              PKG, "GroupBy.Exception.UnableToCloseInputStream", data.tempFile.getPath()),
          e);
    }
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put(
        "hop.aggregate.group_field_count",
        (long) (meta.getGroupingFields() == null ? 0 : meta.getGroupingFields().size()));
    attributes.put(
        "hop.aggregate.function_count",
        (long) (meta.getAggregations() == null ? 0 : meta.getAggregations().size()));
    attributes.put("hop.aggregate.pass_all_rows", meta.isPassAllRows());
    attributes.put("hop.aggregate.empty_input_row", meta.isAlwaysGivingBackOneRow());
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);

    if (super.init()) {
      data.bufferList = new ArrayList<>();

      data.rowsOnFile = 0;

      return true;
    }
    return false;
  }

  @Override
  public void dispose() {

    if (data.tempFile != null) {
      try {
        closeInput();
        closeOutput();
      } catch (HopFileException e) {
        logError(e.getLocalizedMessage());
      }

      boolean tempFileDeleted = data.tempFile.delete();

      if (!tempFileDeleted && isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG, "GroupBy.Exception.UnableToDeleteTemporaryFile", data.tempFile.getPath()));
      }
    }

    super.dispose();
  }

  @Override
  public void batchComplete() throws HopException {
    if (data.isBeamContext()) {
      // On Beam or Spark a batch is a bundle of rows, not a set of its own: the group goes on, and
      // the last one is written when the input ends
      return;
    }
    handleLastOfGroup();
    data.newBatch = true;
  }

  /**
   * Used for junits in GroupByAggregationNullsTest
   *
   * @param allNullsAreZero the allNullsAreZero to set
   */
  void setAllNullsAreZero(boolean allNullsAreZero) {
    this.allNullsAreZero = allNullsAreZero;
  }

  /**
   * Used for junits in GroupByAggregationNullsTest
   *
   * @param minNullIsValued the minNullIsValued to set
   */
  void setMinNullIsValued(boolean minNullIsValued) {
    this.minNullIsValued = minNullIsValued;
  }

  @Override
  public GroupByMeta getMeta() {
    return meta;
  }
}
