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

package org.apache.hop.beam.core.fn;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.shared.AggregationType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;

/**
 * The aggregations of Memory group by as a combiner: a runner adds up the rows of a group where
 * they are, before the shuffle, and only sends the partial results. A GroupByKey sent every row.
 *
 * <p>The accumulator is a {@link HopRow} of 2n values for n aggregations: the n results so far,
 * then n counts (Long). A count is the number of values the aggregation took in: the non-null
 * values for an average, first and last, every value for first and last including nulls. Merging
 * uses it to know which side has a value. The results per row and the division of the average are
 * the same as the aggregation of the rows of a group one after the other, and as Memory group by on
 * the local engine: sums, averages, minimum and maximum skip nulls, a field that is not numeric is
 * summed as a Number, Count all counts the values that are not null and gives 0 for none.
 */
public class GroupByCombineFn extends Combine.CombineFn<HopRow, HopRow, HopRow> {

  private final String subjectRowMetaJson;
  private final String[] aggregations;

  /** Null until the first row: a runner sends the instance to its workers without it. */
  private transient volatile Setup setup;

  /**
   * What the aggregations need on a worker. A runner can use one instance on several threads, so it
   * is complete before another thread sees it.
   */
  private static final class Setup {
    private final IRowMeta subjectRowMeta;
    private final AggregationType[] aggregationTypes;

    /** The data types of the sums, by subject: a Number for a field that is not numeric. */
    private final IValueMeta[] resultValueMetas;

    private final IValueMeta countValueMeta = new ValueMetaInteger("count");

    private Setup(String subjectRowMetaJson, String[] aggregations) throws HopException {
      subjectRowMeta = JsonRowMeta.fromJson(subjectRowMetaJson);
      resultValueMetas = new IValueMeta[subjectRowMeta.size()];
      for (int i = 0; i < resultValueMetas.length; i++) {
        IValueMeta subject = subjectRowMeta.getValueMeta(i);
        resultValueMetas[i] = subject.isNumeric() ? subject.clone() : new ValueMetaNumber("sum");
        resultValueMetas[i].setStorageType(IValueMeta.STORAGE_TYPE_NORMAL);
      }
      aggregationTypes = new AggregationType[aggregations.length];
      for (int i = 0; i < aggregationTypes.length; i++) {
        aggregationTypes[i] = AggregationType.getTypeFromName(aggregations[i]);
      }
    }
  }

  public GroupByCombineFn(String subjectRowMetaJson, String[] aggregations) {
    this.subjectRowMetaJson = subjectRowMetaJson;
    this.aggregations = aggregations;
  }

  /** Threads that start together can each make one: they are the same, and the last one stays. */
  private Setup setup() {
    Setup current = setup;
    if (current == null) {
      try {
        BeamHop.init();
        current = new Setup(subjectRowMetaJson, aggregations);
      } catch (Exception e) {
        throw new HopRuntimeException("Unable to set up the aggregations of a group by", e);
      }
      setup = current;
    }
    return current;
  }

  @Override
  public HopRow createAccumulator() {
    int n = aggregations.length;
    Object[] accumulator = new Object[2 * n];
    for (int i = 0; i < n; i++) {
      accumulator[n + i] = 0L;
    }
    return new HopRow(accumulator);
  }

  @Override
  public HopRow addInput(HopRow accumulator, HopRow subjectHopRow) {
    Setup worker = setup();
    try {
      Object[] acc = accumulator.getRow();
      Object[] subjectRow = subjectHopRow.getRow();
      int n = worker.aggregationTypes.length;
      for (int i = 0; i < n; i++) {
        IValueMeta subjectValueMeta = worker.subjectRowMeta.getValueMeta(i);
        Object subject = subjectRow[i];
        Object result = acc[i];
        long count = (Long) acc[n + i];

        switch (worker.aggregationTypes[i]) {
          case AVERAGE:
            if (!subjectValueMeta.isNull(subject)) {
              count++;
            }
            result =
                ValueDataUtil.sum(worker.resultValueMetas[i], result, subjectValueMeta, subject);
            break;
          case SUM:
            // Nulls are skipped, as Memory group by does on the local engine
            result =
                ValueDataUtil.sum(worker.resultValueMetas[i], result, subjectValueMeta, subject);
            break;
          case COUNT_ALL:
            // Counts the values that are not null: an empty string is null in Hop
            if (!subjectValueMeta.isNull(subject)) {
              result = result == null ? 1L : (Long) result + 1L;
            }
            break;
          case MIN:
            // Nulls are skipped, as Memory group by does on the local engine
            if (!subjectValueMeta.isNull(subject)
                && (subjectValueMeta.isNull(result)
                    || subjectValueMeta.compare(subject, result) < 0)) {
              result = subject;
            }
            break;
          case MAX:
            if (!subjectValueMeta.isNull(subject)
                && (subjectValueMeta.isNull(result)
                    || subjectValueMeta.compare(subject, result) > 0)) {
              result = subject;
            }
            break;
          case FIRST_INCL_NULL:
            if (count == 0) {
              result = subject;
            }
            count++;
            break;
          case LAST_INCL_NULL:
            result = subject;
            count++;
            break;
          case FIRST:
            if (!subjectValueMeta.isNull(subject)) {
              if (count == 0) {
                result = subject;
              }
              count++;
            }
            break;
          case LAST:
            if (!subjectValueMeta.isNull(subject)) {
              result = subject;
              count++;
            }
            break;
          default:
            throw new HopException(
                "Aggregation type " + worker.aggregationTypes[i].name() + " isn't implemented yet");
        }
        acc[i] = result;
        acc[n + i] = count;
      }
      return accumulator;
    } catch (HopException e) {
      throw new HopRuntimeException("Error aggregating a row in a group by", e);
    }
  }

  @Override
  public HopRow mergeAccumulators(Iterable<HopRow> accumulators) {
    HopRow merged = null;
    for (HopRow accumulator : accumulators) {
      merged = merged == null ? copy(accumulator) : merge(merged, accumulator);
    }
    return merged == null ? createAccumulator() : merged;
  }

  /** Merges b into a: a is the earlier part of the group, b the later. */
  private HopRow merge(HopRow aRow, HopRow bRow) {
    Setup worker = setup();
    try {
      Object[] a = aRow.getRow();
      Object[] b = bRow.getRow();
      int n = worker.aggregationTypes.length;
      for (int i = 0; i < n; i++) {
        IValueMeta subjectValueMeta = worker.subjectRowMeta.getValueMeta(i);
        Object aResult = a[i];
        Object bResult = b[i];
        long aCount = (Long) a[n + i];
        long bCount = (Long) b[n + i];
        Object result = aResult;
        switch (worker.aggregationTypes[i]) {
          case AVERAGE, SUM:
            // Both partial sums are of the result type already; a side without a value adds
            // nothing
            result =
                ValueDataUtil.sum(
                    worker.resultValueMetas[i], aResult, worker.resultValueMetas[i], bResult);
            break;
          case COUNT_ALL:
            if (aResult == null) {
              result = bResult;
            } else if (bResult != null) {
              result = (Long) aResult + (Long) bResult;
            }
            break;
          case MIN:
            // A side without a value doesn't replace one
            if (subjectValueMeta.isNull(aResult)
                || (!subjectValueMeta.isNull(bResult)
                    && subjectValueMeta.compare(bResult, aResult) < 0)) {
              result = bResult;
            }
            break;
          case MAX:
            if (subjectValueMeta.isNull(aResult)
                || (!subjectValueMeta.isNull(bResult)
                    && subjectValueMeta.compare(bResult, aResult) > 0)) {
              result = bResult;
            }
            break;
          case FIRST_INCL_NULL, FIRST:
            if (aCount == 0) {
              result = bResult;
            }
            break;
          case LAST_INCL_NULL, LAST:
            if (bCount > 0) {
              result = bResult;
            }
            break;
          default:
            throw new HopException(
                "Aggregation type " + worker.aggregationTypes[i].name() + " isn't implemented yet");
        }
        a[i] = result;
        a[n + i] = aCount + bCount;
      }
      return aRow;
    } catch (HopException e) {
      throw new HopRuntimeException("Error merging the partial results of a group by", e);
    }
  }

  @Override
  public HopRow extractOutput(HopRow accumulator) {
    Setup worker = setup();
    try {
      Object[] acc = accumulator.getRow();
      int n = worker.aggregationTypes.length;
      Object[] results = new Object[n];
      for (int i = 0; i < n; i++) {
        results[i] = acc[i];
        if (worker.aggregationTypes[i] == AggregationType.COUNT_ALL && results[i] == null) {
          // A group without values counts 0, not null
          results[i] = 0L;
        }
        if (worker.aggregationTypes[i] == AggregationType.AVERAGE) {
          // Only nulls: no average, as on the local engine
          long count = (Long) acc[n + i];
          results[i] =
              ValueDataUtil.divide(
                  worker.resultValueMetas[i], results[i], worker.countValueMeta, count);
        }
      }
      return new HopRow(results);
    } catch (HopException e) {
      throw new HopRuntimeException("Error calculating the results of a group by", e);
    }
  }

  private static HopRow copy(HopRow accumulator) {
    return new HopRow(accumulator.getRow().clone());
  }

  @Override
  public Coder<HopRow> getAccumulatorCoder(CoderRegistry registry, Coder<HopRow> inputCoder) {
    return new HopRowCoder();
  }

  @Override
  public Coder<HopRow> getDefaultOutputCoder(CoderRegistry registry, Coder<HopRow> inputCoder) {
    return new HopRowCoder();
  }
}
