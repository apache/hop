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

package org.apache.hop.pipeline.transforms.sortedmerge;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Do nothing. Pass all input data to the next transforms. */
public class SortedMerge extends BaseTransform<SortedMergeMeta, SortedMergeData> {
  private static final Class<?> PKG = SortedMergeMeta.class;

  public SortedMerge(
      TransformMeta transformMeta,
      SortedMergeMeta meta,
      SortedMergeData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  /**
   * We read from all streams in the partition merge mode For that we need at least one row on all
   * input rowsets... If we don't have a row, we wait for one.
   *
   * <p>TODO: keep the inputRowSets() list sorted and go from there. That should dramatically
   * improve speed as you only need half as many comparisons.
   *
   * @return the next row
   */
  private synchronized Object[] getRowSorted() throws HopException {
    if (first) {
      first = false;

      getRowSortedFirstCall();
    }

    // If our sorted buffer is empty, it means we're done...
    //
    if (data.sortedBuffer.isEmpty()) {
      return null;
    }

    // now that we have all rows sorted, all we need to do is find out what the smallest row is.
    // The smallest row is the first in our case...
    //
    RowSetRow smallestRow = data.sortedBuffer.getFirst();
    data.sortedBuffer.removeFirst();
    Object[] outputRowData = smallestRow.getRowData();

    // We read another row from the row set where the smallest row came from.
    // That we we exhaust all row sets.
    //
    Object[] extraRow = getRowFrom(smallestRow.getRowSet());

    // Add it to the sorted buffer in the right position...
    //
    if (extraRow != null) {
      verifyMergeOrder(smallestRow, extraRow);

      // Add this one to the sortedBuffer
      //
      RowSetRow add =
          new RowSetRow(smallestRow.getRowSet(), smallestRow.getRowSet().getRowMeta(), extraRow);
      int index = Collections.binarySearch(data.sortedBuffer, add, data.comparator);
      if (index < 0) {
        data.sortedBuffer.add(-index - 1, add);
      } else {
        data.sortedBuffer.add(index, add);
      }
    }

    // This concludes the regular program...
    //

    // optionally perform safe mode checking to prevent problems.
    //
    if (getPipeline().isSafeModeEnabled()) {
      // for checking we need to get data and meta
      //
      safeModeChecking(smallestRow.getRowMeta());
    }

    return outputRowData;
  }

  private void getRowSortedFirstCall() throws HopTransformException {
    // Read one row from all rowsets...
    //
    data.sortedBuffer = new ArrayList<>();
    data.rowMeta = null;

    // If one of the inputRowSets holds a null row (the input yields
    // 0 rows), then the null rowSet is removed from the InputRowSet buffer..
    // (BaseTransform.getRowFrom())
    // which throws this loop off by one (the next set never gets processed).
    // Instead of modifying BaseTransform, I figure reversing the loop here would
    // effect change in less areas. If the reverse loop causes a problem, please
    List<IRowSet> inputRowSets = getInputRowSets();
    for (int i = inputRowSets.size() - 1; i >= 0 && !isStopped(); i--) {

      IRowSet rowSet = inputRowSets.get(i);
      Object[] row = getRowFrom(rowSet);
      if (row != null) {
        // Add this row to the sortedBuffer...
        // Which is not yet sorted, we'll get to that later.
        //
        data.sortedBuffer.add(new RowSetRow(rowSet, rowSet.getRowMeta(), row));
        if (data.rowMeta == null) {
          data.rowMeta = rowSet.getRowMeta().clone();
        }

        // What fields do we compare on and in what order?

        // Better cache the location of the partitioning column
        // First time operation only
        //
        if (data.fieldIndices == null) {
          // Get the indexes of the specified sort fields...
          data.fieldIndices = new int[meta.getMergeFields().size()];
          for (int f = 0; f < data.fieldIndices.length; f++) {
            SortedMergeMeta.MergeField mergeField = meta.getMergeFields().get(f);
            data.fieldIndices[f] = data.rowMeta.indexOfValue(mergeField.getFieldName());
            if (data.fieldIndices[f] < 0) {
              throw new HopTransformException(
                  "Unable to find fieldname ["
                      + mergeField.getFieldName()
                      + "] in row : "
                      + data.rowMeta);
            }

            data.rowMeta
                .getValueMeta(data.fieldIndices[f])
                .setSortedDescending(!mergeField.isAscending());
          }
        }
      }

      // Compare with the metadata that carries the merge settings: the metadata of the rows only
      // says how they are sorted when the transform before this one says so
      data.comparator =
          (o1, o2) -> {
            try {
              return data.rowMeta.compare(o1.getRowData(), o2.getRowData(), data.fieldIndices);
            } catch (HopValueException e) {
              throw new HopRuntimeException(
                  BaseMessages.getString(PKG, "SortedMerge.Exception.ErrorComparingRows"), e);
            }
          };

      // Now sort the sortedBuffer for the first time.
      //
      data.sortedBuffer.sort(data.comparator);
    }
  }

  /**
   * Every input must give its rows in the merge order. A row that sorts before the previous row of
   * the same input would be merged in the wrong place, without an error, so the merge stops there.
   *
   * @param previous the previous row of the input, the row just merged
   * @param row the next row of that input
   */
  private void verifyMergeOrder(RowSetRow previous, Object[] row) throws HopTransformException {
    int order;
    try {
      order = data.rowMeta.compare(row, previous.getRowData(), data.fieldIndices);
    } catch (HopValueException e) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "SortedMerge.Exception.ErrorComparingRows"), e);
    }
    if (order >= 0) {
      return;
    }

    IRowSet rowSet = previous.getRowSet();
    StringBuilder mergeOrder = new StringBuilder();
    StringBuilder hint = new StringBuilder();
    for (int f = 0; f < data.fieldIndices.length; f++) {
      SortedMergeMeta.MergeField mergeField = meta.getMergeFields().get(f);
      if (f > 0) {
        mergeOrder.append(", ");
      }
      mergeOrder
          .append(mergeField.getFieldName())
          .append(' ')
          .append(
              BaseMessages.getString(
                  PKG,
                  mergeField.isAscending()
                      ? "SortedMerge.Exception.Ascending"
                      : "SortedMerge.Exception.Descending"));

      // The transform before this one can say the rows are sorted the other way
      IValueMeta declared =
          rowSet.getRowMeta() == null
              ? null
              : rowSet.getRowMeta().searchValueMeta(mergeField.getFieldName());
      if (mergeField.isAscending() && declared != null && declared.isSortedDescending()) {
        hint.append(Const.CR)
            .append(
                BaseMessages.getString(
                    PKG,
                    "SortedMerge.Exception.InputSortedDescending",
                    rowSet.getOriginTransformName(),
                    mergeField.getFieldName()));
      }
    }
    throw new HopTransformException(
        BaseMessages.getString(
                PKG,
                "SortedMerge.Exception.InputNotInMergeOrder",
                rowSet.getOriginTransformName(),
                mergeValues(row),
                mergeValues(previous.getRowData()),
                mergeOrder.toString())
            + hint);
  }

  /** The values of the merge fields of a row, for a message. */
  private String mergeValues(Object[] row) {
    StringBuilder values = new StringBuilder();
    for (int index : data.fieldIndices) {
      IValueMeta valueMeta = data.rowMeta.getValueMeta(index);
      if (!values.isEmpty()) {
        values.append(", ");
      }
      values.append(valueMeta.getName()).append('=');
      try {
        values.append(valueMeta.getString(row[index]));
      } catch (HopValueException e) {
        values.append(row[index]);
      }
    }
    return values.toString();
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.sorted_merge.key.count",
                (long) (meta.getMergeFields() == null ? 0 : meta.getMergeFields().size())));
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {
    // get row, sorted
    Object[] row = getRowSorted();
    // no more input to be expected...
    if (row == null) {
      setOutputDone();
      return false;
    }

    // copy row to possible alternate rowset(s).
    putRow(data.rowMeta, row);
    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "SortedMerge.Log.LineNumber") + getLinesRead());
    }

    return true;
  }
}
