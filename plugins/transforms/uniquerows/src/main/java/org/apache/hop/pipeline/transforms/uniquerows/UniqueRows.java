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

package org.apache.hop.pipeline.transforms.uniquerows;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Removes the same consequetive rows from the input stream(s). */
public class UniqueRows extends BaseTransform<UniqueRowsMeta, UniqueRowsData> {
  private static final Class<?> PKG = UniqueRowsMeta.class;

  public UniqueRows(
      TransformMeta transformMeta,
      UniqueRowsMeta meta,
      UniqueRowsData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // get row!
    if (r == null) { // no more input to be expected...

      // Don't forget the last set of rows...
      if (data.previous != null) {
        Object[] outputRow = addCounter(data.outputRowMeta, data.previous, data.counter);
        putRow(data.outputRowMeta, outputRow);
      }
      setOutputDone();
      return false;
    }

    if (first) {
      // Don't set first to false here like we normally do, because it is being checked outside the
      // block to determine whether to send the row as a duplicate.
      data.inputRowMeta = getInputRowMeta().clone();
      data.compareRowMeta = getInputRowMeta().clone();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      data.previous = data.inputRowMeta.cloneRow(r); // copy the row

      // ICache lookup of fields

      List<UniqueField> fields = meta.getCompareFields();
      data.fieldnrs = new int[fields.size()];

      for (int i = 0; i < fields.size(); i++) {
        UniqueField field = fields.get(i);

        data.fieldnrs[i] = getInputRowMeta().indexOfValue(field.getName());
        if (data.fieldnrs[i] < 0) {
          logError(
              BaseMessages.getString(
                  PKG, "UniqueRows.Log.CouldNotFindFieldInRow", field.getName()));
          setErrors(1);
          stopAll();
          return false;
        }
        // Change the case insensitive flag...
        //
        data.compareRowMeta
            .getValueMeta(data.fieldnrs[i])
            .setCaseInsensitive(field.isCaseInsensitive());

        if (data.sendDuplicateRows) {
          data.compareFields =
              data.compareFields == null
                  ? field.getName()
                  : data.compareFields + "," + field.getName();
        }
      }
      if (data.sendDuplicateRows && !Utils.isEmpty(meta.getErrorDescription())) {
        data.realErrorDescription = resolve(meta.getErrorDescription());
      }
    }

    // Emptied in a previous batch in single threading mode.
    //
    if (data.previous == null) {
      data.previous = data.inputRowMeta.cloneRow(r);
    }

    boolean isEqual = false;

    if (Utils.isEmpty(meta.getCompareFields())) {
      // Compare the complete row...
      isEqual = data.outputRowMeta.compare(r, data.previous) == 0;
    } else {
      isEqual = data.outputRowMeta.compare(r, data.previous, data.fieldnrs) == 0;
    }
    if (!isEqual) {
      Object[] outputRow = addCounter(data.outputRowMeta, data.previous, data.counter);
      putRow(data.outputRowMeta, outputRow); // copy row to possible alternate
      // rowset(s).
      data.previous = data.inputRowMeta.cloneRow(r);
      data.counter = 1;
    } else {
      handleDuplicateErrorRow(r);
      data.counter++;
    }

    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "UniqueRows.Log.LineNumber") + getLinesRead());
    }
    first = false;
    return true;
  }

  /**
   * Handles sending a duplicate row to the error stream.
   *
   * @param r input row
   * @throws HopTransformException If routing the row to the error stream fails.
   */
  private void handleDuplicateErrorRow(Object[] r) throws HopTransformException {
    if (data.sendDuplicateRows && !first) {
      Object[] errRow =
          meta.isCountRows()
              ? RowDataUtil.addValueData(r, data.outputRowMeta.size() - 1, data.counter)
              : r;

      putError(
          data.outputRowMeta,
          errRow,
          1,
          data.realErrorDescription,
          Utils.isEmpty(data.compareFields) ? null : data.compareFields,
          "UNR001");
    }
  }

  private Object[] addCounter(IRowMeta outputRowMeta, Object[] r, long count) {
    if (meta.isCountRows()) {
      return RowDataUtil.addValueData(r, outputRowMeta.size() - 1, count);
    } else {
      return r; // nothing to do
    }
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.unique.count_rows",
                meta.isCountRows(),
                "hop.unique.reject_duplicates",
                meta.isRejectDuplicateRow(),
                "hop.unique.configured_compare_field_count",
                (long) (meta.getCompareFields() == null ? 0 : meta.getCompareFields().size())));

    if (super.init()) {
      // Add init code here.
      data.sendDuplicateRows =
          getTransformMeta().getTransformErrorMeta() != null && meta.supportsErrorHandling();
      return true;
    }
    return false;
  }

  @Override
  public void batchComplete() throws HopException {
    if (data.isBeamContext()) {
      // On Beam or Spark a batch is a bundle of rows, not a set of its own: the transform compares
      // on, and writes the last row when its input ends
      return;
    }
    // If there's a previous row, output it at the end of the batch...
    //
    if (data.previous != null) {
      Object[] outputRow = addCounter(data.outputRowMeta, data.previous, data.counter);
      putRow(data.outputRowMeta, outputRow);
      data.previous = null;
    }
  }
}
