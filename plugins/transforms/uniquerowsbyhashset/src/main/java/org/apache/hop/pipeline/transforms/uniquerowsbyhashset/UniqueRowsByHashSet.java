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

package org.apache.hop.pipeline.transforms.uniquerowsbyhashset;

import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class UniqueRowsByHashSet
    extends BaseTransform<UniqueRowsByHashSetMeta, UniqueRowsByHashSetData> {
  private static final Class<?> PKG = UniqueRowsByHashSetMeta.class;

  public UniqueRowsByHashSet(
      TransformMeta transformMeta,
      UniqueRowsByHashSetMeta meta,
      UniqueRowsByHashSetData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private boolean isUniqueRow(Object[] row) {
    return data.seen.add(new RowKey(row, data));
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // get row!
    if (r == null) { // no more input to be expected...

      data.clearHashSet();
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      data.inputRowMeta = getInputRowMeta().clone();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      data.storeValues = meta.isStoreValues();

      // ICache lookup of fields
      data.fieldnrs = new int[meta.getCompareFields().size()];

      for (int i = 0; i < meta.getCompareFields().size(); i++) {
        UniqueRowsByHashSetMeta.CompareField compareField = meta.getCompareFields().get(i);
        data.fieldnrs[i] = getInputRowMeta().indexOfValue(compareField.getName());
        if (data.fieldnrs[i] < 0) {
          logError(
              BaseMessages.getString(
                  PKG,
                  "UniqueRowsByHashSet.Log.CouldNotFindFieldInRow",
                  meta.getCompareFields().get(i)));
          setErrors(1);
          stopAll();
          return false;
        }
        if (data.sendDuplicateRows) {
          data.compareFields =
              data.compareFields == null
                  ? meta.getCompareFields().get(i).getName()
                  : data.compareFields + "," + meta.getCompareFields().get(i);
        }
      }
      if (data.sendDuplicateRows && !Utils.isEmpty(meta.getErrorDescription())) {
        data.realErrorDescription = resolve(meta.getErrorDescription());
      }
    }

    if (isUniqueRow(r)) {
      putRow(data.outputRowMeta, r);
    } else {
      incrementLinesRejected();
      if (data.sendDuplicateRows) {
        // Simply add this row to the error row
        putError(
            getInputRowMeta(),
            r,
            1,
            data.realErrorDescription,
            Utils.isEmpty(data.compareFields) ? null : data.compareFields,
            "UNRH001");
      }
    }

    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "UniqueRowsByHashSet.Log.LineNumber") + getLinesRead());
    }

    return true;
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.unique_hash.store_values",
                meta.isStoreValues(),
                "hop.unique_hash.reject_duplicates",
                meta.isRejectDuplicateRow(),
                "hop.unique_hash.configured_compare_field_count",
                (long) (meta.getCompareFields() == null ? 0 : meta.getCompareFields().size())));

    if (super.init()) {
      // Add init code here.
      data.sendDuplicateRows =
          getTransformMeta().getTransformErrorMeta() != null && meta.supportsErrorHandling();
      return true;
    }
    return false;
  }
}
