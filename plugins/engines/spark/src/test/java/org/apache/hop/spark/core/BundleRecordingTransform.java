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

package org.apache.hop.spark.core;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class BundleRecordingTransform
    extends BaseTransform<BundleRecordingTransformMeta, BundleRecordingTransformData> {

  public BundleRecordingTransform(
      TransformMeta transformMeta,
      BundleRecordingTransformMeta meta,
      BundleRecordingTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    if (getInputRowSets().isEmpty()) {
      // A source: one row with what it saw
      IRowMeta rowMeta = new RowMeta();
      meta.getFields(rowMeta, getTransformName(), null, null, this, metadataProvider);
      putRow(rowMeta, new Object[] {isParallelCopy(), data.isBundled()});
      setOutputDone();
      return false;
    }
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }
    if (first) {
      first = false;
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
    }
    int inputSize = getInputRowMeta().size();
    Object[] out = RowDataUtil.resizeArray(row, data.outputRowMeta.size());
    out[inputSize] = isParallelCopy();
    out[inputSize + 1] = data.isBundled();
    putRow(data.outputRowMeta, out);
    return true;
  }
}
