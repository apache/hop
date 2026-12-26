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

package org.apache.hop.spark.core;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class WrittenLayoutTransform
    extends BaseTransform<WrittenLayoutTransformMeta, WrittenLayoutTransformData> {

  public WrittenLayoutTransform(
      TransformMeta transformMeta,
      WrittenLayoutTransformMeta meta,
      WrittenLayoutTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    if (WrittenLayoutTransformMeta.MODE_SOURCE.equals(meta.getMode())) {
      IRowMeta written = new RowMeta();
      written.addValueMeta(new ValueMetaString(WrittenLayoutTransformMeta.TAG));
      written.addValueMeta(new ValueMetaInteger(WrittenLayoutTransformMeta.N));
      for (long n = 0; n < WrittenLayoutTransformMeta.SOURCE_ROWS; n++) {
        putRow(written, new Object[] {"T", n});
      }
      setOutputDone();
      return false;
    }
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }
    if (WrittenLayoutTransformMeta.MODE_NO_TAG.equals(meta.getMode())) {
      putRow(getInputRowMeta(), row);
      return true;
    }
    IRowMeta written = getInputRowMeta().clone();
    written.addValueMeta(0, new ValueMetaString(WrittenLayoutTransformMeta.TAG));
    Object[] writtenRow = RowDataUtil.allocateRowData(written.size());
    writtenRow[0] = "T";
    System.arraycopy(row, 0, writtenRow, 1, getInputRowMeta().size());
    putRow(written, writtenRow);
    return true;
  }
}
