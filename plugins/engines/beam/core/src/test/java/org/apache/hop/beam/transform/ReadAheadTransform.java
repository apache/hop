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
package org.apache.hop.beam.transform;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Reads every input row before it writes them, as Text file input reads every file name before it
 * opens the first file. It can send the rows with an odd id to the error hop.
 */
public class ReadAheadTransform
    extends BaseTransform<ReadAheadTransformMeta, ReadAheadTransformData> {

  public ReadAheadTransform(
      TransformMeta transformMeta,
      ReadAheadTransformMeta meta,
      ReadAheadTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    List<Object[]> rows = new ArrayList<>();
    IRowMeta rowMeta = null;
    for (Object[] row = getRow(); row != null; row = getRow()) {
      rowMeta = getInputRowMeta();
      rows.add(row);
    }
    for (Object[] row : rows) {
      Long id = meta.isSendingOddIdsToErrors() ? rowMeta.getInteger(row, 0) : null;
      if (id != null && id % 2 != 0) {
        putError(rowMeta, row, 1, "odd id: " + id, "id", "ODD");
      } else {
        putRow(rowMeta, row);
      }
    }
    setOutputDone();
    return false;
  }
}
