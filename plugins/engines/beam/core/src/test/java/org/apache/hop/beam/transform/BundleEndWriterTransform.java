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

import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Holds every row and writes the rows it holds in finishBundle(), as JSON output does. */
public class BundleEndWriterTransform
    extends BaseTransform<BundleEndWriterTransformMeta, BundleEndWriterTransformData> {

  public BundleEndWriterTransform(
      TransformMeta transformMeta,
      BundleEndWriterTransformMeta meta,
      BundleEndWriterTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      writeHeldRows();
      setOutputDone();
      return false;
    }
    data.rowMeta = getInputRowMeta();
    data.held.add(row);
    return true;
  }

  @Override
  public void finishBundle() throws HopException {
    writeHeldRows();
  }

  private void writeHeldRows() throws HopException {
    for (Object[] row : data.held) {
      putRow(data.rowMeta, row);
    }
    data.held.clear();
  }
}
