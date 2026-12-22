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

/**
 * Writes every input row three times, one row per call, as Get XML data writes one row per node: it
 * reads the next input row only when it wrote the three rows of the last one.
 */
public class ThreeRowsPerRowTransform
    extends BaseTransform<ThreeRowsPerRowTransformMeta, ThreeRowsPerRowTransformData> {

  public ThreeRowsPerRowTransform(
      TransformMeta transformMeta,
      ThreeRowsPerRowTransformMeta meta,
      ThreeRowsPerRowTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    if (data.rowsLeft == 0) {
      Object[] row = getRow();
      if (row == null) {
        setOutputDone();
        return false;
      }
      data.rowMeta = getInputRowMeta();
      data.row = row;
      data.rowsLeft = meta.getRowsPerRow();
    }
    putRow(data.rowMeta, data.row.clone());
    data.rowsLeft--;
    return true;
  }

  @Override
  public void finishBundle() throws HopException {
    if (meta.isFailingAtBundleEnd()) {
      logError("Failing at the end of the bundle");
      setErrors(1);
    }
  }
}
