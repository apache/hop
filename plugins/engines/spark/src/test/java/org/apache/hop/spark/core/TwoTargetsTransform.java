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
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Writes a row to each of its two targets for every row, or a row with an error for n = 0. */
public class TwoTargetsTransform
    extends BaseTransform<TwoTargetsTransformMeta, TwoTargetsTransformData> {

  public TwoTargetsTransform(
      TransformMeta transformMeta,
      TwoTargetsTransformMeta meta,
      TwoTargetsTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }
    if (first) {
      first = false;
      data.firstRowMeta = new RowMeta();
      data.firstRowMeta.addValueMeta(new ValueMetaBoolean("even"));
      // Another order than the target declares
      data.secondRowMeta = new RowMeta();
      data.secondRowMeta.addValueMeta(new ValueMetaInteger("n"));
      data.secondRowMeta.addValueMeta(new ValueMetaString("name"));
      data.secondRowMeta.addValueMeta(new ValueMetaString("not declared"));
    }
    Long n = getInputRowMeta().getInteger(row, 0);
    String name = getInputRowMeta().getString(row, 1);
    if (n == 0 && getTransformMeta().isDoingErrorHandling()) {
      putError(getInputRowMeta(), row, 1, "zero", "n", "ZERO");
      return true;
    }
    putRowTo(
        data.firstRowMeta,
        new Object[] {n % 2 == 0, "left over"},
        findOutputRowSet(meta.getFirstTarget()));
    putRowTo(
        data.secondRowMeta, new Object[] {n, name, "x"}, findOutputRowSet(meta.getSecondTarget()));
    return true;
  }
}
