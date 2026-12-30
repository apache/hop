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

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Passes every row on. Notes, over all its instances in the JVM, at every end of input: the
 * partition variables, the number of rows, the values of the field 'state' and the number of runs
 * of rows with the same state.
 */
public class PartitionRecorderTransform
    extends BaseTransform<PartitionRecorderTransformMeta, PartitionRecorderTransformData> {

  /** What one instance saw by the end of its input. */
  record Seen(String partitionNr, String partitionId, int rows, Set<String> states, int runs) {}

  static final List<Seen> SEEN = new CopyOnWriteArrayList<>();

  public PartitionRecorderTransform(
      TransformMeta transformMeta,
      PartitionRecorderTransformMeta meta,
      PartitionRecorderTransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      SEEN.add(
          new Seen(
              getVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_NR),
              getVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID),
              data.rows,
              new HashSet<>(data.states),
              data.runs));
      setOutputDone();
      return false;
    }
    String state = getInputRowMeta().getString(row, "state", null);
    if (data.rows == 0 || !Objects.equals(state, data.previousState)) {
      data.runs++;
    }
    data.previousState = state;
    data.rows++;
    data.states.add(state);
    putRow(getInputRowMeta(), row);
    return true;
  }
}
