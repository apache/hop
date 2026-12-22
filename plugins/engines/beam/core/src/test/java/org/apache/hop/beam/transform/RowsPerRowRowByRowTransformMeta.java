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

import org.apache.hop.core.annotations.Transform;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformMeta;

/** The rows per row test transform under a plugin id that Beam runs row by row. */
@Transform(
    id = RowsPerRowRowByRowTransformMeta.ID,
    name = "Rows per row, row by row test transform",
    description = "Writes every input row a number of times, one per call, run row by row",
    categoryDescription = "Testing")
public class RowsPerRowRowByRowTransformMeta extends ThreeRowsPerRowTransformMeta {
  public static final String ID = "BeamRowsPerRowRowByRowTestTransform";

  @Override
  public ITransform createTransform(
      TransformMeta transformMeta,
      ITransformData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    return new ThreeRowsPerRowTransform(
        transformMeta, this, (ThreeRowsPerRowTransformData) data, copyNr, pipelineMeta, pipeline);
  }
}
