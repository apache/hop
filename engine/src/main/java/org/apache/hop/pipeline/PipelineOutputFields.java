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

package org.apache.hop.pipeline;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The fields each transform of a pipeline sends to the next one, worked out the way Hop GUI does
 * for <i>Show output fields</i>, without running the pipeline.
 *
 * <p>This is the row layout the transforms declare at design time. A transform that needs a
 * database to describe its output, such as Table input, connects to it to do so; where that fails,
 * the transform gets an error instead of fields and the others are still listed.
 */
public final class PipelineOutputFields {

  /**
   * The output of one transform.
   *
   * @param transformName the transform
   * @param fields the fields it sends on, null when they could not be worked out
   * @param error why they could not be worked out, null when they could
   */
  public record TransformOutput(String transformName, IRowMeta fields, String error) {}

  private PipelineOutputFields() {}

  /**
   * The output fields of every transform, in the order of the pipeline.
   *
   * @param pipelineMeta the pipeline
   * @param variables to resolve settings that use variables
   * @return one entry per transform
   */
  public static List<TransformOutput> of(PipelineMeta pipelineMeta, IVariables variables) {
    List<TransformOutput> outputs = new ArrayList<>();
    if (pipelineMeta == null) {
      return outputs;
    }
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      outputs.add(of(pipelineMeta, variables, transformMeta));
    }
    return outputs;
  }

  /**
   * The output fields of one transform.
   *
   * @param pipelineMeta the pipeline the transform is in
   * @param variables to resolve settings that use variables
   * @param transformMeta the transform
   * @return its output, or the reason it could not be worked out
   */
  public static TransformOutput of(
      PipelineMeta pipelineMeta, IVariables variables, TransformMeta transformMeta) {
    try {
      return new TransformOutput(
          transformMeta.getName(), pipelineMeta.getTransformFields(variables, transformMeta), null);
    } catch (Exception e) {
      // A broken or unreachable transform must not hide the fields of all the others.
      return new TransformOutput(transformMeta.getName(), null, rootMessage(e));
    }
  }

  private static String rootMessage(Throwable e) {
    Throwable root = e;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    String message = root.getMessage();
    if (message == null || message.isBlank()) {
      message = root.getClass().getSimpleName();
    }
    return message.replaceAll("\\s+", " ").trim();
  }
}
