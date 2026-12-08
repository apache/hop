/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.execution;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.EngineMetrics;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The rows the transforms of a pipeline run sent down their error hops. Only transforms with error
 * handling count: some transforms count rows as rejected without an error hop, such as Unique rows
 * (HashSet) for duplicates or a bulk loader for rows the database refused.
 */
public final class RejectedRows {

  /**
   * A transform copy that sent rows down its error hop.
   *
   * @param transform the name of the transform
   * @param copy the copy number
   * @param rows the rows it sent down its error hop
   */
  public record TransformCopy(String transform, int copy, long rows) {}

  private RejectedRows() {}

  /**
   * The transform copies of a pipeline run that sent rows down their error hops, in the order of
   * the run's components. The local engine counts them on the transform copies; other engines, such
   * as remote, Beam and Spark runs, report them in their engine metrics.
   */
  public static List<TransformCopy> of(IPipelineEngine<PipelineMeta> pipeline) {
    List<TransformCopy> rejected = new ArrayList<>();
    if (pipeline == null || pipeline.getComponents() == null) {
      return rejected;
    }
    PipelineMeta pipelineMeta = pipeline.getPipelineMeta();
    EngineMetrics engineMetrics = pipeline.getEngineMetrics();
    for (IEngineComponent component : pipeline.getComponents()) {
      TransformMeta transformMeta =
          pipelineMeta == null ? null : pipelineMeta.findTransform(component.getName());
      if (transformMeta == null || !transformMeta.isDoingErrorHandling()) {
        continue;
      }
      long rows = component.getLinesRejected();
      if (rows <= 0 && engineMetrics != null) {
        Long metric = engineMetrics.getComponentMetric(component, Pipeline.METRIC_REJECTED);
        rows = metric == null ? 0 : metric;
      }
      if (rows > 0) {
        rejected.add(new TransformCopy(component.getName(), component.getCopyNr(), rows));
      }
    }
    return rejected;
  }

  /** The rows all transform copies of a pipeline run sent down their error hops. */
  public static long total(IPipelineEngine<PipelineMeta> pipeline) {
    return of(pipeline).stream().mapToLong(TransformCopy::rows).sum();
  }
}
