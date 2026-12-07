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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.EngineMetrics;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The rows the transforms of a pipeline run sent down their error hops. */
class RejectedRowsTest {

  private PipelineMeta pipelineMeta;
  private EngineMetrics engineMetrics;

  @BeforeEach
  void setUp() {
    pipelineMeta = mock(PipelineMeta.class);
    engineMetrics = new EngineMetrics();
  }

  private IEngineComponent component(String name, int copy, long rejected, boolean errorHandling) {
    IEngineComponent component = mock(IEngineComponent.class);
    when(component.getName()).thenReturn(name);
    when(component.getCopyNr()).thenReturn(copy);
    when(component.getLinesRejected()).thenReturn(rejected);
    TransformMeta transformMeta = mock(TransformMeta.class);
    when(transformMeta.isDoingErrorHandling()).thenReturn(errorHandling);
    when(pipelineMeta.findTransform(name)).thenReturn(transformMeta);
    return component;
  }

  @SuppressWarnings("unchecked")
  private IPipelineEngine<PipelineMeta> pipeline(List<IEngineComponent> components) {
    IPipelineEngine<PipelineMeta> pipeline = mock(IPipelineEngine.class);
    when(pipeline.getComponents()).thenReturn(components);
    when(pipeline.getPipelineMeta()).thenReturn(pipelineMeta);
    when(pipeline.getEngineMetrics()).thenReturn(engineMetrics);
    return pipeline;
  }

  @Test
  void theTransformCopiesWithErrorHandlingThatRejectedRowsAreListedAndAddedUp() {
    List<IEngineComponent> components =
        List.of(
            component("Validate", 0, 3, true),
            component("Clean", 0, 0, true),
            component("Validate", 1, 2, true));
    IPipelineEngine<PipelineMeta> pipeline = pipeline(components);

    assertEquals(
        List.of(
            new RejectedRows.TransformCopy("Validate", 0, 3),
            new RejectedRows.TransformCopy("Validate", 1, 2)),
        RejectedRows.of(pipeline));
    assertEquals(5, RejectedRows.total(pipeline));
  }

  @Test
  void rowsATransformCountsAsRejectedWithoutAnErrorHopDoNotCount() {
    // Unique rows (HashSet) counts duplicates as rejected, also without error handling
    List<IEngineComponent> components = List.of(component("Unique rows", 0, 7, false));

    assertTrue(RejectedRows.of(pipeline(components)).isEmpty());
  }

  @Test
  void anEngineThatReportsRejectedRowsInItsMetricsIsCounted() {
    // Remote, Beam and Spark runs report the rows in their engine metrics, not on the component
    IEngineComponent remote = component("Validate", 0, 0, true);
    engineMetrics.setComponentMetric(remote, Pipeline.METRIC_REJECTED, 4L);

    assertEquals(4, RejectedRows.total(pipeline(List.of(remote))));
  }
}
