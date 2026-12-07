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

package org.apache.hop.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.pipeline.engine.EngineComponent.ComponentExecutionStatus;
import org.apache.hop.pipeline.engine.EngineMetrics;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.performance.PerformanceSnapShot;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.ITransformData;
import org.apache.hop.pipeline.transform.TransformMetaDataCombi;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The performance snapshots are kept per "<transform name>.<copy nr>" key. The engine metrics must
 * hand them out per transform copy, also when asked for one transform or one copy.
 */
class PipelineEngineMetricsSnapshotsTest {

  private LocalPipelineEngine pipeline;
  private ITransform inputCopy0;
  private ITransform inputCopy1;
  private ITransform dottedName;
  private List<PerformanceSnapShot> inputCopy0Snapshots;
  private List<PerformanceSnapShot> inputCopy1Snapshots;
  private List<PerformanceSnapShot> dottedNameSnapshots;

  @BeforeEach
  void setUp() {
    pipeline = new LocalPipelineEngine(new PipelineMeta());
    pipeline.setLogChannel(mock(ILogChannel.class));

    TransformMetaDataCombi input0 = combi("input", 0);
    TransformMetaDataCombi input1 = combi("input", 1);
    TransformMetaDataCombi dotted = combi("read.csv", 0);
    inputCopy0 = input0.transform;
    inputCopy1 = input1.transform;
    dottedName = dotted.transform;
    pipeline.setTransforms(
        Collections.synchronizedList(new ArrayList<>(List.of(input0, input1, dotted))));

    inputCopy0Snapshots = snapshots("input", 0);
    inputCopy1Snapshots = snapshots("input", 1);
    dottedNameSnapshots = snapshots("read.csv", 0);
    Map<String, List<PerformanceSnapShot>> byTransform = new ConcurrentHashMap<>();
    byTransform.put("input.0", inputCopy0Snapshots);
    byTransform.put("input.1", inputCopy1Snapshots);
    byTransform.put("read.csv.0", dottedNameSnapshots);
    pipeline.setTransformPerformanceSnapShots(byTransform);
  }

  @Test
  void allTransformsGetTheirOwnSnapshots() {
    Map<IEngineComponent, List<PerformanceSnapShot>> snapshots =
        pipeline.getEngineMetrics().getComponentPerformanceSnapshots();

    assertEquals(3, snapshots.size());
    assertSame(inputCopy0Snapshots, snapshots.get(inputCopy0));
    assertSame(inputCopy1Snapshots, snapshots.get(inputCopy1));
    assertSame(dottedNameSnapshots, snapshots.get(dottedName));
  }

  @Test
  void filterOnTransformNameKeepsAllItsCopies() {
    Map<IEngineComponent, List<PerformanceSnapShot>> snapshots =
        pipeline.getEngineMetrics("INPUT", -1).getComponentPerformanceSnapshots();

    assertEquals(
        Map.of(inputCopy0, inputCopy0Snapshots, inputCopy1, inputCopy1Snapshots), snapshots);
  }

  @Test
  void filterOnTransformNameAndCopy() {
    EngineMetrics metrics = pipeline.getEngineMetrics("input", 1);

    assertEquals(
        Map.of(inputCopy1, inputCopy1Snapshots), metrics.getComponentPerformanceSnapshots());
  }

  @Test
  void filterOnTransformNameContainingADot() {
    EngineMetrics metrics = pipeline.getEngineMetrics("read.csv", 0);

    assertEquals(
        Map.of(dottedName, dottedNameSnapshots), metrics.getComponentPerformanceSnapshots());
  }

  private static TransformMetaDataCombi combi(String name, int copy) {
    TransformMetaDataCombi combi = new TransformMetaDataCombi();
    combi.transformName = name;
    combi.copy = copy;
    combi.transform = mock(ITransform.class);
    combi.data = mock(ITransformData.class);
    when(combi.transform.getTransformName()).thenReturn(name);
    when(combi.transform.getName()).thenReturn(name);
    when(combi.transform.getCopy()).thenReturn(copy);
    when(combi.transform.getCopyNr()).thenReturn(copy);
    when(combi.transform.getStatus()).thenReturn(ComponentExecutionStatus.STATUS_RUNNING);
    return combi;
  }

  private static List<PerformanceSnapShot> snapshots(String name, int copy) {
    List<PerformanceSnapShot> list = new ArrayList<>();
    list.add(new PerformanceSnapShot(1, new Date(), "pipeline", name, copy, 1, 2, 3, 4, 5, 6, 0));
    return list;
  }
}
