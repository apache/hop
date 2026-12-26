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

package org.apache.hop.pipeline.analysis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import org.apache.hop.core.Condition;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities.InputMode;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities.OutputBound;
import org.apache.hop.pipeline.analysis.BufferDeadlockRisk.SpillHop;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class PipelineBufferDeadlockAnalyzerTest {

  @Test
  void linearChainHasNoRisk() {
    PipelineMeta meta = new PipelineMeta();
    TransformMeta a = transform("A");
    TransformMeta b = transform("B");
    TransformMeta c = transform("C");
    meta.addTransform(a);
    meta.addTransform(b);
    meta.addTransform(c);
    meta.addPipelineHop(new PipelineHopMeta(a, b));
    meta.addPipelineHop(new PipelineHopMeta(b, c));

    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(meta).isEmpty());
  }

  @Test
  void splitRejoinReportsRiskAndSpillHops() {
    // Source ──┬──► Left  ──► Join
    //          └──► Right ──► Join
    PipelineMeta meta = new PipelineMeta();
    TransformMeta source = transform("Source");
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta join =
        transform("Join", new TestMeta(InputMode.COORDINATED, OutputBound.UNKNOWN));
    meta.addTransform(source);
    meta.addTransform(left);
    meta.addTransform(right);
    meta.addTransform(join);
    meta.addPipelineHop(new PipelineHopMeta(source, left));
    meta.addPipelineHop(new PipelineHopMeta(source, right));
    meta.addPipelineHop(new PipelineHopMeta(left, join));
    meta.addPipelineHop(new PipelineHopMeta(right, join));

    List<BufferDeadlockRisk> risks = PipelineBufferDeadlockAnalyzer.analyze(meta);
    assertEquals(1, risks.size());
    BufferDeadlockRisk risk = risks.getFirst();
    assertEquals("Join", risk.reconvergence().getName());
    assertEquals("Source", risk.commonAncestor().getName());
    assertEquals(2, risk.inboundPredecessors().size());
    assertEquals(2, risk.spillHops().size());
    assertTrue(PipelineBufferDeadlockAnalyzer.shouldSpill(risk.spillHops(), "Left", "Join"));
    assertTrue(PipelineBufferDeadlockAnalyzer.shouldSpill(risk.spillHops(), "Right", "Join"));
    assertFalse(PipelineBufferDeadlockAnalyzer.shouldSpill(risk.spillHops(), "Source", "Left"));
  }

  @Test
  void independentSourcesNoRisk() {
    // Src1 → Left  ──► Join
    // Src2 → Right ──► Join
    PipelineMeta meta = new PipelineMeta();
    TransformMeta src1 = transform("Src1");
    TransformMeta src2 = transform("Src2");
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta join =
        transform("Join", new TestMeta(InputMode.COORDINATED, OutputBound.UNKNOWN));
    meta.addTransform(src1);
    meta.addTransform(src2);
    meta.addTransform(left);
    meta.addTransform(right);
    meta.addTransform(join);
    meta.addPipelineHop(new PipelineHopMeta(src1, left));
    meta.addPipelineHop(new PipelineHopMeta(src2, right));
    meta.addPipelineHop(new PipelineHopMeta(left, join));
    meta.addPipelineHop(new PipelineHopMeta(right, join));

    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(meta).isEmpty());
  }

  @Test
  void collectSpillHopsUnionsRisks() {
    PipelineMeta meta = new PipelineMeta();
    TransformMeta source = transform("Source");
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta join =
        transform("Join", new TestMeta(InputMode.COORDINATED, OutputBound.UNKNOWN));
    meta.addTransform(source);
    meta.addTransform(left);
    meta.addTransform(right);
    meta.addTransform(join);
    meta.addPipelineHop(new PipelineHopMeta(source, left));
    meta.addPipelineHop(new PipelineHopMeta(source, right));
    meta.addPipelineHop(new PipelineHopMeta(left, join));
    meta.addPipelineHop(new PipelineHopMeta(right, join));

    Set<SpillHop> hops =
        PipelineBufferDeadlockAnalyzer.collectSpillHops(
            PipelineBufferDeadlockAnalyzer.analyze(meta));
    assertEquals(2, hops.size());
  }

  @Test
  void nullMetaReturnsEmpty() {
    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(null).isEmpty());
    assertTrue(PipelineBufferDeadlockAnalyzer.observationHops(null).isEmpty());
  }

  @Test
  void readAnyAndUnknownAreObservedWithoutStaticWarnings() {
    PipelineMeta meta = new PipelineMeta();
    TransformMeta source = transform("Source");
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta readAny = transform("Read any");
    TransformMeta unknown =
        transform("Unknown", new TestMeta(InputMode.UNKNOWN, OutputBound.UNKNOWN));
    addPath(meta, source, left, readAny);
    addPath(meta, source, right, readAny);
    addPath(meta, left, unknown);
    addPath(meta, right, unknown);
    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(meta).isEmpty());
    assertEquals(
        Set.of(
            new SpillHop("Left", "Read any"),
            new SpillHop("Right", "Read any"),
            new SpillHop("Left", "Unknown"),
            new SpillHop("Right", "Unknown")),
        PipelineBufferDeadlockAnalyzer.observationHops(meta));
  }

  @Test
  void boundedCartesianReconvergenceHasNoCandidatesAtAnyOfTheSevenInboundHops() {
    PipelineMeta meta = new PipelineMeta();
    TransformMeta source = transform("Source");
    TransformMeta join =
        transform("Cartesian", new TestMeta(InputMode.COORDINATED, OutputBound.CARTESIAN));
    TransformMeta aggregate = null;
    for (int i = 1; i <= 3; i++) {
      aggregate = transform("Aggregate " + i, new TestMeta(InputMode.READ_ANY, OutputBound.ONE));
      addPath(meta, source, aggregate, join);
    }
    TransformMeta split = transform("Split");
    addPath(
        meta,
        join,
        transform("Null treatment"),
        transform("Get variable"),
        transform("Set variable"),
        split);
    TransformMeta left = transform("Left filter");
    TransformMeta right = transform("Right filter");
    TransformMeta dummy = transform("Dummy");
    TransformMeta log = transform("Log");
    addPath(meta, split, left, dummy);
    addPath(meta, split, right, dummy);
    addPath(meta, left, log);
    addPath(meta, right, log);
    // Even if the split copies to both arms, each inbound rowset at a sink fits one row.
    assertTrue(PipelineBufferDeadlockAnalyzer.observationHops(meta).isEmpty());
    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(meta).isEmpty());

    aggregate.setCopies(2);
    Set<SpillHop> observed = PipelineBufferDeadlockAnalyzer.observationHops(meta);
    assertEquals(7, observed.size());
    assertEquals(
        3,
        PipelineBufferDeadlockAnalyzer.collectSpillHops(
                PipelineBufferDeadlockAnalyzer.analyze(meta))
            .size());
    aggregate.setCopiesString("${COPIES}");
    assertEquals(observed, PipelineBufferDeadlockAnalyzer.observationHops(meta));
  }

  @Test
  void constantBranchPrunesReadAnyButPreservesCoordinatedWaitForEof() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    TestMeta sourceMeta = new TestMeta(InputMode.UNKNOWN, OutputBound.UNKNOWN);
    RowMeta schema = new RowMeta();
    schema.addValueMeta(new ValueMetaInteger("route"));
    sourceMeta.row = new StaticRow(schema);
    sourceMeta.row.setConstant(0, 7L);
    TransformMeta source = transform("Source", sourceMeta);
    TestMeta splitMeta = new TestMeta(InputMode.READ_ANY, OutputBound.PER_INPUT);
    Condition condition =
        new Condition(
            "route",
            Condition.Function.EQUAL,
            null,
            new ValueMetaAndData(new ValueMetaInteger("expected"), 7L));
    splitMeta.route = new BufferDeadlockCapabilities.ConditionalRoute(condition, "Left", "Right");
    TransformMeta split = transform("Split", splitMeta);
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta readAny = transform("Read any");
    TransformMeta join =
        transform("Join", new TestMeta(InputMode.COORDINATED, OutputBound.UNKNOWN));
    addPath(meta, source, split, left, readAny);
    addPath(meta, split, right, readAny);
    addPath(meta, left, join);
    addPath(meta, right, join);
    Set<SpillHop> coordinated = Set.of(new SpillHop("Left", "Join"), new SpillHop("Right", "Join"));
    assertEquals(coordinated, PipelineBufferDeadlockAnalyzer.observationHops(meta));
    assertEquals(
        coordinated,
        PipelineBufferDeadlockAnalyzer.collectSpillHops(
            PipelineBufferDeadlockAnalyzer.analyze(meta)));

    // An unresolved condition is not a constant even though it has a configured type.
    condition.getRightValue().setText("${ROUTE}");
    assertEquals(4, PipelineBufferDeadlockAnalyzer.observationHops(meta).size());
    assertEquals(
        coordinated,
        PipelineBufferDeadlockAnalyzer.collectSpillHops(
            PipelineBufferDeadlockAnalyzer.analyze(meta)));
  }

  @Test
  void disabledHopDoesNotCreateAReconvergence() {
    PipelineMeta meta = new PipelineMeta();
    TransformMeta source = transform("Source");
    TransformMeta left = transform("Left");
    TransformMeta right = transform("Right");
    TransformMeta join =
        transform("Join", new TestMeta(InputMode.COORDINATED, OutputBound.UNKNOWN));
    addPath(meta, source, left, join);
    addPath(meta, source, right);
    PipelineHopMeta disabled = new PipelineHopMeta(right, join);
    disabled.setEnabled(false);
    meta.addPipelineHop(disabled);
    assertTrue(PipelineBufferDeadlockAnalyzer.observationHops(meta).isEmpty());
    assertTrue(PipelineBufferDeadlockAnalyzer.analyze(meta).isEmpty());
  }

  private static void addPath(PipelineMeta meta, TransformMeta... path) {
    for (int i = 0; i < path.length; i++) {
      if (!meta.getTransforms().contains(path[i])) {
        meta.addTransform(path[i]);
      }
      if (i > 0) {
        meta.addPipelineHop(new PipelineHopMeta(path[i - 1], path[i]));
      }
    }
  }

  private static TransformMeta transform(String name, ITransformMeta plugin) {
    return new TransformMeta(name, plugin);
  }

  private static final class TestMeta extends DummyMeta {
    private final InputMode mode;
    private final OutputBound bound;
    private StaticRow row;
    private ConditionalRoute route;

    private TestMeta(InputMode mode, OutputBound bound) {
      this.mode = mode;
      this.bound = bound;
    }

    @Override
    public InputMode bufferInputMode() {
      return mode;
    }

    @Override
    public OutputBound bufferOutputBound() {
      return bound;
    }

    @Override
    public StaticRow bufferOutputRow(List<StaticRow> inputs, String name) {
      return row == null ? StaticRow.singleInput(inputs) : row;
    }

    @Override
    public ConditionalRoute bufferConditionalRoute() {
      return route;
    }
  }

  private static TransformMeta transform(String name) {
    return new TransformMeta(name, new DummyMeta());
  }
}
