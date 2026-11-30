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

package org.apache.hop.pipeline.debug;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.Condition;
import org.apache.hop.core.CursorRowSet;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LoggingObject;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.ValueMetaAndData;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.debug.DebugController.Activity;
import org.apache.hop.pipeline.debug.DebugController.StepResult;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class DebugControllerTest {

  @BeforeAll
  static void setUp() throws HopException {
    HopEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            DebugFixtureMeta.class.getName(),
            TransformPluginType.class,
            org.apache.hop.core.annotations.Transform.class);
  }

  @Test
  void aNormalRunStillUsesBlockingRowSets() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("normal");
    TransformMeta first = new TransformMeta("first", new DummyMeta());
    TransformMeta second = new TransformMeta("second", new DummyMeta());
    meta.addTransform(first);
    meta.addTransform(second);
    meta.addPipelineHop(new PipelineHopMeta(first, second));

    LocalPipelineEngine pipeline =
        new LocalPipelineEngine(meta, new Variables(), new LoggingObject("normal"));
    pipeline.prepareExecution();
    pipeline.startThreads();
    pipeline.waitUntilFinished();

    assertInstanceOf(BlockingRowSet.class, pipeline.getRowsets().get(0));
    assertEquals(0, pipeline.getErrors());
  }

  @Test
  void processOneRowLeavesTheNextTransformPaused() throws Exception {
    try (Session session = Session.start(3)) {
      StepResult generated = session.controller.process(session.transform("gen", 0), 1);
      assertEquals(Activity.STEPPED, generated.activity());
      assertEquals(1, generated.completed());
      assertEquals(0, session.transform("drop", 0).getLinesRead());
      assertEquals(1, session.hop("gen", "drop", 0).size());
      assertEquals(1L, ((Number) session.peek("gen", "drop", 0)[0]).longValue());

      StepResult filtered = session.controller.process(session.transform("drop", 0), 1);
      assertEquals(Activity.STEPPED, filtered.activity());
      assertEquals(0, session.transform("sink", 0).getLinesRead());
      assertEquals(1, session.hop("drop", "sink", 0).size());
      assertEquals(0, session.hop("gen", "drop", 0).size());
    }
  }

  @Test
  void anEmptyInputReportsWaiting() throws Exception {
    try (Session session = Session.start(3)) {
      StepResult waiting = session.controller.process(session.transform("drop", 0), 1);
      assertEquals(Activity.WAITING, waiting.activity());
      assertEquals(0, session.transform("drop", 0).getLinesRead());
    }
  }

  @Test
  void aLargeStepKeepsGoingWhileRowsAreStillArriving() throws Exception {
    try (Session session = Session.start(2_000)) {
      // Shorter than this batch takes in total, longer than the gap between two rows.
      StepResult generated =
          session.controller.step(session.transform("gen", 0), 2_000, false, 2_000);
      assertEquals(Activity.STEPPED, generated.activity());
      assertEquals(2_000, generated.completed());
      assertEquals(2_000, session.hop("gen", "drop", 0).storedCount());
    }
  }

  @Test
  void aMatchingRowPausesTheTransformThatWroteIt() throws Exception {
    try (Session session = Session.start(5)) {
      Condition matchTwo =
          new Condition(
              "n",
              Condition.Function.EQUAL,
              null,
              new ValueMetaAndData(new ValueMetaInteger("n"), 2L));
      session.controller.setHopPause(
          session.hop("gen", "drop", 0), matchTwo, DebugPauseScope.TRANSFORM);

      StepResult generated = session.controller.step(session.transform("gen", 0), 5, false, 2_000);

      assertEquals(Activity.PAUSED, generated.activity());
      assertEquals(2, generated.completed());
      assertEquals("TRANSFORM", DebugPauseScope.TRANSFORM.getCode());
      assertTrue(generated.detail().startsWith("Paused"));
      assertTrue(session.controller.isAnyCopyPaused("gen"));
      assertFalse(session.controller.isAnyCopyFreeRunning("gen"));
    }
  }

  @Test
  void aMatchingRowCanPauseOnlyDownstream() throws Exception {
    try (Session session = Session.start(5)) {
      Condition matchOne =
          new Condition(
              "n",
              Condition.Function.EQUAL,
              null,
              new ValueMetaAndData(new ValueMetaInteger("n"), 1L));
      session.controller.setHopPause(
          session.hop("gen", "drop", 0), matchOne, DebugPauseScope.DOWNSTREAM);
      session.controller.runSelected(
          List.of(session.transform("gen", 0), session.transform("drop", 0)));

      long deadline = System.nanoTime() + 2_000_000_000L;
      while (System.nanoTime() < deadline
          && (session.controller.isAnyCopyFreeRunning("drop")
              || session.transform("gen", 0).getLinesWritten() < 1)) {
        Thread.sleep(20L);
      }

      assertTrue(session.controller.isAnyCopyPaused("drop"));
      assertFalse(session.controller.isAnyCopyPaused("gen"));
    }
  }

  @Test
  void severalTransformsCanRunWhileTheOthersStayPaused() throws Exception {
    try (Session session = Session.start(5)) {
      ITransform gen = session.transform("gen", 0);
      ITransform drop = session.transform("drop", 0);
      session.controller.runSelected(List.of(gen, drop));

      assertTrue(session.controller.isAnyCopyFreeRunning("gen"));
      assertTrue(session.controller.isAnyCopyFreeRunning("drop"));
      assertTrue(session.controller.isAnyCopyPaused("sink"));
      assertFalse(session.controller.isAnyCopyFreeRunning("sink"));
    }
  }

  @Test
  void aSourcePermitWritesOneRow() throws Exception {
    try (Session session = Session.start(3)) {
      session.controller.process(session.transform("gen", 0), 1);
      assertEquals(1, session.transform("gen", 0).getLinesWritten());
      session.controller.process(session.transform("gen", 0), 1);
      assertEquals(2, session.transform("gen", 0).getLinesWritten());
      assertEquals(2, session.hop("gen", "drop", 0).size());
    }
  }

  @Test
  void aMultiRowStepDoesNotTakeRowsThatArriveLater() throws Exception {
    try (Session session = Session.start(5)) {
      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("gen", 0), 1).activity());

      StepResult stalled = session.controller.step(session.transform("drop", 0), 5, false, 2_000L);
      assertEquals(Activity.TIMED_OUT, stalled.activity());
      assertEquals(1, stalled.completed());
      assertEquals(1, session.transform("drop", 0).getLinesRead());

      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("gen", 0), 1).activity());
      Thread.sleep(300L);
      assertEquals(1, session.transform("drop", 0).getLinesRead());
      assertEquals(1, session.hop("gen", "drop", 0).size());

      StepResult next = session.controller.process(session.transform("drop", 0), 1);
      assertEquals(Activity.STEPPED, next.activity());
      assertEquals(1, next.completed());
      assertEquals(2, session.transform("drop", 0).getLinesRead());

      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("gen", 0), 1).activity());
      Thread.sleep(300L);
      assertEquals(2, session.transform("drop", 0).getLinesRead());
      assertEquals(1, session.hop("gen", "drop", 0).size());
    }
  }

  @Test
  void clearingAHopAfterTheProducerFinishedDoesNotHang() throws Exception {
    try (Session session = Session.start(1)) {
      StepResult generated = session.controller.step(session.transform("gen", 0), 5, false, 2_000L);
      assertEquals(Activity.FINISHED, generated.activity());
      assertEquals(1, generated.completed());

      CursorRowSet hop = session.hop("gen", "drop", 0);
      assertTrue(hop.isDone());
      assertEquals(1, hop.size());
      hop.discardRows();
      assertTrue(hop.isDone());
      assertEquals(0, hop.size());

      StepResult dropped = session.controller.step(session.transform("drop", 0), 1, false, 2_000L);
      assertEquals(Activity.FINISHED, dropped.activity());
      assertEquals(0, dropped.completed());
    }
  }

  @Test
  void theFinishingProcessRowIsNotCounted() throws Exception {
    try (Session session = Session.start(1)) {
      StepResult generated = session.controller.step(session.transform("gen", 0), 5, false, 2_000L);
      assertEquals(Activity.FINISHED, generated.activity());
      assertEquals(1, generated.completed());

      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("drop", 0), 1).activity());
      StepResult drained = session.controller.step(session.transform("drop", 0), 1, false, 2_000L);
      assertEquals(Activity.FINISHED, drained.activity());
      assertEquals(0, drained.completed());
    }
  }

  @Test
  void tryRewindsTheInputAndKeepsOutputAsATrial() throws Exception {
    try (Session session = Session.start(3)) {
      session.controller.process(session.transform("gen", 0), 1);
      CursorRowSet input = session.hop("gen", "drop", 0);
      CursorRowSet output = session.hop("drop", "sink", 0);
      int cursor = input.getCursor();
      long stored = output.storedCount();

      StepResult tried = session.controller.tryRows(session.transform("drop", 0), 1);
      assertEquals(Activity.STEPPED, tried.activity());
      assertEquals(cursor, input.getCursor());
      assertEquals(stored, output.storedCount());
      assertEquals(1, output.getTrialCount());
      assertEquals(1, input.size());
    }
  }

  @Test
  void trySeveralRowsRewindsToTheFirstCursor() throws Exception {
    try (Session session = Session.start(4)) {
      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("gen", 0), 3).activity());
      CursorRowSet input = session.hop("gen", "drop", 0);
      CursorRowSet output = session.hop("drop", "sink", 0);
      int cursor = input.getCursor();

      StepResult tried = session.controller.tryRows(session.transform("drop", 0), 2);
      assertEquals(Activity.STEPPED, tried.activity());
      assertEquals(2, tried.completed());
      assertEquals(cursor, input.getCursor());
      assertEquals(3, input.size());
      assertEquals(0L, output.storedCount());
      assertEquals(1, output.getTrialCount());
      assertEquals(1L, ((Number) output.getTrialRows().get(0)[0]).longValue());
    }
  }

  // Issue 9742: at the end of the input, a Try that asks for more rows than are left must
  // process the rows that are left, rewind the cursor, and keep the transform alive. Expected
  // values come from the issue: "Try processes the 1 row that is left. The transform stays alive,
  // and the cursor goes back to row 10 so the row can be processed for real" (here 3 rows, Try
  // after Process 2). The old code ended the transform and reported FINISHED 1/5.
  @Test
  void tryWithMoreRowsThanAreLeftKeepsTheLastRowAtTheEndOfTheInput() throws Exception {
    try (Session session = Session.start(3)) {
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("gen", 0), 5, false, 2_000L).activity());
      CursorRowSet input = session.hop("gen", "drop", 0);
      CursorRowSet output = session.hop("drop", "sink", 0);
      assertTrue(input.isDone());
      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("drop", 0), 2).activity());
      int cursor = input.getCursor();

      StepResult tried = session.controller.tryRows(session.transform("drop", 0), 5);

      assertEquals(Activity.STEPPED, tried.activity());
      assertEquals(1, tried.completed());
      assertEquals(cursor, input.getCursor());
      assertEquals(1, input.size());
      assertFalse(output.isDone());
      assertEquals(1, output.getTrialCount());
      assertEquals(3L, ((Number) output.getTrialRows().get(0)[0]).longValue());

      StepResult processed = session.controller.process(session.transform("drop", 0), 1);
      assertEquals(Activity.STEPPED, processed.activity());
      assertEquals(1, processed.completed());
      assertEquals(3, input.getCursor());
    }
  }

  // A Try with no row left at the end of the input reports WAITING. That is this change's
  // design, not a rule in the issue: the call does not run the processRow that would only
  // reach the end of the input, so the transform can still finish on a Process.
  @Test
  void tryWithNoRowLeftAfterTheInputFinishedDoesNotEndTheTransform() throws Exception {
    try (Session session = Session.start(2)) {
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("gen", 0), 5, false, 2_000L).activity());
      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("drop", 0), 2).activity());

      StepResult tried = session.controller.tryRows(session.transform("drop", 0), 1);

      assertEquals(Activity.WAITING, tried.activity());
      assertEquals(0, tried.completed());
      assertFalse(session.hop("drop", "sink", 0).isDone());
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("drop", 0), 1, false, 2_000L).activity());
    }
  }

  // A source transform has no input hop. inputExhausted must not treat that as the end of the
  // input, or a Try would stop with 0 rows before the source could generate any.
  @Test
  void tryOnASourceTransformStillProcessesRows() throws Exception {
    try (Session session = Session.start(3)) {
      StepResult tried = session.controller.tryRows(session.transform("gen", 0), 2);

      assertEquals(Activity.STEPPED, tried.activity());
      assertEquals(2, tried.completed());
    }
  }

  // A Try must not treat an empty hop as the end of the input while the producer is still
  // open. After two generated rows, a Try of 5 on drop times out with 2 completed, rather
  // than returning STEPPED early.
  @Test
  void tryWaitsWhenTheInputIsNotAtTheEnd() throws Exception {
    try (Session session = Session.start(5)) {
      assertEquals(
          Activity.STEPPED, session.controller.process(session.transform("gen", 0), 2).activity());

      StepResult tried = session.controller.step(session.transform("drop", 0), 5, true, 1_000L);

      assertEquals(Activity.TIMED_OUT, tried.activity());
      assertEquals(2, tried.completed());
    }
  }

  @Test
  void runToHereFillsTheInputWithoutSteppingTheTarget() throws Exception {
    try (Session session = Session.start(3)) {
      StepResult arrived = session.controller.runToHere(session.transform("drop", 0), 5_000L);
      assertEquals(Activity.STEPPED, arrived.activity());
      assertTrue(session.hop("gen", "drop", 0).size() >= 1);
      assertEquals(0, session.transform("drop", 0).getLinesRead());
    }
  }

  @Test
  void runToHereAlsoRunsInformationalUpstreamTransforms() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("debug-info-stream");

    DebugFixtureMeta mainMeta = new DebugFixtureMeta();
    mainMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    mainMeta.setRowsToGenerate(2);
    TransformMeta main = new TransformMeta("main", mainMeta);

    DebugFixtureMeta infoMeta = new DebugFixtureMeta();
    infoMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    infoMeta.setRowsToGenerate(2);
    TransformMeta info = new TransformMeta("info", infoMeta);

    DebugFixtureMeta targetMeta = new DebugFixtureMeta();
    targetMeta.setMode(DebugFixtureMeta.Mode.PASS);
    targetMeta.getTransformIOMeta().getInfoStreams().getFirst().setTransformMeta(info);
    TransformMeta target = new TransformMeta("target", targetMeta);

    meta.addTransform(main);
    meta.addTransform(info);
    meta.addTransform(target);
    meta.addPipelineHop(new PipelineHopMeta(main, target));
    meta.addPipelineHop(new PipelineHopMeta(info, target));

    try (Session session = Session.start(meta)) {
      StepResult arrived = session.controller.runToHere(session.transform("target", 0), 5_000L);

      assertEquals(Activity.STEPPED, arrived.activity());
      assertTrue(session.hop("main", "target", 0).size() >= 1);
      assertTrue(session.hop("info", "target", 0).size() >= 1);
      assertEquals(0, session.transform("target", 0).getLinesRead());
    }
  }

  @Test
  void copiesUseSeparateQueues() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("copies");
    DebugFixtureMeta genMeta = new DebugFixtureMeta();
    genMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    genMeta.setRowsToGenerate(2);
    TransformMeta gen = new TransformMeta("gen", genMeta);
    DebugFixtureMeta passMeta = new DebugFixtureMeta();
    passMeta.setMode(DebugFixtureMeta.Mode.PASS);
    TransformMeta pass = new TransformMeta("pass", passMeta);
    pass.setCopies(2);
    meta.addTransform(gen);
    meta.addTransform(pass);
    meta.addPipelineHop(new PipelineHopMeta(gen, pass));

    try (Session session = Session.start(meta)) {
      session.controller.process(session.transform("gen", 0), 1);
      assertEquals(1, session.hop("gen", "pass", 0).size());
      assertEquals(0, session.hop("gen", "pass", 1).size());

      session.controller.process(session.transform("pass", 0), 1);
      assertEquals(0, session.hop("gen", "pass", 0).size());
      assertEquals(0, session.transform("pass", 1).getLinesRead());

      session.controller.process(session.transform("gen", 0), 1);
      assertEquals(1, session.hop("gen", "pass", 1).size());
      assertEquals(0, session.transform("pass", 1).getLinesRead());
    }
  }

  @Test
  void runToHereWaitsForInformationalUpstreamTransformsToFinish() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("debug-slow-info-stream");

    DebugFixtureMeta mainMeta = new DebugFixtureMeta();
    mainMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    mainMeta.setRowsToGenerate(1);
    TransformMeta main = new TransformMeta("main", mainMeta);

    DebugFixtureMeta infoMeta = new DebugFixtureMeta();
    infoMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    infoMeta.setRowsToGenerate(5);
    infoMeta.setDelayMillis(100);
    TransformMeta info = new TransformMeta("info", infoMeta);

    DebugFixtureMeta targetMeta = new DebugFixtureMeta();
    targetMeta.setMode(DebugFixtureMeta.Mode.PASS);
    targetMeta.getTransformIOMeta().getInfoStreams().getFirst().setTransformMeta(info);
    TransformMeta target = new TransformMeta("target", targetMeta);

    meta.addTransform(main);
    meta.addTransform(info);
    meta.addTransform(target);
    meta.addPipelineHop(new PipelineHopMeta(main, target));
    meta.addPipelineHop(new PipelineHopMeta(info, target));

    try (Session session = Session.start(meta)) {
      StepResult arrived = session.controller.runToHere(session.transform("target", 0), 5_000L);

      assertEquals(Activity.STEPPED, arrived.activity());
      assertTrue(session.hop("main", "target", 0).size() >= 1);
      assertEquals(5, session.hop("info", "target", 0).size());
      assertEquals(0, session.transform("target", 0).getLinesRead());
    }
  }

  // Issue 9793: a Try over two input hops reads the last row of hop a, and BaseTransform drops
  // hop a from the inputs before it reads from hop b. The Try must still rewind hop a, and a
  // later Process must see all 4 rows. Without the fix, hop a stayed at 1 of 1 and the Process
  // ended with FINISHED 3/4.
  @Test
  void tryRewindsAnInputHopThatRanOutDuringTheTry() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("debug-two-inputs");
    DebugFixtureMeta aMeta = new DebugFixtureMeta();
    aMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    aMeta.setRowsToGenerate(1);
    TransformMeta a = new TransformMeta("a", aMeta);
    DebugFixtureMeta bMeta = new DebugFixtureMeta();
    bMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    bMeta.setRowsToGenerate(3);
    TransformMeta b = new TransformMeta("b", bMeta);
    TransformMeta union = new TransformMeta("union", new DummyMeta());
    TransformMeta sink = new TransformMeta("sink", new DummyMeta());
    meta.addTransform(a);
    meta.addTransform(b);
    meta.addTransform(union);
    meta.addTransform(sink);
    meta.addPipelineHop(new PipelineHopMeta(a, union));
    meta.addPipelineHop(new PipelineHopMeta(b, union));
    meta.addPipelineHop(new PipelineHopMeta(union, sink));

    try (Session session = Session.start(meta)) {
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("a", 0), 5, false, 2_000L).activity());
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("b", 0), 5, false, 2_000L).activity());
      CursorRowSet fromA = session.hop("a", "union", 0);
      CursorRowSet fromB = session.hop("b", "union", 0);
      CursorRowSet output = session.hop("union", "sink", 0);
      ITransform target = session.transform("union", 0);

      StepResult tried = session.controller.tryRows(target, 3);

      assertEquals(Activity.STEPPED, tried.activity());
      assertEquals(3, tried.completed());
      assertEquals(1, fromA.size());
      assertEquals(3, fromB.size());
      assertEquals(3, output.getTrialCount());

      StepResult processed = session.controller.process(target, 4);

      assertEquals(Activity.STEPPED, processed.activity());
      assertEquals(4, processed.completed());
      assertEquals(4, output.size());
    }
  }

  // An info stream read on the first row, like Stream lookup does, is dropped by BaseTransform
  // once it runs out. After a Try it must stay dropped: the transform keeps the lookup rows, and
  // putting the hop back would pass them on as main rows.
  @Test
  void tryDoesNotPutBackAnInfoStreamThatWasReadToTheEnd() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("debug-lookup");
    DebugFixtureMeta mainMeta = new DebugFixtureMeta();
    mainMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    mainMeta.setRowsToGenerate(2);
    TransformMeta main = new TransformMeta("main", mainMeta);
    DebugFixtureMeta infoMeta = new DebugFixtureMeta();
    infoMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    infoMeta.setRowsToGenerate(3);
    TransformMeta info = new TransformMeta("info", infoMeta);
    DebugFixtureMeta lookupMeta = new DebugFixtureMeta();
    lookupMeta.setMode(DebugFixtureMeta.Mode.LOOKUP);
    lookupMeta.getTransformIOMeta().getInfoStreams().getFirst().setTransformMeta(info);
    TransformMeta lookup = new TransformMeta("lookup", lookupMeta);
    TransformMeta sink = new TransformMeta("sink", new DummyMeta());
    meta.addTransform(main);
    meta.addTransform(info);
    meta.addTransform(lookup);
    meta.addTransform(sink);
    meta.addPipelineHop(new PipelineHopMeta(main, lookup));
    meta.addPipelineHop(new PipelineHopMeta(info, lookup));
    meta.addPipelineHop(new PipelineHopMeta(lookup, sink));

    try (Session session = Session.start(meta)) {
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("main", 0), 5, false, 2_000L).activity());
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("info", 0), 5, false, 2_000L).activity());
      CursorRowSet fromInfo = session.hop("info", "lookup", 0);
      ITransform target = session.transform("lookup", 0);

      assertEquals(Activity.STEPPED, session.controller.tryRows(target, 1).activity());

      assertFalse(target.getInputRowSets().contains(fromInfo));
      assertEquals(0, fromInfo.size());
      assertEquals(Activity.FINISHED, session.controller.step(target, 5, false, 2_000L).activity());
      assertEquals(2, session.hop("lookup", "sink", 0).size());
    }
  }

  // A Try can stall while the transform waits inside getRow for an open hop whose producer is
  // paused, after it dropped another hop that ran out. Putting that hop back must wait for the
  // transform thread: the transform holds its input read lock while it waits, so adding the hop
  // from the controller blocked every controller call and the producer could never be stepped.
  @Test
  void aStalledTryDoesNotBlockTheController() throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName("debug-stalled-try");
    DebugFixtureMeta aMeta = new DebugFixtureMeta();
    aMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    aMeta.setRowsToGenerate(1);
    TransformMeta a = new TransformMeta("a", aMeta);
    DebugFixtureMeta bMeta = new DebugFixtureMeta();
    bMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
    bMeta.setRowsToGenerate(3);
    TransformMeta b = new TransformMeta("b", bMeta);
    DebugFixtureMeta pairMeta = new DebugFixtureMeta();
    pairMeta.setMode(DebugFixtureMeta.Mode.PAIR);
    TransformMeta pair = new TransformMeta("pair", pairMeta);
    TransformMeta sink = new TransformMeta("sink", new DummyMeta());
    meta.addTransform(a);
    meta.addTransform(b);
    meta.addTransform(pair);
    meta.addTransform(sink);
    meta.addPipelineHop(new PipelineHopMeta(a, pair));
    meta.addPipelineHop(new PipelineHopMeta(b, pair));
    meta.addPipelineHop(new PipelineHopMeta(pair, sink));

    try (Session session = Session.start(meta)) {
      assertEquals(
          Activity.FINISHED,
          session.controller.step(session.transform("a", 0), 5, false, 2_000L).activity());
      CursorRowSet fromA = session.hop("a", "pair", 0);
      ITransform target = session.transform("pair", 0);

      // Reads the row from a, drops a, then waits for b inside getRow.
      StepResult tried =
          assertTimeoutPreemptively(
              Duration.ofSeconds(10), () -> session.controller.step(target, 1, true, 500L));
      assertEquals(Activity.TIMED_OUT, tried.activity());
      assertEquals(1, fromA.size());

      assertEquals(
          Activity.FINISHED,
          assertTimeoutPreemptively(
                  Duration.ofSeconds(10),
                  () -> session.controller.step(session.transform("b", 0), 5, false, 2_000L))
              .activity());
      assertEquals(
          Activity.FINISHED,
          assertTimeoutPreemptively(
                  Duration.ofSeconds(10), () -> session.controller.step(target, 10, false, 2_000L))
              .activity());
      // 1 from a and 3 from b, plus the row from a again after the Try rewound it.
      assertEquals(0, fromA.size());
      assertEquals(5, target.getLinesRead());
    }
  }

  private static final class Session implements AutoCloseable {
    private final LocalPipelineEngine pipeline;
    private final DebugController controller;

    private Session(LocalPipelineEngine pipeline, DebugController controller) {
      this.pipeline = pipeline;
      this.controller = controller;
    }

    static Session start(int rows) throws HopException {
      PipelineMeta meta = new PipelineMeta();
      meta.setName("debug");
      DebugFixtureMeta genMeta = new DebugFixtureMeta();
      genMeta.setMode(DebugFixtureMeta.Mode.GENERATE);
      genMeta.setRowsToGenerate(rows);
      TransformMeta gen = new TransformMeta("gen", genMeta);
      DebugFixtureMeta dropMeta = new DebugFixtureMeta();
      dropMeta.setMode(DebugFixtureMeta.Mode.DROP_EVEN);
      TransformMeta drop = new TransformMeta("drop", dropMeta);
      TransformMeta sink = new TransformMeta("sink", new DummyMeta());
      meta.addTransform(gen);
      meta.addTransform(drop);
      meta.addTransform(sink);
      meta.addPipelineHop(new PipelineHopMeta(gen, drop));
      meta.addPipelineHop(new PipelineHopMeta(drop, sink));
      return start(meta);
    }

    static Session start(PipelineMeta meta) throws HopException {
      LocalPipelineEngine pipeline =
          new LocalPipelineEngine(meta, new Variables(), new LoggingObject("debug"));
      DebugController controller = new DebugController(pipeline);
      pipeline.setDebugController(controller);
      pipeline.prepareExecution();
      pipeline.startThreads();
      return new Session(pipeline, controller);
    }

    ITransform transform(String name, int copy) {
      return pipeline.getTransform(name, copy);
    }

    CursorRowSet hop(String from, String to, int toCopy) {
      for (CursorRowSet rowSet : controller.getCursorRowSets()) {
        if (from.equals(rowSet.getOriginTransformName())
            && to.equals(rowSet.getDestinationTransformName())
            && rowSet.getDestinationTransformCopy() == toCopy) {
          return rowSet;
        }
      }
      throw new AssertionError("Missing hop " + from + " -> " + to + "." + toCopy);
    }

    Object[] peek(String from, String to, int toCopy) {
      CursorRowSet rowSet = hop(from, to, toCopy);
      int cursor = rowSet.getCursor();
      Object[] row = rowSet.getRowImmediate();
      rowSet.setCursor(cursor);
      return row;
    }

    @Override
    public void close() {
      pipeline.stopAll();
      pipeline.waitUntilFinished();
      pipeline.cleanup();
    }
  }
}
