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

package org.apache.hop.pipeline.transform;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.Const;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.InlineRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.QueueRowSet;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.SingleRowRowSet;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.fileinput.NonAccessibleFileObject;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.TestUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.BufferWaitGraph;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transforms.mock.TransformMockHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;

/** Unit test for {@link BaseTransform} */
@ExtendWith(MockitoExtension.class)
class BaseTransformTest {
  private TransformMockHelper<ITransformMeta, ITransformData> mockHelper;

  @Mock private IRowHandler rowHandler;

  @BeforeEach
  void setup() throws HopException {
    TestUtil.registerTestPluginTypes();
    mockHelper =
        new TransformMockHelper<>("BASE TRANSFORM", ITransformMeta.class, ITransformData.class);

    lenient()
        .when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenReturn(mockHelper.iLogChannel);
  }

  @AfterEach
  void tearDown() {
    mockHelper.cleanUp();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void mandatoryReadReleasesBlockedWriterOnAnotherInput(boolean ring) throws Exception {
    doReturn(new BufferWaitGraph(1)).when(mockHelper.pipeline).getBufferWaitGraph();
    doReturn(true).when(mockHelper.pipeline).isRunning();
    doReturn(ring).when(mockHelper.pipeline).isLockFreeRowSets();
    final var writer =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var reader =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var first = new AdaptiveRowSet(1, ring, null, new AdaptiveRowSet.Limits(2, 4, 1, 50));
    final IRowSet required = ring ? new LockFreeRowSet(1) : new BlockingRowSet(1);
    writer.setTransformName("source");
    reader.setTransformName("join");
    first.setThreadNameFromToCopy("source", 0, "join", 0);
    required.setThreadNameFromToCopy("source", 0, "join", 0);
    reader.addRowSetToInputRowSets(first);
    final var pool = Executors.newFixedThreadPool(2);
    try {
      final var producer =
          pool.submit(
              () -> {
                writer.setRunning(true);
                writer.handlePutRowTo(meta, new Object[] {0L}, first);
                writer.handlePutRowTo(meta, new Object[] {1L}, first);
                writer.handlePutRowTo(meta, new Object[] {2L}, required);
                return null;
              });
      final var consumer =
          pool.submit(
              () -> {
                reader.setRunning(true);
                assertEquals(2L, reader.handleGetRowFrom(required)[0]);
                assertEquals(0L, reader.handleGetRowFrom(first)[0]);
                assertEquals(1L, reader.handleGetRowFrom(first)[0]);
                return null;
              });
      producer.get(10, TimeUnit.SECONDS);
      consumer.get(10, TimeUnit.SECONDS);
      assertEquals(1, first.getRelievedRows());
      assertEquals(0, first.getSpilledRowCount());
    } finally {
      writer.setStopped(true);
      reader.setStopped(true);
      required.setDone();
      first.setDone();
      pool.shutdownNow();
      assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
      first.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void mandatoryReadUsesShorterDelayAfterFallbackMovesRows(boolean ring) throws Exception {
    doReturn(new BufferWaitGraph(1)).when(mockHelper.pipeline).getBufferWaitGraph();
    doReturn(true).when(mockHelper.pipeline).isRunning();
    doReturn(ring).when(mockHelper.pipeline).isLockFreeRowSets();
    final var reader =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final var sibling = new AdaptiveRowSet(1, ring, null, new AdaptiveRowSet.Limits(8, 0, 1, 50));
    final IRowSet required = ring ? new LockFreeRowSet(1) : new BlockingRowSet(1);
    sibling.setThreadNameFromToCopy("source", 0, "join", 0);
    required.setThreadNameFromToCopy("source", 0, "join", 0);
    reader.addRowSetToInputRowSets(sibling);
    reader.setRunning(true);
    try (var pool = Executors.newSingleThreadExecutor()) {
      assertTrue(sibling.putRow(meta, new Object[] {0L}));
      final var producer =
          pool.submit(
              () -> {
                try {
                  // No writer registration: only the fallback can free these slots.
                  for (long i = 1; i <= 2; i++) {
                    assertTrue(sibling.putRowWait(meta, new Object[] {i}, 4, TimeUnit.SECONDS));
                    assertTrue(required.putRowWait(meta, new Object[] {i}, 4, TimeUnit.SECONDS));
                  }
                } finally {
                  required.setDone();
                }
              });
      final long firstReadStarted = System.nanoTime();
      assertEquals(1L, reader.handleGetRowFrom(required)[0]);
      assertTrue(System.nanoTime() - firstReadStarted >= TimeUnit.SECONDS.toNanos(1));
      final long secondReadStarted = System.nanoTime();
      assertEquals(2L, reader.handleGetRowFrom(required)[0]);
      assertTrue(System.nanoTime() - secondReadStarted < TimeUnit.MILLISECONDS.toNanos(900));
      producer.get(4, TimeUnit.SECONDS);
      assertEquals(2, sibling.getRelievedRows());
    } finally {
      sibling.close();
    }
  }

  @Test
  void outputDoneSignalsRemainingQueuesAfterSpillFailure() {
    final var transform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var failing = mock(IRowSet.class);
    final var normal = new QueueRowSet();
    final var error = new QueueRowSet();
    final var failure = new IllegalStateException("spill finalization failed");
    doThrow(failure).when(failing).setDone();
    final var target = mock(TransformMeta.class);
    when(target.getName()).thenReturn("error");
    when(mockHelper.transformMeta.isDoingErrorHandling()).thenReturn(true);
    when(mockHelper.transformMeta.getTransformErrorMeta())
        .thenReturn(new TransformErrorMeta(mockHelper.transformMeta, target));
    when(failing.getDestinationTransformName()).thenReturn("regular");
    normal.setThreadNameFromToCopy("source", 0, "regular", 0);
    error.setThreadNameFromToCopy("source", 0, "error", 0);
    transform.setOutputRowSets(new ArrayList<>(List.of(failing, normal, error)));
    transform.identifyErrorOutput();

    assertSame(failure, assertThrows(IllegalStateException.class, transform::setOutputDone));
    assertTrue(normal.isDone());
    assertTrue(error.isDone());
  }

  @Test
  void testBaseTransformGetLogLevelWontThrowNPEWithNullLog() {
    when(mockHelper.logChannelFactory.create(any(), any(ILoggingObject.class)))
        .thenAnswer(
            (Answer<ILogChannel>)
                invocation -> {
                  ((BaseTransform<?, ?>) invocation.getArguments()[0]).getLogLevel();
                  return mockHelper.iLogChannel;
                });
    LogLevel logLevel =
        new BaseTransform<>(
                mockHelper.transformMeta,
                mockHelper.iTransformMeta,
                mockHelper.iTransformData,
                0,
                mockHelper.pipelineMeta,
                mockHelper.pipeline)
            .getLogLevel();
    assertNull(logLevel);
  }

  /** Threads that add data volume at the same time lose none of the bytes. */
  @Test
  void testDataVolumeAddedFromSeveralThreadsLosesNothing() throws Exception {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    assertNull(baseTransform.dataVolumeIn, "Nothing is counted before a transform adds bytes");

    int threads = 4;
    int adds = 100_000;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      CountDownLatch start = new CountDownLatch(1);
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < adds; i++) {
                    baseTransform.addDataVolumeIn(1);
                    baseTransform.addDataVolumeOut(2);
                  }
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(60, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }

    assertEquals((long) threads * adds, baseTransform.dataVolumeIn);
    assertEquals(2L * threads * adds, baseTransform.dataVolumeOut);
  }

  /** The buffer sizes shown in the metrics are the rows waiting in every row set, not the first. */
  @Test
  void testBufferSizesAddUpEveryRowSet() {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setInputRowSets(new ArrayList<>(List.of(rowSetWith(2), rowSetWith(3))));
    baseTransform.setOutputRowSets(
        new ArrayList<>(List.of(rowSetWith(1), rowSetWith(0), rowSetWith(6))));

    assertEquals(5L, baseTransform.getInputBufferSize());
    assertEquals(7L, baseTransform.getOutputBufferSize());
  }

  private static IRowSet rowSetWith(int rows) {
    IRowSet rowSet = new QueueRowSet();
    for (int i = 0; i < rows; i++) {
      rowSet.putRow(new RowMeta(), new Object[0]);
    }
    return rowSet;
  }

  /**
   * A nested execution (Pipeline/Workflow Executor) passes the calling transform's variables down
   * to the child pipeline, so the parent variable space can carry another transform's
   * Internal.Transform.* values. Initializing from that space must not overwrite ours.
   */
  @Test
  void testInitializeFromKeepsOwnInternalTransformVariables() {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    IVariables parent = new Variables();
    parent.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_NAME, "some other transform");
    parent.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, "7");

    baseTransform.initializeFrom(parent);

    assertEquals(
        "BASE TRANSFORM", baseTransform.getVariable(Const.INTERNAL_VARIABLE_TRANSFORM_NAME));
    assertEquals("0", baseTransform.getVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR));
  }

  @Test
  void testTransformListenersConcurrentModification() throws InterruptedException {
    // Create a base transform
    final BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    assertNotNull(baseTransform);
    // Create thread to dynamically add listeners
    final AtomicBoolean done = new AtomicBoolean(false);
    Thread addListeners =
        new Thread() {
          @Override
          public void run() {
            while (!done.get()) {
              baseTransform.addTransformFinishedListener(mock(ITransformFinishedListener.class));
              synchronized (done) {
                done.notify();
              }
            }
          }
        };

    // Mark start and stop while listeners are being added
    try {
      addListeners.start();

      // Allow a few listeners to be added
      synchronized (done) {
        while (baseTransform.getTransformFinishedListeners().size() < 20) {
          done.wait();
        }
      }

      baseTransform.markStart();

      // Allow more listeners to be added
      synchronized (done) {
        while (baseTransform.getTransformFinishedListeners().size() < 100) {
          done.wait();
        }
      }

      baseTransform.markStop();

    } finally {
      // Close addListeners thread
      done.set(true);
      addListeners.join();
    }
  }

  @Test
  void finishedListenerCanAcquireTransformAndListenerMonitorsFromAnotherThread() {
    final var transform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var calls = new AtomicInteger();
    transform.addTransformFinishedListener(
        (pipeline, meta, finished) -> {
          final var acquired =
              CompletableFuture.runAsync(
                  () -> {
                    synchronized (transform) {
                      // stopRunning() implementations also acquire this monitor.
                      synchronized (transform.getTransformFinishedListeners()) {
                        calls.incrementAndGet();
                      }
                    }
                  });
          try {
            acquired.get(5, TimeUnit.SECONDS);
          } catch (Exception e) {
            throw new AssertionError("Completion callback retained a lifecycle monitor", e);
          }
        });
    transform.markStart();
    transform.markStop();
    transform.markStop();
    assertEquals(1, calls.get());
  }

  @Test
  void concurrentMarkStopNotifiesOnceAndAllowsListenerRegistration() throws Exception {
    final var transform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    final var calls = new AtomicInteger();
    transform.addTransformFinishedListener(
        (pipeline, meta, finished) -> {
          calls.incrementAndGet();
          // Adding a listener during notification must not invalidate iteration.
          transform.addTransformFinishedListener((p, m, t) -> calls.addAndGet(100));
          transform.markStop();
        });
    transform.markStart();
    final var first = CompletableFuture.runAsync(transform::markStop);
    final var second = CompletableFuture.runAsync(transform::markStop);
    CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
    assertEquals(1, calls.get());
  }

  @Test
  void resultFilesMapIsSafeForConcurrentModification() throws Exception {
    final BaseTransform<ITransformMeta, ITransformData> transform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    final AtomicBoolean complete = new AtomicBoolean(false);

    final int FILES_AMOUNT = 1000;
    Thread filesProducer =
        new Thread(
            () -> {
              try {
                for (int i = 0; i < FILES_AMOUNT; i++) {
                  transform.addResultFile(
                      new ResultFile(
                          0, new NonAccessibleFileObject(Integer.toString(i)), null, null));
                  assertDoesNotThrow(() -> Thread.sleep(1));
                }
              } finally {
                complete.set(true);
              }
            });

    filesProducer.start();
    try {
      while (!complete.get()) {
        for (Map.Entry<String, ResultFile> entry : transform.getResultFiles().entrySet()) {
          entry.getKey();
        }
      }
    } finally {
      filesProducer.join();
    }
  }

  @Test
  void outputRowMetasAreNotSharedAmongSeveralStreams() throws Exception {
    IRowSet rs1 = new SingleRowRowSet();
    IRowSet rs2 = new SingleRowRowSet();

    when(mockHelper.pipeline.isRunning()).thenReturn(true);
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setStopped(false);
    baseTransform.setRepartitioning(TransformPartitioningMeta.PARTITIONING_METHOD_NONE);
    baseTransform.setOutputRowSets(Arrays.asList(rs1, rs2));

    for (IRowSet rowSet : baseTransform.getOutputRowSets()) {
      assertNull(rowSet.getRowMeta(), "RowMeta should be null, since no calls were done");
    }

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("string"));
    rowMeta.addValueMeta(new ValueMetaInteger("integer"));

    baseTransform.putRow(rowMeta, new Object[] {"a", 1});

    IRowMeta meta1 = rs1.getRowMeta();
    IRowMeta meta2 = rs2.getRowMeta();
    assertNotNull(meta1);
    assertNotNull(meta2);
    // content is same
    for (IValueMeta meta : meta1.getValueMetaList()) {
      assertTrue(meta2.exists(meta), meta.getName());
    }
    // whereas instances differ
    assertNotSame(meta1, meta2);
  }

  @Test
  void getRowWithRowHandler() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setRowHandler(rowHandler);
    baseTransform.getRow();
    verify(rowHandler, times(1)).getRow();
  }

  @Test
  void putRowWithRowHandler() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setRowHandler(rowHandler);

    IRowMeta iRowMeta = mock(IRowMeta.class);
    Object[] objects = {"foo", "bar"};
    baseTransform.putRow(iRowMeta, objects);
    verify(rowHandler, times(1)).putRow(iRowMeta, objects);
  }

  @Test
  void putErrorWithRowHandler() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setRowHandler(rowHandler);
    IRowMeta iRowMeta = mock(IRowMeta.class);
    Object[] objects = {"foo", "bar"};
    baseTransform.putError(iRowMeta, objects, 3L, "desc", "field1,field2", "errorCode");
    verify(rowHandler, times(1))
        .putError(iRowMeta, objects, 3L, "desc", "field1,field2", "errorCode");
  }

  @Test
  void putErrorStopsPipelineWhenErrorRowSetUnavailable() throws HopException {
    TransformMeta targetMeta = mock(TransformMeta.class);
    when(targetMeta.getName()).thenReturn("Write to log error");
    TransformErrorMeta errorMeta = new TransformErrorMeta(mockHelper.transformMeta, targetMeta);
    errorMeta.setEnabled(true);
    when(mockHelper.transformMeta.getTransformErrorMeta()).thenReturn(errorMeta);

    BaseTransform<ITransformMeta, ITransformData> base =
        spy(
            new BaseTransform<>(
                mockHelper.transformMeta,
                mockHelper.iTransformMeta,
                mockHelper.iTransformData,
                0,
                mockHelper.pipelineMeta,
                mockHelper.pipeline));

    IRowMeta iRowMeta = new RowMeta();
    Object[] objects = {"Bob", "Col"};
    base.putError(iRowMeta, objects, 1L, "PKIX path building failed", null, "Rest001");

    verify(base).stopAll();
    assertTrue(base.getErrors() > 0);
    // the rejected row went nowhere, so this one really is an error: it has to stay visible
    verify(mockHelper.iLogChannel).logError(anyString());
  }

  /**
   * A row that reaches the error handling hop was handled, not lost, and its description travels
   * with it as a field on the error stream. Logging that description wrote one line to the log for
   * every rejected row of a pipeline that was doing exactly what it was built to do (issue #8125),
   * so the engine writes nothing here at any level.
   */
  @Test
  void putErrorLogsNothingWhenTheRowReachesTheErrorHop() throws HopException {
    TransformMeta targetMeta = mock(TransformMeta.class);
    when(targetMeta.getName()).thenReturn("Error handler");
    TransformErrorMeta errorMeta = new TransformErrorMeta(mockHelper.transformMeta, targetMeta);
    errorMeta.setEnabled(true);
    errorMeta.setErrorDescriptionsValueName("errorDescription");
    when(mockHelper.transformMeta.getTransformErrorMeta()).thenReturn(errorMeta);
    when(mockHelper.transformMeta.isDoingErrorHandling()).thenReturn(true);

    BaseTransform<ITransformMeta, ITransformData> base =
        spy(
            new BaseTransform<>(
                mockHelper.transformMeta,
                mockHelper.iTransformMeta,
                mockHelper.iTransformData,
                0,
                mockHelper.pipelineMeta,
                mockHelper.pipeline));

    IRowSet errorRowSet = new QueueRowSet();
    errorRowSet.setThreadNameFromToCopy("BASE TRANSFORM", 0, "Error handler", 0);
    base.setOutputRowSets(new ArrayList<>(List.of(errorRowSet)));
    base.identifyErrorOutput();

    IRowMeta iRowMeta = new RowMeta();
    iRowMeta.addValueMeta(new ValueMetaString("name"));
    base.putError(iRowMeta, new Object[] {"Bob"}, 1L, "No lookup found", null, "DBL001");

    // the error row still carries the description down the error hop
    Object[] rejected = errorRowSet.getRow();
    assertNotNull(rejected);
    assertEquals("No lookup found", rejected[1]);
    assertEquals(1L, base.getLinesRejected());

    // ... and the pipeline neither fails nor writes a log line over it, at any level
    assertEquals(0L, base.getErrors());
    verify(base, never()).stopAll();
    verify(mockHelper.iLogChannel, never()).logError(anyString());
    verify(mockHelper.iLogChannel, never()).logDebug(anyString());
  }

  @Test
  void putGetFromPutToDefaultRowHandlerMethods() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    baseTransform.setRowHandler(rowHandlerWithDefaultMethods());

    IRowMeta iRowMeta = mock(IRowMeta.class);
    Object[] objects = {"foo", "bar"};

    UnsupportedOperationException putRowToException =
        assertThrows(
            UnsupportedOperationException.class,
            () -> baseTransform.putRowTo(iRowMeta, objects, new QueueRowSet()),
            "Expected default exception for putRowTo");
    assertTrue(putRowToException.getMessage().contains(this.getClass().getName()));
    UnsupportedOperationException getRowFromException =
        assertThrows(
            UnsupportedOperationException.class,
            () -> baseTransform.getRowFrom(new QueueRowSet()),
            "Expected default exception for getRowFrom");
    assertTrue(getRowFromException.getMessage().contains(this.getClass().getName()));
  }

  @Test
  void putRowToInvokesRowToListenersNotRowListeners() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaString("col"));
    Object[] row = {"value"};
    QueueRowSet rowSet = new QueueRowSet();

    IRowListener rowListener = mock(IRowListener.class);
    baseTransform.addRowListener(rowListener);

    final IRowSet[] receivedRowSet = new IRowSet[1];
    final Object[][] receivedRow = new Object[1][];
    baseTransform.addRowToListener(
        (meta, data, dest) -> {
          receivedRowSet[0] = dest;
          receivedRow[0] = data;
        });

    baseTransform.putRowTo(rowMeta, row, rowSet);

    assertSame(rowSet, receivedRowSet[0]);
    assertSame(row, receivedRow[0]);
    assertEquals(1L, baseTransform.getLinesWritten());
    verify(rowListener, never()).rowWrittenEvent(any(), any());
    verify(rowListener, never()).rowReadEvent(any(), any());
    verify(rowListener, never()).errorRowWrittenEvent(any(), any());
  }

  private IRowHandler rowHandlerWithDefaultMethods() {
    return new IRowHandler() {
      @Override
      public Object[] getRow() throws HopException {
        return new Object[0];
      }

      @Override
      public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
        // Do nothing
      }

      @Override
      public void putError(
          IRowMeta rowMeta,
          Object[] row,
          long nrErrors,
          String errorDescriptions,
          String fieldNames,
          String errorCodes)
          throws HopTransformException {
        // Do nothing
      }
    };
  }

  @Test
  void notEmptyFieldName() throws HopException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    assertNotNull(baseTransform);
    baseTransform.setRowHandler(rowHandler);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(ValueMetaFactory.createValueMeta("name", IValueMeta.TYPE_INTEGER));

    baseTransform.putRow(rowMeta, new Object[] {0});
  }

  @Test
  void nullFieldName() throws HopPluginException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);

    assertNotNull(baseTransform);
    baseTransform.setRowHandler(rowHandler);
    baseTransform.setAllowEmptyFieldNamesAndTypes(false);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(ValueMetaFactory.createValueMeta(null, IValueMeta.TYPE_INTEGER));

    assertThrows(
        HopTransformException.class, () -> baseTransform.putRow(rowMeta, new Object[] {0}));
  }

  @Test
  void emptyFieldName() throws HopPluginException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setRowHandler(rowHandler);
    baseTransform.setAllowEmptyFieldNamesAndTypes(false);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(ValueMetaFactory.createValueMeta("", IValueMeta.TYPE_INTEGER));

    assertThrows(
        HopTransformException.class, () -> baseTransform.putRow(rowMeta, new Object[] {0}));
  }

  @Test
  void blankFieldName() throws HopPluginException {
    BaseTransform<ITransformMeta, ITransformData> baseTransform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline);
    baseTransform.setRowHandler(rowHandler);
    baseTransform.setAllowEmptyFieldNamesAndTypes(false);

    IRowMeta rowMeta = new RowMeta();
    rowMeta.addValueMeta(ValueMetaFactory.createValueMeta("  ", IValueMeta.TYPE_INTEGER));

    assertThrows(
        HopTransformException.class, () -> baseTransform.putRow(rowMeta, new Object[] {0}));
  }

  @Test
  void blockingReadKeepsConfiguredWaitWithoutMitigation() throws HopException {
    final var pipeline = new LocalPipelineEngine();
    final var transform =
        spy(
            new BaseTransform<>(
                mockHelper.transformMeta,
                mockHelper.iTransformMeta,
                mockHelper.iTransformData,
                0,
                mockHelper.pipelineMeta,
                pipeline));
    doNothing().when(transform).waitUntilPipelineIsStarted();

    final var rowSet = spy(new BlockingRowSet(1));
    final var rowMeta = new RowMeta();
    rowMeta.addValueMeta(new ValueMetaInteger("sequence"));
    rowSet.setRowMeta(rowMeta);
    final Object[] row = {1L};
    final List<Long> waits = new ArrayList<>();
    doAnswer(
            call -> {
              waits.add(call.getArgument(0));
              return waits.size() < 3 ? null : row;
            })
        .when(rowSet)
        .getRowWait(anyLong(), eq(TimeUnit.MILLISECONDS));
    transform.setInputRowSets(List.of(rowSet));

    assertSame(row, transform.getRow());
    assertEquals(List.of(1L, 2L, 4L), waits);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void ordinaryInlineRowsPreserveHooksAndMetrics(boolean measureVolume) throws HopException {
    final var pipeline = spy(new LocalPipelineEngine());
    pipeline.setRunning(true);
    pipeline.setVariable(Const.HOP_METRIC_DATA_VOLUME, measureVolume ? "Y" : "N");
    doReturn(true).when(pipeline).isSafeModeEnabled();
    final var transform =
        new BaseTransform<>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            pipeline);
    final var meta = new RowMeta();
    meta.addValueMeta(new ValueMetaInteger("sequence"));
    final Object[] row = {7L};
    final var input = mock(InlineTransformChain.Link.class);
    final var output = mock(InlineTransformChain.Link.class);
    final var inputBinding = new InlineRowSet();
    final var outputBinding = new InlineRowSet();
    inputBinding.setRowMeta(meta);
    transform.setInputRowSets(new ArrayList<>(List.of(inputBinding)));
    transform.setOutputRowSets(List.of(outputBinding));
    assertTrue(transform.init());
    transform.setAllowEmptyFieldNamesAndTypes(false);
    transform.bindInlineInput(input);
    transform.bindInlineOutput(output);
    when(input.binding()).thenReturn(inputBinding);
    when(input.read()).thenReturn(row).thenReturn(null);
    when(output.binding()).thenReturn(outputBinding);

    final var listener = mock(IRowListener.class);
    transform.addRowListener(listener);
    transform.setLinesRead(10L);
    transform.setLinesWritten(20L);
    assertSame(row, transform.getRow());
    assertSame(meta, transform.getInputRowMeta());
    assertEquals(11L, transform.getLinesRead());
    transform.putRow(meta, row);
    assertEquals(21L, transform.getLinesWritten());
    verify(listener).rowReadEvent(meta, row);
    verify(listener).rowWrittenEvent(meta, row);
    verify(output).deliver(any(IRowMeta.class), eq(row));
    verify(mockHelper.pipelineMeta)
        .checkRowMixingStatically(transform, mockHelper.transformMeta, null);
    assertEquals(
        measureVolume ? RowMeta.getRowSizeEstimateFromRow(row) : null, transform.getDataVolume());

    final var invalidMeta = new RowMeta();
    invalidMeta.addValueMeta(new ValueMetaInteger(" "));
    assertThrows(HopTransformException.class, () -> transform.putRow(invalidMeta, row));
    assertEquals(21L, transform.getLinesWritten());
    assertNull(transform.getRow());
    assertTrue(transform.getInputRowSets().isEmpty());
    assertEquals(11L, transform.getLinesRead());
    assertNotNull(transform.getFirstRowReadDate());
  }

  @Test
  void ordinaryInlineRowsDoNotBypassOverriddenRowHandlerGetter() throws HopException {
    final var handler = rowHandler;
    final var transform =
        new BaseTransform<ITransformMeta, ITransformData>(
            mockHelper.transformMeta,
            mockHelper.iTransformMeta,
            mockHelper.iTransformData,
            0,
            mockHelper.pipelineMeta,
            mockHelper.pipeline) {
          @Override
          public IRowHandler getRowHandler() {
            return handler;
          }
        };
    final var input = mock(InlineTransformChain.Link.class);
    final var output = mock(InlineTransformChain.Link.class);
    transform.bindInlineInput(input);
    transform.bindInlineOutput(output);

    final var meta = new RowMeta();
    final Object[] row = {};
    when(handler.getRow()).thenReturn(row);
    assertSame(row, transform.getRow());
    transform.putRow(meta, row);
    verify(handler).putRow(meta, row);
    verify(input, never()).read();
    verify(output, never()).deliver(any(), any());
  }

  @Test
  void testGetRowSafeModeEnabled() throws HopException {
    Pipeline pipelineMock = spy(new LocalPipelineEngine());
    when(pipelineMock.isSafeModeEnabled()).thenReturn(true);
    BaseTransform<ITransformMeta, ITransformData> baseTransformSpy =
        spy(
            new BaseTransform<>(
                mockHelper.transformMeta,
                mockHelper.iTransformMeta,
                mockHelper.iTransformData,
                0,
                mockHelper.pipelineMeta,
                pipelineMock));
    doNothing().when(baseTransformSpy).waitUntilPipelineIsStarted();

    BlockingRowSet rowSet = new BlockingRowSet(1);
    List<IValueMeta> valueMetaList =
        Arrays.asList(new ValueMetaInteger("x"), new ValueMetaString("a"));
    RowMeta rowMeta = new RowMeta();
    rowMeta.setValueMetaList(valueMetaList);
    final Object[] row = {};
    rowSet.putRow(rowMeta, row);

    baseTransformSpy.setInputRowSets(List.of(rowSet));
    doReturn(rowSet).when(baseTransformSpy).currentInputStream();

    baseTransformSpy.getRow();

    verify(mockHelper.pipelineMeta, times(1))
        .checkRowMixingStatically(any(IVariables.class), any(TransformMeta.class), eq(null));
  }
}
