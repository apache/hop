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

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystem;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

@ExtendWith(RestoreHopEnvironmentExtension.class)
class SpillingRowSetTest {

  @TempDir Path directory;

  private static IRowMeta rowMeta() {
    IRowMeta rm = new RowMeta();
    rm.addValueMeta(new ValueMetaInteger("ROWNR"));
    return rm;
  }

  @Test
  void memoryOnlyPathBehavesLikeBoundedQueue() {
    SpillingRowSet set = new SpillingRowSet(3);
    IRowMeta rm = rowMeta();

    assertTrue(set.putRow(rm, new Object[] {1L}));
    assertTrue(set.putRow(rm, new Object[] {2L}));
    assertTrue(set.size() > 0);
    assertFalse(set.hasSpilled());

    assertEquals(1L, set.getRowImmediate()[0]);
    assertEquals(2L, set.getRowImmediate()[0]);
    assertNull(set.getRowImmediate());
    assertEquals(0, set.size());
  }

  @Test
  void spillsWhenFullAndPreservesFifoOrder() {
    SpillingRowSet set = new SpillingRowSet(2);
    IRowMeta rm = rowMeta();

    for (long i = 1; i <= 5; i++) {
      assertTrue(set.putRow(rm, new Object[] {i}), "put " + i);
    }
    assertTrue(set.hasSpilled());
    // size() is a flow-control signal (mid when work pending), not pure memory count
    assertTrue(set.size() > 0);
    assertTrue(set.size() < 2, "must not report full or BaseTransform will sleep per row");
    assertEquals(3, set.getUnreadSpilled());

    set.setDone();

    for (long expected = 1; expected <= 5; expected++) {
      Object[] row = set.getRow();
      assertNotNull(row, "missing row " + expected);
      assertEquals(expected, row[0]);
    }
    assertNull(set.getRow());
  }

  @Test
  void clearDeletesState() {
    SpillingRowSet set = new SpillingRowSet(1);
    IRowMeta rm = rowMeta();
    assertTrue(set.putRow(rm, new Object[] {1L}));
    assertTrue(set.putRow(rm, new Object[] {2L}));
    assertTrue(set.hasSpilled());

    set.clear();
    assertEquals(0, set.size());
    assertEquals(0, set.getUnreadSpilled());
    assertFalse(set.isDone());
    assertNull(set.getRowImmediate());
  }

  @Test
  void doneWithEmptyReturnsNull() {
    SpillingRowSet set = new SpillingRowSet(2);
    set.setDone();
    assertNull(set.getRow());
  }

  @Test
  void sizeDoesNotAdvertiseFullWhileSpilling() {
    // BaseTransform uses size() >= 0.99 * capacity to Thread.sleep(0,1) before put.
    SpillingRowSet set = new SpillingRowSet(100);
    IRowMeta rm = rowMeta();
    for (long i = 0; i < 150; i++) {
      assertTrue(set.putRow(rm, new Object[] {i}));
    }
    assertTrue(set.hasSpilled());
    int upper = (int) (100 * 0.99);
    assertTrue(
        set.size() < upper,
        "size()=" + set.size() + " must stay below upper boundary " + upper + " while spilling");
    // Still not "empty" so consumer low-water sleep is avoided
    int lower = (int) (100 * 0.01);
    assertTrue(set.size() > lower, "size() must stay above lower boundary while work is pending");
    set.clear();
  }

  @Test
  void batchesAreBoundedAndPartialTailIsVisibleBeforeDone() throws Exception {
    final var set = new SpillingRowSet(1, directory.toString(), 2);
    final var meta = rowMeta();
    assertTrue(set.putRow(meta, new Object[] {1L}));
    final var reusable = new Object[] {2L};
    assertTrue(set.putRow(meta, reusable));
    reusable[0] = 99L;
    assertEquals(0, fileCount());
    assertTrue(set.putRow(meta, new Object[] {3L}));
    assertEquals(1, fileCount());
    assertTrue(set.putRow(meta, new Object[] {4L}));
    assertTrue(set.putRow(meta, new Object[] {5L}));
    assertEquals(2, fileCount());
    assertEquals(1L, set.getRowImmediate()[0]);
    assertEquals(2L, set.getRowImmediate()[0]);
    assertEquals(1, fileCount());
    assertTrue(set.putRow(meta, new Object[] {6L}));
    for (long expected = 3; expected <= 6; expected++) {
      assertEquals(expected, set.getRowImmediate()[0]);
    }
    assertFalse(set.isDone());
    assertEquals(0, set.getUnreadSpilled());
    assertEquals(0, fileCount());
    assertEquals(5, set.getSpilledRowCount());
    assertEquals(4, set.getPersistedRowCount());
    set.clear();
    assertEquals(5, set.getSpilledRowCount());
    assertTrue(set.putRow(meta, new Object[] {7L}));
    assertTrue(set.putRow(meta, new Object[] {8L}));
    assertEquals(6, set.getSpilledRowCount());
    set.clear();
  }

  @Test
  void producerConsumerAndCleanupCanUseSeparateThreadsWithRamVfs() throws Exception {
    try (final var folder = HopVfs.getFileObject("ram:///spill-test-" + UUID.randomUUID());
        final var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      folder.createFolder();
      final var set = new SpillingRowSet(1, folder.getName().getURI(), 2);
      final var meta = rowMeta();
      try {
        executor
            .submit(
                () -> {
                  for (long i = 1; i <= 4; i++) {
                    assertTrue(set.putRow(meta, new Object[] {i}));
                  }
                  set.setDone();
                })
            .get(5, TimeUnit.SECONDS);
        assertEquals(2, folder.getChildren().length);
        executor
            .submit(
                () -> {
                  for (long i = 1; i <= 4; i++) {
                    assertEquals(i, set.getRowImmediate()[0]);
                  }
                  assertNull(set.getRow());
                })
            .get(5, TimeUnit.SECONDS);
        assertEquals(0, folder.getChildren().length);

        set.clear();
        executor
            .submit(
                () -> {
                  assertTrue(set.putRow(meta, new Object[] {5L}));
                  assertTrue(set.putRow(meta, new Object[] {6L}));
                  set.setDone();
                })
            .get(5, TimeUnit.SECONDS);
        assertEquals(1, folder.getChildren().length);
        set.clear();
        assertEquals(0, folder.getChildren().length);
      } finally {
        set.clear();
        folder.delete();
      }
    }
  }

  @Test
  void interruptedClearDefersDeletionAndPreservesInterrupt() throws Exception {
    final var set = new SpillingRowSet(1, directory.toString(), 1);
    final var meta = rowMeta();
    assertTrue(set.putRow(meta, new Object[] {1L}));
    assertTrue(set.putRow(meta, new Object[] {2L}));
    assertEquals(1, fileCount());
    try (final var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      executor
          .submit(
              () -> {
                Thread.currentThread().interrupt();
                set.clear();
                assertTrue(Thread.currentThread().isInterrupted());
              })
          .get(5, TimeUnit.SECONDS);
    }
    assertEquals(1, fileCount());
    assertEquals(0, set.size());
    set.clear();
    assertEquals(0, fileCount());
  }

  @Test
  void failedDeletionIsRetriedOnClear() throws Exception {
    final var set = new SpillingRowSet(1, directory.toString(), 1);
    final var meta = rowMeta();
    assertTrue(set.putRow(meta, new Object[] {1L}));
    assertTrue(set.putRow(meta, new Object[] {2L}));
    final var segment = onlySegment();
    Files.delete(segment);
    Files.createDirectory(segment);
    final var blocker = Files.createFile(segment.resolve("sample"));
    set.clear();
    assertTrue(Files.exists(blocker));
    Files.delete(blocker);
    set.clear();
    assertEquals(0, fileCount());
  }

  @Test
  void outputCloseFailureIsTerminalAndTheUnpublishedFileIsCleanedUp() throws Exception {
    final var file = mock(FileObject.class);
    final var fileSystem = mock(FileSystem.class);
    final var name = mock(FileName.class);
    final var cleanupFile = mock(FileObject.class);
    final var output = mock(OutputStream.class);
    when(file.getFileSystem()).thenReturn(fileSystem);
    when(file.getName()).thenReturn(name);
    when(fileSystem.resolveFile(name)).thenReturn(cleanupFile);
    when(cleanupFile.delete()).thenReturn(true);
    doThrow(new IOException("synthetic close failure")).when(output).close();

    try (final var vfs = mockStatic(HopVfs.class)) {
      vfs.when(() -> HopVfs.createTempFile("spilling-rowset", ".tmp", "synthetic"))
          .thenReturn(file);
      vfs.when(() -> HopVfs.getOutputStream(file, false)).thenReturn(output);
      final var set = new SpillingRowSet(1, "synthetic", 1);
      final var meta = rowMeta();
      assertTrue(set.putRow(meta, new Object[] {1L}));
      assertThrows(IllegalStateException.class, () -> set.putRow(meta, new Object[] {2L}));
      verify(file).close();
      assertTrue(set.isDone());
      assertEquals(0, set.getSpilledRowCount());
      assertThrows(IllegalStateException.class, () -> set.putRow(meta, new Object[] {3L}));
      assertThrows(IllegalStateException.class, () -> set.getRowWait(1, TimeUnit.DAYS));
      verify(cleanupFile).delete();
      verify(cleanupFile).close();
      set.clear();
      assertFalse(set.isDone());
      assertTrue(set.putRow(meta, new Object[] {4L}));
    }
  }

  @Test
  void truncatedSegmentDoesNotPublishEvenTheFirstRowOfTheBatch() throws Exception {
    final var set = new SpillingRowSet(1, directory.toString(), 2);
    final var meta = rowMeta();
    for (long i = 1; i <= 3; i++) {
      assertTrue(set.putRow(meta, new Object[] {i}));
    }
    final var segment = onlySegment();
    final var contents = Files.readAllBytes(segment);
    Files.write(segment, Arrays.copyOf(contents, contents.length - 1));
    assertEquals(1L, set.getRowImmediate()[0]);
    assertThrows(IllegalStateException.class, set::getRowImmediate);
    assertTrue(set.isDone());
    assertThrows(IllegalStateException.class, () -> set.putRow(meta, new Object[] {4L}));
    assertEquals(2, set.getSpilledRowCount());
    set.clear();
    assertEquals(0, fileCount());
  }

  @Test
  void rejectsNonpositiveBatchSize() {
    assertThrows(IllegalArgumentException.class, () -> new SpillingRowSet(1, null, 0));
  }

  private long fileCount() throws IOException {
    try (final var files = Files.list(directory)) {
      return files.count();
    }
  }

  private Path onlySegment() throws IOException {
    try (final var files = Files.list(directory)) {
      final var paths = files.toList();
      assertEquals(1, paths.size());
      return paths.getFirst();
    }
  }
}
