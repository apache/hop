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

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystem;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.vfs.HopVfs;
import org.jspecify.annotations.NonNull;

/**
 * Bounded in-memory rowset that spills excess rows to temporary files instead of blocking the
 * producer when the memory capacity is full.
 *
 * <p>While the in-memory queue has room and no spill rows are pending, behaviour matches {@link
 * BlockingRowSet}. Otherwise {@link #putRow} serializes rows in bounded batches without waiting on
 * the consumer. A consumer catching up before completion drains the partial batch directly from
 * memory. {@link #size()} reports an occupancy signal for flow control.
 *
 * <p>Temp files are created under a configurable directory (default: {@code java.io.tmpdir}) via
 * {@link HopVfs}.
 */
public class SpillingRowSet extends BaseRowSet implements Comparable<IRowSet>, IRowSet {

  private static final int DEFAULT_BATCH_ROWS = 256;
  private static final int STREAM_BUFFER_BYTES = 65536;

  private final int capacity;
  private final String directory;
  private final int batchRows;
  private final int timeoutGet;
  private final Object lock = new Object();
  private final ArrayDeque<Object[]> memory;

  // All spill state is guarded by lock. No stream or FileObject survives a batch operation.
  private final ArrayDeque<SpillSegment> segments = new ArrayDeque<>();
  private final ArrayDeque<SpillFile> pendingDeletes = new ArrayDeque<>();
  private IRowMeta tailMeta;
  private int tailRows;
  private ByteArrayOutputStream tailBytes;
  private ArrayDeque<Object[]> readBatch = new ArrayDeque<>();
  private long unreadSpilled;
  private long spilledRowCount;
  private long persistedRowCount;
  private boolean hasSpilled;
  private IllegalStateException failure;

  public SpillingRowSet(int maxSize) {
    this(maxSize, null);
  }

  /**
   * @param maxSize in-memory capacity (same role as {@link BlockingRowSet})
   * @param directory spill directory; null or blank uses {@code java.io.tmpdir}
   */
  public SpillingRowSet(int maxSize, String directory) {
    this(maxSize, directory, DEFAULT_BATCH_ROWS);
  }

  /**
   * @param capacity in-memory capacity before spilling
   * @param directory spill directory; null or blank uses {@code java.io.tmpdir}
   * @param batchRows maximum rows staged, written or read in a single spill batch
   */
  public SpillingRowSet(int capacity, String directory, int batchRows) {
    if (capacity < 1) {
      throw new IllegalArgumentException("SpillingRowSet capacity must be >= 1");
    }
    if (batchRows < 1) {
      throw new IllegalArgumentException("SpillingRowSet batchRows must be >= 1");
    }
    this.capacity = capacity;
    this.batchRows = batchRows;
    this.directory =
        (directory == null || directory.isBlank())
            ? System.getProperty("java.io.tmpdir")
            : directory;
    this.memory = new ArrayDeque<>(Math.min(capacity, 1024));
    this.timeoutGet =
        Const.toInt(System.getProperty(Const.HOP_ROWSET_GET_TIMEOUT), Const.TIMEOUT_GET_MILLIS);
  }

  @Override
  public boolean putRow(IRowMeta rowMeta, Object[] rowData) {
    return putRowWait(rowMeta, rowData, 0, TimeUnit.MILLISECONDS);
  }

  @Override
  public boolean putRowWait(IRowMeta rowMeta, Object[] rowData, long time, TimeUnit tu) {
    if (rowMeta == null || rowData == null) {
      return false;
    }
    synchronized (lock) {
      retryDeletes(1);
      if (failure != null) {
        throw failure;
      }
      if (Thread.currentThread().isInterrupted()) {
        return false;
      }
      try {
        this.rowMeta = rowMeta;
        if (unreadSpilled == 0 && memory.size() < capacity) {
          memory.addLast(rowData);
        } else {
          if (tailMeta != rowMeta) {
            sealTail();
            tailMeta = rowMeta;
            tailBytes = new ByteArrayOutputStream();
          }
          // Serialize now, so a caller can reuse its overflow row array after putRow returns.
          rowMeta.writeData(new DataOutputStream(tailBytes), rowData);
          if (++tailRows == batchRows) {
            sealTail();
          }
          unreadSpilled++;
          spilledRowCount++;
          hasSpilled = true;
        }
        lock.notifyAll();
        return true;
      } catch (Exception e) {
        throw failSpill(e);
      }
    }
  }

  @Override
  public Object[] getRow() {
    return getRowWait(timeoutGet, TimeUnit.MILLISECONDS);
  }

  @Override
  public Object[] getRowImmediate() {
    synchronized (lock) {
      return takeAvailable();
    }
  }

  @Override
  public Object[] getRowWait(long timeout, TimeUnit tu) {
    long deadlineNanos = System.nanoTime() + tu.toNanos(timeout);
    synchronized (lock) {
      while (true) {
        final var row = takeAvailable();
        if (row != null) {
          return row;
        }
        if (isDone() || Thread.currentThread().isInterrupted()) {
          return null;
        }
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) {
          return null;
        }
        try {
          long ms = remaining / 1_000_000L;
          int ns = (int) (remaining % 1_000_000L);
          lock.wait(ms, ns);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return null;
        }
      }
    }
  }

  /**
   * Reported occupancy for transform flow-control heuristics (not pure in-memory depth).
   *
   * <p>The classic pipeline engine sleeps 1 ms ({@code Thread.sleep(1)}) when {@code size() >= 99%}
   * of the rowset capacity (producer) or {@code size() <= 1%} (consumer). If we reported a full
   * memory buffer while spilling (put is non-blocking), every put would sleep ~1 ms — near-zero
   * CPU/disk and catastrophic throughput. Likewise, reporting {@code 0} while rows still sit only
   * on disk would make the consumer sleep on every get.
   *
   * <p>So when there is pending work we advertise a mid-level size (neither "full" nor "empty").
   * When idle we report {@code 0}.
   */
  @Override
  public int size() {
    synchronized (lock) {
      if (memory.isEmpty() && unreadSpilled == 0) {
        return 0;
      }
      // Stay strictly below upperBufferBoundary (0.99 * capacity) and above lower (0.01 * capacity)
      // for typical capacities so BaseTransform does not inject per-row sleeps.
      int mid = Math.max(1, capacity / 2);
      if (unreadSpilled == 0 && memory.size() < mid) {
        return memory.size();
      }
      return mid;
    }
  }

  @Override
  public void setDone() {
    synchronized (lock) {
      try {
        retryDeletes(1);
        if (failure == null && !Thread.currentThread().isInterrupted()) {
          sealTail();
        }
      } catch (Exception e) {
        throw failSpill(e);
      } finally {
        super.setDone();
        lock.notifyAll();
      }
    }
  }

  @Override
  public void clear() {
    synchronized (lock) {
      discardRows();
      retryDeletes(pendingDeletes.size());
      failure = null;
      hasSpilled = false;
      done.set(false);
      lock.notifyAll();
    }
  }

  @Override
  public boolean isBlocking() {
    return true;
  }

  /**
   * Returns the cumulative number of accepted rows routed through spill storage, including staged
   * rows. Reading rows or clearing the row set does not reset this count.
   */
  public long getSpilledRowCount() {
    synchronized (lock) {
      return spilledRowCount;
    }
  }

  /** Rows in successfully closed VFS segments, excluding batches drained from memory. */
  public long getPersistedRowCount() {
    synchronized (lock) {
      return persistedRowCount;
    }
  }

  /** For tests: unread rows routed through spill storage. */
  long getUnreadSpilled() {
    synchronized (lock) {
      return unreadSpilled;
    }
  }

  boolean hasSpilled() {
    synchronized (lock) {
      return hasSpilled;
    }
  }

  private Object[] takeAvailable() {
    retryDeletes(1);
    if (failure != null) {
      throw failure;
    }
    if (Thread.currentThread().isInterrupted()) {
      return null;
    }
    final var row = memory.pollFirst();
    if (row != null || unreadSpilled == 0) {
      return row;
    }
    try {
      if (readBatch.isEmpty()) {
        if (segments.isEmpty()) {
          try (final var input =
              new DataInputStream(new ByteArrayInputStream(tailBytes.toByteArray()))) {
            for (int i = 0; i < tailRows; i++) {
              readBatch.addLast(tailMeta.readData(input));
            }
          }
          resetTail();
        } else {
          readNextSegment();
        }
      }
      if (Thread.currentThread().isInterrupted()) {
        return null;
      }
      unreadSpilled--;
      return readBatch.removeFirst();
    } catch (Exception e) {
      throw failSpill(e);
    }
  }

  private void sealTail() throws HopFileException, IOException {
    if (tailRows == 0) {
      return;
    }
    final SpillFile location;
    try (final var file = HopVfs.createTempFile("spilling-rowset", ".tmp", directory)) {
      location = new SpillFile(file.getFileSystem(), file.getName());
      // Register before opening: even a failed open/write/close may have created a file.
      pendingDeletes.addLast(location);
      ShutdownCleanup.FILES.add(location);
      try (final var output =
          new BufferedOutputStream(HopVfs.getOutputStream(file, false), STREAM_BUFFER_BYTES)) {
        tailBytes.writeTo(output);
      }
    }
    // Publish only after both the output stream and the FileObject successfully close.
    segments.addLast(new SpillSegment(location, tailMeta, tailRows));
    persistedRowCount += tailRows;
    pendingDeletes.removeLast();
    resetTail();
  }

  private void readNextSegment() throws IOException, HopFileException {
    final var segment = segments.getFirst();
    final var rows = new ArrayDeque<Object[]>(segment.rows());
    try (final var file = segment.location().resolve();
        final var input =
            new DataInputStream(
                new BufferedInputStream(HopVfs.getInputStream(file), STREAM_BUFFER_BYTES))) {
      for (int i = 0; i < segment.rows(); i++) {
        rows.addLast(segment.meta().readData(input));
      }
    }
    readBatch = rows;
    segments.removeFirst();
    deleteOrDefer(segment.location());
  }

  private void resetTail() {
    tailMeta = null;
    tailRows = 0;
    tailBytes = null;
  }

  private void discardRows() {
    memory.clear();
    readBatch.clear();
    resetTail();
    while (!segments.isEmpty()) {
      pendingDeletes.addLast(segments.removeFirst().location());
    }
    unreadSpilled = 0;
  }

  private IllegalStateException failSpill(Exception error) {
    failure =
        new IllegalStateException("Could not store or read a spill batch on " + getName(), error);
    discardRows();
    retryDeletes(pendingDeletes.size());
    super.setDone();
    lock.notifyAll();
    return failure;
  }

  private void retryDeletes(int limit) {
    for (int i = 0;
        i < limit && !pendingDeletes.isEmpty() && !Thread.currentThread().isInterrupted();
        i++) {
      deleteOrDefer(pendingDeletes.removeFirst());
    }
  }

  private void deleteOrDefer(SpillFile location) {
    if (Thread.currentThread().isInterrupted() || !deleteSpillFile(location)) {
      pendingDeletes.addLast(location);
    }
  }

  private static boolean deleteSpillFile(SpillFile location) {
    try (final var file = location.resolve()) {
      if (!file.delete() && file.exists()) {
        return false;
      }
    } catch (Exception e) {
      return false;
    }
    ShutdownCleanup.FILES.remove(location);
    return true;
  }

  @Override
  public int compareTo(@NonNull IRowSet rowSet) {
    return super.compareTo(rowSet);
  }

  private record SpillSegment(SpillFile location, IRowMeta meta, int rows) {}

  // Keep the original file system (including its options and namespace), not a live FileObject
  // or a URI that might resolve differently on a consumer or shutdown thread.
  private record SpillFile(FileSystem fileSystem, FileName name) {
    FileObject resolve() throws FileSystemException {
      return fileSystem.resolveFile(name);
    }
  }

  private static final class ShutdownCleanup {
    private static final Set<SpillFile> FILES = ConcurrentHashMap.newKeySet();

    static {
      Runtime.getRuntime()
          .addShutdownHook(
              Thread.ofPlatform()
                  .name("spilling-rowset-cleanup")
                  .inheritInheritableThreadLocals(false)
                  .unstarted(() -> FILES.forEach(SpillingRowSet::deleteSpillFile)));
    }
  }
}
