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
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystem;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.commons.vfs2.provider.local.LocalFileName;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaInternetAddress;
import org.apache.hop.core.row.value.ValueMetaJson;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.core.vfs.HopVfs;
import org.jspecify.annotations.NonNull;

/**
 * Bounded in-memory rowset that spills excess rows to temporary files instead of blocking the
 * producer when the memory capacity is full.
 *
 * <p>While the in-memory queue has room and no spill rows are pending, behaviour matches {@link
 * BlockingRowSet}. Otherwise {@link #putRow} serializes rows in bounded batches without waiting on
 * the consumer. A consumer catching up drains the partial batch directly from memory, including
 * after completion. {@link #size()} reports an occupancy signal for flow control.
 *
 * <p>Temp files are created under a configurable directory (default: {@code java.io.tmpdir}) via
 * {@link HopVfs}.
 */
public class SpillingRowSet extends BaseRowSet implements Comparable<IRowSet>, IRowSet {

  private static final int DEFAULT_BATCH_ROWS = 4096;
  // Switch to VFS at this target, even mid-row. This is not a row or segment size limit.
  private static final int TARGET_BATCH_BYTES = 1024 * 1024;
  private static final int STAGING_BLOCK_BYTES = 8192;
  private static final int STREAM_BUFFER_BYTES = 65536;
  private static final Set<Class<? extends IValueMeta>> BUILTIN_SPILL_CODECS =
      Set.of(
          ValueMetaBigNumber.class,
          ValueMetaBinary.class,
          ValueMetaBoolean.class,
          ValueMetaDate.class,
          ValueMetaInteger.class,
          ValueMetaInternetAddress.class,
          ValueMetaJson.class,
          ValueMetaNumber.class,
          ValueMetaString.class,
          ValueMetaTimestamp.class);

  private final int capacity;
  private final String directory;
  private final int batchRows;
  private final int timeoutGet;
  private final Object lock = new Object();
  private final ArrayDeque<Object[]> memory;

  // All spill state is guarded by lock. No stream or FileObject survives a batch operation.
  private final ArrayDeque<SpillSegment> segments = new ArrayDeque<>();
  private final ArrayDeque<SpillFile> pendingDeletes = new ArrayDeque<>();
  private IRowMeta tailSourceMeta;
  private IRowMeta tailMeta;
  private int tailRows;
  private ArrayDeque<Object[]> nativeTail;
  private int nativeBytes;
  private final StagedBytes tailBytes = new StagedBytes();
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
    this(capacity, directory, batchRows, false);
  }

  // Only adaptive relief opts in; public writers retain their existing codec semantics.
  SpillingRowSet(int capacity, String directory, int batchRows, boolean deferSerialization) {
    nativeTail = deferSerialization ? new ArrayDeque<>() : null;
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
      if (failure != null) {
        throw failure;
      }
      // Do not reject a row or pass a pending interrupt to an interruptible VFS provider.
      final boolean interrupted = Thread.interrupted();
      try {
        retryDeletes(1);
        this.rowMeta = rowMeta;
        if (unreadSpilled == 0 && memory.size() < capacity) {
          memory.addLast(rowData);
        } else {
          if (tailMeta == null || !canShareBatch(tailMeta, rowMeta, tailSourceMeta == rowMeta)) {
            sealTail();
            tailSourceMeta = rowMeta;
            tailMeta = snapshotDecoder(rowMeta);
          }
          appendTail(rowMeta, rowData);
          unreadSpilled++;
          spilledRowCount++;
          hasSpilled = true;
        }
        lock.notifyAll();
        return true;
      } catch (Exception e) {
        throw failSpill(e);
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  private void appendTail(final IRowMeta meta, final Object[] row)
      throws IOException, HopFileException {
    if (tryAppendNative(row)) {
      return;
    }
    // A public caller may reuse the array. Custom codecs and wide values also encode immediately.
    final SpillFile location;
    try (final var writer = new SpillWriter()) {
      final var output = new DataOutputStream(writer.stream);
      if (nativeTail != null && !nativeTail.isEmpty()) {
        encodeNativeTail(output);
      }
      meta.writeData(output, row);
      location = writer.finish(tailRows + 1 == batchRows);
    }
    tailRows++;
    if (location != null) {
      publishTail(location);
    }
  }

  private boolean tryAppendNative(final Object[] row) throws IOException, HopFileException {
    if (nativeTail == null
        || (tailRows != 0 && nativeTail.isEmpty())
        || tailMeta.getClass() != RowMeta.class) {
      return false;
    }
    final int fields = tailMeta.size();
    if (row.length < fields || fields > 1024) {
      return false;
    }

    // Another hop may share the array. Validate the copy, and ignore spare slots like RowMeta does.
    final var snapshot = Arrays.copyOf(row, fields, Object[].class);
    final int bytes = nativeSize(snapshot);
    if (bytes == 0) {
      return false;
    }
    nativeTail.addLast(snapshot);
    nativeBytes += bytes;
    if (++tailRows == batchRows || nativeBytes >= TARGET_BATCH_BYTES) {
      sealTail();
    }
    return true;
  }

  // Conservative retained-size estimate for canonical, immutable values only.
  private int nativeSize(final Object[] row) {
    long bytes = 48L + 8L * row.length;
    for (int i = 0; i < row.length; i++) {
      final var field = tailMeta.getValueMeta(i);
      if (field.getStorageType() != IValueMeta.STORAGE_TYPE_NORMAL) {
        return 0;
      }
      final var type = field.getClass();
      final var value = row[i];
      if (type == ValueMetaString.class && value instanceof String text) {
        bytes += 64L + 2L * text.length();
      } else if ((type == ValueMetaInteger.class && value instanceof Long)
          || (type == ValueMetaNumber.class && value instanceof Double)
          || (type == ValueMetaBoolean.class && value instanceof Boolean)) {
        bytes += 32;
      } else {
        return 0;
      }
    }
    return bytes <= STAGING_BLOCK_BYTES ? (int) bytes : 0;
  }

  private void encodeNativeTail(final DataOutputStream output) throws HopFileException {
    for (final var row : nativeTail) {
      tailMeta.writeData(output, row);
    }
    nativeTail.clear();
    nativeBytes = 0;
  }

  private static IRowMeta snapshotDecoder(IRowMeta meta) {
    if (meta.getClass() != RowMeta.class) {
      // An arbitrary RowMeta implementation may encode state in the original instance.
      return meta;
    }
    final var fields = new ArrayList<IValueMeta>();
    for (final var value : meta.getValueMetaList()) {
      fields.add(BUILTIN_SPILL_CODECS.contains(value.getClass()) ? value.clone() : value);
    }
    final var snapshot = new RowMeta();
    snapshot.setValueMetaList(fields);
    return snapshot;
  }

  private static boolean canShareBatch(IRowMeta decoder, IRowMeta next, boolean sameSource) {
    if (decoder.getClass() != RowMeta.class || next.getClass() != RowMeta.class) {
      return sameSource;
    }
    if (decoder.size() != next.size()) {
      return false;
    }
    for (int i = 0; i < decoder.size(); i++) {
      final var saved = decoder.getValueMeta(i);
      final var current = next.getValueMeta(i);
      if (!BUILTIN_SPILL_CODECS.contains(saved.getClass())) {
        if (!sameSource || saved != current) {
          return false;
        }
      } else if (saved.getClass() != current.getClass()
          || saved.getType() != current.getType()
          || saved.getStorageType() != current.getStorageType()
          || (!sameSource
              && (saved.getStorageType() != IValueMeta.STORAGE_TYPE_NORMAL
                  || !saved.equals(current)))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public Object[] getRow() {
    return getRowWait(timeoutGet, TimeUnit.MILLISECONDS);
  }

  @Override
  public Object[] getRowImmediate() {
    return getRowWait(0, TimeUnit.NANOSECONDS);
  }

  @Override
  public Object[] getRowWait(long timeout, TimeUnit tu) {
    long deadlineNanos = System.nanoTime() + tu.toNanos(timeout);
    boolean interrupted = false;
    try {
      synchronized (lock) {
        while (true) {
          interrupted |= Thread.interrupted();
          final var row = takeAvailable();
          if (row != null || isDone()) {
            return row;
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
            interrupted = true;
          }
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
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
      // Both tail representations are readable. Completion must not introduce new spill I/O.
      super.setDone();
      lock.notifyAll();
    }
  }

  @Override
  public void clear() {
    synchronized (lock) {
      final boolean interrupted = Thread.interrupted();
      try {
        discardRows();
        retryDeletes(pendingDeletes.size());
        failure = null;
        hasSpilled = false;
        done.set(false);
        lock.notifyAll();
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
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
    final var row = memory.pollFirst();
    if (row != null || unreadSpilled == 0) {
      return row;
    }
    try {
      if (readBatch.isEmpty()) {
        if (!segments.isEmpty()) {
          readNextSegment();
        } else if (nativeTail != null && !nativeTail.isEmpty()) {
          // Detach the entire batch so later writes cannot force its unread rows to disk.
          final var empty = readBatch;
          readBatch = nativeTail;
          nativeTail = empty;
          resetTail();
        } else {
          try (final var input = new DataInputStream(tailBytes.openInput())) {
            for (int i = 0; i < tailRows; i++) {
              readBatch.addLast(tailMeta.readData(input));
            }
          }
          resetTail();
        }
      }
      unreadSpilled--;
      return readBatch.removeFirst();
    } catch (Exception e) {
      throw failSpill(e);
    }
  }

  private void sealTail() throws IOException, HopFileException {
    if (tailRows == 0) {
      return;
    }
    final SpillFile location;
    try (final var writer = new SpillWriter()) {
      if (nativeTail != null && !nativeTail.isEmpty()) {
        encodeNativeTail(new DataOutputStream(writer.diskOutput()));
      }
      location = writer.finish(true);
    }
    publishTail(location);
  }

  private void publishTail(SpillFile location) {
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
    tailSourceMeta = null;
    tailMeta = null;
    tailRows = 0;
    if (nativeTail != null) {
      nativeTail.clear();
      nativeBytes = 0;
    }
    tailBytes.clear();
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
    final boolean interrupted = Thread.interrupted();
    try {
      retryDeletes(pendingDeletes.size());
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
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
    if (location.nativePath() != null) {
      ShutdownCleanup.PATHS.remove(location.nativePath());
    }
    return true;
  }

  private static Path nativePath(FileObject file) {
    if (file instanceof LocalFile && file.getName() instanceof LocalFileName name) {
      try {
        // Use the same decoded native path as LocalFile (including a Windows drive or UNC root).
        return Path.of(name.getRootFile() + name.getPathDecoded());
      } catch (FileSystemException | RuntimeException ignored) {
        // Shutdown cleanup is best effort; runtime cleanup still uses the original provider.
      }
    }
    return null;
  }

  @Override
  public int compareTo(@NonNull IRowSet rowSet) {
    return super.compareTo(rowSet);
  }

  /** One put/seal operation owns the VFS handles; only completed segments are published. */
  private final class SpillWriter implements AutoCloseable {
    private FileObject file;
    private SpillFile location;
    private OutputStream rawOutput;
    private BufferedOutputStream output;
    private IOException writeFailure;

    // Codecs receive a fresh DataOutputStream per row. As with memory-only staging, flushing or
    // closing that stream does not finalize the batch.
    private final OutputStream stream =
        new OutputStream() {
          @Override
          public void write(int value) throws IOException {
            checkWriteFailure();
            if (file == null && tailBytes.size < TARGET_BATCH_BYTES - 1) {
              tailBytes.write(value);
            } else {
              try {
                diskOutput().write(value);
              } catch (IOException e) {
                writeFailure = e;
                throw e;
              }
            }
          }

          @Override
          public void write(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            checkWriteFailure();
            if (file == null && length < TARGET_BATCH_BYTES - tailBytes.size) {
              tailBytes.write(bytes, offset, length);
            } else {
              try {
                diskOutput().write(bytes, offset, length);
              } catch (IOException e) {
                writeFailure = e;
                throw e;
              }
            }
          }
        };

    private void checkWriteFailure() throws IOException {
      // Do not publish a partial segment even if a custom codec caught a VFS write failure.
      if (writeFailure != null) {
        throw new IOException("Spill output previously failed", writeFailure);
      }
    }

    private BufferedOutputStream diskOutput() throws IOException {
      if (output == null) {
        try {
          file = HopVfs.createTempFile("spilling-rowset", ".tmp", directory);
          location = new SpillFile(file.getFileSystem(), file.getName(), nativePath(file));
          pendingDeletes.addLast(location);
          if (location.nativePath() != null) {
            ShutdownCleanup.register(location.nativePath());
          }
          rawOutput = HopVfs.getOutputStream(file, false);
        } catch (HopFileException e) {
          throw new IOException("Could not open spill output", e);
        }
        output = new BufferedOutputStream(rawOutput, STREAM_BUFFER_BYTES);
        tailBytes.writeTo(output);
        tailBytes.clear();
      }
      return output;
    }

    private SpillFile finish(boolean forceSpill) throws IOException {
      checkWriteFailure();
      if (!forceSpill && file == null) {
        return null;
      }
      diskOutput().flush();
      return location;
    }

    @Override
    public void close() throws IOException {
      if (file == null) {
        return;
      }
      final var spillFile = file;
      final boolean interrupted = Thread.interrupted();
      try (spillFile) {
        if (rawOutput != null) {
          // Only finish() flushes buffered bytes; do not retry failed writes while aborting.
          rawOutput.close();
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  /** Fixed-size blocks avoid both growing a backing array and copying the staged tail on read. */
  private static final class StagedBytes {
    private final ArrayList<byte[]> blocks = new ArrayList<>();
    private int size;

    private byte[] writableBlock(int offset) {
      if (offset == 0) {
        blocks.add(new byte[STAGING_BLOCK_BYTES]);
      }
      return blocks.getLast();
    }

    private void write(int value) {
      final int offset = size % STAGING_BLOCK_BYTES;
      writableBlock(offset)[offset] = (byte) value;
      size++;
    }

    private void write(byte[] bytes, int offset, int length) {
      while (length > 0) {
        final int blockOffset = size % STAGING_BLOCK_BYTES;
        final int count = Math.min(length, STAGING_BLOCK_BYTES - blockOffset);
        System.arraycopy(bytes, offset, writableBlock(blockOffset), blockOffset, count);
        size += count;
        offset += count;
        length -= count;
      }
    }

    private void writeTo(OutputStream output) throws IOException {
      int remaining = size;
      for (final var block : blocks) {
        final int count = Math.min(remaining, STAGING_BLOCK_BYTES);
        output.write(block, 0, count);
        remaining -= count;
      }
    }

    private InputStream openInput() {
      // Match the old in-memory input's mark/reset and available behavior for custom codecs.
      return new InputStream() {
        private int position;
        private int mark;

        @Override
        public int read() {
          if (position == size) {
            return -1;
          }
          final int index = position++;
          return blocks.get(index / STAGING_BLOCK_BYTES)[index % STAGING_BLOCK_BYTES] & 0xff;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) {
          Objects.checkFromIndexSize(offset, length, bytes.length);
          if (position == size) {
            return -1;
          }
          final int end = position + Math.min(length, available());
          final int total = end - position;
          while (position < end) {
            final int blockOffset = position % STAGING_BLOCK_BYTES;
            final int count = Math.min(end - position, STAGING_BLOCK_BYTES - blockOffset);
            System.arraycopy(
                blocks.get(position / STAGING_BLOCK_BYTES), blockOffset, bytes, offset, count);
            position += count;
            offset += count;
          }
          return total;
        }

        @Override
        public int available() {
          return size - position;
        }

        @Override
        public long skip(long length) {
          final int count = (int) Math.min(Math.max(0L, length), available());
          position += count;
          return count;
        }

        @Override
        public boolean markSupported() {
          return true;
        }

        @Override
        public void mark(int readLimit) {
          mark = position;
        }

        @Override
        public void reset() {
          position = mark;
        }
      };
    }

    private void clear() {
      size = 0;
      blocks.clear();
    }
  }

  private record SpillSegment(SpillFile location, IRowMeta meta, int rows) {}

  // Keep the original file system (including its options and namespace), not a live FileObject
  // or a URI that might resolve differently on a consumer or shutdown thread.
  private record SpillFile(FileSystem fileSystem, FileName name, Path nativePath) {
    FileObject resolve() throws FileSystemException {
      return fileSystem.resolveFile(name);
    }
  }

  private static final class ShutdownCleanup {
    private static final int MAX_PATHS = 4096;
    private static final Set<Path> PATHS = ConcurrentHashMap.newKeySet();

    static {
      final var hook =
          Thread.ofPlatform()
              .name("spilling-rowset-cleanup")
              .inheritInheritableThreadLocals(false)
              .unstarted(ShutdownCleanup::run);
      hook.setContextClassLoader(null);
      Runtime.getRuntime().addShutdownHook(hook);
    }

    private static synchronized void register(Path path) {
      if (PATHS.size() < MAX_PATHS) {
        PATHS.add(path);
      }
    }

    private static void run() {
      // Even native paths can be on a stalled filesystem; don't make JVM exit wait for I/O.
      final var worker =
          Thread.ofPlatform()
              .daemon()
              .start(
                  () -> {
                    for (final var path : PATHS) {
                      try {
                        Files.deleteIfExists(path);
                      } catch (IOException | SecurityException ignored) {
                        // Best effort, without re-entering VFS or retaining any provider state.
                      }
                    }
                  });
      try {
        worker.join(1000);
      } catch (InterruptedException ignored) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
