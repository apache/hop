/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.core;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import lombok.Getter;
import org.apache.hop.core.row.IRowMeta;

/**
 * Candidate physical hop. Writers always use the original bounded queue, including its MPSC
 * reservation and signalling protocol. A confirmed cycle or a stalled reader can move a prefix out
 * of that queue. There is never a choice between two write destinations, even during activation.
 */
public final class AdaptiveRowSet extends BaseRowSet {
  private static final Object TAGGED_ROW = new Object();

  // Same HOP_ROWSET_PUT_TIMEOUT property, but a shorter default lets full adaptive queues
  // recheck cycles in time to spill. Shorter waits increase wakeups and CPU under sustained
  // backpressure.
  private static final int DEFAULT_PUT_TIMEOUT_MILLIS = 15;

  private final IRowSet queue;
  private final int timeoutPut;
  private final int capacity;
  private final int lowWaterRows;
  private final String directory;
  private final Limits limits;
  private final ReentrantLock transfer = new ReentrantLock();
  private final Object schemaLock = new Object();
  // The first accepted schema is implicit in untagged rows until a quiescent clear.
  private volatile IRowMeta plainMeta;
  // This is a row-set-level hint, not a per-row decoder.
  private volatile IRowMeta reportedMeta;
  // Consumers, transfers, and cleanup share this dequeue slot. Transforms may hand off
  // consumption to a helper thread, so ownership lasts for one dequeue, not the whole run.
  // Keep the per-read write away from producer state on typical 64-byte cache lines.
  // Padding is only a performance hint; correctness does not depend on JVM layout.
  private static final int OWNER_SLOT = 64 / Integer.BYTES;
  private final AtomicIntegerArray dequeueOwned = new AtomicIntegerArray(2 * OWNER_SLOT + 1);
  private volatile SpillingRowSet prefix;
  private volatile boolean closed;
  @Getter private volatile long relievedRows;
  private volatile int remaining;
  // SpillingRowSet.size() is a throttling hint, not an occupancy counter.
  private volatile long overflow;

  public record Limits(int batchRows, int maxRows, int creditRows, int lowWaterPercent) {
    public Limits {
      if (batchRows <= 0
          || maxRows < 0
          || creditRows < 0
          || lowWaterPercent < 0
          || lowWaterPercent >= 100) {
        throw new IllegalArgumentException(
            "Expected a positive spill batch size, non-negative max and credit rows, "
                + "and low water between 0 and 99 percent");
      }
    }
  }

  public AdaptiveRowSet(int capacity, boolean lockFree, String directory, Limits limits) {
    this.capacity = capacity;
    this.lowWaterRows = (int) ((long) capacity * limits.lowWaterPercent() / 100);
    this.directory = directory;
    this.limits = limits;
    timeoutPut =
        Const.toInt(System.getProperty(Const.HOP_ROWSET_PUT_TIMEOUT), DEFAULT_PUT_TIMEOUT_MILLIS);
    queue = lockFree ? new LockFreeRowSet(capacity) : new BlockingRowSet(capacity);
  }

  LockFreeRowSet wakeTarget() {
    return queue instanceof LockFreeRowSet ring ? ring : null;
  }

  @Override
  public boolean needsThrottling() {
    return queue.needsThrottling();
  }

  public boolean isFull() {
    return !closed && !isDone() && queue.size() >= capacity;
  }

  public boolean hasReliefCredit() {
    return remaining > 0;
  }

  /** A finite grant is consumed only while the original queue remains under pressure. */
  public boolean relieve(boolean confirmed) {
    return relieve(confirmed, confirmed);
  }

  /**
   * Let the reader grant relief while it is stalled on another input, even when the writer cannot
   * participate in cycle detection. A speculative grant must not fail the pipeline at the overflow
   * cap.
   */
  public boolean relieveStalledReader() {
    return relieve(true, false);
  }

  private boolean relieve(boolean grant, boolean failAtLimit) {
    if (!transfer.tryLock()) {
      return false;
    }
    try {
      if (!tryAcquireDequeue()) {
        return false;
      }
      try {
        if (!isFull()) {
          return false;
        }
        if (remaining == 0) {
          if (!grant) {
            return false;
          }
          remaining = limits.creditRows() == 0 ? capacity : limits.creditRows();
        }
        final long room = limits.maxRows() == 0 ? capacity : limits.maxRows() - overflow;
        if (room <= 0) {
          remaining = 0;
          if (failAtLimit) {
            throw new IllegalStateException(
                "Buffer cycle overflow limit reached on "
                    + getName()
                    + ": buffer_deadlock_max_rows="
                    + limits.maxRows());
          }
          return false;
        }
        if (prefix == null) {
          final var storage = new SpillingRowSet(1, directory, limits.batchRows(), true);
          storage.setThreadNameFromToCopy(
              getOriginTransformName(), getOriginTransformCopy(),
              getDestinationTransformName(), getDestinationTransformCopy());
          prefix = storage;
        }
        final int count = (int) Math.min(room, Math.min(remaining, capacity));
        for (int i = 0; i < count; i++) {
          if (closed) {
            return i > 0;
          }
          Object[] row = queue.getRowImmediate();
          if (row == null) {
            // A ring producer can reserve a slot before publishing its contents.
            return i > 0;
          }
          final boolean tagged = isTagged(row);
          if (!prefix.putRow(tagged ? (IRowMeta) row[1] : getPlainMeta(), unwrap(row, tagged))) {
            throw new IllegalStateException("Cannot transfer buffer prefix on " + getName());
          }
          remaining--;
          overflow++;
          relievedRows++;
        }
        return true;
      } finally {
        releaseDequeue();
      }
    } finally {
      transfer.unlock();
    }
  }

  public long getSpilledRowCount() {
    final var storage = prefix;
    return storage == null ? 0 : storage.getSpilledRowCount();
  }

  public long getPersistedRowCount() {
    final var storage = prefix;
    return storage == null ? 0 : storage.getPersistedRowCount();
  }

  @Override
  public boolean putRow(IRowMeta meta, Object[] row) {
    if (meta == null || row == null) {
      return false;
    }
    if (remaining > 0 && isFull()) {
      relieve(false);
    }
    return put(meta, row, timeoutPut, TimeUnit.MILLISECONDS);
  }

  @Override
  public boolean putRowWait(IRowMeta meta, Object[] row, long timeout, TimeUnit unit) {
    return meta != null && row != null && unit != null && put(meta, row, timeout, unit);
  }

  private boolean put(IRowMeta meta, Object[] row, long timeout, TimeUnit unit) {
    if (closed) {
      return false;
    }
    IRowMeta schema = plainMeta;
    if (schema == null) {
      synchronized (schemaLock) {
        schema = plainMeta;
        if (schema == null) {
          // Serialize only the first offer. The queue is empty, so this never waits for room.
          if (closed || !offer(row, timeout, unit)) {
            return false;
          }
          reportedMeta = meta;
          plainMeta = meta;
          return true;
        }
      }
    }
    // Identity is intentional: equal metadata need not implement the same spill codec.
    final var entry = meta == schema ? row : new Object[] {TAGGED_ROW, meta, row};
    if (!offer(entry, timeout, unit)) {
      return false;
    }
    if (reportedMeta != meta) {
      reportedMeta = meta;
    }
    return true;
  }

  private boolean offer(Object[] entry, long timeout, TimeUnit unit) {
    // Only the adaptive layer owns metadata; a failed offer must not change it.
    if (queue instanceof LockFreeRowSet ring) {
      return ring.putAdaptive(entry, timeout, unit);
    }
    return queue.putRowWait(null, entry, timeout, unit);
  }

  private static boolean isTagged(Object[] row) {
    return row.length == 3 && row[0] == TAGGED_ROW;
  }

  private static Object[] unwrap(Object[] row, boolean tagged) {
    return tagged ? (Object[]) row[2] : row;
  }

  private IRowMeta getPlainMeta() {
    final var schema = plainMeta;
    if (schema != null) {
      return schema;
    }
    // The first row can become visible in the queue just before its schema is published.
    synchronized (schemaLock) {
      return plainMeta;
    }
  }

  @Override
  public IRowMeta getRowMeta() {
    if (plainMeta != null) {
      return reportedMeta;
    }
    synchronized (schemaLock) {
      return reportedMeta;
    }
  }

  @Override
  public void setRowMeta(IRowMeta meta) {
    reportedMeta = meta;
  }

  @Override
  public Object[] getRow() {
    return read(-1, null);
  }

  @Override
  public Object[] getRowImmediate() {
    return read(0, null);
  }

  @Override
  public Object[] getRowWait(long timeout, TimeUnit unit) {
    return read(timeout, unit);
  }

  private Object[] read(long timeout, TimeUnit unit) {
    if (closed) {
      return null;
    }
    if (!tryAcquireDequeue()) {
      awaitTransfer();
    }
    try {
      return closed ? null : readOwned(timeout, unit);
    } finally {
      releaseDequeue();
    }
  }

  private Object[] readOwned(long timeout, TimeUnit unit) {
    Object[] row;
    if (overflow > 0) {
      row = prefix.getRowImmediate();
      if (row != null) {
        overflow--;
      } else if (prefix.isDone()) {
        throw new IllegalStateException("Failed to read overflow on " + getName());
      }
    } else {
      row =
          unit != null
              ? queue.getRowWait(timeout, unit)
              : (timeout == 0 ? queue.getRowImmediate() : queue.getRow());
      if (row != null && isTagged(row)) {
        row = (Object[]) row[2];
      }
    }
    if (remaining > 0 && queue.size() + overflow <= lowWaterRows) {
      remaining = 0;
    }
    return row;
  }

  private boolean tryAcquireDequeue() {
    // compareAndExchangeAcquire returns the old value, not whether the exchange succeeded.
    return dequeueOwned.compareAndExchangeAcquire(OWNER_SLOT, 0, 1) == 0;
  }

  private void releaseDequeue() {
    dequeueOwned.setRelease(OWNER_SLOT, 0);
  }

  private void awaitTransfer() {
    // One consumer per physical hop. A transfer or clear owns the slot under this lock.
    transfer.lock();
    try {
      if (!tryAcquireDequeue()) {
        throw new IllegalStateException("Concurrent consumers on " + getName());
      }
    } finally {
      transfer.unlock();
    }
  }

  @Override
  public int size() {
    // Like SpillingRowSet, report a mid-level throttling hint while overflow is pending.
    // Actual queue pressure and the overflow limit use their own counts.
    return overflow > 0 ? Math.max(1, capacity / 2) : queue.size();
  }

  @Override
  public void setDone() {
    queue.setDone();
    super.setDone();
  }

  /** Stop granting credits before pipeline cleanup, including on an asynchronous stop. */
  public void close() {
    closed = true;
    setDone();
    clear();
  }

  private void clearOverflow() {
    remaining = 0;
    overflow = 0;
    if (prefix != null) {
      prefix.clear();
    }
  }

  /** Clear for reuse only after producers stop; close can discard rows on an asynchronous stop. */
  @Override
  public void clear() {
    transfer.lock();
    try {
      while (!tryAcquireDequeue()) {
        LockSupport.parkNanos(100_000L);
      }
      try {
        clearOverflow();
        synchronized (schemaLock) {
          queue.clear();
          if (!closed) {
            reportedMeta = null;
            plainMeta = null;
          }
        }
      } finally {
        releaseDequeue();
      }
      if (closed) {
        queue.setDone();
      } else {
        done.set(false);
      }
    } finally {
      transfer.unlock();
    }
  }
}
