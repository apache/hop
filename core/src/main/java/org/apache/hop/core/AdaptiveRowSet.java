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
import java.util.concurrent.locks.Condition;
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
  private final IRowSet queue;
  private final int capacity;
  private final int lowWaterRows;
  private final String directory;
  private final Limits limits;
  private final ReentrantLock transfer = new ReentrantLock();
  private final Condition readerReleased = transfer.newCondition();
  // An engine worker may own dequeues for its entire run. Standalone rowsets keep the gated path.
  private volatile Thread reader;
  // Unbound consumers, transfers, and cleanup share this dequeue slot.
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

  /** Called by the destination worker before processing any rows. */
  public void bindReader() {
    transfer.lock();
    try {
      if (reader != null || !tryAcquireDequeue()) {
        throw new IllegalStateException("Concurrent consumers on " + getName());
      }
      try {
        if (!closed) {
          reader = Thread.currentThread();
        }
      } finally {
        releaseDequeue();
      }
    } finally {
      transfer.unlock();
    }
  }

  /** Called by the destination worker before announcing completion. */
  public void releaseReader() {
    transfer.lock();
    try {
      if (reader == Thread.currentThread()) {
        if (closed) {
          queue.clear();
          queue.setDone();
        }
        reader = null;
        readerReleased.signalAll();
      }
    } finally {
      transfer.unlock();
    }
  }

  public boolean hasBoundReader() {
    return reader != null;
  }

  public boolean hasReliefCredit() {
    return remaining > 0;
  }

  /** A finite grant is consumed only while the original queue remains under pressure. */
  public boolean relieve(boolean confirmed) {
    return relieve(confirmed, confirmed);
  }

  /**
   * Let the bound reader grant relief while it is stalled on another input, even when the writer
   * cannot participate in cycle detection. A speculative grant must not fail the pipeline at the
   * overflow cap.
   */
  public boolean relieveStalledReader() {
    return reader == Thread.currentThread() && relieve(true, false);
  }

  private boolean relieve(boolean grant, boolean failAtLimit) {
    if (!transfer.tryLock()) {
      return false;
    }
    try {
      final var owner = reader;
      if (owner == null ? !tryAcquireDequeue() : owner != Thread.currentThread()) {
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
          prefix = new SpillingRowSet(1, directory, limits.batchRows());
        }
        final int count = (int) Math.min(room, Math.min(remaining, capacity));
        for (int i = 0; i < count; i++) {
          Object[] row = queue.getRowImmediate();
          if (row == null) {
            // A ring producer can reserve a slot before publishing its contents.
            return i > 0;
          }
          if (!prefix.putRow(queue.getRowMeta(), row)) {
            throw new IllegalStateException("Cannot transfer buffer prefix on " + getName());
          }
          remaining--;
          overflow++;
          relievedRows++;
        }
        return true;
      } finally {
        if (owner == null) {
          releaseDequeue();
        }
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
    if (remaining > 0 && reader == null && isFull()) {
      relieve(false);
    }
    return !closed && queue.putRow(meta, row);
  }

  @Override
  public boolean putRowWait(IRowMeta meta, Object[] row, long timeout, TimeUnit unit) {
    return !closed && queue.putRowWait(meta, row, timeout, unit);
  }

  @Override
  public IRowMeta getRowMeta() {
    return queue.getRowMeta();
  }

  @Override
  public void setRowMeta(IRowMeta meta) {
    queue.setRowMeta(meta);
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
    if (reader == Thread.currentThread()) {
      if (closed) {
        return null;
      }
      if (overflow == 0) {
        return readOwned(timeout, unit);
      }
      // Only spill reads share the cleanup lock. Native dequeues remain worker-owned.
      transfer.lock();
      try {
        return closed ? null : readOwned(timeout, unit);
      } finally {
        transfer.unlock();
      }
    }
    if (!tryAcquireDequeue()) {
      awaitTransfer();
    }
    try {
      if (reader != null) {
        throw new IllegalStateException("Concurrent consumers on " + getName());
      }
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
    } else if (unit != null) {
      row = queue.getRowWait(timeout, unit);
    } else {
      row = timeout == 0 ? queue.getRowImmediate() : queue.getRow();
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
    transfer.lock();
    try {
      if (reader != null) {
        // The worker may still be inside a native dequeue. It clears the native queue
        // when releasing ownership, but no spill resources need to outlive this call.
        clearOverflow();
      } else {
        clear();
      }
    } finally {
      transfer.unlock();
    }
  }

  private void clearOverflow() {
    remaining = 0;
    overflow = 0;
    if (prefix != null) {
      prefix.clear();
    }
  }

  @Override
  public void clear() {
    transfer.lock();
    try {
      while (reader != null && reader != Thread.currentThread()) {
        readerReleased.awaitUninterruptibly();
      }
      while (!tryAcquireDequeue()) {
        LockSupport.parkNanos(100_000L);
      }
      try {
        clearOverflow();
        queue.clear();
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
