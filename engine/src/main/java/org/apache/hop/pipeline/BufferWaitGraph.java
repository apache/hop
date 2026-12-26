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
package org.apache.hop.pipeline;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.IRowSet;

/**
 * Execution-local waits. Transform threads register only inside their retry loops, never while
 * doing plugin work. An empty read-any input isn't sufficient: every alternative must be blocked.
 * Follow dependencies in both directions and require a path back to the requesting writer.
 */
public final class BufferWaitGraph {
  private record Copy(String name, int number) {
    static Copy source(IRowSet edge) {
      return new Copy(edge.getOriginTransformName(), edge.getOriginTransformCopy());
    }

    static Copy target(IRowSet edge) {
      return new Copy(edge.getDestinationTransformName(), edge.getDestinationTransformCopy());
    }
  }

  private final ReentrantLock lock = new ReentrantLock();
  private final Map<Copy, Wait> waits = new HashMap<>();
  private final int capacity;

  public BufferWaitGraph(int capacity) {
    this.capacity = capacity;
  }

  public Wait reading(List<IRowSet> inputs) {
    return register(Copy.target(inputs.getFirst()), null, List.copyOf(inputs));
  }

  public Wait writing(IRowSet output) {
    return register(Copy.source(output), output, List.of());
  }

  private Wait register(Copy copy, IRowSet output, List<IRowSet> inputs) {
    final var wait = new Wait(copy, output, inputs);
    lock.lock();
    try {
      if (waits.putIfAbsent(copy, wait) != null) {
        throw new IllegalStateException("Overlapping transform waits for " + copy);
      }
      return wait;
    } finally {
      lock.unlock();
    }
  }

  public final class Wait implements AutoCloseable {
    private final Copy copy;
    private final IRowSet output;
    private final List<IRowSet> inputs;
    private final Thread owner = Thread.currentThread();
    private volatile Wait request;

    private Wait(Copy copy, IRowSet output, List<IRowSet> inputs) {
      this.copy = copy;
      this.output = output;
      this.inputs = inputs;
    }

    /** A bound destination services relief at its next read or write wait checkpoint. */
    public void checkCycle() {
      if (!(output instanceof AdaptiveRowSet candidate) || !candidate.isFull()) {
        return;
      }
      lock.lock();
      try {
        if (waits.get(copy) != this) {
          return;
        }
        if (candidate.hasBoundReader()) {
          final var destination = waits.get(Copy.target(output));
          if (destination != null
              && destination.request == null
              && (candidate.hasReliefCredit() || closedCycle())) {
            destination.request = this;
            LockSupport.unpark(destination.owner);
          }
          return;
        }
        if (!closedCycle()) {
          return;
        }
        waits.remove(copy);
      } finally {
        lock.unlock();
      }
      try {
        candidate.relieve(true);
      } finally {
        lock.lock();
        try {
          waits.put(copy, this);
        } finally {
          lock.unlock();
        }
      }
    }

    /** Service only the current wait's request, and revalidate it before touching the queue. */
    public void serviceRelief() {
      final var writer = request;
      if (writer == null) {
        return;
      }
      final var candidate = (AdaptiveRowSet) writer.output;
      final boolean confirmed;
      lock.lock();
      try {
        request = null;
        if (waits.get(copy) != this || waits.get(writer.copy) != writer || !candidate.isFull()) {
          return;
        }
        confirmed = !candidate.hasReliefCredit() && writer.closedCycle();
        if (!confirmed && !candidate.hasReliefCredit()) {
          return;
        }
        waits.remove(copy);
      } finally {
        lock.unlock();
      }
      try {
        candidate.relieve(confirmed);
      } finally {
        lock.lock();
        try {
          waits.put(copy, this);
        } finally {
          lock.unlock();
        }
        LockSupport.unpark(writer.owner);
      }
    }

    private boolean closedCycle() {
      final var pending = new ArrayDeque<Copy>();
      final var visited = new HashSet<Copy>();
      pending.add(copy);
      boolean returns = false;
      while (!pending.isEmpty()) {
        final var current = pending.removeFirst();
        if (!visited.add(current)) {
          if (current.equals(copy)) {
            returns = true;
          }
          continue;
        }
        final var wait = waits.get(current);
        if (wait == null) {
          return false;
        }
        if (wait.output != null) {
          final var edge = wait.output;
          if (edge.isDone()
              || (edge instanceof AdaptiveRowSet adaptive
                  ? !adaptive.isFull()
                  : edge.size() < capacity)) {
            return false;
          }
          pending.add(Copy.target(edge));
        } else {
          for (final var edge : wait.inputs) {
            if (edge.size() != 0 || edge.isDone() || !current.equals(Copy.target(edge))) {
              return false;
            }
            pending.add(Copy.source(edge));
          }
        }
      }
      return returns;
    }

    @Override
    public void close() {
      lock.lock();
      try {
        waits.remove(copy, this);
      } finally {
        lock.unlock();
      }
    }
  }
}
