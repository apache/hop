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
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.hop.core.AdaptiveRowSet;
import org.apache.hop.core.IRowSet;

/**
 * Execution-local waits. Transform threads register only inside their retry loops, never while
 * doing plugin work. An empty read-any input isn't sufficient: every alternative must be blocked.
 * Follow dependencies in both directions and require a path back to the requesting writer.
 */
public final class BufferWaitGraph {
  private static final int MAX_TRANSITIVE_EDGES = 32;

  private static final class ReadTraversal {
    private final Map<Copy, Boolean> results = new HashMap<>();
    private int remainingEdges = MAX_TRANSITIVE_EDGES;
  }

  private record Copy(String name, int number) {
    static Copy source(IRowSet edge) {
      return new Copy(edge.getOriginTransformName(), edge.getOriginTransformCopy());
    }

    static Copy target(IRowSet edge) {
      return new Copy(edge.getDestinationTransformName(), edge.getDestinationTransformCopy());
    }
  }

  private final ReentrantLock lock = new ReentrantLock();
  private final Map<Copy, Set<Wait>> waits = new HashMap<>();
  private volatile int adaptiveWriters;
  private final int capacity;
  private final Map<String, Set<String>> sharedInputs;

  public BufferWaitGraph(final int capacity) {
    this(capacity, Map.of());
  }

  public BufferWaitGraph(final int capacity, final Map<String, Set<String>> sharedInputs) {
    this.capacity = capacity;
    this.sharedInputs = sharedInputs;
  }

  /** Names are the canonical origins assigned to physical queues at execution setup. */
  public boolean shareUpstream(final String left, final String right) {
    return left != null
        && right != null
        && (left.equals(right) || sharedInputs.getOrDefault(left, Set.of()).contains(right));
  }

  public Wait reading(String transformName, int copyNr, List<IRowSet> inputs) {
    return register(new Copy(transformName, copyNr), null, List.copyOf(inputs));
  }

  public Wait writing(String transformName, int copyNr, IRowSet output) {
    return register(new Copy(transformName, copyNr), output, List.of());
  }

  /** A producer blocked directly or through its inputs cannot refill this input. */
  public boolean isBlockedOnOtherOutput(final IRowSet input) {
    if (adaptiveWriters == 0 || input.getOriginTransformName() == null) {
      return false;
    }
    lock.lock();
    try {
      return blockedOnOtherOutput(input, null);
    } finally {
      lock.unlock();
    }
  }

  private boolean blockedOnOtherOutput(final IRowSet input, final ReadTraversal traversal) {
    final var source = Copy.source(input);
    if (source.name() == null) {
      return false;
    }
    if (traversal != null) {
      final var known = traversal.results.get(source);
      if (known != null) {
        return known;
      }
    }
    final var wait = singleWait(source);
    if (wait == null) {
      return false;
    }
    if (wait.output != null) {
      return wait.output != input
          && wait.output instanceof AdaptiveRowSet adaptive
          && adaptive.isFull();
    }
    if (wait.inputs.isEmpty()) {
      return false;
    }

    // Cache read waits only: a writer's answer depends on which edge led to it. An in-progress
    // read is false on a revisit (a cycle); a proven read can be shared by multiple branches.
    final var reads = traversal == null ? new ReadTraversal() : traversal;
    reads.results.put(source, false);
    for (final var edge : wait.inputs) {
      // Bound both recursion depth and total work under the lock. Without proof, keep throttling.
      if (reads.remainingEdges-- == 0
          || edge.isDone()
          || edge.size() != 0
          || !source.name().equals(edge.getDestinationTransformName())
          || source.number() != edge.getDestinationTransformCopy()
          || !blockedOnOtherOutput(edge, reads)) {
        return false;
      }
    }
    reads.results.put(source, true);
    return true;
  }

  private Wait register(Copy copy, IRowSet output, List<IRowSet> inputs) {
    final var wait = new Wait(copy, output, inputs);
    lock.lock();
    try {
      waits.computeIfAbsent(copy, ignored -> new HashSet<>()).add(wait);
      if (output instanceof AdaptiveRowSet) {
        adaptiveWriters++;
      }
      return wait;
    } finally {
      lock.unlock();
    }
  }

  private Wait singleWait(Copy copy) {
    final var active = waits.get(copy);
    if (active == null || active.size() != 1) {
      // Multiple threads acting for the same copy do not establish a dependency.
      return null;
    }
    final var wait = active.iterator().next();
    return wait.transferring ? null : wait;
  }

  public final class Wait implements AutoCloseable {
    private final Copy copy;
    private final IRowSet output;
    private final List<IRowSet> inputs;
    private boolean transferring;

    private Wait(Copy copy, IRowSet output, List<IRowSet> inputs) {
      this.copy = copy;
      this.output = output;
      this.inputs = inputs;
    }

    /** Confirm pressure before attempting to take the row set's dequeue slot. */
    public void checkCycle() {
      if (!(output instanceof AdaptiveRowSet candidate) || !candidate.isFull()) {
        return;
      }
      final boolean confirmed;
      lock.lock();
      try {
        if (singleWait(copy) != this) {
          return;
        }
        confirmed = !candidate.hasReliefCredit();
        if (confirmed && !closedCycle()) {
          return;
        }
        transferring = true;
      } finally {
        lock.unlock();
      }
      try {
        candidate.relieve(confirmed);
      } finally {
        lock.lock();
        try {
          transferring = false;
        } finally {
          lock.unlock();
        }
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
        final var wait = singleWait(current);
        if (wait == null) {
          return false;
        }
        if (wait.output != null) {
          final var edge = wait.output;
          if (!current.equals(Copy.source(edge))
              || edge.getDestinationTransformName() == null
              || edge.isDone()
              || (edge instanceof AdaptiveRowSet adaptive
                  ? !adaptive.isFull()
                  : edge.size() < capacity)) {
            return false;
          }
          pending.add(Copy.target(edge));
        } else {
          for (final var edge : wait.inputs) {
            if (edge.getOriginTransformName() == null
                || edge.size() != 0
                || edge.isDone()
                || !current.equals(Copy.target(edge))) {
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
        final var active = waits.get(copy);
        if (active != null && active.remove(this)) {
          if (output instanceof AdaptiveRowSet) {
            adaptiveWriters--;
          }
          if (active.isEmpty()) {
            waits.remove(copy);
          }
        }
      } finally {
        lock.unlock();
      }
    }
  }
}
