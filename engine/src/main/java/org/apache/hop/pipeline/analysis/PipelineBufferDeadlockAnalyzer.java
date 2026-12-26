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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities.InputMode;
import org.apache.hop.pipeline.analysis.BufferDeadlockRisk.SpillHop;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Static analysis of shared-ancestor reconvergences in a bounded-buffer pipeline. */
public final class PipelineBufferDeadlockAnalyzer {

  private PipelineBufferDeadlockAnalyzer() {}

  /**
   * @return plausible coordinated-input risks in pipeline transform order
   */
  public static List<BufferDeadlockRisk> analyze(PipelineMeta pipelineMeta) {
    return candidates(pipelineMeta, true);
  }

  /**
   * Returns immutable, copy-agnostic hop names for runtime observation, including read-any and
   * unknown consumers. These are structural candidates, not warnings or spill recommendations. Null
   * metadata returns an empty set.
   */
  public static Set<SpillHop> observationHops(PipelineMeta meta) {
    return collectSpillHops(candidates(meta, false));
  }

  private static List<BufferDeadlockRisk> candidates(PipelineMeta meta, boolean warningsOnly) {
    if (meta == null) {
      return List.of();
    }

    Map<TransformMeta, Set<TransformMeta>> previous = new LinkedHashMap<>();
    Map<TransformMeta, Set<TransformMeta>> next = new LinkedHashMap<>();
    for (TransformMeta transform : meta.getTransforms()) {
      if (transform != null && transform.getName() != null) {
        previous.put(transform, new LinkedHashSet<>());
        next.put(transform, new LinkedHashSet<>());
      }
    }
    for (var hop : meta.getPipelineHops()) {
      if (hop != null && hop.isEnabled()) {
        var from = hop.getFromTransform();
        var to = hop.getToTransform();
        if (from != null
            && to != null
            && from.getName() != null
            && to.getName() != null
            && next.containsKey(from)
            && previous.containsKey(to)) {
          previous.get(to).add(from);
          next.get(from).add(to);
        }
      }
    }

    Map<TransformMeta, Set<TransformMeta>> ancestorCache = new LinkedHashMap<>();
    Map<TransformMeta, Map<TransformMeta, EdgeFacts>> facts = edgeFacts(meta, previous, next);
    List<BufferDeadlockRisk> risks = new ArrayList<>();
    for (var entry : previous.entrySet()) {
      var consumer = entry.getKey();
      var mode = inputMode(consumer);
      if (entry.getValue().size() < 2 || (warningsOnly && mode != InputMode.COORDINATED)) {
        continue;
      }
      var preds = new ArrayList<>(entry.getValue());
      Set<TransformMeta> riskyPreds = new LinkedHashSet<>();
      TransformMeta chosenAncestor = null;
      for (int i = 0; i < preds.size(); i++) {
        var left = preds.get(i);
        var leftFacts =
            facts.getOrDefault(left, Map.of()).getOrDefault(consumer, EdgeFacts.UNKNOWN);
        for (int j = i + 1; j < preds.size(); j++) {
          var right = preds.get(j);
          var rightFacts =
              facts.getOrDefault(right, Map.of()).getOrDefault(consumer, EdgeFacts.UNKNOWN);
          if (safePair(mode, leftFacts, rightFacts)) {
            continue;
          }
          TransformMeta common =
              firstCommonAncestor(
                  ancestorsIncludingSelf(previous, left, ancestorCache),
                  ancestorsIncludingSelf(previous, right, ancestorCache));
          if (common != null) {
            riskyPreds.add(left);
            riskyPreds.add(right);
            if (chosenAncestor == null) {
              chosenAncestor = common;
            }
          }
        }
      }
      if (chosenAncestor != null) {
        Set<SpillHop> hops = new LinkedHashSet<>();
        for (TransformMeta predecessor : riskyPreds) {
          hops.add(new SpillHop(predecessor.getName(), consumer.getName()));
        }
        risks.add(
            new BufferDeadlockRisk(consumer, chosenAncestor, new ArrayList<>(riskyPreds), hops));
      }
    }
    return risks;
  }

  private static InputMode inputMode(TransformMeta transform) {
    if (transform.getTransform() instanceof BufferDeadlockCapabilities capabilities) {
      try {
        var mode = capabilities.bufferInputMode();
        if (mode != null) {
          return mode;
        }
      } catch (RuntimeException ignored) {
        // Incomplete or invalid plugin metadata is not evidence that an input is safe.
      }
    }
    return InputMode.UNKNOWN;
  }

  private static boolean safePair(InputMode mode, EdgeFacts left, EdgeFacts right) {
    // One row fits in a rowset, independent of the configured (positive) buffer capacity.
    if (left.bound() <= 1 && right.bound() <= 1) {
      return true;
    }
    // An empty arm of a read-any reconvergence cannot contend with the live arm. A coordinated
    // consumer might still wait for EOF on the empty arm while the live arm fills up.
    return mode == InputMode.READ_ANY && (left.bound() == 0 || right.bound() == 0);
  }

  private record EdgeFacts(int bound, StaticRow row) {
    // Saturation at 2 represents any upper bound other than zero or one.
    private static final EdgeFacts UNKNOWN = new EdgeFacts(2, null);
  }

  private static Map<TransformMeta, Map<TransformMeta, EdgeFacts>> edgeFacts(
      PipelineMeta meta,
      Map<TransformMeta, Set<TransformMeta>> previous,
      Map<TransformMeta, Set<TransformMeta>> next) {
    Map<TransformMeta, Map<TransformMeta, EdgeFacts>> facts = new LinkedHashMap<>();
    Map<TransformMeta, Integer> remaining = new LinkedHashMap<>();
    ArrayDeque<TransformMeta> ready = new ArrayDeque<>();
    previous.forEach(
        (transform, inputs) -> {
          remaining.put(transform, inputs.size());
          if (inputs.isEmpty()) {
            ready.add(transform);
          }
        });
    while (!ready.isEmpty()) {
      var transform = ready.remove();
      var inputs =
          previous.get(transform).stream().map(from -> facts.get(from).get(transform)).toList();
      var outputs = next.get(transform);
      facts.put(transform, outputFacts(meta, transform, inputs, outputs));
      for (var to : outputs) {
        if (remaining.computeIfPresent(to, (key, count) -> count - 1) == 0) {
          ready.add(to);
        }
      }
    }
    // Cycles and transforms depending on them have no facts, so candidates are retained.
    return facts;
  }

  private static Map<TransformMeta, EdgeFacts> outputFacts(
      PipelineMeta meta,
      TransformMeta transform,
      List<EdgeFacts> inputs,
      Set<TransformMeta> outputs) {
    Map<TransformMeta, EdgeFacts> facts = new LinkedHashMap<>();
    outputs.forEach(to -> facts.put(to, EdgeFacts.UNKNOWN));
    if (outputs.isEmpty()
        || !(transform.getTransform() instanceof BufferDeadlockCapabilities capabilities)) {
      return facts;
    }
    try {
      // Do not resolve copy/partition settings (or assume facts about error rows).
      if (!"1".equals(transform.getCopiesString())
          || transform.isPartitioned()
          || (transform.getTransformErrorMeta() != null
              && transform.getTransformErrorMeta().isEnabled())) {
        return facts;
      }
      int bound =
          switch (capabilities.bufferOutputBound()) {
            case ONE -> 1;
            case PER_INPUT ->
                inputs.isEmpty()
                    ? 2
                    : inputs.stream()
                        .mapToInt(EdgeFacts::bound)
                        .reduce(0, (a, b) -> Math.min(2, a + b));
            case CARTESIAN ->
                inputs.isEmpty()
                    ? 2
                    : inputs.stream()
                        .mapToInt(EdgeFacts::bound)
                        .reduce(1, (a, b) -> Math.min(2, a * b));
            default -> 2;
          };
      StaticRow row = null;
      try {
        row =
            capabilities.bufferOutputRow(
                inputs.stream().map(EdgeFacts::row).toList(), transform.getName());
      } catch (HopException | RuntimeException ignored) {
        // A missing schema never affects a separately established cardinality bound.
      }
      facts.replaceAll((to, ignored) -> new EdgeFacts(bound, null));
      var route = capabilities.bufferConditionalRoute();
      Boolean outcome = route == null ? null : StaticRow.evaluate(route.condition(), row);
      boolean explicit = route != null && (named(route.trueTarget()) || named(route.falseTarget()));
      boolean usable =
          route != null
              && validTarget(meta, route.trueTarget())
              && validTarget(meta, route.falseTarget());
      for (var to : outputs) {
        boolean empty =
            usable
                && (explicit
                    ? !matches(to, route.trueTarget(), outcome != Boolean.FALSE)
                        && !matches(to, route.falseTarget(), outcome != Boolean.TRUE)
                    : Boolean.FALSE.equals(outcome));
        facts.put(to, new EdgeFacts(empty ? 0 : bound, row));
      }
    } catch (RuntimeException ignored) {
      // A malformed or unresolved plugin setting cannot prove that a hop is unused.
    }
    return facts;
  }

  private static boolean named(String name) {
    return name != null && !name.isEmpty();
  }

  private static boolean validTarget(PipelineMeta meta, String name) {
    return !named(name) || meta.findTransform(name) != null;
  }

  private static boolean matches(TransformMeta to, String name, boolean possible) {
    return possible && to.getName().equalsIgnoreCase(name);
  }

  /**
   * Union of all recommended spill hops across risks (copy-agnostic from/to names).
   *
   * @param risks analyzer output
   * @return immutable set of spill hops
   */
  public static Set<SpillHop> collectSpillHops(List<BufferDeadlockRisk> risks) {
    if (risks == null || risks.isEmpty()) {
      return Collections.emptySet();
    }
    Set<SpillHop> hops = new LinkedHashSet<>();
    for (BufferDeadlockRisk risk : risks) {
      hops.addAll(risk.spillHops());
    }
    return Collections.unmodifiableSet(hops);
  }

  /**
   * Whether the hop from {@code fromTransform} to {@code toTransform} is in the spill set.
   *
   * @param spillHops recommended hops
   * @param fromTransform source transform name
   * @param toTransform target transform name
   * @return true if this hop should use a spilling rowset
   */
  public static boolean shouldSpill(
      Set<SpillHop> spillHops, String fromTransform, String toTransform) {
    if (spillHops == null || spillHops.isEmpty() || fromTransform == null || toTransform == null) {
      return false;
    }
    for (SpillHop hop : spillHops) {
      if (hop.matches(fromTransform, toTransform)) {
        return true;
      }
    }
    return false;
  }

  private static Set<TransformMeta> ancestorsIncludingSelf(
      Map<TransformMeta, Set<TransformMeta>> previous,
      TransformMeta transform,
      Map<TransformMeta, Set<TransformMeta>> cache) {
    Set<TransformMeta> cached = cache.get(transform);
    if (cached != null) {
      return cached;
    }

    Set<TransformMeta> result = new LinkedHashSet<>();
    ArrayDeque<TransformMeta> stack = new ArrayDeque<>();
    result.add(transform);
    stack.add(transform);

    while (!stack.isEmpty()) {
      TransformMeta current = stack.remove();
      for (TransformMeta prev : previous.get(current)) {
        if (prev != null && result.add(prev)) {
          stack.add(prev);
        }
      }
    }

    cache.put(transform, result);
    return result;
  }

  /**
   * Picks a common ancestor for messaging. Walks {@code a} in self-first BFS order and returns the
   * first member also in {@code b} (nearest shared node on that walk).
   */
  private static TransformMeta firstCommonAncestor(Set<TransformMeta> a, Set<TransformMeta> b) {
    for (TransformMeta candidate : a) {
      if (b.contains(candidate)) {
        return candidate;
      }
    }
    return null;
  }
}
