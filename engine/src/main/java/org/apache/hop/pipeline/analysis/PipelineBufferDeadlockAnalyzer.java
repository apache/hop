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
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.analysis.BufferDeadlockCapabilities.InputMode;
import org.apache.hop.pipeline.analysis.BufferDeadlockRisk.SpillHop;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Static analysis of shared-ancestor reconvergences in a bounded-buffer pipeline. */
public final class PipelineBufferDeadlockAnalyzer {

  private final Map<TransformMeta, Set<TransformMeta>> previous;
  private final Map<TransformMeta, Map<TransformMeta, EdgeFacts>> facts;
  private final Map<TransformMeta, Set<TransformMeta>> ancestors = new LinkedHashMap<>();
  private final IVariables variables;
  private final List<BufferDeadlockRisk> risks = new ArrayList<>();
  private final Set<SpillHop> observed = new LinkedHashSet<>();
  private final Set<SpillHop> completion = new LinkedHashSet<>();
  private final Map<String, Set<String>> siblings = new LinkedHashMap<>();

  private PipelineBufferDeadlockAnalyzer(final PipelineMeta meta, final IVariables variables) {
    this.variables = variables;
    previous = enabledPredecessors(meta);
    facts = edgeFacts(meta, previous);
  }

  /** One snapshot per execution. Stalled readers need only a lookup, not a graph walk. */
  public record Plan(
      List<BufferDeadlockRisk> risks,
      Set<SpillHop> observationHops,
      Map<String, Set<String>> sharedInputs,
      Set<SpillHop> completionHops) {}

  /** Pass execution variables to resolve copy counts; Verify leaves expressions unresolved. */
  public static Plan plan(final PipelineMeta meta, final IVariables variables) {
    if (meta == null) {
      return new Plan(List.of(), Set.of(), Map.of(), Set.of());
    }
    final var analyzer = new PipelineBufferDeadlockAnalyzer(meta, variables);
    analyzer.previous.forEach(analyzer::inspect);
    analyzer.siblings.replaceAll((key, inputs) -> Set.copyOf(inputs));
    return new Plan(
        List.copyOf(analyzer.risks),
        Set.copyOf(analyzer.observed),
        Map.copyOf(analyzer.siblings),
        Set.copyOf(analyzer.completion));
  }

  /**
   * @return plausible risks for coordinated or unknown input modes in pipeline transform order
   */
  public static List<BufferDeadlockRisk> analyze(PipelineMeta pipelineMeta) {
    return plan(pipelineMeta, null).risks();
  }

  /**
   * Returns immutable, copy-agnostic hop names for runtime observation, including read-any and
   * unknown consumers. These are structural candidates, not warnings or spill recommendations. Null
   * metadata returns an empty set.
   */
  public static Set<SpillHop> observationHops(PipelineMeta meta) {
    return plan(meta, null).observationHops();
  }

  /**
   * Checks whether two named transforms share an ancestor through enabled hops, counting each
   * transform as its own ancestor. Consults only topology, not plugin capabilities. Returns false
   * if the metadata or either transform is missing.
   */
  public static boolean shareUpstream(PipelineMeta meta, String left, String right) {
    if (meta == null || left == null || right == null) {
      return false;
    }
    final var previous = enabledPredecessors(meta);
    final var leftTransform = findTransform(previous.keySet(), left);
    final var rightTransform = findTransform(previous.keySet(), right);
    return leftTransform != null
        && rightTransform != null
        && firstCommonAncestor(
                ancestorsIncludingSelf(previous, leftTransform),
                ancestorsIncludingSelf(previous, rightTransform))
            != null;
  }

  private static TransformMeta findTransform(Set<TransformMeta> transforms, String name) {
    for (final var transform : transforms) {
      if (transform.getName().equalsIgnoreCase(name)) {
        return transform;
      }
    }
    return null;
  }

  private static Map<TransformMeta, Set<TransformMeta>> enabledPredecessors(PipelineMeta meta) {
    Map<TransformMeta, Set<TransformMeta>> previous = new LinkedHashMap<>();
    for (TransformMeta transform : meta.getTransforms()) {
      if (transform != null && transform.getName() != null) {
        previous.put(transform, new LinkedHashSet<>());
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
            && previous.containsKey(from)
            && previous.containsKey(to)) {
          previous.get(to).add(from);
        }
      }
    }

    return previous;
  }

  private void inspect(final TransformMeta consumer, final Set<TransformMeta> inputs) {
    if (inputs.isEmpty()) {
      return;
    }
    final var mode = inputMode(consumer);
    final boolean completionWait = waitsBeforeReading(consumer);
    if (completionWait) {
      inspectCompletionWait(consumer, inputs);
    }
    final var first = inputs.size() == 2 ? firstInput(consumer) : null;
    final var preds = new ArrayList<>(inputs);
    final var candidates = new LinkedHashSet<TransformMeta>();
    TransformMeta chosenAncestor = null;
    for (int i = 0; i < preds.size(); i++) {
      final var left = preds.get(i);
      final var leftFacts = edge(left, consumer);
      if (!completionWait && mode != InputMode.READ_ANY && leftFacts.bound() > 1) {
        final var producer = sharedCopyProducer(left, consumer);
        if (producer != null && mode == InputMode.UNKNOWN) {
          // A plugin may drain one copy at a time. Observe without warning or forcing eager spill.
          observed.add(new SpillHop(left.getName(), consumer.getName()));
        } else if (producer != null) {
          candidates.add(left);
          chosenAncestor = producer;
        }
      }
      for (int j = i + 1; j < preds.size(); j++) {
        final var right = preds.get(j);
        final var rightFacts = edge(right, consumer);
        if (safePair(mode, leftFacts, rightFacts)
            || (left.getName().equalsIgnoreCase(first) && rightFacts.bound() == 0)
            || (right.getName().equalsIgnoreCase(first) && leftFacts.bound() == 0)) {
          continue;
        }
        final var common = firstCommonAncestor(upstream(left), upstream(right));
        if (common != null) {
          siblings.computeIfAbsent(left.getName(), k -> new LinkedHashSet<>()).add(right.getName());
          siblings.computeIfAbsent(right.getName(), k -> new LinkedHashSet<>()).add(left.getName());
          candidates.add(left);
          candidates.add(right);
          if (chosenAncestor == null) {
            chosenAncestor = common;
          }
        }
      }
    }
    if (chosenAncestor != null) {
      final var hops = observe(consumer, candidates);
      if (!completionWait && mode != InputMode.READ_ANY) {
        risks.add(new BufferDeadlockRisk(consumer, chosenAncestor, List.copyOf(candidates), hops));
      }
    }
  }

  private EdgeFacts edge(final TransformMeta from, final TransformMeta to) {
    return facts.getOrDefault(from, Map.of()).getOrDefault(to, EdgeFacts.UNKNOWN);
  }

  private Set<TransformMeta> upstream(final TransformMeta transform) {
    return ancestors.computeIfAbsent(transform, t -> ancestorsIncludingSelf(previous, t));
  }

  private Set<SpillHop> observe(final TransformMeta consumer, final Set<TransformMeta> inputs) {
    final var hops = new LinkedHashSet<SpillHop>();
    for (final var predecessor : inputs) {
      hops.add(new SpillHop(predecessor.getName(), consumer.getName()));
    }
    observed.addAll(hops);
    return hops;
  }

  private static String firstInput(final TransformMeta consumer) {
    try {
      return consumer.getTransform() instanceof BufferDeadlockCapabilities plugin
          ? plugin.bufferFirstInput()
          : null;
    } catch (RuntimeException ignored) {
      return null;
    }
  }

  static boolean waitsBeforeReading(final TransformMeta consumer) {
    try {
      return consumer.getTransform() instanceof BufferDeadlockCapabilities plugin
          && plugin.bufferWaitsBeforeReading();
    } catch (RuntimeException ignored) {
      return false;
    }
  }

  // A status wait can block even a single inbound queue. Since it never registers a read with
  // the wait graph, its risky inputs need eager relief, not just adaptive observation.
  private void inspectCompletionWait(
      final TransformMeta consumer, final Set<TransformMeta> inputs) {
    final var dependencies = completionDependencies(consumer);
    final var candidates = new LinkedHashSet<TransformMeta>();
    TransformMeta shared = null;
    for (final var input : inputs) {
      if (edge(input, consumer).bound() <= 1) {
        continue;
      }
      final var common =
          dependencies == null ? null : firstCommonAncestor(upstream(input), dependencies);
      if (dependencies == null || common != null) {
        candidates.add(input);
        if (shared == null) {
          shared = common;
        }
      }
    }
    if (!candidates.isEmpty()) {
      final var hops = observe(consumer, candidates);
      completion.addAll(hops);
      if (shared != null) {
        risks.add(new BufferDeadlockRisk(consumer, shared, List.copyOf(candidates), hops));
      }
    }
  }

  // Follow both enabled hops and named waits (including observers without an inbound hop).
  // Only an explicitly unresolved wait requires conservative relief on all inputs.
  private Set<TransformMeta> completionDependencies(final TransformMeta consumer) {
    try {
      final var pending = new ArrayDeque<TransformMeta>();
      final var visited = new LinkedHashSet<TransformMeta>();
      pending.add(consumer);
      while (!pending.isEmpty()) {
        final var current = pending.remove();
        if (!visited.add(current)) {
          if (current == consumer) {
            return null;
          }
          continue;
        }
        if (current != consumer) {
          pending.addAll(previous.get(current));
        }
        if (!(current.getTransform() instanceof BufferDeadlockCapabilities plugin)) {
          continue;
        }
        final var names = plugin.bufferCompletionDependencies();
        if (names == null) {
          return null;
        }
        for (final var name : names) {
          final var target = findTransform(previous.keySet(), name);
          if (target == null) {
            return null;
          }
          pending.add(target);
        }
      }
      visited.remove(consumer);
      return visited;
    } catch (RuntimeException ignored) {
      return null;
    }
  }

  // N:1 and N:M dispatch can give a single reader several inputs from the same logical hop.
  // Walk back through copy-aligned N:N relays until a producer actually feeds multiple copies.
  private TransformMeta sharedCopyProducer(
      final TransformMeta input, final TransformMeta consumer) {
    final int count = copies(input);
    if (count == 1 || aligned(input, consumer, count)) {
      return null;
    }
    final var pending = new ArrayDeque<TransformMeta>();
    final var seen = new LinkedHashSet<TransformMeta>();
    pending.add(input);
    while (!pending.isEmpty()) {
      final var current = pending.remove();
      if (seen.add(current)) {
        for (final var producer : previous.get(current)) {
          if (!aligned(current, producer, count)) {
            return producer;
          }
          pending.add(producer);
        }
      }
    }
    return null;
  }

  private boolean aligned(final TransformMeta left, final TransformMeta right, final int count) {
    if (left.isPartitioned() || right.isPartitioned()) {
      return left.isPartitioned()
          && right.isPartitioned()
          && left.getTransformPartitioningMeta().equals(right.getTransformPartitioningMeta())
          && (variables == null || count == copies(right));
    }
    return count > 0 && count == copies(right);
  }

  private int copies(final TransformMeta transform) {
    if (transform.isPartitioned()) {
      return variables == null ? -1 : transform.getCopies(variables);
    }
    final var copies = transform.getCopiesString();
    return Const.toInt(variables == null ? copies : variables.resolve(copies), -1);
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
      PipelineMeta meta, Map<TransformMeta, Set<TransformMeta>> previous) {
    Map<TransformMeta, Set<TransformMeta>> next = new LinkedHashMap<>();
    previous.keySet().forEach(transform -> next.put(transform, new LinkedHashSet<>()));
    previous.forEach((to, inputs) -> inputs.forEach(from -> next.get(from).add(to)));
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
      Map<TransformMeta, Set<TransformMeta>> previous, TransformMeta transform) {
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
