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

package org.apache.hop.pipeline.transform;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.BlockingRowSet;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.InlineRowSet;
import org.apache.hop.core.LockFreeRowSet;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.execution.context.ExecutionScope;
import org.apache.hop.pipeline.Pipeline;

/** Internal local engine planner and worker for synchronous, forward row delivery. */
public final class InlineTransformChain implements Runnable {
  // Inline calls are nested by depth, not row count. Bound stack usage independently of pipeline
  // size.
  private static final int MAX_STAGES = 8;

  private final List<Stage> stages;
  private final List<Link> links = new ArrayList<>();
  private volatile Thread worker;
  private Stage failedStage;
  private Throwable failure;

  private static final class Stage {
    private final BaseTransform<?, ?> transform;
    private final RunThread lifecycle;

    private Stage(TransformMetaDataCombi combi) {
      transform = (BaseTransform<?, ?>) combi.transform;
      lifecycle = new RunThread(combi);
    }
  }

  /** A logical edge and the downstream transform's call-scoped input. */
  final class Link {
    private final InlineRowSet binding = new InlineRowSet();
    private final Stage source;
    private final Stage target;
    // No queue or per-row wrapper. Each reference is released as it is consumed.
    private final Object[][] batchRows;
    private final IRowMeta[] batchMetas;
    private int batchCount;
    private Object[] row;
    private boolean active;
    private boolean read;

    private Link(IRowSet oldBinding, Stage source, Stage target, int batchSize) {
      batchRows = batchSize > 1 ? new Object[batchSize][] : null;
      batchMetas = batchRows == null ? null : new IRowMeta[batchSize];
      this.source = source;
      this.target = target;
      binding.setThreadNameFromToCopy(
          oldBinding.getOriginTransformName(), oldBinding.getOriginTransformCopy(),
          oldBinding.getDestinationTransformName(), oldBinding.getDestinationTransformCopy());
      binding.setRowMeta(oldBinding.getRowMeta());
    }

    InlineRowSet binding() {
      return binding;
    }

    Object[] read() throws HopTransformException {
      if (worker != Thread.currentThread() || !active || read) {
        throw new HopTransformException("Expected exactly one getRow() in inline call: " + binding);
      }
      read = true;
      return row;
    }

    void deliver(IRowMeta meta, Object[] value) throws HopTransformException {
      if (worker != Thread.currentThread()
          || active
          || value == null
          || (binding.isDone() && !source.transform.isSafeStopped())) {
        throw new HopTransformException("Invalid inline row delivery: " + binding);
      }
      if (failure != null) {
        throw new HopTransformException("Inline chain has already failed", failure);
      }
      if (stopped()) {
        return;
      }
      publishRowMeta(meta);
      if (batchRows == null) {
        invokeWithContext(value);
      } else {
        batchRows[batchCount] = value;
        batchMetas[batchCount++] = meta;
        if (batchCount == batchRows.length) {
          flush();
        }
      }
    }

    private void publishRowMeta(IRowMeta meta) {
      // Publish on put and during replay. Targeted puts may supply different metadata
      // instances even when the layouts are equal.
      if (binding.getRowMeta() != meta) {
        binding.setRowMeta(meta);
      }
    }

    private boolean stopped() {
      return target.transform.isStopped() || target.transform.getPipeline().isStopped();
    }

    private void invokeWithContext(Object[] value) throws HopTransformException {
      try (ExecutionScope scope = ExecutionContexts.activate(target.transform.getLogChannelId())) {
        invoke(value);
      }
    }

    private void flush() throws HopTransformException {
      if (batchCount == 0) {
        return;
      }
      try (ExecutionScope scope = ExecutionContexts.activate(target.transform.getLogChannelId())) {
        for (int i = 0; i < batchCount && failure == null && !stopped(); i++) {
          publishRowMeta(batchMetas[i]);
          invoke(batchRows[i]);
          batchRows[i] = null;
          batchMetas[i] = null;
        }
      }
      batchCount = 0;
    }

    private void discard() {
      if (batchRows != null) {
        Arrays.fill(batchRows, null);
        Arrays.fill(batchMetas, null);
      }
    }

    private void invoke(Object[] value) throws HopTransformException {
      active = true;
      read = false;
      row = value;
      try {
        final boolean more = target.transform.processRow();
        final boolean hasRow = value != null;
        if ((!read || more != hasRow || (hasRow && target.transform.inlineOutputIsDone()))
            && !target.transform.isStopped()) {
          throw new HopTransformException("Invalid inline processRow() result: " + binding);
        }
      } catch (Throwable t) {
        rememberFailure(target, t);
        if (t instanceof Error error) {
          throw error;
        }
        throw new HopTransformException("Inline processing failed at " + binding, t);
      } finally {
        row = null;
        active = false;
      }
    }
  }

  /** Plan from prepared runtime bindings; ordinary buffers remain intact until startup commits. */
  public static Map<TransformMetaDataCombi, List<TransformMetaDataCombi>> plan(Pipeline pipeline) {
    final var next = new IdentityHashMap<TransformMetaDataCombi, List<TransformMetaDataCombi>>();
    final Set<TransformMetaDataCombi> hasPrevious =
        Collections.newSetFromMap(new IdentityHashMap<>());
    final var eligible = new IdentityHashMap<TransformMetaDataCombi, BaseTransform<?, ?>>();
    final var copiesByName = new HashMap<String, Map<Integer, TransformMetaDataCombi>>();
    final Set<TransformMeta> errorParticipants = Collections.newSetFromMap(new IdentityHashMap<>());
    pipeline.getPipelineMeta().getPipelineHops().stream()
        .filter(hop -> hop.isEnabled() && hop.isErrorHop())
        .forEach(
            hop -> {
              errorParticipants.add(hop.getFromTransform());
              errorParticipants.add(hop.getToTransform());
            });
    final Set<IRowSet> runtimeBindings = Collections.newSetFromMap(new IdentityHashMap<>());
    runtimeBindings.addAll(pipeline.getRowsets());
    for (final var combi : pipeline.getTransforms()) {
      final var inputs = combi.transform.getInputRowSets();
      final var outputs = combi.transform.getOutputRowSets();
      // A certified source can head a unit; only consumers need a bound input.
      if ((inputs.isEmpty()
              ? combi.meta.canStartWithoutInput()
              : inputs.size() == 1 && combi.meta.consumesMainInput())
          && !errorParticipants.contains(combi.transformMeta)
          && eligible(combi)
          && runtimeBindings.containsAll(inputs)
          && runtimeBindings.containsAll(outputs)) {
        eligible.put(combi, (BaseTransform<?, ?>) combi.transform);
        copiesByName
            .computeIfAbsent(combi.transformName, unused -> new HashMap<>())
            .put(combi.copy, combi);
      }
    }
    if (eligible.isEmpty()) {
      return Map.of();
    }
    final var outsideLoop = outsideBackpressureLoops(pipeline.getTransforms());
    for (final var entry : eligible.entrySet()) {
      final var from = entry.getKey();
      if (!outsideLoop.contains(from)) {
        continue;
      }
      final var outputs = entry.getValue().getOutputRowSets();
      for (final IRowSet output : outputs) {
        if (outputs.size() > 1
            && (from.transformMeta.getCopies(pipeline) != 1
                || !from.meta.supportsTargetedInlineOutput(output.getDestinationTransformName()))) {
          continue;
        }
        if ((output.getClass() != BlockingRowSet.class && output.getClass() != LockFreeRowSet.class)
            || output.isDone()
            || output.size() != 0
            || output.getRowMeta() != null
            || output.getRemoteHopServerName() != null
            || !runtimeBindings.contains(output)
            || output.getOriginTransformCopy() != output.getDestinationTransformCopy()
            || !from.transformName.equals(output.getOriginTransformName())
            || from.copy != output.getOriginTransformCopy()) {
          continue;
        }
        final var targetCopies = copiesByName.get(output.getDestinationTransformName());
        final var to =
            targetCopies == null ? null : targetCopies.get(output.getDestinationTransformCopy());
        if (to == null
            || !outsideLoop.contains(to)
            || from.transformMeta.getCopies(pipeline) != to.transformMeta.getCopies(pipeline)) {
          continue;
        }
        final var inputs = eligible.get(to).getInputRowSets();
        if (inputs.size() != 1 || inputs.getFirst() != output) {
          continue;
        }
        final var policy = to.transformMeta.getInlineChainingPolicy();
        // A lock-free handoff can cost less than serializing two stages on one worker.
        if (policy == InlineChainingPolicy.NEVER
            || (policy == InlineChainingPolicy.AUTO && output instanceof LockFreeRowSet)) {
          continue;
        }
        final var choices = next.computeIfAbsent(from, unused -> new ArrayList<>());
        choices.add(to);
        hasPrevious.add(to);
      }
    }

    final int processors = Math.max(1, Runtime.getRuntime().availableProcessors());
    final var units = new IdentityHashMap<TransformMetaDataCombi, List<TransformMetaDataCombi>>();
    final var heads = new ArrayDeque<TransformMetaDataCombi>();
    for (final var head : pipeline.getTransforms()) {
      if (!hasPrevious.contains(head) && next.containsKey(head)) {
        heads.add(head);
      }
    }
    while (!heads.isEmpty()) {
      var stage = heads.removeFirst();
      final var chain = new ArrayList<TransformMetaDataCombi>();
      chain.add(stage);
      int moderate = 0;
      while (next.containsKey(stage)) {
        // A targeted fork can inline only one route. Prefer an explicit request over AUTO.
        final var choices = next.get(stage);
        if (choices.size() > 1) {
          choices.sort(
              Comparator.comparing(
                  c -> c.transformMeta.getInlineChainingPolicy() != InlineChainingPolicy.ALWAYS));
        }
        TransformMetaDataCombi selected = null;
        // Count prepared upstream lanes, never sibling hops or unrelated pipeline workers.
        final int lanes = copiesByName.get(stage.transformName).size();
        for (final var candidate : choices) {
          if (selected == null && chain.size() < MAX_STAGES) {
            final var policy = candidate.transformMeta.getInlineChainingPolicy();
            final var cost = policy == InlineChainingPolicy.AUTO ? estimateCost(candidate) : null;
            if (policy == InlineChainingPolicy.ALWAYS
                || (cost != null && cost.allowsAutomatic(lanes, processors, moderate))) {
              selected = candidate;
              if (cost == InlineChainingCost.MODERATE) {
                moderate++;
              }
            }
            final var log = candidate.transform.getLogChannel();
            if (log.isDetailed()) {
              log.logDetailed(
                  "Inline chaining "
                      + stage.transformName
                      + " -> "
                      + candidate.transformName
                      + ": "
                      + policy
                      + (cost == null ? "" : " " + cost)
                      + ", lanes="
                      + lanes
                      + ", processors="
                      + processors
                      + (selected == null ? ", buffered" : ", fused"));
            }
          }
          // A buffered incoming edge does not prevent a new chain starting at its target.
          if (candidate != selected && next.containsKey(candidate)) {
            heads.add(candidate);
          }
        }
        if (selected == null) {
          break;
        }
        stage = selected;
        chain.add(stage);
      }
      if (chain.size() > 1) {
        units.put(chain.getFirst(), chain);
      }
    }
    return units;
  }

  private static InlineChainingCost estimateCost(final TransformMetaDataCombi candidate) {
    try {
      final var cost = candidate.meta.estimateInlineChainingCost(candidate.transform);
      return cost == null ? InlineChainingCost.HEAVY : cost;
    } catch (RuntimeException e) {
      // A plugin hint must not prevent an otherwise valid buffered pipeline from starting.
      candidate
          .transform
          .getLogChannel()
          .logDetailed("Cannot estimate inline cost: " + e.getMessage());
      return InlineChainingCost.HEAVY;
    }
  }

  private static Set<TransformMetaDataCombi> outsideBackpressureLoops(
      final List<TransformMetaDataCombi> transforms) {
    // Peel leaves from the undirected physical graph. The remaining 2-core contains every
    // split/rejoin path and also paths connecting loops. Keep even attachments to it buffered.
    // Include ineligible transforms and each binding separately (parallel edges are a loop).
    final var producers = new IdentityHashMap<IRowSet, TransformMetaDataCombi>();
    final var consumers = Collections.newSetFromMap(new IdentityHashMap<IRowSet, Boolean>());
    final var neighbors =
        new IdentityHashMap<TransformMetaDataCombi, List<TransformMetaDataCombi>>();
    for (final var copy : transforms) {
      neighbors.put(copy, new ArrayList<>());
      for (final var output : copy.transform.getOutputRowSets()) {
        if (producers.put(output, copy) != null) {
          return Set.of();
        }
      }
    }
    for (final var copy : transforms) {
      for (final var input : copy.transform.getInputRowSets()) {
        final var producer = producers.get(input);
        if (producer != null) {
          if (!consumers.add(input)) {
            return Set.of();
          }
          neighbors.get(producer).add(copy);
          neighbors.get(copy).add(producer);
        }
      }
    }
    final var degree = new IdentityHashMap<TransformMetaDataCombi, Integer>();
    final var leaves = new ArrayDeque<TransformMetaDataCombi>();
    neighbors.forEach(
        (copy, adjacent) -> {
          degree.put(copy, adjacent.size());
          if (adjacent.size() <= 1) {
            leaves.add(copy);
          }
        });
    final var outside =
        Collections.newSetFromMap(new IdentityHashMap<TransformMetaDataCombi, Boolean>());
    while (!leaves.isEmpty()) {
      final var leaf = leaves.removeFirst();
      outside.add(leaf);
      for (final var neighbor : neighbors.get(leaf)) {
        if (degree.merge(neighbor, -1, Integer::sum) == 1) {
          leaves.add(neighbor);
        }
      }
    }
    return outside;
  }

  private static boolean eligible(TransformMetaDataCombi combi) {
    return combi.transform instanceof BaseTransform<?, ?> base
        && base.allowsInlineChaining()
        && combi.meta.supportsInlineChaining()
        && !combi.transformMeta.isMapping()
        && !combi.transformMeta.isPartitioned()
        && !combi.transformMeta.isDoingErrorHandling()
        && combi.meta.getTransformIOMeta().getInfoStreams().stream()
            .noneMatch(
                stream ->
                    stream.getTransformMeta() != null
                        || (stream.getSubject() != null && !stream.getSubject().isBlank()));
  }

  /** Replace the prepared edge buffers with logical bindings visible to normal route lookup. */
  public InlineTransformChain(
      Pipeline pipeline, List<TransformMetaDataCombi> unit, int configuredBatchSize) {
    final var head = unit.getFirst();
    // There is no reliable EOF/idle signal at a buffered boundary. Never hold a partially
    // filled batch for streaming sources or a chain whose upstream lifetime is unknown.
    final int batchSize =
        head.transform.getInputRowSets().isEmpty()
                && head.meta.isBoundedInlineSource()
                && unit.stream()
                    .limit(unit.size() - 1L)
                    .allMatch(combi -> combi.transform.getOutputRowSets().size() == 1)
            ? Math.max(1, configuredBatchSize)
            : 1;
    stages = unit.stream().map(Stage::new).toList();
    for (int i = 1; i < stages.size(); i++) {
      final var source = stages.get(i - 1);
      final var target = stages.get(i);
      final IRowSet original = target.transform.getInputRowSets().getFirst();
      final var link = new Link(original, source, target, batchSize);
      final int index = pipeline.getRowsets().indexOf(original);
      pipeline.getRowsets().set(index, link.binding());
      final var outputs = new ArrayList<>(source.transform.getOutputRowSets());
      outputs.set(outputs.indexOf(original), link.binding());
      source.transform.setOutputRowSets(outputs);
      target.transform.setInputRowSets(new ArrayList<>(List.of(link.binding())));
      links.add(link);
    }
    for (final Link link : links) {
      link.source.transform.bindInlineOutput(link);
      link.target.transform.bindInlineInput(link);
    }
  }

  private void rememberFailure(Stage stage, Throwable error) {
    if (failure == null) {
      failedStage = stage;
      failure = error;
    }
  }

  @Override
  public void run() {
    worker = Thread.currentThread();
    final Stage head = stages.getFirst();
    Stage current = head;
    try {
      for (final Stage stage : stages) {
        current = stage;
        try (ExecutionScope scope = ExecutionContexts.activate(stage.transform.getLogChannelId())) {
          stage.lifecycle.startTransform();
        }
      }
      current = head;
      // Like RunThread, keep the head context active for the whole row loop. Inline consumers
      // still activate their own context and restore the head's context when they return.
      try (ExecutionScope scope = ExecutionContexts.activate(head.transform.getLogChannelId())) {
        while (!head.transform.isStopped() && head.transform.processRow() && failure == null) {
          if (links.getFirst().binding.isDone() && !head.transform.isStopped()) {
            throw new HopTransformException(
                "Inline chain head finished output before returning false");
          }
        }
      }
      if (failure == null && (!head.transform.isStopped() || head.transform.isSafeStopped())) {
        for (final Link link : links) {
          if (failure != null || link.target.transform.isStopped()) {
            break;
          }
          current = link.source;
          if (!link.binding.isDone()) {
            throw new HopTransformException(
                "Inline producer did not signal end of input: " + link.binding);
          }
          link.flush();
          if (failure == null && !link.stopped()) {
            link.invokeWithContext(null);
          }
        }
      }
    } catch (Throwable t) {
      rememberFailure(current, t);
    } finally {
      links.forEach(Link::discard);
      try {
        if (failedStage != null) {
          try (ExecutionScope scope =
              ExecutionContexts.activate(failedStage.transform.getLogChannelId())) {
            failedStage.lifecycle.reportRunFailure(failure);
          }
        }
      } finally {
        for (final Stage stage : stages) {
          try (ExecutionScope scope =
              ExecutionContexts.activate(stage.transform.getLogChannelId())) {
            stage.lifecycle.finishTransform(stage == failedStage ? failure : null);
          } catch (Throwable t) {
            // A failed cleanup must not prevent the other copies from finishing.
            stage.transform.getLogChannel().logError("Error finishing an inline transform", t);
          }
        }
      }
    }
  }
}
