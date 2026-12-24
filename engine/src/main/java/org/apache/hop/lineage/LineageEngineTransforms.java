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

package org.apache.hop.lineage;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hop.core.Const;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.lineage.model.LineagePayload;
import org.apache.hop.lineage.model.RunLifecycleLineagePayload;
import org.apache.hop.lineage.model.RunLifecyclePhase;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformPrepareOnce;
import org.apache.hop.pipeline.engine.IEngineComponent;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.engine.PipelineEngineCapabilities;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The transforms of a pipeline run on an engine that runs them elsewhere, such as on Beam or Spark
 * workers ({@code transformLineageDeclared} in {@link PipelineEngineCapabilities}). The pipelines
 * those workers run the transforms in report nothing ({@link
 * LineageSinkRoutes#VAR_REPORTED_BY_ENGINE}): the run reports its transforms itself, under its own
 * run id, as a local run does.
 *
 * <p>Each transform starts when the run starts. When the run ends, each transform reports the
 * tables, files and other datasets it declares ({@link LineageDefinitions#declaredIo}), then its
 * end with the row counts the engine gathered for it. A transform fails when the engine counted
 * errors for it; when the run failed and the engine can't tell which transform did, every transform
 * of the run fails. What a transform only knows while it runs, such as a file name that comes from
 * a field, is not reported.
 */
public final class LineageEngineTransforms {

  /** Where a run keeps the run ids of its transforms, in its extension data. */
  static final String EXTENSION_DATA_KEY = "lineage.engineTransforms";

  private LineageEngineTransforms() {}

  /**
   * Whether the run reports its transforms here: its engine runs them elsewhere, and is observed.
   */
  static boolean reportsTransforms(IPipelineEngine<PipelineMeta> pipeline) {
    if (pipeline == null || pipeline.getPipelineMeta() == null) {
      return false;
    }
    PipelineEngineCapabilities capabilities = pipeline.getEngineCapabilities();
    return capabilities != null && capabilities.isTransformLineageDeclared();
  }

  /**
   * The run started: each transform the engine runs starts. A transform only behind disabled hops
   * doesn't run ({@link TransformPrepareOnce#activeTransforms}). Never throws.
   */
  public static void started(IPipelineEngine<PipelineMeta> pipeline) {
    try {
      if (!reportsTransforms(pipeline)) {
        return;
      }
      PipelineMeta meta = pipeline.getPipelineMeta();
      Set<TransformMeta> active = TransformPrepareOnce.activeTransforms(meta);
      // Kept before the first transform starts, so the end of the run ends the transforms that
      // started even when a later one can't
      Map<String, String> runIds = new ConcurrentHashMap<>();
      pipeline.getExtensionDataMap().put(EXTENSION_DATA_KEY, runIds);
      for (TransformMeta transformMeta : LineageDefinitions.inGraphOrder(meta)) {
        if (!active.contains(transformMeta)) {
          continue;
        }
        String runId = UUID.randomUUID().toString();
        LineageContext.Builder ctx = context(pipeline, transformMeta, runId);
        LineageTransformLogic.put(ctx, transformMeta, pipeline);
        lifecycle(ctx.build(), RunLifecyclePhase.STARTED);
        runIds.put(transformMeta.getName(), runId);
      }
    } catch (Exception e) {
      logSkipped(pipeline, e);
    }
  }

  /**
   * The run ended: each transform that started reports what it declares it read and wrote, and
   * ends. Called before the run's own end. Never throws.
   *
   * @param failed whether the run failed
   */
  public static void finished(IPipelineEngine<PipelineMeta> pipeline, boolean failed) {
    try {
      final var data = pipeline == null ? null : pipeline.getExtensionDataMap();
      if (data == null
          || !(data.remove(EXTENSION_DATA_KEY) instanceof Map<?, ?> runIds)
          || !LineageSinkRoutes.isEnabled(pipeline)) {
        return;
      }
      PipelineMeta meta = pipeline.getPipelineMeta();
      List<TransformMeta> transforms = LineageDefinitions.inGraphOrder(meta);
      Map<String, List<IEngineComponent>> components = new LinkedHashMap<>();
      boolean errorsCounted = false;
      for (TransformMeta transformMeta : transforms) {
        List<IEngineComponent> copies = componentsOf(pipeline, transformMeta.getName());
        components.put(transformMeta.getName(), copies);
        errorsCounted |= errors(copies) > 0;
      }
      for (TransformMeta transformMeta : transforms) {
        if (!(runIds.get(transformMeta.getName()) instanceof String runId)) {
          continue;
        }
        List<IEngineComponent> copies = components.get(transformMeta.getName());
        long errors = errors(copies);
        boolean transformFailed = errors > 0 || (failed && !errorsCounted);
        declaredIo(pipeline, meta, transformMeta, runId, !transformFailed);

        LineageContext.Builder ctx = context(pipeline, transformMeta, runId);
        ctx.putAttribute("transformErrors", Long.toString(errors));
        ctx.putAttribute(
            LineageRunLifecycleEmitter.OUTCOME,
            transformFailed
                ? LineageRunLifecycleEmitter.FAILED
                : LineageRunLifecycleEmitter.SUCCESS);
        LineageRowCounts.putTransformCounts(ctx, copies);
        lifecycle(
            ctx.build(), transformFailed ? RunLifecyclePhase.FAILED : RunLifecyclePhase.FINISHED);
      }
    } catch (Exception e) {
      logSkipped(pipeline, e);
    }
  }

  private static void declaredIo(
      IPipelineEngine<PipelineMeta> pipeline,
      PipelineMeta meta,
      TransformMeta transformMeta,
      String runId,
      boolean success) {
    List<LineagePayload> payloads;
    try {
      payloads = LineageDefinitions.declaredIo(meta, transformMeta, pipeline, true, success);
    } catch (Exception e) {
      ILogChannel log = pipeline.getLogChannel();
      if (log != null) {
        log.logDetailed(
            "Lineage: unable to tell what transform '"
                + transformMeta.getName()
                + "' reads and writes; it is reported without it: "
                + e.getMessage());
      }
      return;
    }
    if (payloads.isEmpty()) {
      return;
    }
    LineageContext context = context(pipeline, transformMeta, runId).build();
    for (LineagePayload payload : payloads) {
      LineageHub.getInstance()
          .emit(LineageEvent.of(LineageDefinitions.kindOf(payload), context, payload));
    }
  }

  private static LineageContext.Builder context(
      IPipelineEngine<PipelineMeta> pipeline, TransformMeta transformMeta, String runId) {
    LineageContext.Builder ctx =
        LineageRunLifecycleEmitter.transformContextBuilder(
            pipeline, pipeline, runId, transformMeta.getName(), 0);
    LineageRunLifecycleEmitter.fillDescription(ctx, transformMeta.getDescription());
    if (!Utils.isEmpty(transformMeta.getTransformPluginId())) {
      ctx.putAttribute("transformPluginId", transformMeta.getTransformPluginId());
    }
    return ctx;
  }

  private static void lifecycle(LineageContext context, RunLifecyclePhase phase) {
    LineageHub.getInstance()
        .emit(
            LineageEvent.of(
                LineageEventKind.RUN_LIFECYCLE,
                context,
                new RunLifecycleLineagePayload(phase, null)));
  }

  private static List<IEngineComponent> componentsOf(
      IPipelineEngine<PipelineMeta> pipeline, String transformName) {
    try {
      List<IEngineComponent> copies = pipeline.getComponentCopies(transformName);
      return copies == null ? List.of() : new ArrayList<>(copies);
    } catch (Exception e) {
      return List.of();
    }
  }

  private static long errors(List<IEngineComponent> components) {
    long errors = 0;
    for (IEngineComponent component : components) {
      errors += component.getErrors();
    }
    return errors;
  }

  private static void logSkipped(IPipelineEngine<PipelineMeta> pipeline, Exception e) {
    ILogChannel log = pipeline != null ? pipeline.getLogChannel() : null;
    if (log != null) {
      log.logDebug("Lineage of the transforms skipped: " + Const.NVL(e.getMessage(), e.toString()));
    }
  }
}
