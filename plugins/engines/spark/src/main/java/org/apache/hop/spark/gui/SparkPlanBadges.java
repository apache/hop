/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.spark.gui;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.WeakHashMap;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.engines.ISparkPipelineEngineRunConfiguration;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.hop.spark.pipeline.SparkTransformPlan;
import org.apache.hop.spark.util.SparkConst;
import org.apache.hop.spark.util.SparkRunMode;
import org.apache.hop.ui.hopgui.PaletteEngineFilter;

/**
 * The plan the canvas badges show: how every transform of a pipeline runs on the native Spark
 * engine, with the run configuration a run would most likely use (the default one when it is a
 * native Spark one, else the first native Spark one by name, else the engine's defaults). Worked
 * out again only when a setting, a transform, a hop, an error hop, a mapping's child pipeline file
 * or that run configuration changes, not when a transform is moved.
 */
final class SparkPlanBadges {

  /** What a badge area holds, for its tooltip. */
  record Badge(String transformName, SparkTransformPlan plan, String runConfigurationName) {}

  /** A run configuration to plan with; no name for the engine's defaults. */
  record PlannedFor(
      String name, ISparkPipelineEngineRunConfiguration configuration, String settings) {}

  private record Entry(
      int fingerprint, String runConfigurationName, Map<String, SparkTransformPlan> plan) {}

  private static final PlannedFor DEFAULTS =
      new PlannedFor(null, new SparkPipelineRunConfiguration(), "");

  /** How long a looked-up run configuration is used before the metadata is read again. */
  private static final long RUN_CONFIGURATION_MILLIS = 3000L;

  private static final Map<PipelineMeta, Entry> PLANS =
      Collections.synchronizedMap(new WeakHashMap<>());

  private static final Map<IHopMetadataProvider, PlannedFor> PLANNED_FOR =
      Collections.synchronizedMap(new WeakHashMap<>());
  private static final Map<IHopMetadataProvider, Long> PLANNED_AT =
      Collections.synchronizedMap(new WeakHashMap<>());

  private SparkPlanBadges() {}

  /** Whether the canvas designs for the native Spark engine ("Design for" on the toolbar). */
  static boolean designingForSpark() {
    return SparkConst.PLUGIN_ID.equals(PaletteEngineFilter.getPipelineDesignEngineId());
  }

  /** Works the plan out again when the pipeline or its run configuration changed. */
  static void refresh(PipelineMeta pipelineMeta, IVariables variables) {
    PlannedFor plannedFor = plannedFor(pipelineMeta.getMetadataProvider());
    int fingerprint =
        Objects.hash(
            fingerprint(pipelineMeta, variables), plannedFor.name(), plannedFor.settings());
    Entry entry = PLANS.get(pipelineMeta);
    if (entry != null && entry.fingerprint() == fingerprint) {
      return;
    }
    Map<String, SparkTransformPlan> plan;
    try {
      plan =
          HopPipelineMetaToSparkConverter.plan(variables, pipelineMeta, plannedFor.configuration());
    } catch (Exception | LinkageError e) {
      LogChannel.GENERAL.logDebug("No native Spark plan for the canvas: " + e.getMessage());
      plan = Map.of();
    }
    PLANS.put(pipelineMeta, new Entry(fingerprint, plannedFor.name(), plan));
  }

  /** The run configuration to plan with, read from the metadata at most every few seconds. */
  static PlannedFor plannedFor(IHopMetadataProvider metadataProvider) {
    if (metadataProvider == null) {
      return DEFAULTS;
    }
    long now = System.currentTimeMillis();
    PlannedFor cached = PLANNED_FOR.get(metadataProvider);
    Long at = PLANNED_AT.get(metadataProvider);
    if (cached != null && at != null && now - at < RUN_CONFIGURATION_MILLIS) {
      return cached;
    }
    PlannedFor plannedFor = lookUp(metadataProvider);
    PLANNED_FOR.put(metadataProvider, plannedFor);
    PLANNED_AT.put(metadataProvider, now);
    return plannedFor;
  }

  private static PlannedFor lookUp(IHopMetadataProvider metadataProvider) {
    try {
      List<PipelineRunConfiguration> all =
          metadataProvider.getSerializer(PipelineRunConfiguration.class).loadAll();
      all.sort(Comparator.comparing(PipelineRunConfiguration::getName));
      PipelineRunConfiguration chosen = null;
      for (PipelineRunConfiguration runConfiguration : all) {
        if (runConfiguration.getEngineRunConfiguration()
            instanceof ISparkPipelineEngineRunConfiguration) {
          if (runConfiguration.isDefaultSelection()) {
            chosen = runConfiguration;
            break;
          }
          if (chosen == null) {
            chosen = runConfiguration;
          }
        }
      }
      if (chosen == null) {
        return DEFAULTS;
      }
      String settings =
          new JsonMetadataParser<>(PipelineRunConfiguration.class, metadataProvider)
              .getJsonObject(chosen)
              .toJSONString();
      return new PlannedFor(
          chosen.getName(),
          (ISparkPipelineEngineRunConfiguration) chosen.getEngineRunConfiguration(),
          settings);
    } catch (Exception | LinkageError e) {
      LogChannel.GENERAL.logDebug(
          "No native Spark run configuration for the canvas: " + e.getMessage());
      return DEFAULTS;
    }
  }

  /** The run configuration the badges of the pipeline were planned with; null for the defaults. */
  static String runConfigurationName(PipelineMeta pipelineMeta) {
    Entry entry = PLANS.get(pipelineMeta);
    return entry == null ? null : entry.runConfigurationName();
  }

  static SparkTransformPlan plan(PipelineMeta pipelineMeta, String transformName) {
    Entry entry = PLANS.get(pipelineMeta);
    return entry == null ? null : entry.plan().get(transformName);
  }

  /**
   * The transforms with their settings, error hops and the last change of a mapping's child
   * pipeline file, and the hops; not where they are on the canvas.
   */
  static int fingerprint(PipelineMeta pipelineMeta, IVariables variables) {
    StringBuilder text = new StringBuilder();
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      text.append(transformMeta.getName())
          .append('|')
          .append(transformMeta.getTransformPluginId())
          .append('|')
          .append(transformMeta.getCopiesString())
          .append('|')
          .append(transformMeta.isDoingErrorHandling())
          .append('|')
          .append(transformMeta.isPartitioned())
          .append('|')
          // Kept in the transform's attributes, not in its settings
          .append(SparkRunMode.getOverride(transformMeta));
      try {
        text.append('|').append(transformMeta.getTransform().getXml());
        if (transformMeta.getTransformErrorMeta() != null) {
          text.append('|').append(transformMeta.getTransformErrorMeta().getXml());
        }
      } catch (HopException | RuntimeException e) {
        text.append("|?");
      }
      text.append('|').append(childPipelineChanged(transformMeta, variables));
      text.append('\n');
    }
    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      text.append(hop.getFromTransform() == null ? "" : hop.getFromTransform().getName())
          .append("->")
          .append(hop.getToTransform() == null ? "" : hop.getToTransform().getName())
          .append(hop.isEnabled())
          .append('\n');
    }
    return text.toString().hashCode();
  }

  /** When the child pipeline file of a mapping or executor last changed; 0 without one. */
  private static long childPipelineChanged(TransformMeta transformMeta, IVariables variables) {
    if (!(transformMeta.getTransform() instanceof TransformWithMappingMeta<?, ?> mapping)
        || mapping.getFilename() == null) {
      return 0L;
    }
    try {
      return HopVfs.getFileObject(variables.resolve(mapping.getFilename()))
          .getContent()
          .getLastModifiedTime();
    } catch (Exception e) {
      return -1L;
    }
  }
}
