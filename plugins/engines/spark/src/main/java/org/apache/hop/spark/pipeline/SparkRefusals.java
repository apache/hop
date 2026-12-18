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

package org.apache.hop.spark.pipeline;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.core.SparkHopPartitioning;
import org.apache.hop.spark.pipeline.handler.SparkGenericTransformHandler;
import org.apache.hop.spark.pipeline.handler.SparkMultiMapping;

/**
 * What the native Spark engine refuses to run, and why. A run asks before Spark starts ({@link
 * HopPipelineMetaToSparkConverter#validatePipeline()}), wherever it runs, and the plan of the
 * canvas badges asks the same, so that a refused transform shows as refused.
 */
public final class SparkRefusals {

  /** The mappings whose child pipeline runs inside the partitions, transform by transform. */
  static final Set<String> MAPPING_PLUGIN_IDS = Set.of("SimpleMapping", "MultiMapping");

  /** How deep mappings in mappings are looked into. */
  private static final int MAX_MAPPING_DEPTH = 10;

  private SparkRefusals() {}

  /** Why the engine refuses to run the transform, or null when it runs it. */
  public static String refusal(
      PipelineMeta pipelineMeta, TransformMeta transformMeta, IVariables variables) {
    String refusal = ofTheTransform(transformMeta);
    if (refusal == null) {
      refusal = multiMapping(pipelineMeta, transformMeta);
    }
    if (refusal == null) {
      refusal = distribute(pipelineMeta, transformMeta);
    }
    if (refusal == null) {
      refusal = partitioning(pipelineMeta, transformMeta);
    }
    if (refusal == null) {
      refusal = childPipeline(transformMeta, variables, 0);
    }
    return refusal;
  }

  /** A transform plugin that isn't installed, or a transform Spark partitions can't run. */
  static String ofTheTransform(TransformMeta transformMeta) {
    String pluginId = transformMeta.getTransformPluginId();
    if (transformMeta.isMissing()) {
      return "Transform '"
          + transformMeta.getName()
          + "' ("
          + pluginId
          + "): the transform plugin is not installed in this Hop. Install the plugin or remove"
          + " the transform.";
    }
    String reason =
        pluginId == null
            ? null
            : HopPipelineMetaToSparkConverter.HARD_BANNED_PLUGIN_IDS.get(pluginId);
    return reason == null
        ? null
        : "Transform '" + transformMeta.getName() + "' (" + pluginId + "): " + reason;
  }

  /** A Mapping (multiple inputs/outputs) with inputs or outputs the engine can't wire up. */
  static String multiMapping(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    if (!SparkMultiMapping.PLUGIN_ID.equals(transformMeta.getTransformPluginId())) {
      return null;
    }
    String reason;
    try {
      reason = SparkMultiMapping.refusal(pipelineMeta, transformMeta);
    } catch (HopException e) {
      reason = e.getMessage().trim();
    }
    return reason == null ? null : "Transform '" + transformMeta.getName() + "': " + reason;
  }

  /**
   * Rows dealt out over several next transforms (data movement: distribute). The local engine gives
   * each next transform a share of the rows, round robin; Spark has no such split.
   */
  static String distribute(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    if (!transformMeta.isDistributes()) {
      return null;
    }
    List<TransformMeta> next = new ArrayList<>(pipelineMeta.findNextTransforms(transformMeta));
    if (transformMeta.isDoingErrorHandling()) {
      next.remove(transformMeta.getTransformErrorMeta().getTargetTransform());
    }
    if (next.size() < 2) {
      return null;
    }
    ITransformMeta meta = transformMeta.getTransform();
    if (meta != null) {
      meta.searchInfoAndTargetTransforms(pipelineMeta.getTransforms());
      if (!SparkGenericTransformHandler.resolveTargetTransformNames(transformMeta).isEmpty()) {
        // Target streams decide where each row goes, not the data movement
        return null;
      }
    }
    return "Transform '"
        + transformMeta.getName()
        + "' distributes its rows over "
        + next.size()
        + " next transforms (round robin), which the native Spark engine does not do: every next"
        + " transform would get all rows. Copy the rows to every next transform instead (data"
        + " movement: copy), or send them with target streams (Filter rows, Switch / case).";
  }

  /** A partitioning method Spark has no shuffle for, such as Mirror. */
  static String partitioning(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    if (!transformMeta.isPartitioned()
        || pipelineMeta.findPreviousTransforms(transformMeta, false).isEmpty()) {
      // A transform without main input isn't shuffled
      return null;
    }
    try {
      SparkHopPartitioning.placement(transformMeta);
      return null;
    } catch (HopException e) {
      return e.getMessage().trim();
    }
  }

  /**
   * A transform the engine refuses inside the child pipeline of a mapping: the child pipeline runs
   * inside the partitions, with the same limits. A child pipeline that can't be loaded now is left
   * to the run, which reports it.
   */
  static String childPipeline(TransformMeta transformMeta, IVariables variables, int depth) {
    if (depth >= MAX_MAPPING_DEPTH
        || !MAPPING_PLUGIN_IDS.contains(transformMeta.getTransformPluginId())
        || !(transformMeta.getTransform() instanceof TransformWithMappingMeta<?, ?> mapping)) {
      return null;
    }
    PipelineMeta parent = transformMeta.getParentPipelineMeta();
    PipelineMeta child;
    try {
      child =
          TransformWithMappingMeta.loadMappingMeta(
              mapping, parent == null ? null : parent.getMetadataProvider(), variables);
    } catch (Exception | LinkageError e) {
      return null;
    }
    if (child == null) {
      return null;
    }
    for (TransformMeta childTransform : child.getTransforms()) {
      String refusal = ofTheTransform(childTransform);
      if (refusal == null) {
        refusal = childPipeline(childTransform, variables, depth + 1);
      }
      if (refusal != null) {
        return "Transform '"
            + transformMeta.getName()
            + "': its child pipeline '"
            + child.getName()
            + "' runs on Spark with it. "
            + refusal;
      }
    }
    return null;
  }
}
