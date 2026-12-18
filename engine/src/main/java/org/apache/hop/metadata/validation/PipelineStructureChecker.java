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

package org.apache.hop.metadata.validation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformErrorMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.missing.Missing;

/**
 * Checks how the transforms of a pipeline fit together: hops and error handling that lead to a
 * transform the pipeline does not have, transforms that share a name, and transforms whose plugin
 * is not installed.
 *
 * <p>The checks only look at the pipeline itself. They run no transform {@code check()}, open no
 * database connection and need no metadata, so they are as cheap on a server as in Hop GUI.
 */
public final class PipelineStructureChecker {

  public static final String ERROR_HOP_TO_UNKNOWN_TRANSFORM = "HOP_TO_UNKNOWN_TRANSFORM";
  public static final String ERROR_ERROR_HANDLING_TO_UNKNOWN_TRANSFORM =
      "ERROR_HANDLING_TO_UNKNOWN_TRANSFORM";
  public static final String ERROR_DUPLICATE_TRANSFORM_NAME = "DUPLICATE_TRANSFORM_NAME";

  private static final Class<?> PKG = PipelineStructureChecker.class;

  private PipelineStructureChecker() {}

  /**
   * Check the structure of a pipeline.
   *
   * @param pipelineMeta the pipeline, may be null
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkPipeline(PipelineMeta pipelineMeta) {
    List<ICheckResult> remarks = checkHopsAndNames(pipelineMeta);
    if (pipelineMeta == null) {
      return remarks;
    }
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      ICheckResult remark = checkPlugin(transformMeta);
      if (remark != null) {
        remarks.add(remark);
      }
    }
    return remarks;
  }

  /**
   * Check the hops, the error handling and the names of a pipeline, leaving out the plugins. Verify
   * reports missing plugins per transform, as it always has, and adds these.
   *
   * @param pipelineMeta the pipeline, may be null
   * @return the problems found, possibly empty
   */
  public static List<ICheckResult> checkHopsAndNames(PipelineMeta pipelineMeta) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (pipelineMeta == null) {
      return remarks;
    }
    checkReferencesDroppedOnLoad(pipelineMeta, remarks);
    checkHops(pipelineMeta, remarks);
    checkErrorHandling(pipelineMeta, remarks);
    checkDuplicateNames(pipelineMeta, remarks);
    return remarks;
  }

  /**
   * Whether a transform plugin with this id is installed.
   *
   * @param pluginId the plugin id, as stored in a pipeline
   * @return true when the plugin registry knows the id
   */
  public static boolean isKnownTransformPlugin(String pluginId) {
    return !Utils.isEmpty(pluginId)
        && PluginRegistry.getInstance().findPluginWithId(TransformPluginType.class, pluginId)
            != null;
  }

  /**
   * A transform whose plugin is not installed. Loading turns such a transform into a {@link
   * Missing} placeholder, which keeps its settings so the pipeline can be saved again unchanged.
   *
   * @param transformMeta the transform
   * @return the remark, or null when the plugin is installed
   */
  public static ICheckResult checkPlugin(TransformMeta transformMeta) {
    if (transformMeta == null || !(transformMeta.getTransform() instanceof Missing missing)) {
      return null;
    }
    // This is the remark Hop's verify has always made, word for word and without an error code, so
    // translations, lint rules and lint reports that name it keep working.
    return new CheckResult(
        ICheckResult.TYPE_RESULT_ERROR,
        BaseMessages.getString(
            PipelineMeta.class,
            "PipelineMeta.CheckResult.TypeResultError.TransformPluginNotFound.Description",
            missing.getMissingPluginId()),
        transformMeta);
  }

  /** Loading leaves out a hop with an end it cannot find: report what it left out. */
  private static void checkReferencesDroppedOnLoad(
      PipelineMeta pipelineMeta, List<ICheckResult> remarks) {
    for (PipelineMeta.DroppedReference dropped : pipelineMeta.getReferencesDroppedOnLoad()) {
      TransformMeta transform = dropped.transform();
      String message;
      String errorCode;
      if (dropped.errorHandling()) {
        errorCode = ERROR_ERROR_HANDLING_TO_UNKNOWN_TRANSFORM;
        message =
            BaseMessages.getString(
                PKG, "PipelineStructureChecker.ErrorHandlingDroppedOnLoad", name(transform));
      } else if (transform == null) {
        errorCode = ERROR_HOP_TO_UNKNOWN_TRANSFORM;
        message = BaseMessages.getString(PKG, "PipelineStructureChecker.HopDroppedOnLoad.NoEnd");
      } else {
        errorCode = ERROR_HOP_TO_UNKNOWN_TRANSFORM;
        message =
            BaseMessages.getString(
                PKG,
                dropped.transformIsSource()
                    ? "PipelineStructureChecker.HopDroppedOnLoad.From"
                    : "PipelineStructureChecker.HopDroppedOnLoad.To",
                transform.getName());
      }
      remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorCode, message, transform));
    }
  }

  /** A hop built in code can still point at a transform that was never added, or was removed. */
  private static void checkHops(PipelineMeta pipelineMeta, List<ICheckResult> remarks) {
    for (PipelineHopMeta hop : pipelineMeta.getPipelineHops()) {
      TransformMeta from = hop.getFromTransform();
      TransformMeta to = hop.getToTransform();
      boolean fromKnown = isInPipeline(pipelineMeta, from);
      boolean toKnown = isInPipeline(pipelineMeta, to);
      if (fromKnown && toKnown) {
        continue;
      }
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              ERROR_HOP_TO_UNKNOWN_TRANSFORM,
              BaseMessages.getString(
                  PKG, "PipelineStructureChecker.HopToUnknownTransform", name(from), name(to)),
              fromKnown ? from : (toKnown ? to : null)));
    }
  }

  private static void checkErrorHandling(PipelineMeta pipelineMeta, List<ICheckResult> remarks) {
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      TransformErrorMeta errorMeta = transformMeta.getTransformErrorMeta();
      if (errorMeta == null || errorMeta.getTargetTransform() == null) {
        continue;
      }
      TransformMeta target = errorMeta.getTargetTransform();
      if (!isInPipeline(pipelineMeta, target)) {
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                ERROR_ERROR_HANDLING_TO_UNKNOWN_TRANSFORM,
                BaseMessages.getString(
                    PKG,
                    "PipelineStructureChecker.ErrorHandlingToUnknownTransform",
                    transformMeta.getName(),
                    target.getName()),
                transformMeta));
      }
    }
  }

  /**
   * Hops, error handling and the transforms that read from another transform all find it by name,
   * ignoring case, and take the first match. A second transform with the same name is never reached
   * that way.
   */
  private static void checkDuplicateNames(PipelineMeta pipelineMeta, List<ICheckResult> remarks) {
    Map<String, List<TransformMeta>> byName = new LinkedHashMap<>();
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      if (Utils.isEmpty(transformMeta.getName())) {
        continue;
      }
      byName
          .computeIfAbsent(transformMeta.getName().toLowerCase(Locale.ROOT), k -> new ArrayList<>())
          .add(transformMeta);
    }
    for (List<TransformMeta> sameName : byName.values()) {
      for (int i = 1; i < sameName.size(); i++) {
        TransformMeta duplicate = sameName.get(i);
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                ERROR_DUPLICATE_TRANSFORM_NAME,
                BaseMessages.getString(
                    PKG, "PipelineStructureChecker.DuplicateTransformName", duplicate.getName()),
                duplicate));
      }
    }
  }

  /** Hops and error handling are saved by name, so a transform is in the pipeline by name. */
  private static boolean isInPipeline(PipelineMeta pipelineMeta, TransformMeta transformMeta) {
    return transformMeta != null
        && !Utils.isEmpty(transformMeta.getName())
        && pipelineMeta.findTransform(transformMeta.getName()) != null;
  }

  private static String name(TransformMeta transformMeta) {
    return transformMeta == null || transformMeta.getName() == null ? "?" : transformMeta.getName();
  }
}
