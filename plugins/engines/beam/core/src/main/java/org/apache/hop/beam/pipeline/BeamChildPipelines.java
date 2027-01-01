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

package org.apache.hop.beam.pipeline;

import java.util.Set;
import org.apache.hop.beam.pipeline.handler.BeamGenericTransformHandler;
import org.apache.hop.beam.pipeline.handler.BeamKeyedTransforms;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.TransformWithMappingMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The rules of the Beam engines inside the child pipeline of a Simple mapping. The child pipeline
 * runs inside the mapping, in every Beam instance that runs the mapping, and gets the rows one at a
 * time: its transforms never see the end of their input, and none of them runs as a native Beam
 * transform. So the child pipeline refuses what Beam refuses, and also the transforms that need the
 * whole stream or that only give the right result as a native Beam transform.
 */
public final class BeamChildPipelines {

  /** The mapping whose child pipeline runs inside it, row by row. */
  static final String SIMPLE_MAPPING_PLUGIN_ID = "SimpleMapping";

  /**
   * Transforms that give the right result on Beam only as a native Beam transform. As Hop
   * transforms inside the child pipeline every instance would group, join, number or generate on
   * its own.
   */
  static final Set<String> NATIVE_ONLY_PLUGIN_IDS =
      Set.of(
          BeamConst.STRING_MEMORY_GROUP_BY_PLUGIN_ID,
          BeamConst.STRING_MERGE_JOIN_PLUGIN_ID,
          BeamConst.STRING_BEAM_ROW_GENERATOR_PLUGIN_ID,
          BeamConst.STRING_ADD_SEQUENCE_PLUGIN_ID,
          BeamConst.STRING_BEAM_BIGQUERY_INPUT_PLUGIN_ID,
          BeamConst.STRING_BEAM_BIGQUERY_OUTPUT_PLUGIN_ID);

  /** How deep mappings in mappings are looked into. */
  private static final int MAX_MAPPING_DEPTH = 10;

  private BeamChildPipelines() {}

  /**
   * Why the Beam engines refuse a transform of the child pipeline of a Simple mapping, or null when
   * the transform is no Simple mapping, or its child pipeline runs. A child pipeline that can't be
   * loaded now is left to the run, which reports it.
   *
   * @param transformMeta the transform
   * @param variables the variables to resolve the file name of the child pipeline
   * @param metadataProvider the metadata to load the child pipeline with
   * @return the reason, or null
   */
  public static String refusal(
      TransformMeta transformMeta, IVariables variables, IHopMetadataProvider metadataProvider) {
    return refusal(transformMeta, variables, metadataProvider, 0);
  }

  private static String refusal(
      TransformMeta transformMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      int depth) {
    if (depth >= MAX_MAPPING_DEPTH
        || !SIMPLE_MAPPING_PLUGIN_ID.equals(transformMeta.getTransformPluginId())
        || !(transformMeta.getTransform() instanceof TransformWithMappingMeta<?, ?> mapping)) {
      return null;
    }
    PipelineMeta child;
    try {
      child = TransformWithMappingMeta.loadMappingMeta(mapping, metadataProvider, variables);
    } catch (Exception | LinkageError e) {
      return null;
    }
    if (child == null) {
      return null;
    }
    for (TransformMeta childTransform : child.getTransforms()) {
      String refusal = ofTheChildTransform(childTransform);
      if (refusal == null) {
        refusal = refusal(childTransform, variables, metadataProvider, depth + 1);
      }
      if (refusal != null) {
        return "Transform '"
            + transformMeta.getName()
            + "': its child pipeline '"
            + child.getName()
            + "' runs inside it on Beam, row by row. "
            + refusal;
      }
    }
    return null;
  }

  /** Why a transform can't run inside the child pipeline of a Simple mapping on Beam. */
  static String ofTheChildTransform(TransformMeta transformMeta) {
    String pluginId = transformMeta.getTransformPluginId();
    if (pluginId == null) {
      return null;
    }
    String ban = HopPipelineMetaToBeamPipelineConverter.HARD_BANNED_PLUGIN_IDS.get(pluginId);
    if (ban != null) {
      return "Transform '" + transformMeta.getName() + "' (" + pluginId + "): " + ban;
    }
    if (BeamGenericTransformHandler.WHOLE_STREAM_PLUGIN_IDS.contains(pluginId)
        || BeamGenericTransformHandler.GROUP_BY_PLUGIN_ID.equals(pluginId)) {
      return "Transform '"
          + transformMeta.getName()
          + "' ("
          + pluginId
          + ") needs the end of its input, which it never sees there. It is not supported on"
          + " Beam inside a Simple mapping.";
    }
    if (NATIVE_ONLY_PLUGIN_IDS.contains(pluginId)
        || transformMeta.getTransform() instanceof IBeamPipelineTransformHandler) {
      return "Transform '"
          + transformMeta.getName()
          + "' ("
          + pluginId
          + ") runs correctly on Beam only as a native Beam transform, which it is not there. It"
          + " is not supported on Beam inside a Simple mapping.";
    }
    if (isGroupedOnKeys(transformMeta)) {
      return "Transform '"
          + transformMeta.getName()
          + "' ("
          + pluginId
          + ") needs the rows of a key next to each other. Beam groups them for a transform of the"
          + " pipeline itself, not inside a Simple mapping, where it is not supported.";
    }
    return null;
  }

  /** Whether Beam groups the rows of the transform on a key when it is in the pipeline itself. */
  private static boolean isGroupedOnKeys(TransformMeta transformMeta) {
    try {
      return BeamKeyedTransforms.key(transformMeta, new RowMeta()) != null;
    } catch (HopException e) {
      // Left to the run, as a child pipeline that can't be loaded
      return false;
    }
  }
}
