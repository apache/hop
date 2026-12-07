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

package org.apache.hop.testing.util;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.datacatalog.PipelineDatasets;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.util.HopMetadataPropertyWalker;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Finds the transforms of a unit test's pipeline that write for real: the test leaves them in
 * place, so a run of the test changes a real table, file or other dataset.
 *
 * <p>The pipeline to look at is the copy the unit test runs, after its input and golden data sets,
 * tweaks and database replacements were applied. A transform there writes for real when the lineage
 * plugins say it writes a dataset, or when it is an Output or Bulk loading transform that declares
 * nothing. A transform whose database connections all point to a replacement database of the test
 * writes to that database, which the test chose: it is left out.
 */
public final class UnitTestRealWrites {

  /**
   * A transform that writes for real.
   *
   * @param transformName the name of the transform
   * @param pluginId the transform plugin id
   * @param datasets what it writes, as namespace and name; empty when the transform doesn't declare
   *     it
   */
  public record RealWrite(String transformName, String pluginId, List<String> datasets) {

    /** The transform and what it writes, for a log line or a report. */
    public String describe() {
      return datasets.isEmpty()
          ? "'" + transformName + "' (" + pluginId + ")"
          : "'" + transformName + "' (" + pluginId + ") writes " + String.join(", ", datasets);
    }
  }

  private UnitTestRealWrites() {}

  /**
   * The transforms of a unit test's pipeline that write for real, in the order of the pipeline.
   *
   * @param testPipelineMeta the copy of the pipeline the unit test runs
   * @param replacementConnections the names of the connections the test replaces others with
   * @param variables to resolve connection names and file names with
   */
  public static List<RealWrite> find(
      PipelineMeta testPipelineMeta, Set<String> replacementConnections, IVariables variables) {
    Map<String, List<String>> written = new LinkedHashMap<>();
    for (PipelineDatasets.TouchedDataset touched :
        PipelineDatasets.of(testPipelineMeta, variables)) {
      for (String transformName : touched.writtenBy()) {
        written
            .computeIfAbsent(transformName, k -> new ArrayList<>())
            .add(touched.dataset().describe());
      }
    }
    List<RealWrite> realWrites = new ArrayList<>();
    for (TransformMeta transformMeta : testPipelineMeta.getTransforms()) {
      List<String> datasets = written.get(transformMeta.getName());
      if (datasets == null && !isOutputTransform(transformMeta)) {
        continue;
      }
      if (writesToReplacements(transformMeta, replacementConnections, variables)) {
        continue;
      }
      realWrites.add(
          new RealWrite(
              transformMeta.getName(),
              transformMeta.getTransformPluginId(),
              datasets == null ? List.of() : List.copyOf(datasets)));
    }
    return realWrites;
  }

  /** Whether the transform is in the Output or Bulk loading category. */
  static boolean isOutputTransform(TransformMeta transformMeta) {
    if (transformMeta.getTransform() == null) {
      return false;
    }
    IPlugin plugin =
        PluginRegistry.getInstance()
            .getPlugin(TransformPluginType.class, transformMeta.getTransform());
    if (plugin == null || StringUtils.isEmpty(plugin.getCategory())) {
      return false;
    }
    return plugin
            .getCategory()
            .equals(BaseMessages.getString(BaseTransform.class, "BaseTransform.Category.Output"))
        || plugin
            .getCategory()
            .equals(BaseMessages.getString(BaseTransform.class, "BaseTransform.Category.Bulk"));
  }

  /**
   * Whether every database connection of the transform is a replacement database of the test. A
   * transform without a connection doesn't write to a replacement.
   */
  static boolean writesToReplacements(
      TransformMeta transformMeta, Set<String> replacementConnections, IVariables variables) {
    if (replacementConnections == null || replacementConnections.isEmpty()) {
      return false;
    }
    List<HopMetadataPropertyWalker.StringProperty> connections =
        HopMetadataPropertyWalker.collectStrings(
            transformMeta.getTransform(), HopMetadataPropertyType.RDBMS_CONNECTION);
    boolean any = false;
    for (HopMetadataPropertyWalker.StringProperty connection : connections) {
      if (StringUtils.isBlank(connection.value())) {
        continue;
      }
      any = true;
      if (!replacementConnections.contains(variables.resolve(connection.value()))) {
        return false;
      }
    }
    return any;
  }
}
