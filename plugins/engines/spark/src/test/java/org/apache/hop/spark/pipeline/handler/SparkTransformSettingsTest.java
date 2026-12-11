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

package org.apache.hop.spark.pipeline.handler;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.apache.hop.spark.pipeline.HopPipelineMetaToSparkConverter;
import org.apache.hop.spark.pipeline.ISparkPipelineTransformHandler;
import org.junit.jupiter.api.Test;

/**
 * Every native handler takes every setting of its transform into account. A setting added to a
 * transform with a native handler fails this test until the handler says what it does with it:
 * implements it, leaves the transform to Hop when it applies, takes it from the output fields, has
 * Hop compute it, or that it has no effect on Spark.
 */
class SparkTransformSettingsTest {

  @Test
  void everyHandlerCoversEverySettingOfItsTransform() throws Exception {
    HopPipelineMetaToSparkConverter converter =
        new HopPipelineMetaToSparkConverter(
            new Variables(),
            new PipelineMeta(),
            new MemoryMetadataProvider(),
            "spark",
            new SparkPipelineRunConfiguration());
    List<String> problems = new ArrayList<>();
    for (Map.Entry<String, ISparkPipelineTransformHandler> entry :
        converter.getTransformHandlers().entrySet()) {
      String handler = entry.getValue().getClass().getSimpleName();
      if (!(entry.getValue() instanceof SparkBaseTransformHandler base)
          || base.settings() == null) {
        problems.add(handler + " (" + entry.getKey() + ") doesn't say what it does with settings");
        continue;
      }
      SparkTransformSettings settings = base.settings();
      Set<String> all = TransformSettings.of(settings.getMetaClass());
      Set<String> missing = new TreeSet<>(all);
      missing.removeAll(settings.covered());
      Set<String> unknown = new TreeSet<>(settings.covered());
      unknown.removeAll(all);
      if (!missing.isEmpty()) {
        problems.add(
            handler
                + ": settings of "
                + settings.getMetaClass().getSimpleName()
                + " it doesn't take into account: "
                + missing);
      }
      if (!unknown.isEmpty()) {
        problems.add(
            handler
                + ": settings "
                + settings.getMetaClass().getSimpleName()
                + " doesn't have: "
                + unknown);
      }
    }
    assertTrue(problems.isEmpty(), String.join("\n", problems));
  }
}
