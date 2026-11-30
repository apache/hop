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

package org.apache.hop.spark.gui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.apache.hop.core.HopEnvironment;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.dummy.DummyMeta;
import org.apache.hop.spark.util.SparkConst;
import org.apache.hop.spark.util.SparkRunMode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The badges are planned again when something that changes the plan changes. */
class SparkPlanBadgesTest {

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void theSparkRunModeOfATransformChangesTheFingerprint() {
    TransformMeta in = dummy("in");
    TransformMeta out = dummy("out");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(in);
    pipelineMeta.addTransform(out);
    pipelineMeta.addPipelineHop(new PipelineHopMeta(in, out));
    int before = SparkPlanBadges.fingerprint(pipelineMeta);

    SparkRunMode.setOverride(out, SparkRunMode.OVERRIDE_FORCE_DRIVER_ONLY);
    int driver = SparkPlanBadges.fingerprint(pipelineMeta);
    SparkRunMode.setOverride(out, SparkRunMode.OVERRIDE_INHERIT);

    assertNotEquals(before, driver);
    assertEquals(before, SparkPlanBadges.fingerprint(pipelineMeta));
  }

  private static TransformMeta dummy(String name) {
    TransformMeta transformMeta = new TransformMeta(name, new DummyMeta());
    transformMeta.setTransformPluginId(SparkConst.DUMMY_PLUGIN_ID);
    return transformMeta;
  }
}
