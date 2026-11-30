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

package org.apache.hop.spark.engines.check;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.spark.engines.SparkClusterType;
import org.apache.hop.spark.engines.SparkPipelineRunConfiguration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The settings of the Fabric cluster type, without a platform to reach. */
class PlatformTargetCheckTest {

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  private static ICheckResult run(SparkPipelineRunConfiguration config) {
    return new PlatformTargetCheck()
        .run(new SparkCheckContext(config, new Variables(), null, null, false));
  }

  @Test
  void itAppliesToFabricOnly() {
    SparkPipelineRunConfiguration config = new SparkPipelineRunConfiguration();
    config.setSparkMaster("");
    for (SparkClusterType type : SparkClusterType.values()) {
      config.setClusterType(type);
      SparkCheckContext context = new SparkCheckContext(config, new Variables());
      assertEquals(
          type == SparkClusterType.FABRIC,
          new PlatformTargetCheck().appliesTo(context),
          type.name());
    }
    config.setClusterType(SparkClusterType.FABRIC);
    SparkCheckContext context = new SparkCheckContext(config, new Variables());
    assertFalse(context.isClusterMode(), "the platform check reads the staging folder");
    assertEquals(
        ICheckResult.TYPE_RESULT_OK, new ClusterTypeCheck().run(context).getType(), "cluster type");
  }

  @Test
  void missingFabricSettingsAreNamed() {
    SparkPipelineRunConfiguration config = new SparkPipelineRunConfiguration();
    config.setClusterType(SparkClusterType.FABRIC);
    config.setSparkMaster("");
    config.setFabricConnection("fabric");
    ICheckResult result = run(config);
    assertEquals(ICheckResult.TYPE_RESULT_ERROR, result.getType());
    assertFalse(result.getText().contains("Fabric connection"), result.getText());
    assertTrue(result.getText().contains("workspace id"), result.getText());
    assertTrue(result.getText().contains("lakehouse id"), result.getText());

    config.setFabricWorkspace("ws-1");
    config.setFabricLakehouse("lh-1");
    config.setStagingFolder("hop/staging");
    assertEquals(ICheckResult.TYPE_RESULT_COMMENT, run(config).getType(), "complete, not tried");
  }
}
