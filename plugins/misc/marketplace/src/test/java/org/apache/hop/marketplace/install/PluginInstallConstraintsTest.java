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

package org.apache.hop.marketplace.install;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.marketplace.catalog.OptionalPluginInfo;
import org.junit.jupiter.api.Test;

class PluginInstallConstraintsTest {

  private OptionalPluginInfo info(String artifactId, String groupId, String exclusiveGroup) {
    OptionalPluginInfo info = new OptionalPluginInfo();
    info.setArtifactId(artifactId);
    info.setGroupId(groupId);
    info.setExclusiveGroup(exclusiveGroup);
    return info;
  }

  private InstallReceipt receipt(String artifactId) {
    InstallReceipt receipt = new InstallReceipt();
    receipt.setArtifactId(artifactId);
    receipt.setGroupId("org.apache.hop");
    return receipt;
  }

  private PluginInstallConstraints.InstalledVariant variant(
      String artifactId, String exclusiveGroup) {
    return new PluginInstallConstraints.InstalledVariant(
        info(artifactId, "org.apache.hop", exclusiveGroup), receipt(artifactId));
  }

  @Test
  void noConflictWithoutExclusiveGroup() {
    OptionalPluginInfo light = info("hop-tech-opentelemetry-light", "org.apache.hop", null);
    assertNull(PluginInstallConstraints.exclusiveGroupConflict(light, List.of()));
    assertNull(
        PluginInstallConstraints.exclusiveGroupConflict(
            light, List.of(variant("hop-tech-parquet", "org.apache.hop:parquet"))));
  }

  @Test
  void crossVariantConflictDetected() {
    OptionalPluginInfo light =
        info("hop-tech-opentelemetry-light", "org.apache.hop", "org.apache.hop:opentelemetry");
    List<PluginInstallConstraints.InstalledVariant> installed =
        List.of(variant("hop-tech-opentelemetry-full", "org.apache.hop:opentelemetry"));
    assertEquals(
        "hop-tech-opentelemetry-full",
        PluginInstallConstraints.exclusiveGroupConflict(light, installed));
  }

  @Test
  void sameArtifactIsUpdateNotConflict() {
    OptionalPluginInfo light =
        info("hop-tech-opentelemetry-light", "org.apache.hop", "org.apache.hop:opentelemetry");
    List<PluginInstallConstraints.InstalledVariant> installed =
        List.of(variant("hop-tech-opentelemetry-light", "org.apache.hop:opentelemetry"));
    assertNull(PluginInstallConstraints.exclusiveGroupConflict(light, installed));
  }

  @Test
  void batchConflictsIncludeCrossVariantSelection() {
    OptionalPluginInfo light =
        info("hop-tech-opentelemetry-light", "org.apache.hop", "org.apache.hop:opentelemetry");
    OptionalPluginInfo full =
        info("hop-tech-opentelemetry-full", "org.apache.hop", "org.apache.hop:opentelemetry");
    Map<OptionalPluginInfo, String> conflicts =
        PluginInstallConstraints.batchConflicts(List.of(light, full), List.of());
    assertEquals(2, conflicts.size());
    assertTrue(conflicts.get(light).contains("hop-tech-opentelemetry-full"));
    assertTrue(conflicts.get(full).contains("hop-tech-opentelemetry-light"));
  }

  @Test
  void batchConflictsSkippedForDistinctGroups() {
    OptionalPluginInfo a = info("hop-tech-parquet", "org.apache.hop", "org.apache.hop:parquet");
    OptionalPluginInfo b = info("hop-tech-lakehouse", "org.apache.hop", "org.apache.hop:lakehouse");
    assertTrue(PluginInstallConstraints.batchConflicts(List.of(a, b), List.of()).isEmpty());
  }

  @Test
  void batchConflictErrorBuildsMessage() {
    OptionalPluginInfo light =
        info("hop-tech-opentelemetry-light", "org.apache.hop", "org.apache.hop:opentelemetry");
    HopException error =
        PluginInstallConstraints.batchConflictError(
            PluginInstallConstraints.batchConflicts(
                List.of(light),
                List.of(variant("hop-tech-opentelemetry-full", "org.apache.hop:opentelemetry"))),
            "install the selected plugin(s)");
    assertNotNull(error);
    assertTrue(error.getMessage().contains("Cannot install the selected plugin(s)"));
    assertTrue(error.getMessage().contains("hop-tech-opentelemetry-light"));
    assertTrue(error.getMessage().contains("org.apache.hop:opentelemetry"));
  }

  @Test
  void batchConflictErrorNullWhenNoConflicts() {
    OptionalPluginInfo parquet =
        info("hop-tech-parquet", "org.apache.hop", "org.apache.hop:parquet");
    assertNull(
        PluginInstallConstraints.batchConflictError(
            PluginInstallConstraints.batchConflicts(List.of(parquet), List.of()), "install"));
  }
}
