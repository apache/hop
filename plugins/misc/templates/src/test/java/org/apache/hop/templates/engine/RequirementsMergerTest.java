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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.junit.jupiter.api.Test;

class RequirementsMergerTest {

  private static HopInstallSpec spec(String... plugins) {
    HopInstallSpec spec = new HopInstallSpec();
    for (String plugin : plugins) {
      String[] parts = plugin.split(":", -1);
      HopInstallSpec.PluginRef ref = new HopInstallSpec.PluginRef();
      ref.setArtifactId(parts[0]);
      ref.setVersion(parts.length > 1 && !parts[1].isEmpty() ? parts[1] : null);
      spec.getPlugins().add(ref);
    }
    return spec;
  }

  private static String version(HopInstallSpec spec, String artifactId) {
    return spec.getPlugins().stream()
        .filter(p -> p.getArtifactId().equals(artifactId))
        .findFirst()
        .orElseThrow()
        .getVersion();
  }

  @Test
  void addsWhatIsMissing() {
    HopInstallSpec existing = spec("hop-tech-neo4j:");
    List<String> changes = RequirementsMerger.merge(existing, spec("hop-tech-mqtt:2.21.0"));
    assertEquals(2, existing.getPlugins().size());
    assertEquals("2.21.0", version(existing, "hop-tech-mqtt"));
    assertEquals(1, changes.size());
  }

  @Test
  void raisesOnlyExactOlderVersions() {
    HopInstallSpec existing = spec("a:1.0.0", "b:2.0.0", "c:");
    List<String> changes =
        RequirementsMerger.merge(existing, spec("a:1.1.0", "b:1.0.0", "c:3.0.0"));
    assertEquals("1.1.0", version(existing, "a"));
    assertEquals("2.0.0", version(existing, "b"));
    assertNull(version(existing, "c"));
    assertEquals(1, changes.size());
    assertTrue(changes.get(0).contains("raised"));
  }

  @Test
  void neverRemovesAnything() {
    HopInstallSpec existing = spec("a:1.0.0", "b:");
    assertTrue(RequirementsMerger.merge(existing, spec()).isEmpty());
    assertEquals(2, existing.getPlugins().size());
  }
}
