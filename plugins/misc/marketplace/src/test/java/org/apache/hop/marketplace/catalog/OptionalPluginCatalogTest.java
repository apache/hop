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

package org.apache.hop.marketplace.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OptionalPluginCatalogTest {

  @Test
  void registryLoadsWave1Plugins() {
    List<OptionalPluginInfo> plugins = OptionalPluginCatalog.listOptional();
    assertFalse(plugins.isEmpty());
    List<String> ids = OptionalPluginCatalog.artifactIds();
    assertTrue(ids.contains("hop-tech-parquet"));
    assertTrue(ids.contains("hop-engines-spark"));
    assertTrue(ids.contains("hop-tech-lakehouse"));
    assertTrue(ids.contains("hop-engines-beam"));
    assertTrue(ids.contains("hop-transform-edi2xml"));
  }

  @Test
  void eachPluginHasInstallPath() {
    for (OptionalPluginInfo info : OptionalPluginCatalog.listOptional()) {
      assertTrue(
          info.getInstallPath() != null && info.getInstallPath().startsWith("plugins/"),
          "installPath for " + info.getArtifactId());
    }
  }

  @Test
  void queryFiltersCaseInsensitive() {
    List<OptionalPluginInfo> parquet = OptionalPluginCatalog.query("parquet");
    assertFalse(parquet.isEmpty());
    assertTrue(parquet.stream().anyMatch(p -> "hop-tech-parquet".equals(p.getArtifactId())));

    List<OptionalPluginInfo> engines = OptionalPluginCatalog.query("ENGINES");
    assertTrue(engines.stream().anyMatch(p -> "hop-engines-spark".equals(p.getArtifactId())));
    assertTrue(engines.stream().anyMatch(p -> "hop-engines-beam".equals(p.getArtifactId())));

    List<OptionalPluginInfo> none = OptionalPluginCatalog.query("zzz-no-such-plugin-zzz");
    assertTrue(none.isEmpty());
  }

  @Test
  void queryBlankReturnsAll() {
    assertFalse(OptionalPluginCatalog.query("").isEmpty());
    assertFalse(OptionalPluginCatalog.query(null).isEmpty());
    assertEquals(
        OptionalPluginCatalog.listOptional().size(), OptionalPluginCatalog.query("  ").size());
  }

  @Test
  void registryParsesExclusiveGroupAndFullClient() {
    OptionalPluginInfo light =
        OptionalPluginCatalog.lookup("org.apache.hop", "hop-tech-opentelemetry-light");
    assertTrue(light != null, "light variant present in registry");
    assertEquals("org.apache.hop:opentelemetry", light.getExclusiveGroup());
    assertEquals(false, light.getFullClient());
    assertFalse(light.isFullClient());

    OptionalPluginInfo full =
        OptionalPluginCatalog.lookup("org.apache.hop", "hop-tech-opentelemetry-full");
    assertTrue(full != null, "full variant present in registry");
    assertEquals("org.apache.hop:opentelemetry", full.getExclusiveGroup());
    assertEquals(false, full.getFullClient());
    assertFalse(full.isFullClient());
  }

  @Test
  void lookupIgnoresBlankArtifactAndUnknownArtifact() {
    assertNull(OptionalPluginCatalog.lookup("org.apache.hop", null));
    assertNull(OptionalPluginCatalog.lookup("org.apache.hop", "  "));
    assertNull(OptionalPluginCatalog.lookup("org.apache.hop", "hop-no-such-artifact-zzz"));
    // Registry entries carry no groupId, so lookup matches by artifactId regardless of the group
    // requested (receipts fall back to the default group). Enforcement relies on this leniency.
    assertTrue(OptionalPluginCatalog.lookup("com.example", "hop-tech-opentelemetry-light") != null);
  }

  @Test
  void beamPluginsSharingAFolderAreInstalledByTheirOwnMarker(@TempDir Path hopHome)
      throws Exception {
    OptionalPluginInfo dataflow =
        OptionalPluginCatalog.lookup("org.apache.hop", "hop-engines-beam-dataflow");
    OptionalPluginInfo flink =
        OptionalPluginCatalog.lookup("org.apache.hop", "hop-engines-beam-flink");
    assertEquals("plugins/engines/beam", dataflow.getInstallPath());
    assertEquals(dataflow.getInstallPath(), flink.getInstallPath());
    assertFalse(dataflow.getFullClient());

    // Only the Dataflow plugin is installed: the shared folder alone says nothing
    Files.createDirectories(hopHome.resolve("plugins/engines/beam"));
    Files.writeString(hopHome.resolve(dataflow.getInstallMarker()), "{}");

    assertTrue(OptionalPluginCatalog.isInstalledOnDisk(hopHome, dataflow));
    assertFalse(OptionalPluginCatalog.isInstalledOnDisk(hopHome, flink));
  }
}
