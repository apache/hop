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

package org.apache.hop.marketplace.xp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.AvailablePlugin;
import org.apache.hop.core.plugins.installspec.IPluginInstallService;
import org.apache.hop.core.plugins.installspec.PluginInstallServiceLocator;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PluginInstallServiceExtensionPointTest {
  private static final String USER_DIR = "user.dir";

  @TempDir Path tempDir;

  private IPluginInstallService service;
  private String previousUserDir;

  @BeforeAll
  static void beforeAll() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    HopConfig.setInMemoryMode(true);
    Files.createDirectories(tempDir.resolve("plugins/tech/avro"));
    previousUserDir = System.getProperty(USER_DIR);
    System.setProperty(USER_DIR, tempDir.toString());
    PluginInstallServiceLocator.Request request = new PluginInstallServiceLocator.Request();
    new PluginInstallServiceExtensionPoint()
        .callExtensionPoint(new LogChannel("test"), new Variables(), request);
    service = request.getService();
  }

  @AfterEach
  void tearDown() {
    System.setProperty(USER_DIR, previousUserDir);
    HopConfig.getInstance().getConfigMap().remove(MarketplaceConfig.CONFIG_KEY);
    HopConfig.setInMemoryMode(false);
  }

  private static void marketplace(Map<String, Object> settings) {
    HopConfig.getInstance().getConfigMap().put(MarketplaceConfig.CONFIG_KEY, settings);
  }

  @Test
  void theOptionalPluginsOfHopAreAvailable() throws Exception {
    marketplace(Map.of("defaultVersion", "2.21.0"));

    List<AvailablePlugin> all = service.findAvailable(null);
    assertTrue(all.size() > 10, () -> "available: " + all.size());
    for (AvailablePlugin plugin : all) {
      // Which one depends on the tests before this one: the catalog keeps the first
      assertFalse(plugin.version().isBlank(), plugin::artifactId);
      assertEquals("org.apache.hop", plugin.groupId(), plugin::artifactId);
      assertFalse(plugin.name().isBlank(), plugin::artifactId);
    }

    List<AvailablePlugin> avro = service.findAvailable("hop-tech-avro");
    assertEquals(List.of("hop-tech-avro"), avro.stream().map(AvailablePlugin::artifactId).toList());
    assertEquals("apache", avro.get(0).source());
    assertTrue(avro.get(0).installed());
    assertFalse(service.findAvailable("hop-tech-parquet").get(0).installed());
    assertEquals(List.of(), service.findAvailable("no such plugin"));
  }

  @Test
  void aMarketplaceThatIsOffOffersNothing() {
    marketplace(Map.of("enabled", false));
    HopException e = assertThrows(HopException.class, () -> service.findAvailable(null));
    assertTrue(e.getMessage().contains("disabled"), e::getMessage);
  }
}
