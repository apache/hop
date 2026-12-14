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

import static org.apache.hop.marketplace.install.PluginInstallerTest.localRepoConfig;
import static org.apache.hop.marketplace.install.PluginInstallerTest.serve;
import static org.apache.hop.marketplace.install.PluginInstallerTest.versionServer;
import static org.apache.hop.marketplace.install.PluginInstallerTest.zip;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.marketplace.resolve.MavenCoordinates;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Plugins that install into the same plugin folder, as the Beam runner plugins do: a file both ship
 * stays until the last of them goes, and must have the same content in both.
 */
class SharedPluginFolderTest {

  private static final String DATAFLOW = "hop-engines-beam-dataflow";
  private static final String FLINK = "hop-engines-beam-flink";
  private static final String SHARED_JAR = "plugins/engines/beam/hop-engines-beam-core-1.0.jar";
  private static final String DATAFLOW_JAR =
      "plugins/engines/beam/hop-engines-beam-dataflow-1.0.jar";
  private static final String FLINK_JAR = "plugins/engines/beam/hop-engines-beam-flink-1.0.jar";

  @TempDir Path tempDir;

  @BeforeAll
  static void initLogging() {
    HopLogStore.init();
  }

  private static byte[] runnerZip(String ownJar, String sharedContent) throws Exception {
    Map<String, String> entries = new LinkedHashMap<>();
    entries.put("plugins/engines/beam/version.xml", "1.0");
    entries.put(SHARED_JAR, sharedContent);
    entries.put(ownJar, ownJar);
    return zip(entries);
  }

  private Path hopHome() throws Exception {
    Path hopHome = tempDir.resolve("hop");
    Files.createDirectories(hopHome.resolve("plugins"));
    return hopHome;
  }

  private static void install(Path hopHome, HttpServer server, String artifactId) throws Exception {
    new PluginInstaller(
            new LogChannel("test"), hopHome, localRepoConfig(server.getAddress().getPort()))
        .install(new MavenCoordinates("org.apache.hop", artifactId, "1.0.0"), true);
  }

  private static void uninstall(Path hopHome, String artifactId) throws Exception {
    new PluginUninstaller(new LogChannel("test"), hopHome).uninstall(artifactId);
  }

  @Test
  void aSharedFileStaysUntilTheLastPluginThatShipsItGoes() throws Exception {
    Path hopHome = hopHome();
    HttpServer server =
        versionServer(DATAFLOW, Map.of("1.0.0", runnerZip(DATAFLOW_JAR, "beam core 1.0")));
    serve(server, FLINK, "1.0.0", runnerZip(FLINK_JAR, "beam core 1.0"));
    server.start();
    try {
      install(hopHome, server, DATAFLOW);
      install(hopHome, server, FLINK);

      uninstall(hopHome, FLINK);
      assertFalse(Files.exists(hopHome.resolve(FLINK_JAR)));
      assertTrue(Files.isRegularFile(hopHome.resolve(SHARED_JAR)), DATAFLOW + " ships it too");
      assertTrue(Files.isRegularFile(hopHome.resolve(DATAFLOW_JAR)));
      assertTrue(Files.isRegularFile(hopHome.resolve("plugins/engines/beam/version.xml")));

      uninstall(hopHome, DATAFLOW);
      assertFalse(Files.exists(hopHome.resolve(SHARED_JAR)));
      assertFalse(Files.exists(hopHome.resolve("plugins/engines/beam")));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void aSharedFileWithOtherContentIsRefused() throws Exception {
    Path hopHome = hopHome();
    HttpServer server =
        versionServer(DATAFLOW, Map.of("1.0.0", runnerZip(DATAFLOW_JAR, "beam core 1.0")));
    serve(server, FLINK, "1.0.0", runnerZip(FLINK_JAR, "beam core 2.0"));
    server.start();
    try {
      install(hopHome, server, DATAFLOW);

      HopException error = assertThrows(HopException.class, () -> install(hopHome, server, FLINK));
      assertTrue(error.getMessage().contains(SHARED_JAR), error.getMessage());
      assertTrue(error.getMessage().contains(DATAFLOW), error.getMessage());

      // Nothing of the refused plugin, and the installed one is untouched
      assertNull(PluginInstaller.readReceipt(hopHome, FLINK));
      assertFalse(Files.exists(hopHome.resolve(FLINK_JAR)));
      assertEquals("beam core 1.0", Files.readString(hopHome.resolve(SHARED_JAR)));
    } finally {
      server.stop(0);
    }
  }
}
