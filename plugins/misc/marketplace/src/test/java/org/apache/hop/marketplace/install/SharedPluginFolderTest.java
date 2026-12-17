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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.marketplace.env.EnvironmentApplier;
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
  private static final String ALL = "hop-engines-beam";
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

  // Plugins that share a folder change version together

  private static final String FOLDER = "plugins/engines/beam/";

  /**
   * A Beam-like zip: version.xml and the name of the shared jar differ per version. {@code build}
   * changes the content of the shared jar without changing the version.
   */
  private static byte[] beamZip(String version, String build, String... runners) throws Exception {
    return zip(beamEntries(version, build, runners));
  }

  private static Map<String, String> beamEntries(String version, String build, String... runners) {
    Map<String, String> entries = new LinkedHashMap<>();
    entries.put(FOLDER + "version.xml", version);
    entries.put(FOLDER + "dependencies.xml", "the same in every version");
    entries.put(coreJar(version), "beam core " + version + build);
    entries.put("lib/core/beam-sdk-" + version + ".jar", "beam sdk " + version);
    for (String runner : runners) {
      entries.put(runnerJar(runner, version), runner + " " + version);
    }
    return entries;
  }

  private static String coreJar(String version) {
    return FOLDER + "hop-engines-beam-core-" + version + ".jar";
  }

  private static String runnerJar(String runner, String version) {
    return FOLDER + runner + "-" + version + ".jar";
  }

  private static PluginInstaller installer(Path hopHome, HttpServer server) {
    return new PluginInstaller(
        new LogChannel("test"), hopHome, localRepoConfig(server.getAddress().getPort()));
  }

  private static MavenCoordinates gav(String artifactId, String version) {
    return new MavenCoordinates("org.apache.hop", artifactId, version);
  }

  /** Both versions of the Dataflow, Flink and all-runners plugins. */
  private static HttpServer beamServer() throws Exception {
    HttpServer server = versionServer(DATAFLOW, Map.of());
    for (String version : List.of("1.0.0", "1.1.0")) {
      serve(server, DATAFLOW, version, beamZip(version, "", DATAFLOW));
      serve(server, FLINK, version, beamZip(version, "", FLINK));
      serve(server, ALL, version, beamZip(version, "", DATAFLOW, FLINK));
    }
    server.start();
    return server;
  }

  /** The receipts and the files on disk are those of one version, and nothing is left staged. */
  private static void assertInstalled(Path hopHome, String version, String... artifactIds)
      throws Exception {
    Set<String> expected = new TreeSet<>(Set.of("version.xml", "dependencies.xml"));
    expected.add(hopHome.resolve(coreJar(version)).getFileName().toString());
    for (String artifactId : artifactIds) {
      InstallReceipt receipt = PluginInstaller.readReceipt(hopHome, artifactId);
      assertEquals(version, receipt.getVersion(), artifactId);
      assertFalse(receipt.isPendingActivation());
      assertTrue(receipt.getObsoletePaths().isEmpty(), receipt.getObsoletePaths().toString());
      assertEquals(
          Set.of("lib/core/beam-sdk-" + version + ".jar"), receipt.getSharedFiles().keySet());
      if (ALL.equals(artifactId)) {
        expected.add(DATAFLOW + "-" + version + ".jar");
        expected.add(FLINK + "-" + version + ".jar");
      } else {
        expected.add(artifactId + "-" + version + ".jar");
      }
      assertFalse(Files.exists(hopHome.resolve(PluginInstaller.STAGING_DIR).resolve(artifactId)));
    }
    assertEquals(expected, fileNames(hopHome.resolve(FOLDER)));
    assertEquals(Set.of("beam-sdk-" + version + ".jar"), fileNames(hopHome.resolve("lib/core")));
    assertEquals(version, Files.readString(hopHome.resolve(FOLDER + "version.xml")));
    assertFalse(Files.exists(hopHome.resolve(PluginInstaller.STAGING_DIR).resolve(".group")));
  }

  private static Set<String> fileNames(Path dir) throws Exception {
    try (var files = Files.list(dir)) {
      return files
          .map(file -> file.getFileName().toString())
          .collect(Collectors.toCollection(TreeSet::new));
    }
  }

  @Test
  void updatingOneUpdatesTheOther() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);

      InstallReceipt receipt = installer.install(gav(DATAFLOW, "1.1.0"), true);

      assertEquals(List.of(gav(FLINK, "1.1.0")), receipt.getInstalledTogether());
      assertInstalled(hopHome, "1.1.0", DATAFLOW, FLINK);
      // "update --all" asks for the other one too: it is there already.
      assertTrue(installer.install(gav(FLINK, "1.1.0"), true).isAlreadyPresent());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void theAllRunnersPluginAndTwoRunnerPluginsChangeTogether() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      PluginInstaller installer = installer(hopHome, server);
      for (String artifactId : List.of(ALL, DATAFLOW, FLINK)) {
        installer.install(gav(artifactId, "1.0.0"), true);
      }
      assertEquals(2, installer.install(gav(FLINK, "1.1.0"), true).getInstalledTogether().size());
      assertInstalled(hopHome, "1.1.0", ALL, DATAFLOW, FLINK);
      installer.rollback(ALL, IInstallListener.NONE);
      assertInstalled(hopHome, "1.0.0", ALL, DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void rollingBackOneRollsBackTheOtherWithoutDownloading() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);
      installer.install(gav(DATAFLOW, "1.1.0"), true);
      server.stop(0);

      installer.rollback(FLINK, IInstallListener.NONE);
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
      // And a second rollback returns to the newer version.
      installer.rollback(DATAFLOW, IInstallListener.NONE);
      assertInstalled(hopHome, "1.1.0", DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void aRollbackDownloadsAPluginThatHasNoBackup() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(DATAFLOW, "1.1.0"), true);
      installer.install(gav(FLINK, "1.1.0"), true);

      installer.rollback(DATAFLOW, IInstallListener.NONE);
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void nothingChangesWhenTheOtherPluginIsNotAvailable() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = versionServer(DATAFLOW, Map.of());
    serve(server, DATAFLOW, "1.0.0", beamZip("1.0.0", "", DATAFLOW));
    serve(server, DATAFLOW, "1.1.0", beamZip("1.1.0", "", DATAFLOW));
    serve(server, FLINK, "1.0.0", beamZip("1.0.0", "", FLINK));
    server.start();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);

      MavenCoordinates update = gav(DATAFLOW, "1.1.0");
      HopException e = assertThrows(HopException.class, () -> installer.install(update, true));
      assertTrue(e.getMessage().contains(FLINK), e.getMessage());
      assertTrue(e.getMessage().contains("Nothing was changed"), e.getMessage());
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void aFailureInOneOfThemPutsBothBack() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = versionServer(DATAFLOW, Map.of());
    serve(server, DATAFLOW, "1.0.0", beamZip("1.0.0", "", DATAFLOW));
    serve(server, DATAFLOW, "1.1.0", beamZip("1.1.0", "", DATAFLOW));
    serve(server, FLINK, "1.0.0", beamZip("1.0.0", "", FLINK));
    Map<String, String> broken = beamEntries("1.1.0", "", FLINK);
    broken.put("plugins/engines/flink-conf/settings.xml", "<settings/>");
    serve(server, FLINK, "1.1.0", zip(broken));
    server.start();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);
      // A file where the new Flink plugin needs a folder: it fails after Dataflow was activated.
      Files.writeString(hopHome.resolve("plugins/engines/flink-conf"), "not a folder");

      MavenCoordinates update = gav(DATAFLOW, "1.1.0");
      HopException e = assertThrows(HopException.class, () -> installer.install(update, true));
      assertTrue(e.getMessage().contains("version 1.0.0 of " + DATAFLOW), e.getMessage());
      assertTrue(e.getMessage().contains("version 1.0.0 of " + FLINK), e.getMessage());
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
      for (String artifactId : List.of(DATAFLOW, FLINK)) {
        assertFalse(Files.exists(PluginInstaller.rollbackDir(hopHome, artifactId, "1.1.0")));
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  void reinstallingARebuiltVersionReinstallsBoth() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    HttpServer rebuilt = versionServer(DATAFLOW, Map.of());
    serve(rebuilt, DATAFLOW, "1.0.0", beamZip("1.0.0", " rebuilt", DATAFLOW));
    serve(rebuilt, FLINK, "1.0.0", beamZip("1.0.0", " rebuilt", FLINK));
    rebuilt.start();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);

      installer(hopHome, rebuilt).reinstall(DATAFLOW, IInstallListener.NONE);
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
      assertEquals("beam core 1.0.0 rebuilt", Files.readString(hopHome.resolve(coreJar("1.0.0"))));
    } finally {
      server.stop(0);
      rebuilt.stop(0);
    }
  }

  @Test
  void differentBuildsOfTheNewVersionAreRefused() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = versionServer(DATAFLOW, Map.of());
    serve(server, DATAFLOW, "1.0.0", beamZip("1.0.0", "", DATAFLOW));
    serve(server, DATAFLOW, "1.1.0", beamZip("1.1.0", "", DATAFLOW));
    serve(server, FLINK, "1.0.0", beamZip("1.0.0", "", FLINK));
    serve(server, FLINK, "1.1.0", beamZip("1.1.0", " rebuilt", FLINK));
    server.start();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);
      installer.install(gav(FLINK, "1.0.0"), true);

      MavenCoordinates update = gav(DATAFLOW, "1.1.0");
      HopException e = assertThrows(HopException.class, () -> installer.install(update, true));
      assertTrue(e.getMessage().contains("not from the same build"), e.getMessage());
      assertInstalled(hopHome, "1.0.0", DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void addingAPluginOfAnotherVersionIsRefused() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      PluginInstaller installer = installer(hopHome, server);
      installer.install(gav(DATAFLOW, "1.0.0"), true);

      MavenCoordinates other = gav(FLINK, "1.1.0");
      HopException e = assertThrows(HopException.class, () -> installer.install(other, true));
      assertTrue(e.getMessage().contains("Install both at the same version"), e.getMessage());
      assertNull(PluginInstaller.readReceipt(hopHome, FLINK));
      assertInstalled(hopHome, "1.0.0", DATAFLOW);
    } finally {
      server.stop(0);
    }
  }

  private static HopInstallSpec spec(Map<String, String> versions) {
    HopInstallSpec spec = new HopInstallSpec();
    for (Map.Entry<String, String> entry : versions.entrySet()) {
      HopInstallSpec.PluginRef ref = new HopInstallSpec.PluginRef();
      ref.setArtifactId(entry.getKey());
      ref.setVersion(entry.getValue());
      spec.getPlugins().add(ref);
    }
    return spec;
  }

  @Test
  void anInstallSpecUpdatesBoth() throws Exception {
    Path hopHome = hopHome();
    HttpServer server = beamServer();
    try {
      EnvironmentApplier applier =
          new EnvironmentApplier(
              new LogChannel("test"), hopHome, localRepoConfig(server.getAddress().getPort()));
      applier.apply(spec(Map.of(DATAFLOW, "1.0.0", FLINK, "1.0.0")), false);
      applier.apply(spec(Map.of(DATAFLOW, "1.1.0", FLINK, "1.1.0")), false);
      assertInstalled(hopHome, "1.1.0", DATAFLOW, FLINK);

      // Different versions cannot both be installed: neither changes.
      HopInstallSpec mixed = spec(Map.of(DATAFLOW, "1.0.0", FLINK, "1.1.0"));
      HopException e = assertThrows(HopException.class, () -> applier.apply(mixed, false));
      assertTrue(e.getMessage().contains("was asked for"), e.getMessage());
      assertInstalled(hopHome, "1.1.0", DATAFLOW, FLINK);
    } finally {
      server.stop(0);
    }
  }
}
