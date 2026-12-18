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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.marketplace.catalog.OptionalPluginCatalog;
import org.apache.hop.marketplace.catalog.OptionalPluginInfo;
import org.apache.hop.marketplace.catalog.PluginDiscovery;
import org.apache.hop.marketplace.command.MarketplaceCommand;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.apache.hop.marketplace.config.MarketplaceRepository;
import org.apache.hop.marketplace.env.EnvironmentApplier;
import org.apache.hop.marketplace.resolve.MavenCoordinates;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

class MarketplaceExclusivityTest {
  private static final String GROUP = "org.apache.hop";
  private static final String FULL = "hop-tech-opentelemetry-full";
  private static final String LIGHT = "hop-tech-opentelemetry-light";
  private static final String PARQUET = "hop-tech-parquet";

  @TempDir private Path hopHome;
  private final AtomicInteger downloads = new AtomicInteger();
  private final LogChannel log = new LogChannel("exclusivity-test");
  private HttpServer server;
  private MarketplaceConfig config;
  private PluginInstaller installer;

  @BeforeAll
  static void initLogging() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/",
        exchange -> {
          downloads.incrementAndGet();
          final var artifact = exchange.getRequestURI().getPath().split("/")[4];
          final var bytes =
              PluginInstallerTest.zip(
                  Map.of(info(artifact).getInstallPath() + "/plugin.jar", "jar"));
          exchange.sendResponseHeaders(200, bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
    server.start();
    config = new MarketplaceConfig();
    config.getRepositories().clear();
    config.getRepositories().add(new MarketplaceRepository("local", repositoryUrl(), true));
    installer = new PluginInstaller(log, hopHome, config);
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
  }

  private String repositoryUrl() {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/";
  }

  private static OptionalPluginInfo info(final String artifact) {
    return OptionalPluginCatalog.lookup(GROUP, artifact);
  }

  private static MavenCoordinates coordinates(final String artifact) {
    return new MavenCoordinates(GROUP, artifact, "1.0.0");
  }

  private Path jar(final String artifact) throws Exception {
    final var jar = hopHome.resolve(info(artifact).getInstallPath()).resolve("plugin.jar");
    Files.createDirectories(jar.getParent());
    return Files.writeString(jar, "unmanaged");
  }

  private Path stage(final String artifact) throws Exception {
    final var staged =
        hopHome
            .resolve(PluginInstaller.STAGING_DIR)
            .resolve(artifact)
            .resolve(info(artifact).getInstallPath())
            .resolve("plugin.jar");
    Files.createDirectories(staged.getParent());
    return Files.writeString(staged, "staged");
  }

  private void receipt(final boolean activation, final boolean uninstall) throws Exception {
    final var receipt = new InstallReceipt();
    receipt.setGroupId(GROUP);
    receipt.setArtifactId(FULL);
    receipt.setVersion("1.0.0");
    receipt.setPaths(List.of(info(FULL).getInstallPath() + "/plugin.jar"));
    receipt.setPendingActivation(activation);
    receipt.setUninstallPending(uninstall);
    final var file = hopHome.resolve(PluginInstaller.RECEIPTS_DIR).resolve(FULL + ".json");
    Files.createDirectories(file.getParent());
    HopJson.newMapper().writeValue(file.toFile(), receipt);
  }

  private void assertRejected(final String candidate, final boolean explicitCandidate)
      throws Exception {
    final var error =
        assertThrows(
            HopException.class,
            () -> {
              if (explicitCandidate) {
                installer.install(
                    coordinates(candidate),
                    true,
                    null,
                    null,
                    IInstallListener.NONE,
                    info(candidate));
              } else {
                installer.install(coordinates(candidate), true);
              }
            });
    assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
    assertTrue(error.getMessage().contains(candidate), error.getMessage());
    assertEquals(0, downloads.get());
    assertFalse(Files.exists(hopHome.resolve(PluginInstaller.STAGING_DIR).resolve(".download")));
    assertFalse(Files.exists(hopHome.resolve(PluginInstaller.STAGING_DIR).resolve(candidate)));
    assertNull(PluginInstaller.readReceipt(hopHome, candidate));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void receiptlessFullRejectsLightBeforeDownload(final boolean explicitCandidate) throws Exception {
    assertEquals("plugins/tech/opentelemetry/full", info(FULL).getInstallPath());
    final var full = jar(FULL);
    assertRejected(LIGHT, explicitCandidate);
    assertEquals("unmanaged", Files.readString(full));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void receiptlessLightRejectsFullBeforeDownload(final boolean explicitCandidate) throws Exception {
    assertEquals("plugins/tech/opentelemetry/light", info(LIGHT).getInstallPath());
    jar(LIGHT);
    assertRejected(FULL, explicitCandidate);
  }

  @Test
  void sameVariantAndNonexclusivePluginRemainInstallable() throws Exception {
    jar(FULL);
    assertNotNull(installer.install(coordinates(FULL), true));
    assertNotNull(installer.install(coordinates(PARQUET), true));
    assertEquals(2, downloads.get());
    assertTrue(installer.install(coordinates(FULL), true).isAlreadyPresent());
    assertEquals(2, downloads.get());
  }

  @Test
  void absentOtherVariantDoesNotConflict() throws Exception {
    assertNotNull(installer.install(coordinates(LIGHT), true));
    assertEquals(1, downloads.get());
  }

  @ParameterizedTest
  @ValueSource(strings = {"activation", "uninstall", "stale", "stage", "copy", "delete"})
  void pendingAndStaleEvidenceRemainConservative(final String state) throws Exception {
    switch (state) {
      case "activation" -> receipt(true, false);
      case "uninstall" -> {
        receipt(false, true);
        new PendingChanges(hopHome).queueDelete(jar(FULL));
      }
      case "stale" -> receipt(false, false);
      case "stage" -> stage(FULL);
      case "copy" -> {
        final var source = Files.writeString(hopHome.resolve("source.jar"), "pending");
        new PendingChanges(hopHome)
            .queueCopy(source, hopHome.resolve(info(FULL).getInstallPath()).resolve("plugin.jar"));
      }
      case "delete" ->
          new PendingChanges(hopHome)
              .queueDelete(hopHome.resolve(info(FULL).getInstallPath()).resolve("plugin.jar"));
      default -> throw new IllegalArgumentException(state);
    }
    assertRejected(LIGHT, false);
  }

  @Test
  void pendingPathMustMatchWholeCatalogPathNotPrefix() throws Exception {
    new PendingChanges(hopHome)
        .queueDelete(hopHome.resolve(info(FULL).getInstallPath() + "-other/plugin.jar"));
    assertNotNull(installer.install(coordinates(LIGHT), true));
  }

  @Test
  void sharedBatchGuardFindsReceiptlessConflictWithoutBlockingCompatibleCandidates()
      throws Exception {
    jar(FULL);
    final var conflicts =
        PluginInstallConstraints.batchConflicts(
            List.of(info(PARQUET), info(LIGHT), info(FULL)),
            PluginInstallConstraints.readInstalledVariants(hopHome, GROUP, log));
    assertTrue(conflicts.get(info(LIGHT)).contains(FULL));
    assertFalse(conflicts.containsKey(info(PARQUET)));
    // Full is only in conflict with the selected Light, not its own unmanaged installation.
    assertEquals("selected plugin " + LIGHT, conflicts.get(info(FULL)));
  }

  @Test
  void environmentPreflightRejectsEntireBatchBeforeActivationOrDownloads() throws Exception {
    final var staged = stage(FULL);
    final var env = new HopInstallSpec();
    for (final var artifact : List.of(PARQUET, LIGHT)) {
      final var ref = new HopInstallSpec.PluginRef();
      ref.setGroupId(GROUP);
      ref.setArtifactId(artifact);
      ref.setVersion("1.0.0");
      env.getPlugins().add(ref);
    }
    final var error =
        assertThrows(
            HopException.class,
            () -> new EnvironmentApplier(log, hopHome, config).apply(env, false));
    assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
    assertEquals(0, downloads.get());
    assertEquals("staged", Files.readString(staged));
    assertFalse(Files.exists(hopHome.resolve(info(FULL).getInstallPath())));
    assertNull(PluginInstaller.readReceipt(hopHome, PARQUET));
  }

  @Test
  void validationUsesTheSameReceiptlessPreflight() throws Exception {
    jar(FULL);
    final var env = new HopInstallSpec();
    final var ref = new HopInstallSpec.PluginRef();
    ref.setArtifactId(LIGHT);
    env.getPlugins().add(ref);
    final var error =
        assertThrows(
            HopException.class, () -> new EnvironmentApplier(log, hopHome, config).validate(env));
    assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
    assertEquals(0, downloads.get());
  }

  @Test
  void satisfiedInstallReinstallAndRollbackCannotBypassReceiptlessConflict() throws Exception {
    installer.install(coordinates(LIGHT), true);
    installer.install(new MavenCoordinates(GROUP, LIGHT, "2.0.0"), true);
    final var full = jar(FULL);
    final var before =
        Files.readString(hopHome.resolve(info(LIGHT).getInstallPath() + "/plugin.jar"));
    final var calls = downloads.get();
    final var satisfied =
        assertThrows(
            HopException.class,
            () -> installer.install(new MavenCoordinates(GROUP, LIGHT, "2.0.0"), true));
    final var reinstall =
        assertThrows(HopException.class, () -> installer.reinstall(LIGHT, IInstallListener.NONE));
    final var rollback =
        assertThrows(HopException.class, () -> installer.rollback(LIGHT, IInstallListener.NONE));
    for (final var error : List.of(satisfied, reinstall, rollback)) {
      assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
    }
    assertEquals(calls, downloads.get());
    assertEquals("2.0.0", PluginInstaller.readReceipt(hopHome, LIGHT).getVersion());
    assertEquals(
        "1.0.0",
        PluginInstaller.rollbackVersion(hopHome, PluginInstaller.readReceipt(hopHome, LIGHT)));
    assertEquals(
        before, Files.readString(hopHome.resolve(info(LIGHT).getInstallPath() + "/plugin.jar")));
    assertEquals("unmanaged", Files.readString(full));
  }

  @Test
  void cliExactGavBatchRejectsBeforeFirstDownload() throws Exception {
    jar(FULL);
    final var original = System.getProperty("user.dir");
    try {
      System.setProperty("user.dir", hopHome.toString());
      final var command = new MarketplaceCommand.InstallCommand();
      new CommandLine(command)
          .parseArgs(
              "--repo-url", repositoryUrl(), coordinates(PARQUET).gav(), coordinates(LIGHT).gav());
      final var error = assertThrows(CommandLine.ExecutionException.class, command::run);
      assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
      assertEquals(0, downloads.get());
      assertFalse(Files.exists(hopHome.resolve(PluginInstaller.STAGING_DIR)));
      assertNull(PluginInstaller.readReceipt(hopHome, PARQUET));
    } finally {
      if (original == null) {
        System.clearProperty("user.dir");
      } else {
        System.setProperty("user.dir", original);
      }
    }
  }

  @Test
  void stagedActivationRejectsConflictWithoutMovingAnyFiles() throws Exception {
    // Staging folders identify artifacts independently of the configured default Maven group.
    config.setGroupId("example.custom");
    jar(FULL);
    final var staged = stage(LIGHT);
    final var error = assertThrows(HopException.class, installer::activateAllPending);
    assertTrue(error.getMessage().contains("mutually exclusive"), error.getMessage());
    assertEquals("staged", Files.readString(staged));
    assertFalse(Files.exists(hopHome.resolve(info(LIGHT).getInstallPath())));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void updateDiscoversVersionsAfterActivatingCompatibleStagedReceipts(final boolean all)
      throws Exception {
    final var staged = stage(FULL);
    receipt(true, false);
    final var original = System.getProperty("user.dir");
    try (final var configurations = mockStatic(MarketplaceConfig.class);
        final var discovery = mockStatic(PluginDiscovery.class)) {
      configurations.when(MarketplaceConfig::load).thenReturn(config);
      discovery
          .when(() -> PluginDiscovery.query(any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                assertFalse(PluginInstaller.readReceipt(hopHome, FULL).isPendingActivation());
                return List.of();
              });
      System.setProperty("user.dir", hopHome.toString());
      final var command = new MarketplaceCommand.UpdateCommand();
      new CommandLine(command).parseArgs(all ? "--all" : FULL);
      command.run();
      assertFalse(Files.exists(staged));
      assertTrue(Files.exists(hopHome.resolve(info(FULL).getInstallPath() + "/plugin.jar")));
      assertFalse(PluginInstaller.readReceipt(hopHome, FULL).isPendingActivation());
      assertEquals(0, downloads.get());
    } finally {
      if (original == null) {
        System.clearProperty("user.dir");
      } else {
        System.setProperty("user.dir", original);
      }
    }
  }

  @Test
  void bothStagedVariantsAreRejectedTogether() throws Exception {
    final var full = stage(FULL);
    final var light = stage(LIGHT);
    assertThrows(HopException.class, installer::activateAllPending);
    assertTrue(Files.exists(full));
    assertTrue(Files.exists(light));
    assertFalse(Files.exists(hopHome.resolve(info(FULL).getInstallPath())));
    assertFalse(Files.exists(hopHome.resolve(info(LIGHT).getInstallPath())));
  }

  @Test
  void compatibleStagedActivationStillWorks() throws Exception {
    final var staged = stage(FULL);
    installer.activateAllPending();
    assertFalse(Files.exists(staged));
    assertEquals(
        "staged", Files.readString(hopHome.resolve(info(FULL).getInstallPath() + "/plugin.jar")));
  }
}
