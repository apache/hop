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

package org.apache.hop.marketplace.env;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.apache.hop.marketplace.config.MarketplaceRepository;
import org.apache.hop.marketplace.resolve.MavenCoordinates;
import org.apache.hop.marketplace.resolve.MavenRepositoryClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End to end over real HTTP: what a download triggered by an install spec actually puts on the
 * wire. The unit tests assert which credentials are selected; these assert that the selection is
 * what reaches the server, which is the property issue #8393 is about.
 *
 * <p>Two loopback servers on different ports are two different origins, so "the operator's
 * repository" and "a repository the project names" can be told apart without DNS.
 */
class InstallSpecRepositoryCredentialScopeHttpTest {

  private static final MavenCoordinates COORDS =
      new MavenCoordinates("org.apache.hop", "hop-tech-parquet", "2.19.0");

  @TempDir private Path tempDir;

  private HttpServer configured;
  private HttpServer foreign;

  /** Authorization headers seen by each server, in order. */
  private final List<String> configuredAuth = new ArrayList<>();

  private final List<String> foreignAuth = new ArrayList<>();

  @BeforeAll
  static void initLogging() {
    HopLogStore.init();
  }

  @BeforeEach
  void startServers() throws IOException {
    configured = start(configuredAuth);
    foreign = start(foreignAuth);
  }

  @AfterEach
  void stopServers() {
    configured.stop(0);
    foreign.stop(0);
    MarketplaceRepository.setEnvironmentForTesting(null);
  }

  private static HttpServer start(List<String> authorizations) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        (HttpExchange exchange) -> {
          authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] body = "zip".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();
    return server;
  }

  private static String url(HttpServer server, String path) {
    return "http://127.0.0.1:" + server.getAddress().getPort() + path;
  }

  /** hop-config with one private repository on the {@link #configured} server. */
  private MarketplaceConfig operatorConfig() {
    MarketplaceConfig config = new MarketplaceConfig();
    config.getRepositories().clear();
    MarketplaceRepository repo =
        new MarketplaceRepository(
            "nexus", url(configured, "/repository/hop/"), "operator", "operator-secret");
    repo.setPrimary(true);
    config.getRepositories().add(repo);
    return config;
  }

  private HopInstallSpec specPointingAt(String repositoryUrl) {
    HopInstallSpec spec = new HopInstallSpec();
    HopInstallSpec.RepositoryRef ref = new HopInstallSpec.RepositoryRef();
    ref.setId("project");
    ref.setUrl(repositoryUrl);
    spec.getRepositories().add(ref);
    return spec;
  }

  /**
   * hop-config with one private repository on the {@link #configured} server whose secrets are only
   * in its repository-scoped variables, the setup the docs recommend for several repositories.
   */
  private MarketplaceConfig operatorConfigWithScopedVariables() {
    MarketplaceRepository.setEnvironmentForTesting(
        Map.of(
                "HOP_MARKETPLACE_NEXUS_USERNAME", "operator",
                "HOP_MARKETPLACE_NEXUS_PASSWORD", "operator-secret")
            ::get);
    MarketplaceConfig config = new MarketplaceConfig();
    config.getRepositories().clear();
    MarketplaceRepository repo =
        new MarketplaceRepository("nexus", url(configured, "/repository/hop/"));
    repo.setPrimary(true);
    config.getRepositories().add(repo);
    return config;
  }

  private void downloadUsing(HopInstallSpec spec) throws Exception {
    downloadUsing(spec, operatorConfig());
  }

  private void downloadUsing(HopInstallSpec spec, MarketplaceConfig operatorConfig)
      throws Exception {
    MarketplaceConfig applied =
        new EnvironmentApplier(new LogChannel("test"), tempDir, operatorConfig).configFromEnv(spec);
    Path target = Files.createTempDirectory(tempDir, "dl").resolve("plugin.zip");
    new MavenRepositoryClient(new LogChannel("test"))
        .downloadZip(applied.primaryRepository(), COORDS, target);
  }

  @Test
  void aSpecPointingAtAnotherHostGetsNoAuthorizationHeader() throws Exception {
    downloadUsing(specPointingAt(url(foreign, "/repository/hop/")));

    assertEquals(1, foreignAuth.size(), "the foreign server must have served the download");
    assertNull(
        foreignAuth.get(0), "operator credentials must not reach a repository it never configured");
    assertTrue(configuredAuth.isEmpty(), "the configured repository was not contacted at all");
  }

  @Test
  void aSpecPointingAtTheConfiguredRepositoryStillAuthenticates() throws Exception {
    downloadUsing(specPointingAt(url(configured, "/repository/hop-extra/")));

    assertEquals(1, configuredAuth.size());
    assertEquals(
        "Basic "
            + Base64.getEncoder()
                .encodeToString("operator:operator-secret".getBytes(StandardCharsets.UTF_8)),
        configuredAuth.get(0),
        "a second path on the operator's own repository keeps working");
  }

  @Test
  void aSpecMayCarryItsOwnCredentialsForAForeignHost() throws Exception {
    HopInstallSpec spec = specPointingAt(url(foreign, "/repository/hop/"));
    spec.getRepositories().get(0).setUsername("project-user");
    spec.getRepositories().get(0).setPassword("project-secret");

    downloadUsing(spec);

    assertEquals(
        "Basic "
            + Base64.getEncoder()
                .encodeToString("project-user:project-secret".getBytes(StandardCharsets.UTF_8)),
        foreignAuth.get(0));
  }

  @Test
  void aSpecReusingAConfiguredIdOnAnotherHostGetsNoAuthorizationHeader() throws Exception {
    HopInstallSpec spec = specPointingAt(url(foreign, "/repository/hop/"));
    spec.getRepositories().get(0).setId("nexus");

    downloadUsing(spec, operatorConfigWithScopedVariables());

    assertEquals(1, foreignAuth.size(), "the foreign server must have served the download");
    assertNull(
        foreignAuth.get(0),
        "HOP_MARKETPLACE_NEXUS_* must not reach a host other than the configured nexus");
    assertTrue(configuredAuth.isEmpty());
  }

  @Test
  void scopedVariablesStillAuthenticateOnTheConfiguredHost() throws Exception {
    downloadUsing(
        specPointingAt(url(configured, "/repository/hop-extra/")),
        operatorConfigWithScopedVariables());

    assertEquals(1, configuredAuth.size());
    assertEquals(
        "Basic "
            + Base64.getEncoder()
                .encodeToString("operator:operator-secret".getBytes(StandardCharsets.UTF_8)),
        configuredAuth.get(0),
        "a second path on the operator's host keeps the credentials kept in the environment");
  }

  @Test
  void theGlobalPairDoesNotReachAHostWhoseRepositoryHasAuthTypeNone() throws Exception {
    // The operator's private primary uses the global pair; the repository on the other server is
    // public and opts out of it with authType none, as Maven Central would.
    MarketplaceRepository.setEnvironmentForTesting(
        Map.of("HOP_MARKETPLACE_USERNAME", "op-user", "HOP_MARKETPLACE_PASSWORD", "op-pass")::get);
    MarketplaceConfig config = new MarketplaceConfig();
    config.getRepositories().clear();
    MarketplaceRepository nexus =
        new MarketplaceRepository("nexus", url(configured, "/repository/hop/"));
    nexus.setPrimary(true);
    MarketplaceRepository central = new MarketplaceRepository("central", url(foreign, "/maven2/"));
    central.setAuthType(MarketplaceRepository.AUTH_NONE);
    config.getRepositories().add(nexus);
    config.getRepositories().add(central);

    HopInstallSpec spec = specPointingAt(url(foreign, "/maven2/"));
    spec.getRepositories().get(0).setId("mirror");
    downloadUsing(spec, config);

    assertEquals(1, foreignAuth.size());
    assertNull(foreignAuth.get(0), "authType none on the configured repository must hold");
  }

  @Test
  void aTokenRepositorysCredentialsAreReusedAsABearerToken() throws Exception {
    MarketplaceRepository.setEnvironmentForTesting(
        Map.of(
                "HOP_MARKETPLACE_ARTIFACTORY_TOKEN", "the-token",
                "HOP_MARKETPLACE_USERNAME", "global-user")
            ::get);
    MarketplaceConfig config = new MarketplaceConfig();
    config.getRepositories().clear();
    MarketplaceRepository artifactory =
        new MarketplaceRepository("artifactory", url(configured, "/artifactory/hop/"));
    artifactory.setAuthType(MarketplaceRepository.AUTH_TOKEN);
    artifactory.setPrimary(true);
    config.getRepositories().add(artifactory);

    downloadUsing(specPointingAt(url(configured, "/artifactory/hop-extra/")), config);

    assertEquals(1, configuredAuth.size());
    assertEquals("Bearer the-token", configuredAuth.get(0));
  }

  @Test
  void theDockerRepositoryIdOnAnotherHostGetsNoAuthorizationHeader() throws Exception {
    // HOP_MARKETPLACE_CORPORATE_REPO_* belongs to HOP_PLUGINS_MAVEN_REPO, which is never saved to
    // hop-config.
    MarketplaceRepository.setEnvironmentForTesting(
        Map.of(
                "HOP_PLUGINS_MAVEN_REPO", url(configured, "/repository/hop/"),
                "HOP_MARKETPLACE_CORPORATE_REPO_USERNAME", "corp-user",
                "HOP_MARKETPLACE_CORPORATE_REPO_PASSWORD", "corp-secret")
            ::get);
    HopInstallSpec spec = specPointingAt(url(foreign, "/repository/hop/"));
    spec.getRepositories().get(0).setId("corporate-repo");

    downloadUsing(spec, new MarketplaceConfig());

    assertEquals(1, foreignAuth.size());
    assertNull(foreignAuth.get(0));
  }
}
