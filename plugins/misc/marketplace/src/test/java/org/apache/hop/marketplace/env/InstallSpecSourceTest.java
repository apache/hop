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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.marketplace.config.MarketplaceHttp;
import org.apache.hop.marketplace.config.MarketplaceRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * An install spec can be a local file or an https address. The download itself is tested over plain
 * http on the loopback address; {@link InstallSpecSource#of(String)} is what refuses http.
 */
class InstallSpecSourceTest {

  private static final String YAML = "plugins:\n  - artifactId: from-yaml\n";
  private static final String JSON = "{\"plugins\": [{\"artifactId\": \"from-json\"}]}";

  @TempDir private Path tempDir;

  private HttpServer server;
  private final List<String> authorization = new CopyOnWriteArrayList<>();

  @BeforeEach
  void startServer() throws Exception {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    serve("/hop-env.yaml", 200, YAML);
    serve("/hop-env.json", 200, JSON);
    serve("/private.yaml", 404, "");
    serve("/empty.yaml", 200, "");
    serve("/maintenance.yaml", 200, "message: back soon\n");
    serve("/chart.yaml", 200, "dependencies:\n  - name: postgresql\n");
    serve("/unnamed.yaml", 200, "plugins:\n  - name: hop-tech-parquet\n");
    serve("/repository.yaml", 200, "kind: hop-marketplace-repository\nid: acme\n");
    server.createContext("/stalls.yaml", exchange -> exchange.sendResponseHeaders(200, 100));
    server.start();
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
    MarketplaceRepository.setEnvironmentForTesting(null);
  }

  private void serve(String path, int status, String body) {
    server.createContext(
        path,
        exchange -> {
          authorization.addAll(
              exchange.getRequestHeaders().getOrDefault("Authorization", List.of()));
          byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
          exchange.getResponseBody().write(bytes);
          exchange.close();
        });
  }

  private String url(String path) {
    return "http://localhost:" + server.getAddress().getPort() + path;
  }

  private static HopInstallSpec download(String url) throws HopException {
    return InstallSpecSource.download(
        URI.create(url), MarketplaceHttp.newClient(), Duration.ofSeconds(30));
  }

  private static String pluginIn(HopInstallSpec spec) {
    return spec.getPlugins().get(0).getArtifactId();
  }

  @Test
  void aLocalFileIsReadAsBefore() throws Exception {
    Path file = tempDir.resolve("hop-env.yaml");
    Files.writeString(file, YAML);

    InstallSpecSource source = InstallSpecSource.of(file.toString());

    assertEquals(file.toAbsolutePath().normalize().toString(), source.toString());
    assertEquals("from-yaml", pluginIn(source.load()));
  }

  @Test
  void anHttpsAddressIsKeptAsItIs() throws Exception {
    assertEquals(
        "https://example.com/hop/hop-env.yaml",
        InstallSpecSource.of(" https://example.com/hop/hop-env.yaml ").toString());
    assertTrue(InstallSpecSource.isUrl("HTTPS://example.com/hop-env.yaml"));
    assertFalse(InstallSpecSource.isUrl("https/hop-env.yaml"));
    assertFalse(InstallSpecSource.isUrl(null));
  }

  @Test
  void plainHttpIsRefused() {
    HopException e =
        assertThrows(
            HopException.class, () -> InstallSpecSource.of("http://example.com/hop-env.yaml"));
    assertTrue(e.getMessage().contains("https"), e.getMessage());
    assertTrue(e.getMessage().contains("http://example.com/hop-env.yaml"), e.getMessage());
  }

  @Test
  void theFormatFollowsTheFileNameAndNotTheQuery() throws Exception {
    assertEquals("from-yaml", pluginIn(download(url("/hop-env.yaml"))));
    assertEquals("from-json", pluginIn(download(url("/hop-env.json?version=2"))));
  }

  @Test
  void theFileIsRequestedWithoutCredentials() throws Exception {
    MarketplaceRepository.setEnvironmentForTesting(name -> "from-the-environment");
    download(url("/hop-env.yaml"));
    assertEquals(List.of(), authorization);
  }

  @Test
  void anAnswerThatIsNoInstallSpecIsRefused() {
    for (String path :
        List.of(
            "/empty.yaml",
            "/maintenance.yaml",
            "/repository.yaml",
            "/chart.yaml",
            "/unnamed.yaml")) {
      HopException e = assertThrows(HopException.class, () -> download(url(path)), path);
      assertTrue(e.getMessage().contains("Is it an install spec?"), e.getMessage());
    }
  }

  @Test
  void aServerThatStallsWhileSendingIsGivenUpOn() {
    HopException e =
        assertTimeoutPreemptively(
            Duration.ofSeconds(20),
            () ->
                assertThrows(
                    HopException.class,
                    () ->
                        InstallSpecSource.download(
                            URI.create(url("/stalls.yaml")),
                            MarketplaceHttp.newClient(),
                            Duration.ofSeconds(1))));
    assertTrue(e.getMessage().contains("within 1 seconds"), e.getMessage());
  }

  @Test
  void aFailureIsOneLineThatNamesTheAddressWithoutSecrets() {
    String missing =
        assertThrows(HopException.class, () -> download(url("/private.yaml?token=s3cret")))
            .getMessage();
    assertTrue(missing.contains(url("/private.yaml") + " (HTTP 404)"), missing);
    assertFalse(missing.contains("s3cret"), missing);

    server.stop(0);
    String refused =
        assertThrows(HopException.class, () -> download(url("/hop-env.yaml?token=s3cret")))
            .getMessage();
    assertTrue(refused.contains(url("/hop-env.yaml")), refused);
    assertFalse(refused.contains("s3cret"), refused);
    assertEquals(1, refused.strip().lines().count(), refused);
  }

  @Test
  void theApplyHintSaysWhenItLeavesOutTheQuery() throws Exception {
    String command = "Run: hop marketplace apply -f https://example.com/hop-env.yaml";
    assertEquals(command, InstallSpecSource.of("https://example.com/hop-env.yaml#top").applyHint());

    String hint = InstallSpecSource.of("https://example.com/hop-env.yaml?token=s3cret").applyHint();
    assertEquals(command, hint.lines().findFirst().orElseThrow());
    assertTrue(hint.contains("query string"), hint);
    assertFalse(hint.contains("s3cret"), hint);

    Path file = tempDir.resolve("hop-env.yaml").toAbsolutePath().normalize();
    assertEquals("Run: hop marketplace apply -f " + file, InstallSpecSource.of(file).applyHint());
  }

  @Test
  void anAddressIsShownWithoutItsSecrets() throws Exception {
    assertEquals(
        "https://example.com:8443/hop-env.yaml",
        InstallSpecSource.of(
                "https://user:s3cret@example.com:8443/hop-env.yaml?token=s3cret#s3cret")
            .toString());
    for (String url :
        List.of(
            "https://user:s3/cret@example.com/hop-env.yaml",
            "https://user:s3?cret@example.com/hop-env.yaml",
            "https://user:s3#cret@example.com/hop-env.yaml",
            "https://user:s3 cret@example.com/hop-env.yaml")) {
      String message =
          assertThrows(HopException.class, () -> InstallSpecSource.of(url), url).getMessage();
      assertTrue(message.contains("not a valid URL"), message);
      assertFalse(message.contains("s3"), message);
    }
  }
}
