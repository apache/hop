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

package org.apache.hop.www;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.server.HopServerMeta;
import org.eclipse.jetty.util.security.Password;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** Logs in to a running {@link WebServer} with names and passwords outside of ASCII. */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class WebServerLoginTest {
  private static final String HOST_NAME = "localhost";
  private static final String PASSWORD = "contraseña";
  private static final int OK = 200;
  private static final int UNAUTHORIZED = 401;

  @TempDir Path tempDir;

  private WebServer webServer;
  private int port;

  @BeforeAll
  static void initHop() throws Exception {
    HopEnvironment.init();
  }

  @AfterEach
  void tearDown() {
    if (webServer != null) {
      webServer.stop();
    }
  }

  @Test
  void thePasswordOfTheConfigurationIsReadInUtf8() throws Exception {
    startServer(PASSWORD, null);

    assertEquals(OK, statusFor("cluster", PASSWORD, StandardCharsets.UTF_8));
    assertEquals(UNAUTHORIZED, statusFor("cluster", "contrasena", StandardCharsets.UTF_8));
    assertEquals(UNAUTHORIZED, statusFor("cluster", "contraseÃ±a", StandardCharsets.UTF_8));
  }

  /** Written this way, a name and a password worked before they were read in UTF-8. */
  @Test
  void aConfigurationInLatin1StillWorks() throws Exception {
    startServer("muÃ±oz", "contraseÃ±a", null);

    assertEquals(OK, statusFor("muñoz", PASSWORD, StandardCharsets.UTF_8));
    assertEquals(UNAUTHORIZED, statusFor("muñoz", "secret", StandardCharsets.UTF_8));
  }

  @Test
  void aNameOfTheConfigurationCanBeOutsideOfAscii() throws Exception {
    startServer("muñoz", PASSWORD, null);

    assertEquals(OK, statusFor("muñoz", PASSWORD, StandardCharsets.UTF_8));
    assertEquals(OK, statusFor("muñoz", PASSWORD, StandardCharsets.ISO_8859_1));
  }

  /** Python's requests is one of these. */
  @Test
  void aClientThatSendsLatin1StillGetsIn() throws Exception {
    startServer(PASSWORD, null);

    assertEquals(OK, statusFor("cluster", PASSWORD, StandardCharsets.ISO_8859_1));
  }

  @Test
  void theClientOfHopGetsIn() throws Exception {
    startServer(PASSWORD, null);

    HopServerMeta server =
        new HopServerMeta("test", HOST_NAME, Integer.toString(port), "cluster", PASSWORD);
    assertNotNull(new RemoteHopServer(server).requestServerStatus(new Variables()));
  }

  @Test
  void theUsersOfAPasswordFileGetIn() throws Exception {
    Path file = tempDir.resolve("hop.pwd");
    Files.writeString(
        file,
        "encrypted: "
            + Password.obfuscate(PASSWORD)
            + ",default\nplain: "
            + PASSWORD
            + ",default\nmuñoz: "
            + PASSWORD
            + ",default\nescaped: contrase\\u00f1a,default\nmd5: MD5:"
            + DigestUtils.md5Hex(PASSWORD)
            + ",default\nñandú: MD5:"
            + DigestUtils.md5Hex(PASSWORD)
            + ",default\nascii: secret,default\n");
    startServer(null, file);

    for (String user : new String[] {"encrypted", "plain", "muñoz", "escaped", "md5", "ñandú"}) {
      assertEquals(OK, statusFor(user, PASSWORD, StandardCharsets.UTF_8), user);
      assertEquals(UNAUTHORIZED, statusFor(user, "secret", StandardCharsets.UTF_8), user);
    }
    assertEquals(OK, statusFor("ascii", "secret", StandardCharsets.UTF_8));
  }

  /** What Latin-1 has no byte for. */
  @Test
  void aPasswordCanHoldAnyCharacter() throws Exception {
    Path file = tempDir.resolve("hop.pwd");
    String password = "пароль €";
    Files.writeString(
        file, "encrypted: " + Password.obfuscate(password) + ",default\nplain: пароль €,default\n");
    startServer(null, file);

    assertEquals(OK, statusFor("encrypted", password, StandardCharsets.UTF_8));
    assertEquals(OK, statusFor("plain", password, StandardCharsets.UTF_8));
  }

  /** With a password in the configuration, or else with a password file. */
  private void startServer(String password, Path passwordFile) throws Exception {
    startServer("cluster", password, passwordFile);
  }

  private void startServer(String user, String password, Path passwordFile) throws Exception {
    HopServerConfig serverConfig =
        new HopServerConfig(new HopServerMeta("test", HOST_NAME, "0", user, password));
    PipelineMap pipelineMap = new PipelineMap();
    pipelineMap.setHopServerConfig(serverConfig);
    WorkflowMap workflowMap = new WorkflowMap();
    workflowMap.setHopServerConfig(serverConfig);
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    webServer =
        new WebServer(
            new LogChannel("login-test"),
            pipelineMap,
            workflowMap,
            HOST_NAME,
            port,
            passwordFile == null ? null : passwordFile.toString());
    webServer.start();
  }

  private int statusFor(String user, String password, Charset charset) throws Exception {
    String credentials =
        Base64.getEncoder().encodeToString((user + ":" + password).getBytes(charset));
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create("http://" + HOST_NAME + ":" + port + GetStatusServlet.CONTEXT_PATH))
            .timeout(Duration.ofSeconds(30))
            .header("Authorization", "Basic " + credentials)
            .GET()
            .build();
    try (HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
  }
}
