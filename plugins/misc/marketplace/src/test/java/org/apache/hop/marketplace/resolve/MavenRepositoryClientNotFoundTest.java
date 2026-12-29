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

package org.apache.hop.marketplace.resolve;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.marketplace.config.MarketplaceConfig;
import org.apache.hop.marketplace.config.MarketplaceRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What a download says when the server answers 404, which can mean "not there" or "no access". */
class MavenRepositoryClientNotFoundTest {

  @TempDir private Path tempDir;

  private HttpServer server;

  @BeforeAll
  static void initLogging() {
    HopLogStore.init();
  }

  @BeforeEach
  void startServer() throws Exception {
    MarketplaceRepository.setEnvironmentForTesting(name -> null);
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          exchange.sendResponseHeaders(404, -1);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stopServer() {
    server.stop(0);
    MarketplaceRepository.setEnvironmentForTesting(null);
  }

  private String failure(MarketplaceRepository repository, String version) {
    MavenCoordinates coordinates = new MavenCoordinates("com.example", "my-plugin", version);
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                new MavenRepositoryClient(new LogChannel("test"))
                    .downloadZip(repository, coordinates, tempDir.resolve("plugin.zip")));
    assertTrue(e.getMessage().contains("HTTP 404"), e.getMessage());
    return e.getMessage();
  }

  private String url() {
    return "http://localhost:" + server.getAddress().getPort() + "/repo/";
  }

  @Test
  void withoutCredentialsTheMessageSaysHowToSetThem() {
    MarketplaceRepository repository = new MarketplaceRepository("acme", url());
    for (String version : new String[] {"1.0.0", "1.0.0-SNAPSHOT"}) {
      String message = failure(repository, version);
      assertTrue(message.contains("No credentials were sent"), message);
      assertTrue(message.contains("set HOP_MARKETPLACE_USERNAME"), message);
    }
  }

  @Test
  void withCredentialsTheMessageSaysTheAccountMayHaveNoAccess() {
    String message = failure(new MarketplaceRepository("acme", url(), "reader", "s3cret"), "1.0.0");
    assertTrue(message.contains("'reader' has read access"), message);
    assertFalse(message.contains("s3cret"), message);
  }

  @Test
  void aDefaultRepositoryOnlyReportsThatTheFileIsNotThere() {
    String message =
        failure(new MarketplaceRepository(MarketplaceConfig.DEFAULT_ASF_ID, url()), "1.0.0");
    assertFalse(message.contains("credentials"), message);
    assertFalse(message.contains("private repository"), message);
  }
}
