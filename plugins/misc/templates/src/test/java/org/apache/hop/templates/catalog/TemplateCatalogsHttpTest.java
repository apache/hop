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

package org.apache.hop.templates.catalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.templates.TemplateFixtures;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.apache.hop.templates.engine.TemplatePackage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A catalog behind Basic authentication whose archive is redirected to another server: the
 * credentials go to the catalog's server only.
 */
class TemplateCatalogsHttpTest {

  private static final String AUTHORIZATION =
      "Basic " + Base64.getEncoder().encodeToString("bob:s3cret".getBytes(StandardCharsets.UTF_8));

  @TempDir Path temp;
  private HttpServer catalogServer;
  private HttpServer archiveServer;
  private final List<String> archiveAuthorizations = new CopyOnWriteArrayList<>();
  private final IVariables variables = new Variables();

  @BeforeAll
  static void beforeAll() {
    HopLogStore.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    Path sources = temp.resolve("sources");
    TemplateFixtures.writeItemsTemplate(sources.resolve("load-files"), "load-files", "1.0.0");
    Path site = temp.resolve("site");
    CatalogBuilder.build(sources, site, "HTTP");
    byte[] catalog = Files.readAllBytes(site.resolve("catalog.yaml"));
    byte[] archive = Files.readAllBytes(site.resolve("load-files-1.0.0.zip"));

    InetAddress loopback = InetAddress.getLoopbackAddress();
    archiveServer = HttpServer.create(new InetSocketAddress(loopback, 0), 0);
    archiveServer.createContext(
        "/files/load-files-1.0.0.zip",
        exchange -> {
          String authorization = exchange.getRequestHeaders().getFirst("Authorization");
          archiveAuthorizations.add(authorization == null ? "none" : authorization);
          respond(exchange, 200, archive);
        });
    archiveServer.start();
    int archivePort = archiveServer.getAddress().getPort();

    catalogServer = HttpServer.create(new InetSocketAddress(loopback, 0), 0);
    catalogServer.createContext(
        "/",
        exchange -> {
          if (!AUTHORIZATION.equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
            respond(exchange, 401, new byte[0]);
          } else if (exchange.getRequestURI().getPath().equals("/catalog.yaml")) {
            respond(exchange, 200, catalog);
          } else {
            exchange
                .getResponseHeaders()
                .add("Location", "http://127.0.0.1:" + archivePort + "/files/load-files-1.0.0.zip");
            respond(exchange, 302, new byte[0]);
          }
        });
    catalogServer.start();
    variables.setVariable(
        "ACME_TEMPLATES", "http://127.0.0.1:" + catalogServer.getAddress().getPort());
  }

  @AfterEach
  void tearDown() {
    catalogServer.stop(0);
    archiveServer.stop(0);
  }

  private static void respond(HttpExchange exchange, int status, byte[] body) throws IOException {
    exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
    if (body.length > 0) {
      exchange.getResponseBody().write(body);
    }
    exchange.close();
  }

  private TemplateCatalogSource source(String password) {
    TemplateCatalogSource source =
        new TemplateCatalogSource("acme", "${ACME_TEMPLATES}/catalog.yaml");
    source.setUsername("bob");
    source.setPassword(password);
    return source;
  }

  @Test
  void credentialsStayWithTheCatalogServer() throws Exception {
    TemplateCatalogs catalogs = new TemplateCatalogs(new LogChannel("test"), variables);
    CatalogListing listing = catalogs.load(source("s3cret"));
    assertNull(listing.getError());

    AvailableTemplate template =
        TemplateCatalogs.find(List.of(listing), "load-files", null, null, null);
    TemplatePackage fetched = catalogs.fetch(template, temp.resolve("work"));

    assertEquals("load-files", fetched.getDescriptor().getId());
    assertEquals(List.of("none"), archiveAuthorizations);
  }

  @Test
  void aRejectedLoginSaysWhatToSet() {
    TemplateCatalogs catalogs = new TemplateCatalogs(new LogChannel("test"), variables);
    CatalogListing listing = catalogs.load(source("wrong"));
    assertTrue(listing.getError().contains("HTTP 401"), listing.getError());
    assertTrue(listing.getError().contains("rejected"), listing.getError());
  }
}
