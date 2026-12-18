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

package org.apache.hop.templates.engine;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.http.HttpCredentials;
import org.apache.hop.core.http.IHttpAuthentication;
import org.apache.hop.templates.config.TemplateCatalogSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TemplateLocationsTest {

  @AfterEach
  void tearDown() {
    HttpCredentials.setEnvironmentForTesting(null);
  }

  @Test
  void remoteCatalogsUseHttps() {
    assertDoesNotThrow(() -> TemplateLocations.checkAllowed("https://example.org/catalog.yaml"));
    assertDoesNotThrow(() -> TemplateLocations.checkAllowed("http://localhost:8080/catalog.yaml"));
    assertDoesNotThrow(() -> TemplateLocations.checkAllowed("http://127.0.0.1/catalog.yaml"));
    assertThrows(
        HopException.class, () -> TemplateLocations.checkAllowed("http://example.org/c.yaml"));
  }

  @Test
  void resolvesArchivesNextToTheCatalog() throws Exception {
    assertEquals(
        "https://example.org/templates/load-1.0.0.zip",
        TemplateLocations.resolve("https://example.org/templates/catalog.yaml", "load-1.0.0.zip"));
    assertEquals(
        "https://cdn.example.org/x.zip",
        TemplateLocations.resolve(
            "https://example.org/templates/catalog.yaml", "https://cdn.example.org/x.zip"));
  }

  @Test
  void aRemoteCatalogCannotPointAtLocalFiles() {
    for (String reference :
        new String[] {"file:///etc/passwd", "zip:file:///x.zip!/a", "C:/x.zip"}) {
      assertThrows(
          HopException.class,
          () -> TemplateLocations.resolve("https://example.org/catalog.yaml", reference),
          reference);
    }
  }

  @Test
  void sendsCredentialsOnlyToTheCatalogsOwnOrigin() {
    String catalog = "https://templates.acme.example/catalog.yaml";
    TemplateCatalogSource source =
        new TemplateCatalogSource("acme", "${ACME_TEMPLATES}/catalog.yaml");
    source.setUsername("user");
    source.setPassword("secret");
    assertNotNull(
        TemplateLocations.credentialsFor(
            source, catalog, "https://templates.acme.example/a/b.zip"));
    assertNull(
        TemplateLocations.credentialsFor(source, catalog, "https://cdn.other.example/b.zip"));
    assertNull(
        TemplateLocations.credentialsFor(source, catalog, "http://templates.acme.example/b.zip"));
    assertNull(
        TemplateLocations.credentialsFor(
            source, catalog, "https://templates.acme.example:8443/b.zip"));
  }

  @Test
  void readsTemplateCredentialsFromTheirOwnVariables() {
    Map<String, String> environment =
        Map.of(
            "HOP_TEMPLATES_ACME_TOKEN", "t0ken",
            "HOP_MARKETPLACE_ACME_TOKEN", "marketplace",
            "HOP_MARKETPLACE_USERNAME", "global-user");
    HttpCredentials.setEnvironmentForTesting(environment::get);
    TemplateCatalogSource acme =
        new TemplateCatalogSource("acme", "https://templates.acme.example/catalog.yaml");
    // As in the marketplace, auto never picks a token: the catalog says it uses one.
    assertFalse(acme.credentials().hasCredentials());
    acme.setAuthType(HttpCredentials.AUTH_TOKEN);
    IHttpAuthentication credentials = acme.credentials();
    assertEquals("t0ken", credentials.effectiveToken());
    assertTrue(credentials.hasCredentials());
    assertTrue(credentials.credentialsFromEnvironmentOnly());

    TemplateCatalogSource other =
        new TemplateCatalogSource("other", "https://other.example/catalog.yaml");
    assertFalse(other.credentials().hasCredentials());
  }
}
