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

package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.config.McpConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class McpHttpSettingsTest {
  private McpConfiguration configuration;
  private IVariables variables;

  @BeforeEach
  void setUp() {
    configuration = new McpConfiguration();
    configuration.setName("remote");
    configuration.setOauthIssuer("${ISSUER}");
    configuration.setOauthJwksUrl("${ISSUER}/jwks");
    variables = new Variables();
    variables.setVariable("ISSUER", "https://login.example.com");
  }

  @Test
  void theDefaultsListenOnThisMachineOnly() throws HopException {
    McpHttpSettings settings = McpHttpSettings.of(configuration, variables);

    assertEquals("127.0.0.1", settings.host());
    assertEquals(8686, settings.port());
    assertTrue(settings.isLoopback());
    assertEquals(URI.create("http://127.0.0.1:8686/mcp"), settings.resource());
    assertEquals("https://login.example.com", settings.issuer());
    assertEquals("http://127.0.0.1:8686/mcp", settings.audience());
    assertEquals("https://login.example.com/jwks", settings.jwksUrl().toString());
    assertEquals(
        "http://127.0.0.1:8686/.well-known/oauth-protected-resource/mcp", settings.metadataUrl());
  }

  @Test
  void behindAReverseProxy() throws HopException {
    configuration.setHttpHost("0.0.0.0");
    configuration.setHttpPort("${PORT}");
    variables.setVariable("PORT", "9000");
    configuration.setResourceUrl("https://hop.example.com/tools/mcp");
    configuration.setOauthAudience("api://hop");

    McpHttpSettings settings = McpHttpSettings.of(configuration, variables);

    assertEquals("0.0.0.0", settings.host());
    assertEquals(9000, settings.port());
    assertFalse(settings.isLoopback());
    assertEquals("api://hop", settings.audience());
    assertEquals(
        "https://hop.example.com/.well-known/oauth-protected-resource/tools/mcp",
        settings.metadataUrl());
  }

  @Test
  void aResourceAtTheRoot() throws HopException {
    configuration.setResourceUrl("https://hop.example.com/");

    assertEquals(
        "https://hop.example.com/.well-known/oauth-protected-resource",
        McpHttpSettings.of(configuration, variables).metadataUrl());
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "httpPort    | 0                       | The port '0' of MCP configuration 'remote' isn't a port number",
        "httpPort    | 65536                   | The port '65536' of MCP configuration 'remote' isn't a port number",
        "httpPort    | http                    | The port 'http' of MCP configuration 'remote' isn't a port number",
        "httpHost    | 0.0.0.0                 | MCP configuration 'remote' listens on every address: set the resource URL clients reach it on",
        "resourceUrl | ftp://hop.example.com/  | The resource URL 'ftp://hop.example.com/' of MCP configuration 'remote' is invalid",
        "resourceUrl | https://hop/mcp#part    | The resource URL 'https://hop/mcp#part' of MCP configuration 'remote' is invalid",
        "resourceUrl | /mcp                    | The resource URL '/mcp' of MCP configuration 'remote' is invalid",
        "oauthIssuer | ' '                     | MCP configuration 'remote' serves over HTTP without an authorization server: set its issuer",
        "oauthJwksUrl | ''                     | MCP configuration 'remote' serves over HTTP without a JWKS URL: set where the issuer publishes its keys",
        "oauthJwksUrl | file:///etc/jwks.json  | The JWKS URL 'file:///etc/jwks.json' of MCP configuration 'remote' is invalid",
      })
  void whatIsWrongIsNamed(String field, String value, String message) {
    switch (field) {
      case "httpPort" -> configuration.setHttpPort(value);
      case "httpHost" -> configuration.setHttpHost(value);
      case "resourceUrl" -> configuration.setResourceUrl(value);
      case "oauthIssuer" -> configuration.setOauthIssuer(value);
      default -> configuration.setOauthJwksUrl(value);
    }

    HopException e =
        assertThrows(HopException.class, () -> McpHttpSettings.of(configuration, variables));

    assertTrue(e.getMessage().contains(message), e.getMessage());
  }
}
