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

package org.apache.hop.mcp.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class McpConfigurationTest {

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  private static McpConfiguration load(String json) throws Exception {
    try (JsonParser parser = new JsonFactory().createParser(json)) {
      parser.nextToken();
      return new JsonMetadataParser<>(McpConfiguration.class, new MemoryMetadataProvider())
          .loadJsonObject(McpConfiguration.class, parser);
    }
  }

  @Test
  void aConfigurationWithoutTheNewOptionsGetsTheirDefaults() throws Exception {
    // As saved before hop mcp serve existed, or written by hand
    McpConfiguration configuration = load("{\"name\":\"old\",\"knowledgeStore\":\"store\"}");

    assertEquals("old", configuration.getName());
    assertTrue(configuration.isHarvestingRuntime());
    assertTrue(configuration.isHarvestingProject());
    assertTrue(configuration.isReadScope());
    assertFalse(configuration.isProposeScope());
    assertFalse(configuration.isApplyScope());
    assertFalse(configuration.isManageScope());
    assertEquals(
        McpConfiguration.DEFAULT_PROPOSAL_EXPIRY_MINUTES, configuration.getProposalExpiryMinutes());
    assertEquals(McpConfiguration.DEFAULT_REDACT_PATTERNS, configuration.getRedactPatterns());
    assertEquals(McpServeTransport.STDIO, configuration.getServeTransport());
    assertEquals(McpConfiguration.DEFAULT_HTTP_HOST, configuration.getHttpHost());
    assertEquals(McpConfiguration.DEFAULT_HTTP_PORT, configuration.getHttpPort());
  }

  @Test
  void savedValuesWin() throws Exception {
    McpConfiguration configuration =
        load(
            "{\"name\":\"n\",\"harvestingRuntime\":false,\"harvestingProject\":false,"
                + "\"readScope\":false,\"proposeScope\":true,\"applyScope\":true,\"manageScope\":true,"
                + "\"proposalExpiryMinutes\":\"5\","
                + "\"redactPatterns\":\"*KEY*\","
                + "\"serveTransport\":\"STREAMABLE_HTTP\",\"httpHost\":\"0.0.0.0\","
                + "\"httpPort\":\"9000\",\"resourceUrl\":\"https://hop.example.com/mcp\","
                + "\"oauthIssuer\":\"https://login.example.com\",\"oauthAudience\":\"hop\","
                + "\"oauthJwksUrl\":\"https://login.example.com/jwks\"}");

    assertFalse(configuration.isHarvestingRuntime());
    assertFalse(configuration.isHarvestingProject());
    assertFalse(configuration.isReadScope());
    assertTrue(configuration.isProposeScope());
    assertTrue(configuration.isApplyScope());
    assertTrue(configuration.isManageScope());
    assertEquals("5", configuration.getProposalExpiryMinutes());
    assertEquals("*KEY*", configuration.getRedactPatterns());
    assertEquals(McpServeTransport.STREAMABLE_HTTP, configuration.getServeTransport());
    assertEquals("0.0.0.0", configuration.getHttpHost());
    assertEquals("9000", configuration.getHttpPort());
    assertEquals("https://hop.example.com/mcp", configuration.getResourceUrl());
    assertEquals("https://login.example.com", configuration.getOauthIssuer());
    assertEquals("hop", configuration.getOauthAudience());
    assertEquals("https://login.example.com/jwks", configuration.getOauthJwksUrl());
  }

  @Test
  void excludedFilesAreMatchedIgnoringCase() throws Exception {
    McpConfiguration configuration = new McpConfiguration();
    configuration.setExcludedFiles("archive/.*");
    Pattern pattern = configuration.excludedFilesPattern(new Variables());

    assertTrue(McpConfiguration.isExcluded(pattern, "archive/old.hpl"));
    assertTrue(McpConfiguration.isExcluded(pattern, "Archive/OLD.hpl"));
    assertFalse(McpConfiguration.isExcluded(pattern, "load.hpl"));
    assertFalse(McpConfiguration.isExcluded(pattern, null));
    assertFalse(McpConfiguration.isExcluded(null, "archive/old.hpl"));

    configuration.setExcludedFiles("\u00e4rchiv/.*");
    assertTrue(
        McpConfiguration.isExcluded(
            configuration.excludedFilesPattern(new Variables()), "\u00c4RCHIV/old.hpl"));
  }

  @Test
  void aPatternMadeElsewhereIsMatchedIgnoringCaseToo() {
    assertTrue(McpConfiguration.isExcluded(Pattern.compile("archive/.*"), "ARCHIVE/old.hpl"));
    assertFalse(McpConfiguration.isExcluded(Pattern.compile("archive/.*"), "load.hpl"));
  }
}
