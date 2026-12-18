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
package org.apache.hop.ai.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.encryption.HopTwoWayPasswordEncoder;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class McpServerConnectionTest {

  private static JsonMetadataParser<McpServerConnection> parser;

  @BeforeAll
  static void setUp() throws Exception {
    HopClientEnvironment.init();
    JsonMetadataProvider metadataProvider =
        new JsonMetadataProvider(
            new HopTwoWayPasswordEncoder(),
            "/tmp/test-metadata",
            Variables.getADefaultVariableSpace());
    parser = new JsonMetadataParser<>(McpServerConnection.class, metadataProvider);
  }

  @Test
  void headerValuesAreStoredEncrypted() throws Exception {
    McpServerConnection connection = new McpServerConnection();
    connection.setName("catalog");
    connection.setUrl("http://localhost:8080/mcp");
    connection.getHeaders().add(new McpServerHeader("Authorization", "Bearer s3cr3t"));

    String json = parser.getJsonObject(connection).toJSONString();

    assertFalse(json.contains("s3cr3t"), json);
    assertTrue(json.contains("Authorization"), json);
    McpServerConnection loaded = load(json);
    assertEquals("Bearer s3cr3t", loaded.getHeaders().get(0).getValue());
    assertEquals("http://localhost:8080/mcp", loaded.getUrl());
  }

  @Test
  void aStdioConnectionSurvivesTheRoundTrip() throws Exception {
    McpServerConnection connection = new McpServerConnection();
    connection.setName("local");
    connection.setTransport(McpTransportType.STDIO);
    connection.setCommand("npx");
    connection.getArguments().add(new McpServerArgument("-y"));
    connection.getArguments().add(new McpServerArgument("some-mcp-server"));
    connection.setAllowedTools("lookup");
    connection.setUsedByAiAssistant(true);

    McpServerConnection loaded = load(parser.getJsonObject(connection).toJSONString());

    assertEquals(McpTransportType.STDIO, loaded.getTransport());
    assertEquals("npx", loaded.getCommand());
    assertEquals(2, loaded.getArguments().size());
    assertEquals("some-mcp-server", loaded.getArguments().get(1).getArgument());
    assertEquals("lookup", loaded.getAllowedTools());
    assertTrue(loaded.isUsedByAiAssistant());
  }

  @Test
  void aConnectionSavedWithoutTransportUsesHttp() throws Exception {
    McpServerConnection loaded = load("{\"name\":\"old\",\"url\":\"http://localhost/mcp\"}");
    assertEquals(McpTransportType.STREAMABLE_HTTP, loaded.getTransport());
    // Opt-in, as a new connection: tool results go to the AI provider.
    assertFalse(loaded.isUsedByAiAssistant());
    assertFalse(new McpServerConnection().isUsedByAiAssistant());
  }

  @Test
  void allowedToolsAreALineOrCommaList() {
    McpServerConnection connection = new McpServerConnection();
    assertTrue(connection.allowsTool("anything"), "an empty list allows every tool");

    connection.setAllowedTools(" lookup ,\nsearch\r\n\n");
    assertEquals(Set.of("lookup", "search"), connection.allowedToolNames());
    assertTrue(connection.allowsTool("search"));
    assertFalse(connection.allowsTool("delete"));
    assertFalse(connection.allowsTool("Lookup"), "names are case-sensitive");
    assertEquals(List.of("lookup", "search"), List.copyOf(connection.allowedToolNames()));
  }

  private static McpServerConnection load(String json) throws Exception {
    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      return parser.loadJsonObject(McpServerConnection.class, jsonParser);
    }
  }
}
