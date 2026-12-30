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
package org.apache.hop.ai.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A small MCP server for the tests: three tools, over Streamable HTTP or STDIO.
 *
 * <ul>
 *   <li>{@code lookup}: read-only, answers {@code looked up <arguments>}
 *   <li>{@code change}: not marked read-only, answers {@code changed <arguments>}
 *   <li>{@code long}: read-only, answers a text of 5000 characters
 * </ul>
 */
public final class StubMcpServer implements AutoCloseable {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** The tool calls received: name and arguments. */
  public final List<String> calls = new CopyOnWriteArrayList<>();

  /** The methods received, in order. */
  public final List<String> methods = new CopyOnWriteArrayList<>();

  /** The headers of the requests received, by lower-case name. */
  public final Map<String, String> headers = new ConcurrentHashMap<>();

  /** What the server says about its tools when a client connects; null for nothing. */
  public volatile String instructions;

  private HttpServer http;

  /** Start on a free local port; see {@link #url()}. */
  public static StubMcpServer http() throws IOException {
    StubMcpServer server = new StubMcpServer();
    server.http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.http.createContext("/mcp", server::handle);
    server.http.start();
    return server;
  }

  public String url() {
    return "http://127.0.0.1:" + http.getAddress().getPort() + "/mcp";
  }

  private void handle(HttpExchange exchange) throws IOException {
    exchange
        .getRequestHeaders()
        .forEach((name, values) -> headers.put(name.toLowerCase(), String.join(",", values)));
    if (!"POST".equals(exchange.getRequestMethod())) {
      exchange.sendResponseHeaders("DELETE".equals(exchange.getRequestMethod()) ? 200 : 405, -1);
      exchange.close();
      return;
    }
    JsonNode request = MAPPER.readTree(exchange.getRequestBody());
    JsonNode response = answer(request);
    if (response == null) {
      exchange.sendResponseHeaders(202, -1);
      exchange.close();
      return;
    }
    byte[] body = MAPPER.writeValueAsBytes(response);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.getResponseHeaders().add("Mcp-Session-Id", "stub-session");
    exchange.sendResponseHeaders(200, body.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(body);
    }
  }

  /** The answer to a JSON-RPC message, or null for a notification. */
  JsonNode answer(JsonNode request) {
    if (!request.has("id")) {
      return null;
    }
    ObjectNode response = MAPPER.createObjectNode();
    response.put("jsonrpc", "2.0");
    response.set("id", request.get("id"));
    ObjectNode result = response.putObject("result");
    String method = request.path("method").asText();
    methods.add(method);
    switch (method) {
      case "initialize" -> {
        result.put(
            "protocolVersion", request.path("params").path("protocolVersion").asText("2025-06-18"));
        result.putObject("capabilities").putObject("tools");
        result.putObject("serverInfo").put("name", "stub").put("version", "1");
        if (instructions != null) {
          result.put("instructions", instructions);
        }
      }
      case "tools/list" -> {
        ArrayNode tools = result.putArray("tools");
        tools.add(tool("lookup", true));
        tools.add(tool("change", false));
        tools.add(tool("long", true));
      }
      case "tools/call" -> {
        String name = request.path("params").path("name").asText();
        String arguments = request.path("params").path("arguments").toString();
        calls.add(name + " " + arguments);
        String text =
            switch (name) {
              case "lookup" -> "looked up " + arguments;
              case "change" -> "changed " + arguments;
              case "long" -> "x".repeat(5000);
              default -> "no such tool";
            };
        result.putArray("content").addObject().put("type", "text").put("text", text);
        result.put("isError", !List.of("lookup", "change", "long").contains(name));
      }
      case "ping" -> {
        // An empty result
      }
      default -> {
        // As real servers do: an unknown method is an error.
        response.remove("result");
        response.putObject("error").put("code", -32601).put("message", "Method not found");
      }
    }
    return response;
  }

  private static ObjectNode tool(String name, boolean readOnly) {
    ObjectNode tool = MAPPER.createObjectNode();
    tool.put("name", name);
    tool.put("description", "The " + name + " tool");
    ObjectNode schema = tool.putObject("inputSchema");
    schema.put("type", "object");
    schema.putObject("properties").putObject("name").put("type", "string");
    if (readOnly) {
      tool.putObject("annotations").put("readOnlyHint", true);
    }
    return tool;
  }

  @Override
  public void close() {
    if (http != null) {
      http.stop(0);
    }
  }

  /** Serve over standard input and output, one JSON-RPC message per line. */
  public static void main(String[] args) throws IOException {
    StubMcpServer server = new StubMcpServer();
    PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
    BufferedReader in =
        new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    String line;
    while ((line = in.readLine()) != null) {
      if (line.isBlank()) {
        continue;
      }
      JsonNode response = server.answer(MAPPER.readTree(line));
      if (response != null) {
        out.println(MAPPER.writeValueAsString(response));
      }
    }
  }
}
