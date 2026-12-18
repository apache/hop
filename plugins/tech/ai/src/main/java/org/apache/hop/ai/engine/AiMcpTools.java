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

import dev.langchain4j.agent.tool.ToolExecutionRequest;
import dev.langchain4j.agent.tool.ToolSpecification;
import dev.langchain4j.mcp.client.DefaultMcpClient;
import dev.langchain4j.mcp.client.McpClient;
import dev.langchain4j.mcp.client.McpToolMetadataKeys;
import dev.langchain4j.mcp.client.transport.McpTransport;
import dev.langchain4j.mcp.client.transport.http.StreamableHttpMcpTransport;
import dev.langchain4j.mcp.client.transport.stdio.StdioMcpTransport;
import dev.langchain4j.service.tool.ToolExecutionResult;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.apache.hop.ai.metadata.McpServerArgument;
import org.apache.hop.ai.metadata.McpServerConnection;
import org.apache.hop.ai.metadata.McpServerHeader;
import org.apache.hop.ai.metadata.McpTransportType;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.ui.util.EnvironmentUtils;

/**
 * The tools of the MCP server connections the AI Assistant uses, open for one question. Only the
 * tools a connection allows are offered. Close it when the question is answered: that ends the
 * connections and stops the processes of STDIO servers.
 */
public final class AiMcpTools implements AutoCloseable {

  private static final Class<?> PKG = AiMcpTools.class;

  static final String CLIENT_NAME = "Apache Hop";

  /**
   * The MCP protocol version asked for. Without one the client first probes for a newer version,
   * which servers that reject unknown methods may refuse.
   */
  static final String PROTOCOL_VERSION = "2025-11-25";

  /** A tool the model may call, and where it comes from. */
  public record Tool(
      String connectionName, McpClient client, ToolSpecification specification, boolean readOnly) {}

  /** Whether this is Hop Web; tests replace it. */
  static BooleanSupplier hopWeb = () -> EnvironmentUtils.getInstance().isWeb();

  private final List<McpClient> clients = new ArrayList<>();
  private final Map<String, Tool> tools = new LinkedHashMap<>();

  private AiMcpTools() {}

  /** The MCP server connections the AI Assistant uses, in name order. */
  public static List<McpServerConnection> assistantConnections(IHopMetadataProvider provider) {
    List<McpServerConnection> connections = new ArrayList<>();
    if (provider == null) {
      return connections;
    }
    try {
      for (McpServerConnection connection :
          provider.getSerializer(McpServerConnection.class).loadAll()) {
        if (connection.isUsedByAiAssistant()) {
          connections.add(connection);
        }
      }
    } catch (Exception e) {
      // No MCP server connections can be read: the question goes without tools.
      return new ArrayList<>();
    }
    connections.sort((a, b) -> Const.NVL(a.getName(), "").compareTo(Const.NVL(b.getName(), "")));
    return connections;
  }

  /**
   * Connect to each server and list its tools. A server that can't be reached is logged and left
   * out; the others are still offered.
   */
  public static AiMcpTools open(
      List<McpServerConnection> connections, IVariables variables, ILogChannel log) {
    AiMcpTools opened = new AiMcpTools();
    for (McpServerConnection connection : connections) {
      try {
        opened.add(connection, connect(connection, variables));
      } catch (Exception e) {
        log.logError(
            BaseMessages.getString(
                PKG, "AiMcpTools.ConnectFailed", connection.getName(), message(e)));
      }
    }
    return opened;
  }

  /** Connect and list the tools of one server, as the editor's Test button does. */
  public static AiMcpTools open(McpServerConnection connection, IVariables variables)
      throws HopException {
    AiMcpTools opened = new AiMcpTools();
    try {
      opened.add(connection, connect(connection, variables));
    } catch (HopException e) {
      opened.close();
      throw e;
    } catch (Exception e) {
      opened.close();
      throw new HopException(
          BaseMessages.getString(PKG, "AiMcpTools.ConnectFailed", connection.getName(), message(e)),
          e);
    }
    return opened;
  }

  private void add(McpServerConnection connection, McpClient client) {
    clients.add(client);
    for (ToolSpecification specification : client.listTools()) {
      String name = specification.name();
      // The first connection offering a name keeps it: the model calls tools by name only.
      if (connection.allowsTool(name) && !tools.containsKey(name)) {
        tools.put(
            name, new Tool(connection.getName(), client, specification, readOnly(specification)));
      }
    }
  }

  static McpClient connect(McpServerConnection connection, IVariables variables)
      throws HopException {
    Duration timeout = timeout(connection, variables);
    return DefaultMcpClient.builder()
        .key(connection.getName())
        .clientName(CLIENT_NAME)
        .protocolVersion(PROTOCOL_VERSION)
        .transport(transport(connection, variables, timeout))
        .initializationTimeout(timeout)
        .toolExecutionTimeout(timeout)
        .build();
  }

  static McpTransport transport(
      McpServerConnection connection, IVariables variables, Duration timeout) throws HopException {
    if (connection.getTransport() == McpTransportType.STDIO) {
      if (hopWeb.getAsBoolean()) {
        // A STDIO server would run as a process on the Hop Web server.
        throw new AiUserException(
            BaseMessages.getString(PKG, "AiMcpTools.StdioInHopWeb", connection.getName()));
      }
      List<String> command = command(connection, variables);
      if (command.isEmpty()) {
        throw new AiUserException(
            BaseMessages.getString(PKG, "AiMcpTools.NoCommand", connection.getName()));
      }
      return StdioMcpTransport.builder().command(command).logEvents(false).build();
    }
    String url = variables.resolve(Const.NVL(connection.getUrl(), "")).trim();
    if (url.isEmpty()) {
      throw new AiUserException(
          BaseMessages.getString(PKG, "AiMcpTools.NoUrl", connection.getName()));
    }
    // HTTP/1.1: a plain http:// request would otherwise ask to upgrade to HTTP/2, which some
    // servers answer with an error.
    return StreamableHttpMcpTransport.builder()
        .url(url)
        .customHeaders(headers(connection, variables))
        .timeout(timeout)
        .setHttpVersion1_1()
        .logRequests(false)
        .logResponses(false)
        .build();
  }

  /** The command line of a STDIO server, variables resolved. */
  static List<String> command(McpServerConnection connection, IVariables variables) {
    List<String> command = new ArrayList<>();
    String program = variables.resolve(Const.NVL(connection.getCommand(), "")).trim();
    if (program.isEmpty()) {
      return command;
    }
    command.add(program);
    for (McpServerArgument argument : connection.getArguments()) {
      if (argument != null && argument.getArgument() != null) {
        command.add(variables.resolve(argument.getArgument()));
      }
    }
    return command;
  }

  /** The headers to send, values resolved. Rows without a name are skipped. */
  static Map<String, String> headers(McpServerConnection connection, IVariables variables) {
    Map<String, String> headers = new LinkedHashMap<>();
    for (McpServerHeader header : connection.getHeaders()) {
      if (header == null || Utils.isEmpty(header.getName())) {
        continue;
      }
      headers.put(
          header.getName().trim(),
          Const.NVL(Utils.resolvePassword(variables, Const.NVL(header.getValue(), "")), ""));
    }
    return headers;
  }

  static Duration timeout(McpServerConnection connection, IVariables variables) {
    int seconds =
        Const.toInt(
            variables.resolve(Const.NVL(connection.getTimeoutSeconds(), "")).trim(),
            Const.toInt(McpServerConnection.DEFAULT_TIMEOUT_SECONDS, 60));
    return Duration.ofSeconds(seconds > 0 ? seconds : 60);
  }

  /** Whether the server marks the tool read-only (MCP readOnlyHint). Anything else may change. */
  static boolean readOnly(ToolSpecification specification) {
    Map<String, Object> metadata = specification.metadata();
    if (metadata == null) {
      return false;
    }
    Object hint = metadata.get(McpToolMetadataKeys.READ_ONLY_HINT);
    return hint instanceof Boolean flag ? flag : "true".equalsIgnoreCase(String.valueOf(hint));
  }

  public boolean isEmpty() {
    return tools.isEmpty();
  }

  /** What is offered to the model. */
  public List<ToolSpecification> specifications() {
    List<ToolSpecification> specifications = new ArrayList<>();
    for (Tool tool : tools.values()) {
      specifications.add(tool.specification());
    }
    return specifications;
  }

  public Map<String, Tool> tools() {
    return Collections.unmodifiableMap(tools);
  }

  /** The offered tool with this name, or null. */
  public Tool tool(String name) {
    return tools.get(name);
  }

  /** Run a call on the server of its tool. */
  public static ToolExecutionResult execute(Tool tool, ToolExecutionRequest request) {
    return tool.client().executeTool(request);
  }

  static String message(Throwable e) {
    Throwable cause = e;
    while (cause.getCause() != null
        && cause.getCause() != cause
        && Utils.isEmpty(cause.getMessage())) {
      cause = cause.getCause();
    }
    return Const.NVL(cause.getMessage(), cause.getClass().getSimpleName());
  }

  @Override
  public void close() {
    for (McpClient client : clients) {
      try {
        client.close();
      } catch (Exception e) {
        // Closing the connection or stopping the server process is all that is left to do.
      }
    }
    clients.clear();
    tools.clear();
  }
}
