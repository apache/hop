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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.hop.ai.config.HopAiConfig;
import org.apache.hop.ai.config.HopAiConfigSingleton;
import org.apache.hop.ai.metadata.McpServerConnection;
import org.apache.hop.ai.metadata.McpTransportType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;

/**
 * Which MCP servers the user allowed the AI Assistant to start or connect to. A connection comes
 * with a project, and a cloned project could otherwise start a command on the user's machine with
 * the first question. What is remembered is a fingerprint of what the server runs (the command
 * line) or calls (the URL): a connection that is changed to run or call something else asks again.
 */
public final class AiMcpServerApprovals {

  private static final Class<?> PKG = AiMcpServerApprovals.class;

  /** A part of a command line with a space, tab or line break in it needs quotes. */
  private static final Pattern WHITESPACE = Pattern.compile("\\s");

  /** Writes the configuration; tests replace it so they don't write the user's hop-config.json. */
  static Runnable save =
      () -> {
        try {
          HopAiConfigSingleton.saveConfig();
        } catch (HopException e) {
          LogChannel.GENERAL.logError(
              BaseMessages.getString(PKG, "AiMcpServerApprovals.SaveFailed"), e);
        }
      };

  private AiMcpServerApprovals() {}

  /**
   * What the server runs or calls, as the user is shown it: the command line of a STDIO server, the
   * URL of an HTTP server. Variables resolved; header values are not part of it.
   */
  public static String target(McpServerConnection connection, IVariables variables) {
    if (connection.getTransport() == McpTransportType.STDIO) {
      List<String> command = AiMcpTools.command(connection, variables);
      StringBuilder line = new StringBuilder();
      for (String part : command) {
        if (!line.isEmpty()) {
          line.append(' ');
        }
        line.append(part.isEmpty() || WHITESPACE.matcher(part).find() ? "\"" + part + "\"" : part);
      }
      return line.toString();
    }
    return variables.resolve(connection.getUrl() == null ? "" : connection.getUrl()).trim();
  }

  static String fingerprint(McpServerConnection connection, IVariables variables) {
    String transport =
        connection.getTransport() == null
            ? McpTransportType.STREAMABLE_HTTP.getCode()
            : connection.getTransport().getCode();
    String what =
        connection.getTransport() == McpTransportType.STDIO
            ? String.join("\u0000", AiMcpTools.command(connection, variables))
            : target(connection, variables);
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      return transport
          + ":"
          + HexFormat.of().formatHex(digest.digest((what).getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  static boolean isApproved(McpServerConnection connection, IVariables variables) {
    return HopAiConfigSingleton.getConfig()
        .getApprovedMcpServers()
        .contains(fingerprint(connection, variables));
  }

  /** Remember that the user allowed this server, in the Hop configuration. */
  static void approve(McpServerConnection connection, IVariables variables) {
    HopAiConfig config = HopAiConfigSingleton.getConfig();
    String fingerprint = fingerprint(connection, variables);
    synchronized (AiMcpServerApprovals.class) {
      if (config.getApprovedMcpServers().contains(fingerprint)) {
        return;
      }
      config.getApprovedMcpServers().add(fingerprint);
    }
    save.run();
  }

  /** Forget every server the user allowed: each asks again before its next use. */
  public static void forgetAll() {
    synchronized (AiMcpServerApprovals.class) {
      HopAiConfigSingleton.getConfig().getApprovedMcpServers().clear();
    }
    save.run();
  }

  /**
   * Whether the AI Assistant may use this server: allowed before, or the user allows it now.
   *
   * @return false when the user doesn't allow it; the question then goes without its tools
   */
  static boolean check(
      McpServerConnection connection, IVariables variables, IAiToolCallHandler handler) {
    if (isApproved(connection, variables)) {
      return true;
    }
    McpTransportType transport =
        connection.getTransport() == null
            ? McpTransportType.STREAMABLE_HTTP
            : connection.getTransport();
    if (!handler.approveServer(connection.getName(), transport, target(connection, variables))) {
      return false;
    }
    approve(connection, variables);
    return true;
  }
}
