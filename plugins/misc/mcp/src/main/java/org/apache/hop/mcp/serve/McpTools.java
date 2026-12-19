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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.modelcontextprotocol.spec.McpSchema.ToolAnnotations;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;

/** What the tools of every scope share: how a tool is declared, called and given its arguments. */
final class McpTools {
  /** Reads nothing but the server's own state and changes nothing. */
  static final ToolAnnotations READ_ONLY =
      new ToolAnnotations(null, true, false, true, false, null);

  /** Keeps something on the server, such as a proposal, but changes nothing in Hop. */
  static final ToolAnnotations KEEPS_STATE =
      new ToolAnnotations(null, false, false, false, false, null);

  /** Writes to the project: changes a file or adds one. */
  static final ToolAnnotations WRITES_PROJECT =
      new ToolAnnotations(null, false, true, false, false, null);

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private McpTools() {}

  /** A tool call: takes the arguments and returns what is serialized as JSON for the client. */
  @FunctionalInterface
  interface ToolCall {
    Object call(Map<String, Object> arguments) throws HopException;
  }

  /**
   * A tool.
   *
   * @param lock what calls are synchronized on, or null to let them run side by side
   */
  static SyncToolSpecification specification(
      McpJsonMapper jsonMapper,
      String name,
      String description,
      String schema,
      ToolAnnotations annotations,
      Object lock,
      ToolCall call) {
    Tool tool =
        Tool.builder()
            .name(name)
            .description(description)
            .inputSchema(jsonMapper, schema)
            .annotations(annotations)
            .build();
    return SyncToolSpecification.builder()
        .tool(tool)
        .callHandler((exchange, request) -> call(call, request, lock))
        .build();
  }

  private static CallToolResult call(ToolCall call, CallToolRequest request, Object lock) {
    try {
      Map<String, Object> arguments = request.arguments() == null ? Map.of() : request.arguments();
      Object result;
      if (lock == null) {
        result = call.call(arguments);
      } else {
        synchronized (lock) {
          result = call.call(arguments);
        }
      }
      return CallToolResult.builder()
          .addTextContent(OBJECT_MAPPER.writeValueAsString(result))
          .build();
    } catch (HopException | IllegalArgumentException | JsonProcessingException e) {
      // HopException wraps its message in line breaks
      return CallToolResult.builder()
          .addTextContent(StringUtils.strip(e.getMessage()))
          .isError(true)
          .build();
    }
  }

  /** A text argument that may not be missing or blank. */
  static String text(Map<String, Object> arguments, String name) {
    Object value = arguments.get(name);
    if (value == null || StringUtils.isBlank(value.toString())) {
      throw new IllegalArgumentException("'" + name + "' is required");
    }
    return value.toString();
  }

  /** A whole number argument, or the default when it is missing. */
  static int integer(Map<String, Object> arguments, String name, int defaultValue) {
    Object value = arguments.get(name);
    if (value instanceof Number number) {
      return number.intValue();
    }
    return defaultValue;
  }

  /** A true or false argument, or the default when it is missing. */
  static boolean bool(Map<String, Object> arguments, String name, boolean defaultValue) {
    Object value = arguments.get(name);
    if (value instanceof Boolean b) {
      return b;
    }
    return defaultValue;
  }
}
