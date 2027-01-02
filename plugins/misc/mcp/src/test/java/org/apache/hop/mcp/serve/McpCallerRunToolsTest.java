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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class McpCallerRunToolsTest {
  @TempDir Path tempDir;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  private McpCallerRunTools callerTools() {
    McpJsonMapper jsonMapper = new McpStdioServer().getJsonMapper();
    return new McpCallerRunTools(
        new McpRunTools(
            tempDir.toString(),
            null,
            new Variables(),
            new MemoryMetadataProvider(),
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
            LogChannel.GENERAL),
        jsonMapper);
  }

  private static List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(tool -> tool.tool().name()).toList();
  }

  @Test
  void aCallerWithANameGetsTheTools() throws HopException {
    List<String> names = List.of(McpRunTools.START_EXECUTION, McpRunTools.STOP_EXECUTION);
    McpCallerRunTools tools = callerTools();
    assertEquals(names, names(tools.definitions()));
    assertEquals(names, names(tools.forCaller(new McpCaller("alice", Set.of(McpScope.RUN)))));
  }

  /** What such callers start would be of all of them. */
  @Test
  void aCallerWithoutANameIsRefused() {
    McpCaller nobody = new McpCaller(McpCaller.UNKNOWN_SUBJECT, Set.of(McpScope.RUN));
    HopException refused = assertThrows(HopException.class, () -> callerTools().forCaller(nobody));
    assertTrue(refused.getMessage().contains("names a subject"), refused.getMessage());
  }
}
