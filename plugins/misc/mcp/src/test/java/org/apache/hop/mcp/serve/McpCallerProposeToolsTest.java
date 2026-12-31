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

package org.apache.hop.mcp.serve;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class McpCallerProposeToolsTest {
  @TempDir Path tempDir;

  private final McpJsonMapper jsonMapper = new McpStdioServer().getJsonMapper();
  private McpProposals proposals;
  private McpProposeTools proposeTools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() {
    proposals = new McpProposals(Duration.ofMinutes(60));
    proposeTools =
        new McpProposeTools(
            tempDir.toString(),
            null,
            new Variables(),
            new MemoryMetadataProvider(),
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
            proposals);
  }

  private McpProposal propose(String owner) {
    return proposals.add(
        owner,
        stamp ->
            new McpProposal(
                stamp.id(),
                McpProposeTools.TYPE_PIPELINE,
                owner + ".hpl",
                true,
                null,
                "<pipeline/>",
                "",
                List.of(),
                List.of(),
                stamp.created(),
                stamp.expires()));
  }

  private static String call(
      List<SyncToolSpecification> tools, String name, Map<String, Object> a) {
    SyncToolSpecification tool =
        tools.stream().filter(t -> name.equals(t.tool().name())).findFirst().orElseThrow();
    CallToolResult result = tool.callHandler().apply(null, new CallToolRequest(name, a));
    return ((TextContent) result.content().get(0)).text();
  }

  @Test
  void eachCallerGetsTheProposeToolsOfItsOwnProposals() throws HopException {
    McpProposal alice = propose("alice");
    propose("bob");
    McpCallerProposeTools callerTools = new McpCallerProposeTools(proposeTools, jsonMapper);

    String listed =
        call(
            callerTools.forCaller(new McpCaller("alice", Set.of(McpScope.PROPOSE))),
            McpProposeTools.LIST_PROPOSALS,
            Map.of());

    assertTrue(listed.contains(alice.id()), listed);
    assertFalse(listed.contains("bob.hpl"), listed);
  }

  @Test
  void eachCallerAppliesOnlyItsOwnProposals() throws HopException {
    McpProposal alice = propose("alice");
    McpCallerProposeTools callerTools =
        new McpCallerProposeTools(new McpApplyTools(proposeTools, LogChannel.GENERAL), jsonMapper);

    assertEquals(
        List.of(
            McpApplyTools.APPLY_PROPOSAL,
            McpApplyTools.UNDO_PROPOSAL,
            McpApplyTools.REJECT_PROPOSAL),
        callerTools.definitions().stream().map(t -> t.tool().name()).toList());
    String byBob =
        call(
            callerTools.forCaller(new McpCaller("bob", Set.of(McpScope.APPLY))),
            McpApplyTools.REJECT_PROPOSAL,
            Map.of("id", alice.id()));
    assertTrue(byBob.contains("no proposal with id"), byBob);
    String byAlice =
        call(
            callerTools.forCaller(new McpCaller("alice", Set.of(McpScope.APPLY))),
            McpApplyTools.REJECT_PROPOSAL,
            Map.of("id", alice.id()));
    assertTrue(byAlice.contains("\"rejected\":true"), byAlice);
  }

  @Test
  void aCallerThatCantBeToldApartGetsNoTools() {
    McpCallerProposeTools callerTools =
        new McpCallerProposeTools(new McpApplyTools(proposeTools, LogChannel.GENERAL), jsonMapper);

    HopException e =
        assertThrows(
            HopException.class,
            () ->
                callerTools.forCaller(
                    new McpCaller(McpCaller.UNKNOWN_SUBJECT, Set.of(McpScope.APPLY))));
    assertTrue(e.getMessage().contains("names a subject"), e.getMessage());
  }
}
