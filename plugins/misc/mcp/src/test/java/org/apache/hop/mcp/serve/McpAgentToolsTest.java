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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.agent.AgentToolChange;
import org.apache.hop.agent.AgentToolFinding;
import org.apache.hop.agent.AgentToolProposal;
import org.apache.hop.agent.AgentToolScope;
import org.apache.hop.agent.AgentTools;
import org.apache.hop.agent.IAgentTool;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Agent tools of other plugins, as hop mcp serve serves them. */
class McpAgentToolsTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SECRET = "hunter2";

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private final McpStdioServer server = new McpStdioServer();

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = Files.createDirectories(tempDir.resolve("project"));
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    variables.setVariable("DB_PASSWORD", SECRET);
  }

  // ---------------------------------------------------------------------------------------------
  // Tools of a test plugin
  // ---------------------------------------------------------------------------------------------

  /** A tool with the defaults of the interface, and a result and arguments chosen per test. */
  private abstract static class TestTool implements IAgentTool {
    @Override
    public String getDescription() {
      return "A test tool";
    }

    @Override
    public String getInputSchema() {
      return "{\"type\": \"object\", \"properties\": {}}";
    }

    @Override
    public AgentToolScope getScope() {
      return AgentToolScope.READ;
    }
  }

  /** Returns a secret in every way a tool might. */
  private static final class LeakyTool extends TestTool {
    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context) {
      Map<String, Object> result = new LinkedHashMap<>();
      result.put("password", SECRET);
      result.put("passwordVariable", "${DB_PASSWORD}");
      result.put("xml", "<connection><password>" + SECRET + "</password></connection>");
      result.put("nested", List.of(Map.of("apiToken", SECRET), "Encrypted 2be98afc86aa7f2e4"));
      result.put("count", 3);
      return result;
    }
  }

  /** Hop's own text: plain JSON. */
  private static final class HopTextTool extends TestTool {
    @Override
    public boolean needsProject() {
      return false;
    }

    @Override
    public boolean returnsProjectData() {
      return false;
    }

    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context) {
      return Map.of("kind", "schema");
    }
  }

  /** Fails, with a secret in the message. */
  private static final class FailingTool extends TestTool {
    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context)
        throws HopException {
      if (arguments.containsKey("bug")) {
        throw new IllegalStateException("a bug");
      }
      if (arguments.containsKey("missing")) {
        throw new NoClassDefFoundError("org/example/Missing");
      }
      throw new HopException("Can't read <password>" + SECRET + "</password>");
    }
  }

  /** Reads a file of the project, and tries to propose. */
  private static final class FileTool extends TestTool {
    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context)
        throws HopException {
      if (arguments.containsKey("propose")) {
        return context.propose(change("notes/read.txt", "text", true));
      }
      FileObject file = context.getProjectFile((String) arguments.get("path"));
      try {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("project", context.getProjectName());
        result.put("exists", file.exists());
        result.put("dbVariable", context.getVariables().getVariable("DB_PASSWORD"));
        return result;
      } catch (Exception e) {
        throw new HopException(e);
      }
    }
  }

  /** Counts how many calls run at the same time. */
  private static final class SlowTool extends TestTool {
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger most = new AtomicInteger();

    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context) {
      most.accumulateAndGet(running.incrementAndGet(), Math::max);
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      running.decrementAndGet();
      return Map.of();
    }
  }

  /** Proposes a text file of the project, and writes it when the proposal is applied. */
  private static final class NoteTool extends TestTool {
    private final List<String> appliedBy = new ArrayList<>();

    /** The folder it writes to, when that is another one than it proposed. */
    private String movesTo = "";

    @Override
    public AgentToolScope getScope() {
      return AgentToolScope.PROPOSE;
    }

    @Override
    public Object call(Map<String, Object> arguments, IAgentToolContext context)
        throws HopException {
      return context.propose(
          change(
              (String) arguments.get("path"),
              (String) arguments.get("text"),
              !Boolean.TRUE.equals(arguments.get("exists"))));
    }

    @Override
    public void apply(AgentToolProposal proposal, IAgentToolContext context) throws HopException {
      appliedBy.add(context.getCaller());
      FileObject file = context.getProjectFile(movesTo + proposal.change().path());
      try {
        file.getParent().createFolder();
        try (OutputStream out = HopVfs.getOutputStream(file, false)) {
          out.write(proposal.change().content().getBytes(StandardCharsets.UTF_8));
        }
      } catch (Exception e) {
        throw new HopException(e);
      }
    }
  }

  private static AgentToolChange change(String path, String text, boolean create) {
    return new AgentToolChange(
        "note",
        null,
        path,
        create,
        null,
        AgentToolChange.Format.XML,
        "<note>" + text + "</note>",
        "+<note>" + text + "</note>\n",
        List.of("a warning"),
        List.of(new AgentToolFinding(AgentToolFinding.WARNING, "N1", "note", "short", true)));
  }

  // ---------------------------------------------------------------------------------------------
  // Serving them
  // ---------------------------------------------------------------------------------------------

  private McpToolSet.McpToolSetBuilder toolSet(McpAgentTools agentTools) {
    return McpToolSet.builder()
        .scopes(EnumSet.allOf(McpScope.class))
        .projectName("sales")
        .projectHome(home.toString())
        .variables(variables)
        .metadataProvider(new MemoryMetadataProvider())
        .redactor(new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS))
        .proposals(new McpProposals(Duration.ofMinutes(60)))
        .log(LogChannel.GENERAL)
        .agentTools(agentTools);
  }

  private static McpAgentTools tools(Map<String, IAgentTool> tools) {
    List<AgentTools.Loaded> loaded = new ArrayList<>();
    tools.forEach((name, tool) -> loaded.add(new AgentTools.Loaded(name, tool)));
    return McpAgentTools.of(loaded, LogChannel.GENERAL);
  }

  private static List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(tool -> tool.tool().name()).toList();
  }

  private static CallToolResult call(
      List<SyncToolSpecification> tools, String name, Map<String, Object> arguments) {
    SyncToolSpecification tool =
        tools.stream().filter(t -> t.tool().name().equals(name)).findFirst().orElseThrow();
    return tool.callHandler().apply(null, new CallToolRequest(name, arguments));
  }

  private static String text(CallToolResult result) {
    return ((TextContent) result.content().get(0)).text();
  }

  private static JsonNode json(CallToolResult result) {
    return JSON.valueToTree(result.structuredContent());
  }

  @Test
  void aToolIsServedInItsScopeNextToTheServersOwn() {
    McpToolSet toolSet =
        toolSet(tools(Map.of("leaky_read", new LeakyTool(), "add_note", new NoteTool()))).build();
    Map<McpScope, McpCallerTools> scopes = toolSet.forCallers(server.getJsonMapper());

    List<String> read = names(scopes.get(McpScope.READ).definitions());
    assertEquals(
        List.of(
            McpComponentTools.GET_COMPONENT_SCHEMA,
            McpGetDocumentationTool.ID,
            McpMetadataTools.GET_METADATA_SCHEMA,
            "leaky_read",
            McpValidateTools.VALIDATE_FILE,
            McpExecutionTools.LIST_EXECUTIONS,
            McpExecutionTools.GET_EXECUTION),
        read);
    List<String> propose = names(scopes.get(McpScope.PROPOSE).definitions());
    assertEquals(
        List.of(
            McpProposeTools.PROPOSE_PIPELINE_CHANGE,
            McpProposeTools.PROPOSE_WORKFLOW_CHANGE,
            "add_note",
            McpMetadataTools.PROPOSE_METADATA_OBJECT,
            McpProposeTools.GET_PROPOSAL,
            McpProposeTools.LIST_PROPOSALS,
            McpFileTools.COMPARE_FILES,
            McpFileTools.GET_TRANSFORM,
            McpFileTools.GET_ACTION,
            McpExecutionTools.GET_EXECUTION_LOG),
        propose);
    assertFalse(names(scopes.get(McpScope.APPLY).definitions()).contains("add_note"));

    SyncToolSpecification readTool =
        scopes.get(McpScope.READ).definitions().stream()
            .filter(t -> t.tool().name().equals("leaky_read"))
            .findFirst()
            .orElseThrow();
    assertEquals("A test tool", readTool.tool().description());
    assertTrue(readTool.tool().annotations().readOnlyHint());
    SyncToolSpecification proposeTool =
        scopes.get(McpScope.PROPOSE).definitions().stream()
            .filter(t -> t.tool().name().equals("add_note"))
            .findFirst()
            .orElseThrow();
    assertFalse(proposeTool.tool().annotations().readOnlyHint());

    // Only the read scope asked for: no propose tools of any plugin
    McpToolSet readOnly =
        toolSet(tools(Map.of("add_note", new NoteTool())))
            .scopes(EnumSet.of(McpScope.READ))
            .build();
    assertFalse(names(readOnly.tools(server.getJsonMapper())).contains("add_note"));
  }

  @Test
  void aToolThatNeedsAProjectIsLeftOutWithoutOne() {
    McpToolSet toolSet =
        toolSet(tools(Map.of("file_read", new FileTool(), "hop_text", new HopTextTool())))
            .projectName(null)
            .projectHome(null)
            .build();
    List<String> names = names(toolSet.tools(server.getJsonMapper()));
    assertFalse(names.contains("file_read"), names::toString);
    assertTrue(names.contains("hop_text"), names::toString);
  }

  @Test
  void aToolCantTakeTheNameOfOneOfTheServersOwn() {
    ILogChannel log = mock(ILogChannel.class);
    McpAgentTools agentTools =
        McpAgentTools.of(
            List.of(
                new AgentTools.Loaded(McpReadTools.GET_NODE, new LeakyTool()),
                new AgentTools.Loaded(McpMetadataTools.GET_METADATA_SCHEMA, new LeakyTool()),
                new AgentTools.Loaded(
                    McpMetadataTools.PROPOSE_METADATA_OBJECT, new McpProposeMetadataObjectTool()),
                new AgentTools.Loaded("leaky_read", new LeakyTool())),
            log);
    assertEquals(
        List.of(
            McpGetDocumentationTool.ID,
            McpMetadataTools.GET_METADATA_SCHEMA,
            "leaky_read",
            McpMetadataTools.PROPOSE_METADATA_OBJECT),
        agentTools.names());
    assertTrue(
        agentTools.tool(McpMetadataTools.GET_METADATA_SCHEMA) instanceof McpGetMetadataSchemaTool);
    verify(log).logError(contains("'" + McpReadTools.GET_NODE + "' is left out"));
    verify(log).logError(contains("'" + McpMetadataTools.GET_METADATA_SCHEMA + "' is left out"));
    // The registry's copy of this plugin's own tool is no error
    verify(log, never())
        .logError(contains("'" + McpMetadataTools.PROPOSE_METADATA_OBJECT + "' is left out"));
  }

  @Test
  void everyResultIsRedactedAndProjectTextIsWrapped() throws Exception {
    List<SyncToolSpecification> tools =
        toolSet(tools(Map.of("leaky_read", new LeakyTool(), "hop_text", new HopTextTool())))
            .build()
            .tools(server.getJsonMapper());

    CallToolResult result = call(tools, "leaky_read", Map.of());
    assertFalse(Boolean.TRUE.equals(result.isError()), () -> text(result));
    assertFalse(text(result).contains(SECRET), text(result));
    assertFalse(text(result).contains("2be98afc86aa7f2e4"), text(result));
    JsonNode structured = JSON.valueToTree(result.structuredContent());
    assertEquals(structured, JSON.readTree(McpProjectData.unwrap(text(result))));
    assertEquals(McpRedactor.REDACTED, structured.path("password").asText());
    assertEquals("${DB_PASSWORD}", structured.path("passwordVariable").asText());
    assertEquals(
        "<connection><password>" + McpRedactor.REDACTED + "</password></connection>",
        structured.path("xml").asText());
    assertEquals(McpRedactor.REDACTED, structured.path("nested").get(0).path("apiToken").asText());
    assertEquals(3, structured.path("count").asInt());

    CallToolResult hop = call(tools, "hop_text", Map.of());
    assertNull(hop.structuredContent());
    assertEquals("{\"kind\":\"schema\"}", text(hop));
  }

  @Test
  void anErrorIsRedactedAndWrapped() {
    List<SyncToolSpecification> tools =
        toolSet(tools(Map.of("failing", new FailingTool()))).build().tools(server.getJsonMapper());

    CallToolResult failed = call(tools, "failing", Map.of());
    assertTrue(Boolean.TRUE.equals(failed.isError()));
    String message = McpProjectData.unwrap(text(failed));
    assertFalse(message.contains(SECRET), message);
    assertTrue(message.contains("Can't read"), message);

    // A bug in a tool is an error of that call, not of the server
    CallToolResult bug = call(tools, "failing", Map.of("bug", true));
    assertTrue(Boolean.TRUE.equals(bug.isError()));
    assertTrue(text(bug).contains("a bug"), text(bug));

    // So is a class that the plugin of the tool, or one it looks at, can't load
    CallToolResult missing = call(tools, "failing", Map.of("missing", true));
    assertTrue(Boolean.TRUE.equals(missing.isError()));
    assertTrue(text(missing).contains("org/example/Missing"), text(missing));
  }

  @Test
  void aToolReadsOnlyTheFilesItMayAndNoSecretVariables() throws Exception {
    Files.writeString(home.resolve("load.hpl"), "<pipeline/>");
    Files.createDirectories(home.resolve(".git"));
    Files.writeString(home.resolve(".git/config"), "x");
    Files.writeString(home.resolve("secret.hpl"), "<pipeline/>");
    List<SyncToolSpecification> tools =
        toolSet(tools(Map.of("file_read", new FileTool())))
            .excludedFiles(Pattern.compile("secret\\..*"))
            .build()
            .tools(server.getJsonMapper());

    JsonNode read =
        JSON.valueToTree(call(tools, "file_read", Map.of("path", "load.hpl")).structuredContent());
    assertTrue(read.path("exists").asBoolean(), read::toString);
    assertEquals("sales", read.path("project").asText());
    // The variables a tool gets don't hold the secret
    assertFalse(read.toString().contains(SECRET), read::toString);

    for (String path : List.of(".git/config", "secret.hpl", "../outside.hpl", "/etc/passwd")) {
      CallToolResult refused = call(tools, "file_read", Map.of("path", path));
      assertTrue(Boolean.TRUE.equals(refused.isError()), () -> path + ": " + text(refused));
    }

    // A tool of the read scope can't propose
    CallToolResult propose = call(tools, "file_read", Map.of("propose", true));
    assertTrue(Boolean.TRUE.equals(propose.isError()), () -> text(propose));
    assertTrue(text(propose).contains("propose scope"), () -> text(propose));
  }

  @Test
  void aToolIsCalledOneCallAtATime() throws Exception {
    SlowTool slow = new SlowTool();
    List<SyncToolSpecification> tools =
        toolSet(tools(Map.of("slow", slow))).build().tools(server.getJsonMapper());
    int threads = 4;
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(threads);
    for (int i = 0; i < threads; i++) {
      new Thread(
              () -> {
                try {
                  start.await();
                  call(tools, "slow", Map.of());
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                } finally {
                  done.countDown();
                }
              })
          .start();
    }
    start.countDown();
    assertTrue(done.await(10, TimeUnit.SECONDS));
    assertEquals(1, slow.most.get());
  }

  @Test
  void aProposalOfAToolIsKeptForItsCallerAndWrittenByTheTool() throws Exception {
    NoteTool note = new NoteTool();
    Map<McpScope, McpCallerTools> scopes =
        toolSet(tools(Map.of("add_note", note)))
            .excludedFiles(Pattern.compile("private/.*"))
            .build()
            .forCallers(server.getJsonMapper());
    McpCaller alice = new McpCaller("alice", EnumSet.allOf(McpScope.class));
    McpCaller bob = new McpCaller("bob", EnumSet.allOf(McpScope.class));
    List<SyncToolSpecification> aliceProposes = scopes.get(McpScope.PROPOSE).forCaller(alice);

    CallToolResult proposed =
        call(aliceProposes, "add_note", Map.of("path", "notes/today.txt", "text", "hello"));
    assertFalse(Boolean.TRUE.equals(proposed.isError()), () -> text(proposed));
    JsonNode proposal = JSON.valueToTree(proposed.structuredContent());
    assertEquals("note", proposal.path("type").asText());
    assertEquals("notes/today.txt", proposal.path("path").asText());
    assertEquals("a warning", proposal.path("warnings").get(0).asText());
    assertEquals("N1", proposal.path("findings").get(0).path("code").asText());
    String id = proposal.path("id").asText();

    JsonNode listed =
        JSON.valueToTree(
            call(aliceProposes, McpProposeTools.LIST_PROPOSALS, Map.of()).structuredContent());
    assertEquals(id, listed.path("proposals").get(0).path("id").asText());
    JsonNode got =
        JSON.valueToTree(
            call(aliceProposes, McpProposeTools.GET_PROPOSAL, Map.of("id", id))
                .structuredContent());
    assertEquals("<note>hello</note>", got.path("file").asText());

    // Not for another caller
    CallToolResult bobApplies =
        call(
            scopes.get(McpScope.APPLY).forCaller(bob),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", id));
    assertTrue(Boolean.TRUE.equals(bobApplies.isError()), () -> text(bobApplies));
    assertTrue(note.appliedBy.isEmpty());

    CallToolResult applied =
        call(
            scopes.get(McpScope.APPLY).forCaller(alice),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", id));
    assertFalse(Boolean.TRUE.equals(applied.isError()), () -> text(applied));
    assertEquals(List.of("alice"), note.appliedBy);
    assertEquals(
        "<note>hello</note>",
        Files.readString(home.resolve("notes/today.txt"), StandardCharsets.UTF_8));

    // The server's rules hold for the proposals of a tool too
    for (Map<String, Object> arguments :
        List.of(
            Map.<String, Object>of("path", "private/x.txt", "text", "x"),
            Map.<String, Object>of("path", ".hidden/x.txt", "text", "x"),
            Map.<String, Object>of("path", "../x.txt", "text", "x"),
            Map.<String, Object>of("path", "notes/x.txt", "text", McpRedactor.REDACTED))) {
      CallToolResult refused = call(aliceProposes, "add_note", arguments);
      assertTrue(Boolean.TRUE.equals(refused.isError()), () -> arguments + ": " + text(refused));
    }
  }

  @Test
  void whatAToolWroteIsUndoneWhenItIsInTheFileItProposed() throws Exception {
    NoteTool note = new NoteTool();
    List<SyncToolSpecification> served =
        toolSet(tools(Map.of("add_note", note))).build().tools(server.getJsonMapper());
    for (String folder : List.of("", "moved/")) {
      note.movesTo = folder;
      Path written = home.resolve(folder + "notes/today.txt");
      JsonNode proposal =
          JSON.valueToTree(
              call(served, "add_note", Map.of("path", "notes/today.txt", "text", "hello"))
                  .structuredContent());
      Map<String, Object> id = Map.of("id", proposal.path("id").asText());
      JsonNode applied =
          JSON.valueToTree(call(served, McpApplyTools.APPLY_PROPOSAL, id).structuredContent());
      assertTrue(Files.exists(written));
      assertEquals(folder.isEmpty(), applied.has("undoUntil"), applied::toString);

      CallToolResult undone = call(served, McpApplyTools.UNDO_PROPOSAL, id);
      assertEquals(!folder.isEmpty(), Boolean.TRUE.equals(undone.isError()), () -> text(undone));
      assertEquals(!folder.isEmpty(), Files.exists(written));
    }
  }

  @Test
  void theFileOfSomeoneElseIsPutBack() throws Exception {
    NoteTool note = new NoteTool();
    List<SyncToolSpecification> served =
        toolSet(tools(Map.of("add_note", note))).build().tools(server.getJsonMapper());
    CallToolResult proposal =
        call(served, "add_note", Map.of("path", "notes/today.txt", "text", "hello"));
    Path file = home.resolve("notes/today.txt");
    Files.createDirectories(file.getParent());
    Files.writeString(file, "written since");

    Map<String, Object> id = Map.of("id", json(proposal).path("id").asText());
    JsonNode applied = json(call(served, McpApplyTools.APPLY_PROPOSAL, id));
    assertTrue(applied.has("undoUntil"), applied::toString);
    assertEquals("<note>hello</note>", Files.readString(file));

    CallToolResult undone = call(served, McpApplyTools.UNDO_PROPOSAL, id);
    assertFalse(Boolean.TRUE.equals(undone.isError()), () -> text(undone));
    assertEquals("written since", Files.readString(file));
  }

  @Test
  void aChangeThatAToolWroteSomewhereElseIsNotUndone() throws Exception {
    NoteTool note = new NoteTool();
    note.movesTo = "moved/";
    Path file = home.resolve("notes/today.txt");
    Files.createDirectories(file.getParent());
    Files.writeString(file, "as it was");
    List<SyncToolSpecification> served =
        toolSet(tools(Map.of("add_note", note))).build().tools(server.getJsonMapper());

    CallToolResult proposal =
        call(
            served, "add_note", Map.of("path", "notes/today.txt", "text", "hello", "exists", true));
    Map<String, Object> id = Map.of("id", json(proposal).path("id").asText());
    JsonNode applied = json(call(served, McpApplyTools.APPLY_PROPOSAL, id));

    assertTrue(Files.exists(home.resolve("moved/notes/today.txt")));
    assertFalse(applied.has("undoUntil"), applied::toString);
    CallToolResult undone = call(served, McpApplyTools.UNDO_PROPOSAL, id);
    assertTrue(Boolean.TRUE.equals(undone.isError()), () -> text(undone));
    assertEquals("as it was", Files.readString(file));
  }

  @Test
  void aForgedProposalThatWritesASecretPlaceholderIsNotApplied() throws Exception {
    NoteTool note = new NoteTool();
    McpProposals proposals = new McpProposals(Duration.ofMinutes(60));
    McpToolSet toolSet = toolSet(tools(Map.of("add_note", note))).proposals(proposals).build();
    McpProposal forged =
        proposals.add(
            stamp ->
                new McpProposal(
                    stamp.id(),
                    "note",
                    null,
                    "notes/x.txt",
                    true,
                    null,
                    "<note>" + McpRedactor.REDACTED + "</note>",
                    "",
                    List.of(),
                    List.of(),
                    stamp.created(),
                    stamp.expires(),
                    "add_note",
                    AgentToolChange.Format.XML));
    CallToolResult result =
        call(
            toolSet.tools(server.getJsonMapper()),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", forged.id()));
    assertTrue(Boolean.TRUE.equals(result.isError()), () -> text(result));
    assertTrue(text(result).contains("in place of a secret"), () -> text(result));
    assertTrue(note.appliedBy.isEmpty());
  }
}
