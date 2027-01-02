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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataSchema;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpMetadataToolsTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private JsonMetadataProvider parentProvider;
  private JsonMetadataProvider projectProvider;
  private IHopMetadataProvider metadataProvider;
  private McpProposals proposals;
  private McpProposeTools proposeTools;
  private McpApplyTools applyTools;

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    home = tempDir.resolve("project");
    Files.createDirectories(home);
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    // A parent project's metadata first, the project's own folder last: new objects go there
    parentProvider =
        new JsonMetadataProvider(
            Encr.getEncoder(), tempDir.resolve("parent/metadata").toString(), variables);
    projectProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
    metadataProvider = new MultiMetadataProvider(variables, parentProvider, projectProvider);
    proposals = new McpProposals(Duration.ofMinutes(60));
    proposeTools = proposeTools(null);
    applyTools = new McpApplyTools(proposeTools, mock(ILogChannel.class));
  }

  private McpProposeTools proposeTools(Pattern excludedFiles) {
    return new McpProposeTools(
        home.toString(),
        excludedFiles,
        variables,
        metadataProvider,
        new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
        proposals);
  }

  /** A SQLite connection as the JSON schema of rdbms describes it, with these settings added. */
  private static Map<String, Object> connection(String name, Map<String, Object> settings) {
    Map<String, Object> sqlite = new LinkedHashMap<>();
    sqlite.put("databaseName", "/data/" + name + ".db");
    sqlite.putAll(settings);
    Map<String, Object> object = new LinkedHashMap<>();
    object.put("name", name);
    object.put("rdbms", Map.of("SQLITE", sqlite));
    return object;
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> propose(String type, Object object) throws HopException {
    Map<String, Object> arguments = new LinkedHashMap<>();
    arguments.put("type", type);
    arguments.put("object", object);
    return (Map<String, Object>)
        new McpProposeMetadataObjectTool()
            .call(arguments, proposeTools.agentContext(McpMetadataTools.PROPOSE_METADATA_OBJECT));
  }

  private IllegalArgumentException refused(String type, Object object) {
    return assertThrows(IllegalArgumentException.class, () -> propose(type, object));
  }

  private void saveConnection(JsonMetadataProvider provider, String name) throws HopException {
    DatabaseMeta databaseMeta =
        new DatabaseMeta(name, "SQLITE", "JDBC", null, "/x.db", null, null, null);
    provider.getSerializer(DatabaseMeta.class).save(databaseMeta);
  }

  @Test
  void theSchemaToolListsTheTypesAndGivesTheSchemaOfOne() throws Exception {
    JsonNode list =
        JSON.valueToTree(McpMetadataTools.getMetadataSchema(Map.of(), metadataProvider));
    List<String> keys = list.path("types").findValuesAsText("key");
    assertTrue(keys.contains("rdbms"), keys.toString());
    assertTrue(keys.contains("mcp-test-metadata"), keys.toString());
    assertEquals(keys.stream().sorted().toList(), keys);

    JsonNode schema =
        JSON.valueToTree(
            McpMetadataTools.getMetadataSchema(Map.of("type", "rdbms"), metadataProvider));
    assertEquals("rdbms", schema.path("x-hop-metadata").path("key").asText());
    assertTrue(schema.path("properties").has("rdbms"));

    // A legacy key finds the type too
    JsonNode legacy =
        JSON.valueToTree(
            McpMetadataTools.getMetadataSchema(
                Map.of("type", "McpTestMetadata"), metadataProvider));
    assertEquals("mcp-test-metadata", legacy.path("x-hop-metadata").path("key").asText());

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> McpMetadataTools.getMetadataSchema(Map.of("type", "nope"), metadataProvider));
    assertTrue(e.getMessage().contains("There is no metadata type 'nope'"), e.getMessage());
  }

  @Test
  void aNewConnectionIsProposedWithoutWritingAndAppliedAsHopSavesIt() throws Exception {
    Map<String, Object> result =
        propose("rdbms", connection("warehouse", Map.of("password", "${DB_PASSWORD}")));

    assertEquals("metadata", result.get("type"));
    assertEquals("rdbms", result.get("metadataType"));
    assertEquals("metadata/rdbms/warehouse.json", result.get("path"));
    assertEquals(true, result.get("create"));
    String diff = (String) result.get("diff");
    assertTrue(diff.startsWith("--- /dev/null\n+++ b/metadata/rdbms/warehouse.json"), diff);
    // A variable name is no secret: the person who reviews it sees which one
    assertTrue(diff.contains("\"password\": \"${DB_PASSWORD}\""), diff);
    Path file = home.resolve("metadata/rdbms/warehouse.json");
    assertFalse(Files.exists(file));

    McpProposal proposal = proposals.get((String) result.get("id"));
    Map<String, Object> applied = applyTools.applyProposal(Map.of("id", proposal.id()));
    assertEquals(true, applied.get("applied"));
    assertEquals("rdbms", applied.get("metadataType"));
    // The file is what the proposal showed, and what Hop GUI writes for the same object
    String written = Files.readString(file, StandardCharsets.UTF_8);
    assertEquals(proposal.content(), written);
    DatabaseMeta loaded = projectProvider.getSerializer(DatabaseMeta.class).load("warehouse");
    assertEquals("/data/warehouse.db", loaded.getDatabaseName());
    assertEquals("${DB_PASSWORD}", loaded.getPassword());
    assertEquals(
        written,
        ((org.apache.hop.metadata.serializer.json.JsonMetadataSerializer<DatabaseMeta>)
                projectProvider.getSerializer(DatabaseMeta.class))
            .toJson(loaded));
    assertNull(proposals.get(proposal.id()));
  }

  @Test
  void theObjectMayComeAsJsonText() throws Exception {
    String text = JSON.writeValueAsString(connection("text", Map.of()));
    Map<String, Object> result = propose("rdbms", text);
    assertEquals("metadata/rdbms/text.json", result.get("path"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3cr3t-value",
        "Encrypted 2be98afc86aa7f2e4cb79ce10df90acde",
        "${DB_USER}:s3cr3t-value",
        "pre${DB_PASSWORD}"
      })
  void aPasswordThatIsNotAVariableExpressionIsRefused(String password) {
    IllegalArgumentException e =
        refused("rdbms", connection("warehouse", Map.of("password", password)));
    assertTrue(e.getMessage().contains("/rdbms/SQLITE/password"), e.getMessage());
    assertTrue(e.getMessage().contains("only takes a variable expression"), e.getMessage());
    assertFalse(e.getMessage().contains(password), e.getMessage());
    assertTrue(proposals.list().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(strings = {"${DB_PASSWORD}", "%%DB_PASSWORD%%", "#{vault:db/${ENV}:password}", ""})
  void aPasswordThatOnlyRefersToVariablesIsProposed(String password) throws Exception {
    Map<String, Object> result =
        propose("rdbms", connection("warehouse", Map.of("password", password)));
    assertNotNull(proposals.get((String) result.get("id")));
  }

  @Test
  void aPasswordInAListStoredAsJsonTextIsChecked() throws Exception {
    // Jump hosts are stored as JSON text; given as text, what it holds is checked all the same
    String literal =
        JSON.writeValueAsString(List.of(Map.of("host", "jump", "password", "jump-secret")));
    IllegalArgumentException e =
        refused("rdbms", connection("viaText", Map.of("sshTunnelJumpHosts", literal)));
    assertTrue(
        e.getMessage().contains("/rdbms/SQLITE/sshTunnelJumpHosts/0/password"), e.getMessage());

    e =
        refused(
            "rdbms",
            connection(
                "viaList",
                Map.of(
                    "sshTunnelJumpHosts",
                    List.of(Map.of("host", "jump", "passphrase", "jump-secret")))));
    assertTrue(
        e.getMessage().contains("/rdbms/SQLITE/sshTunnelJumpHosts/0/passphrase"), e.getMessage());

    String variable =
        JSON.writeValueAsString(List.of(Map.of("host", "jump", "password", "${JUMP_PASSWORD}")));
    Map<String, Object> result =
        propose("rdbms", connection("viaVariable", Map.of("sshTunnelJumpHosts", variable)));
    assertTrue(proposals.get((String) result.get("id")).content().contains("${JUMP_PASSWORD}"));
  }

  @Test
  void aPropertyTheTypeDoesntHaveIsRefused() {
    IllegalArgumentException e =
        refused("rdbms", connection("warehouse", Map.of("hostnme", "db.example.com")));
    assertTrue(
        e.getMessage().contains("/rdbms/SQLITE: there is no property 'hostnme'"), e.getMessage());

    e = refused("rdbms", Map.of("name", "warehouse", "colour", "blue"));
    assertTrue(e.getMessage().contains("/: there is no property 'colour'"), e.getMessage());
  }

  @Test
  void anObjectThatDoesntMatchTheSchemaIsRefused() {
    IllegalArgumentException e =
        refused("rdbms", connection("warehouse", Map.of("sshTunnelEnabled", "maybe")));
    assertTrue(e.getMessage().contains("doesn't fit metadata type 'rdbms'"), e.getMessage());

    e =
        refused(
            "rdbms", Map.of("name", "warehouse", "rdbms", Map.of("NO_SUCH_DATABASE", Map.of())));
    assertTrue(e.getMessage().contains("doesn't fit metadata type 'rdbms'"), e.getMessage());
  }

  @Test
  void aConnectionStoredByNameMustExist() throws Exception {
    // Hop would load it by name on reading, and drop the property when there is none
    IllegalArgumentException e =
        refused("mcp-test-metadata", Map.of("name", "test", "database", "missing"));
    assertTrue(
        e.getMessage().contains("/database: there is no rdbms object named 'missing'"),
        e.getMessage());

    saveConnection(parentProvider, "inherited");
    Map<String, Object> result =
        propose("mcp-test-metadata", Map.of("name", "test", "database", "inherited"));
    assertTrue(
        proposals.get((String) result.get("id")).content().contains("\"database\": \"inherited\""));
  }

  @Test
  void aConnectionNamedThatDoesntExistIsAFinding() throws Exception {
    saveConnection(projectProvider, "warehouse");

    Map<String, Object> missing =
        propose("mcp-test-metadata", Map.of("name", "a", "connectionName", "missing"));
    List<?> findings = (List<?>) missing.get("findings");
    assertEquals(1, findings.size(), findings.toString());
    Map<?, ?> finding = (Map<?, ?>) findings.get(0);
    assertEquals("warning", finding.get("severity"));
    assertEquals("METADATA_DOES_NOT_EXIST", finding.get("code"));
    assertTrue(finding.get("message").toString().contains("'missing'"), finding.toString());
    assertEquals(true, finding.get("isNew"));

    for (String name : List.of("warehouse", "${CONNECTION}")) {
      Map<String, Object> result =
          propose("mcp-test-metadata", Map.of("name", "b" + name.length(), "connectionName", name));
      assertTrue(((List<?>) result.get("findings")).isEmpty(), result.toString());
    }
  }

  @Test
  void aConnectionNameThatUsesASecretVariableIsNotResolvedInFindings() throws Exception {
    variables.setVariable("WAREHOUSE_PASSWORD", "ItSup3rS3cretPassword");
    proposeTools = proposeTools(null);

    Map<String, Object> result =
        propose(
            "mcp-test-metadata",
            Map.of("name", "secret", "connectionName", "${WAREHOUSE_PASSWORD}"));
    assertFalse(result.toString().contains("ItSup3rS3cretPassword"), result.toString());
    assertTrue(((List<?>) result.get("findings")).isEmpty(), result.toString());
  }

  @Test
  void anObjectTheProjectHasIsRefusedUnderItsKeyAndALegacyKey() throws Exception {
    saveConnection(projectProvider, "warehouse");
    IllegalArgumentException e = refused("rdbms", connection("warehouse", Map.of()));
    assertTrue(
        e.getMessage().contains("the project already has a rdbms object named 'warehouse'"),
        e.getMessage());

    Path legacy = home.resolve("metadata/McpTestMetadata/old.json");
    Files.createDirectories(legacy.getParent());
    Files.writeString(legacy, "{\"name\": \"old\"}");
    e = refused("mcp-test-metadata", Map.of("name", "old"));
    assertTrue(
        e.getMessage().contains("already has a mcp-test-metadata object named 'old'"),
        e.getMessage());
  }

  @Test
  void anObjectOnlyAParentProjectHasIsProposedWithAWarning() throws Exception {
    saveConnection(parentProvider, "shared");
    Map<String, Object> result = propose("rdbms", connection("shared", Map.of()));
    assertEquals("metadata/rdbms/shared.json", result.get("path"));
    assertTrue(
        result.get("warnings").toString().contains("takes its place in this project"),
        result.toString());

    applyTools.applyProposal(Map.of("id", result.get("id")));
    assertTrue(Files.exists(home.resolve("metadata/rdbms/shared.json")));
    assertTrue(Files.exists(tempDir.resolve("parent/metadata/rdbms/shared.json")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../escape", "sub/name", "back\\slash", ".hidden", " padded", "${NAME}"})
  void aNameThatIsNoPlainFileNameIsRefused(String name) {
    IllegalArgumentException e = refused("rdbms", connection(name, Map.of()));
    assertTrue(e.getMessage().contains("can't be the name of a metadata object"), e.getMessage());
    assertTrue(proposals.list().isEmpty());
  }

  @Test
  void anObjectWithoutANameIsRefused() {
    IllegalArgumentException e = refused("rdbms", Map.of("rdbms", Map.of("SQLITE", Map.of())));
    assertTrue(e.getMessage().contains("needs a 'name'"), e.getMessage());
  }

  @Test
  void whatTheServerShowsForASecretIsRefused() {
    IllegalArgumentException e =
        refused("rdbms", connection("warehouse", Map.of("username", "[Redacted]")));
    assertTrue(e.getMessage().contains("holds [redacted]"), e.getMessage());
  }

  @Test
  void aDeprecatedTypeOrAnUnknownOneIsRefused() {
    IllegalArgumentException e = refused("mcp-test-deprecated", Map.of("name", "x"));
    assertTrue(e.getMessage().contains("is deprecated"), e.getMessage());
    e = refused("nope", Map.of("name", "x"));
    assertTrue(e.getMessage().contains("There is no metadata type 'nope'"), e.getMessage());
  }

  @Test
  void anExcludedFileIsRefused() {
    proposeTools = proposeTools(Pattern.compile("metadata/rdbms/.*"));
    IllegalArgumentException e = refused("rdbms", connection("warehouse", Map.of()));
    assertTrue(e.getMessage().contains("is excluded"), e.getMessage());
  }

  @Test
  void anExcludedFileIsRefusedWhateverTheCaseOfThePattern() {
    proposeTools = proposeTools(Pattern.compile("METADATA/RDBMS/.*"));
    IllegalArgumentException e = refused("rdbms", connection("warehouse", Map.of()));
    assertTrue(e.getMessage().contains("is excluded"), e.getMessage());
  }

  @Test
  void aMetadataFolderOutsideTheProjectHomeIsRefused() {
    metadataProvider =
        new MultiMetadataProvider(
            variables,
            new JsonMetadataProvider(
                Encr.getEncoder(), tempDir.resolve("elsewhere").toString(), variables));
    proposeTools = proposeTools(null);
    IllegalArgumentException e = refused("rdbms", connection("warehouse", Map.of()));
    assertTrue(e.getMessage().contains("outside the project home"), e.getMessage());
  }

  @Test
  void applyingIsRefusedWhenTheObjectWasCreatedSince() throws Exception {
    Map<String, Object> result = propose("rdbms", connection("warehouse", Map.of()));
    String id = (String) result.get("id");
    saveConnection(projectProvider, "warehouse");
    String before = Files.readString(home.resolve("metadata/rdbms/warehouse.json"));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> applyTools.applyProposal(Map.of("id", id)));
    assertTrue(e.getMessage().contains("was not applied"), e.getMessage());
    assertTrue(e.getMessage().contains("by now"), e.getMessage());
    assertEquals(before, Files.readString(home.resolve("metadata/rdbms/warehouse.json")));
    assertNotNull(proposals.get(id));
  }

  @Test
  void aServedProposalRedactsSecretsButNotVariableNames() throws Exception {
    Map<String, Object> result =
        propose(
            "rdbms",
            connection(
                "warehouse",
                Map.of(
                    "password",
                    "${DB_PASSWORD}",
                    "username",
                    "Encrypted 2be98afc86aa7f2e4cb79ce10df90acde",
                    "attributes",
                    Map.of("API_TOKEN", "t0ken-value"))));
    Map<String, Object> served = proposeTools.getProposal(Map.of("id", (String) result.get("id")));
    String file = (String) served.get("file");
    String diff = (String) served.get("diff");
    assertTrue(file.contains("\"password\": \"${DB_PASSWORD}\""), file);
    for (String shown : List.of(file, diff)) {
      assertFalse(shown.contains("2be98afc86aa7f2e4cb79ce10df90acde"), shown);
      // A key that matches a redact pattern
      assertTrue(shown.contains("\"API_TOKEN\": \"[redacted]\""), shown);
      assertFalse(shown.contains("t0ken-value"), shown);
    }

    Map<String, Object> listed = proposeTools.listProposals();
    assertTrue(listed.toString().contains("metadataType=rdbms"), listed.toString());
  }

  @Test
  void aProposalThatWritesWhatTheServerShowsForASecretIsNotApplied() throws Exception {
    Map<String, Object> result = propose("rdbms", connection("warehouse", Map.of()));
    McpProposal proposed = proposals.get((String) result.get("id"));
    McpProposal forged =
        proposals.add(
            stamp ->
                new McpProposal(
                    stamp.id(),
                    proposed.type(),
                    proposed.metadataType(),
                    proposed.path(),
                    true,
                    null,
                    proposed.content().replace("/data/warehouse.db", McpRedactor.REDACTED),
                    proposed.diff(),
                    List.of(),
                    List.of(),
                    stamp.created(),
                    stamp.expires()));

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> applyTools.applyProposal(Map.of("id", forged.id())));
    assertTrue(e.getMessage().contains("in place of a secret"), e.getMessage());
    assertFalse(Files.exists(home.resolve("metadata/rdbms/warehouse.json")));
  }

  /** A proposal like a real one, with another path or another file. */
  private McpProposal forge(McpProposal proposed, String path, String content) {
    return proposals.add(
        stamp ->
            new McpProposal(
                stamp.id(),
                proposed.type(),
                proposed.metadataType(),
                path,
                true,
                null,
                content,
                proposed.diff(),
                List.of(),
                List.of(),
                stamp.created(),
                stamp.expires()));
  }

  @Test
  void applyingWritesOnlyTheFileTheProposalNamed() throws Exception {
    McpProposal proposed =
        proposals.get((String) propose("rdbms", connection("warehouse", Map.of())).get("id"));

    McpProposal otherPath = forge(proposed, "metadata/rdbms/other.json", proposed.content());
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> applyTools.applyProposal(Map.of("id", otherPath.id())));
    assertTrue(e.getMessage().contains("was not applied"), e.getMessage());

    // Applying doesn't check the name again: the file must still be one in the type's folder
    McpProposal escaping =
        forge(
            proposed,
            proposed.path(),
            proposed.content().replace("\"name\": \"warehouse\"", "\"name\": \"../escaped\""));
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> applyTools.applyProposal(Map.of("id", escaping.id())));
    assertTrue(e.getMessage().contains("can't be the name of a metadata object"), e.getMessage());
    assertFalse(Files.exists(home.resolve("metadata/escaped.json")));
    assertFalse(Files.exists(home.resolve("metadata/rdbms/warehouse.json")));
  }

  // ---------------------------------------------------------------------------------------------
  // As hop mcp serve serves them
  // ---------------------------------------------------------------------------------------------

  /** The tools of every scope, as hop mcp serve builds them for this project. */
  private McpToolSet toolSet() {
    return McpToolSet.builder()
        .scopes(EnumSet.allOf(McpScope.class))
        .projectName("sales")
        .projectHome(home.toString())
        .variables(variables)
        .metadataProvider(metadataProvider)
        .redactor(new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS))
        .proposals(proposals)
        .log(LogChannel.GENERAL)
        .build();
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

  @Test
  void theSchemaToolServesHopsOwnSchemasAsPlainJson() throws Exception {
    List<SyncToolSpecification> tools = toolSet().tools(new McpStdioServer().getJsonMapper());

    CallToolResult list = call(tools, McpMetadataTools.GET_METADATA_SCHEMA, Map.of());
    assertFalse(Boolean.TRUE.equals(list.isError()), () -> text(list));
    // Hop's own text: not wrapped as project data
    assertNull(list.structuredContent());
    JsonNode types = JSON.readTree(text(list)).path("types");
    List<String> keys = types.findValuesAsText("key");
    assertTrue(keys.contains("rdbms"), keys.toString());

    for (String key : keys) {
      CallToolResult schema =
          call(tools, McpMetadataTools.GET_METADATA_SCHEMA, Map.of("type", key));
      assertFalse(Boolean.TRUE.equals(schema.isError()), () -> key + ": " + text(schema));
      assertNull(schema.structuredContent(), key);
      assertEquals(
          JSON.valueToTree(
              JsonMetadataSchema.of(McpMetadataTools.metadataClass(metadataProvider, key))),
          JSON.readTree(text(schema)),
          key);
    }

    CallToolResult unknown =
        call(tools, McpMetadataTools.GET_METADATA_SCHEMA, Map.of("type", "nope"));
    assertTrue(Boolean.TRUE.equals(unknown.isError()));
    assertTrue(text(unknown).startsWith("There is no metadata type 'nope'"), text(unknown));
  }

  @Test
  void aMetadataProposalBelongsToTheCallerWhoMadeIt() throws Exception {
    Map<McpScope, McpCallerTools> tools =
        toolSet().forCallers(new McpStdioServer().getJsonMapper());
    McpCaller alice = new McpCaller("alice", EnumSet.allOf(McpScope.class));
    McpCaller bob = new McpCaller("bob", EnumSet.allOf(McpScope.class));

    CallToolResult proposed =
        call(
            tools.get(McpScope.PROPOSE).forCaller(alice),
            McpMetadataTools.PROPOSE_METADATA_OBJECT,
            Map.of("type", "rdbms", "object", connection("warehouse", Map.of())));
    assertFalse(Boolean.TRUE.equals(proposed.isError()), () -> text(proposed));
    // Project text: wrapped for the model, plain for programs
    JsonNode proposal = JSON.valueToTree(proposed.structuredContent());
    assertEquals(proposal, JSON.readTree(McpProjectData.unwrap(text(proposed))));
    assertEquals("metadata", proposal.path("type").asText());
    assertEquals("rdbms", proposal.path("metadataType").asText());
    assertEquals("metadata/rdbms/warehouse.json", proposal.path("path").asText());
    String id = proposal.path("id").asText();

    // Another caller neither sees nor applies it
    CallToolResult listed =
        call(tools.get(McpScope.PROPOSE).forCaller(bob), McpProposeTools.LIST_PROPOSALS, Map.of());
    assertEquals(0, JSON.valueToTree(listed.structuredContent()).path("proposals").size());
    CallToolResult refused =
        call(
            tools.get(McpScope.APPLY).forCaller(bob),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", id));
    assertTrue(Boolean.TRUE.equals(refused.isError()), () -> text(refused));
    assertFalse(Files.exists(home.resolve("metadata/rdbms/warehouse.json")));

    CallToolResult applied =
        call(
            tools.get(McpScope.APPLY).forCaller(alice),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", id));
    assertFalse(Boolean.TRUE.equals(applied.isError()), () -> text(applied));
    JsonNode answer = JSON.valueToTree(applied.structuredContent());
    assertTrue(answer.path("applied").asBoolean(), answer::toString);
    assertEquals("rdbms", answer.path("metadataType").asText());
    assertTrue(
        Files.readString(home.resolve("metadata/rdbms/warehouse.json"), StandardCharsets.UTF_8)
            .contains("/data/warehouse.db"));

    // Undone by the caller who applied it: the connection is gone
    for (McpCaller caller : List.of(bob, alice)) {
      CallToolResult undone =
          call(
              tools.get(McpScope.APPLY).forCaller(caller),
              McpApplyTools.UNDO_PROPOSAL,
              Map.of("id", id));
      assertEquals(caller == bob, Boolean.TRUE.equals(undone.isError()), () -> text(undone));
    }
    assertFalse(Files.exists(home.resolve("metadata/rdbms/warehouse.json")));

    // Applied once: forgotten
    CallToolResult again =
        call(
            tools.get(McpScope.APPLY).forCaller(alice),
            McpApplyTools.APPLY_PROPOSAL,
            Map.of("id", id));
    assertTrue(Boolean.TRUE.equals(again.isError()), () -> text(again));
  }
}
