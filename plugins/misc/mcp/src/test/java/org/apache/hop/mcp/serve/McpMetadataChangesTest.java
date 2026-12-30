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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.hop.agent.IAgentToolContext;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.McpTestHeader;
import org.apache.hop.mcp.McpTestMetadata;
import org.apache.hop.mcp.McpTestSaltedPasswordEncoder;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataSerializer;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class McpMetadataChangesTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SECRET = "correct horse";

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
    open(null);
  }

  /** The project as a server that starts now has it: with the password encoder in use. */
  private void open(Pattern excludedFiles) {
    parentProvider =
        new JsonMetadataProvider(
            Encr.getEncoder(), tempDir.resolve("parent/metadata").toString(), variables);
    projectProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
    metadataProvider = new MultiMetadataProvider(variables, parentProvider, projectProvider);
    proposals = new McpProposals(Duration.ofMinutes(60));
    proposeTools =
        new McpProposeTools(
            home.toString(),
            excludedFiles,
            variables,
            metadataProvider,
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
            proposals);
    applyTools = new McpApplyTools(proposeTools, mock(ILogChannel.class));
  }

  private static DatabaseMeta connection(String name) {
    DatabaseMeta connection =
        new DatabaseMeta(name, "SQLITE", "JDBC", "db1", "/data/sales.db", "5432", "loader", SECRET);
    connection.getAttributes().put("EXTRA_OPTION_SQLITE.cache", "shared");
    return connection;
  }

  private Path save(JsonMetadataProvider provider, DatabaseMeta connection) throws HopException {
    provider.getSerializer(DatabaseMeta.class).save(connection);
    return home.resolve("metadata/rdbms/" + connection.getName() + ".json");
  }

  private DatabaseMeta load(String name) throws HopException {
    return projectProvider.getSerializer(DatabaseMeta.class).load(name);
  }

  private Path write(String path, String content) throws Exception {
    Path file = home.resolve(path);
    Files.createDirectories(file.getParent());
    return Files.writeString(file, content);
  }

  /** What get_metadata_object returns, as a client reads it. */
  private JsonNode get(String type, String name) throws Exception {
    return JSON.valueToTree(
        new McpFileTools(
                home.toString(),
                proposeTools.excludedFiles(),
                variables,
                metadataProvider,
                proposeTools.redactor())
            .getMetadataObject(Map.of("type", type, "name", name)));
  }

  private String notGiven(String type, String name) {
    return assertThrows(IllegalArgumentException.class, () -> get(type, name)).getMessage();
  }

  @SuppressWarnings("unchecked")
  private Map<String, Object> change(String type, String name, Object changes) throws HopException {
    return (Map<String, Object>)
        new McpProposeMetadataChangeTool()
            .call(
                Map.of("type", type, "name", name, "changes", changes),
                proposeTools.agentContext(McpMetadataChanges.PROPOSE_METADATA_CHANGE));
  }

  private String refused(String type, String name, Object changes) throws Exception {
    int kept = proposals.list().size();
    String message =
        assertThrows(IllegalArgumentException.class, () -> change(type, name, changes))
            .getMessage();
    assertEquals(kept, proposals.list().size());
    assertFalse(message.contains(SECRET), message);
    return message;
  }

  private static Map<String, Object> sqlite(Object settings) {
    return Map.of("rdbms", Map.of("SQLITE", settings));
  }

  private Map<String, Object> apply(Map<String, Object> proposal) throws HopException {
    return applyTools.applyProposal(Map.of("id", proposal.get("id")));
  }

  private String notApplied(Map<String, Object> proposal) {
    String message =
        assertThrows(IllegalArgumentException.class, () -> apply(proposal)).getMessage();
    assertTrue(
        message.startsWith("Proposal '" + proposal.get("id") + "' was not applied: "), message);
    // It is still there, for the person to see what it was
    assertNotNull(proposals.get((String) proposal.get("id")));
    return message;
  }

  // ---------------------------------------------------------------------------------------------
  // get_metadata_object
  // ---------------------------------------------------------------------------------------------

  @Test
  void anObjectShowsItsSettingsButNotItsSecrets() throws Exception {
    DatabaseMeta connection = connection("warehouse");
    connection.getIDatabase().setManualUrl("jdbc:sqlite:x?user=me&password=" + SECRET);
    connection.getAttributes().put("EXTRA_OPTION_SQLITE.PWD", SECRET);
    save(projectProvider, connection);

    JsonNode result = get("rdbms", "warehouse");
    assertEquals("rdbms", result.path("type").asText());
    assertEquals("warehouse", result.path("name").asText());
    assertEquals("metadata/rdbms/warehouse.json", result.path("path").asText());
    assertFalse(result.has("warnings"), result.toString());
    JsonNode settings = result.path("object").path("rdbms").path("SQLITE");
    assertEquals("db1", settings.path("hostname").asText());
    assertEquals("loader", settings.path("username").asText());
    assertEquals("[redacted]", settings.path("password").asText());
    assertEquals("jdbc:sqlite:x?user=me&password=[redacted]", settings.path("manualUrl").asText());
    assertEquals("shared", settings.at("/attributes/EXTRA_OPTION_SQLITE.cache").asText());
    assertEquals("[redacted]", settings.at("/attributes/EXTRA_OPTION_SQLITE.PWD").asText());
    assertFalse(result.toString().contains(SECRET), result.toString());
    assertFalse(result.toString().contains(Encr.PASSWORD_ENCRYPTED_PREFIX), result.toString());
  }

  @Test
  void aPasswordThatIsEmptyOrAVariableShowsAsWhatItIs() throws Exception {
    DatabaseMeta connection = connection("warehouse");
    connection.setPassword("");
    save(projectProvider, connection);
    assertEquals("", get("rdbms", "warehouse").at("/object/rdbms/SQLITE/password").asText());

    connection.setPassword("${DB_PASSWORD}");
    save(projectProvider, connection);
    assertEquals(
        "${DB_PASSWORD}", get("rdbms", "warehouse").at("/object/rdbms/SQLITE/password").asText());
  }

  @Test
  void theSecretsOfATypeAreHiddenWhateverTheyAreCalled() throws Exception {
    McpTestMetadata object = new McpTestMetadata();
    object.setName("api");
    object.setApiKey(SECRET);
    object.setEndpoints(
        List.of("https://me:" + SECRET + "@a.example.com", "https://b.example.com"));
    McpTestHeader header = new McpTestHeader();
    header.setName("X-Key");
    // Hop doesn't encode a password that has a variable in it: the rest of it is still a secret
    header.setValue(SECRET + "${SUFFIX}");
    object.setHeaders(List.of(header));
    projectProvider.getSerializer(McpTestMetadata.class).save(object);

    JsonNode shown = get("mcp-test-metadata", "api").path("object");
    assertEquals("[redacted]", shown.path("apiKey").asText());
    assertEquals("X-Key", shown.at("/headers/0/name").asText());
    assertEquals("[redacted]", shown.at("/headers/0/value").asText());
    assertEquals("https://b.example.com", shown.at("/endpoints/1").asText());
    assertFalse(shown.toString().contains("horse"), shown.toString());
  }

  @Test
  void aSecretThatOnlyHopGuiHidesIsOneToo() throws Exception {
    McpTestMetadata object = testObject("api");
    object.setApiKey(null);
    object.setCertificate(SECRET);
    object.setUrl("https://a.example.com");
    projectProvider.getSerializer(McpTestMetadata.class).save(object);

    JsonNode shown = get("mcp-test-metadata", "api").path("object");
    assertEquals("[redacted]", shown.path("certificate").asText());
    assertFalse(shown.toString().contains(SECRET), shown.toString());

    Map<String, Object> proposal =
        change("mcp-test-metadata", "api", Map.of("url", "https://b.example.com"));
    assertTrue(
        proposal
            .get("warnings")
            .toString()
            .contains("keeps its secret (certificate) and gets another address (url)"),
        proposal.toString());
    Map<String, Object> served = proposeTools.getProposal(Map.of("id", proposal.get("id")));
    assertTrue(served.get("file").toString().contains("\"certificate\": \"[redacted]\""));
    assertFalse((proposal + " " + served).contains(SECRET), served.toString());

    String message = refused("mcp-test-metadata", "api", Map.of("certificate", "literal"));
    assertTrue(message.contains("/certificate: a secret only takes a variable"), message);
    Map<String, Object> created =
        Map.of(
            "type", "mcp-test-metadata", "object", Map.of("name", "b", "certificate", "literal"));
    IAgentToolContext context = proposeTools.agentContext(McpMetadataTools.PROPOSE_METADATA_OBJECT);
    message =
        assertThrows(
                IllegalArgumentException.class,
                () -> new McpProposeMetadataObjectTool().call(created, context))
            .getMessage();
    assertTrue(message.contains("/certificate: a secret only takes a variable"), message);

    apply(change("mcp-test-metadata", "api", Map.of("certificate", "${CERTIFICATE}")));
    assertEquals(
        "${CERTIFICATE}", get("mcp-test-metadata", "api").at("/object/certificate").asText());
  }

  @Test
  void aVariableWithTheNameOfASecretKeepsItsValueToItself() throws Exception {
    PipelineRunConfiguration object = new PipelineRunConfiguration();
    object.setName("local");
    object.setConfigurationVariables(
        List.of(
            new DescribedVariable("DB_HOST", "db1", ""),
            new DescribedVariable("DB_PASSWORD", SECRET, ""),
            new DescribedVariable("DB_USER", "loader", "")));
    projectProvider.getSerializer(PipelineRunConfiguration.class).save(object);

    JsonNode variables =
        get("pipeline-run-configuration", "local").at("/object/configurationVariables");
    assertEquals("db1", variables.at("/0/value").asText());
    assertEquals("[redacted]", variables.at("/1/value").asText());
    assertEquals("loader", variables.at("/2/value").asText());

    // The list is replaced as a whole: what it held is in the diff, too
    String message =
        refused(
            "pipeline-run-configuration",
            "local",
            Map.of("configurationVariables", JSON.convertValue(variables, List.class)));
    assertTrue(message.contains("'changes' holds [redacted]"), message);
    List<Map<String, String>> replaced =
        List.of(
            Map.of("name", "DB_PASSWORD", "value", "${WAREHOUSE_PASSWORD}"),
            Map.of("name", "DB_HOST", "value", "db1"));
    Map<String, Object> proposal =
        change("pipeline-run-configuration", "local", Map.of("configurationVariables", replaced));
    String diff = (String) proposal.get("diff");
    assertTrue(diff.contains("-      \"value\": \"[redacted]\""), diff);
    assertTrue(diff.contains("\"value\": \"${WAREHOUSE_PASSWORD}\""), diff);
    assertFalse(diff.contains(SECRET), diff);
    assertFalse(proposal.containsKey("warnings"), proposal.toString());
    apply(proposal);

    // And it goes where the variables next to it say, wherever they are in the list
    proposal =
        change(
            "pipeline-run-configuration",
            "local",
            Map.of(
                "configurationVariables",
                List.of(Map.of("name", "DB_HOST", "value", "db2"), replaced.get(0))));
    assertTrue(
        proposal
            .get("warnings")
            .toString()
            .contains("keeps its secret (DB_PASSWORD) and gets another address (DB_HOST)"),
        proposal.toString());
  }

  @Test
  void anUnknownNameGivesTheNamesThereAre() throws Exception {
    assertEquals(
        "This project has no rdbms object named 'nope'; it has none of that type",
        notGiven("rdbms", "nope"));
    save(projectProvider, connection("warehouse"));
    save(projectProvider, connection("crm"));
    save(projectProvider, connection("hidden"));
    open(Pattern.compile("metadata/rdbms/hidden\\.json"));

    assertEquals(
        "This project has no rdbms object named 'nope'; it has: crm, warehouse",
        notGiven("rdbms", "nope"));
    assertEquals(
        "'metadata/rdbms/hidden.json' is excluded by the MCP configuration",
        notGiven("rdbms", "hidden"));
    assertTrue(notGiven("nope", "x").contains("There is no metadata type 'nope'"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../parent/metadata/rdbms/shared", "sub/x", "back\\slash", ".hidden"})
  void aNameThatIsNoFileNameReachesNothing(String name) throws Exception {
    save(parentProvider, connection("shared"));
    assertTrue(notGiven("rdbms", name).contains("can't be the name of a metadata object"));
    assertTrue(
        refused("rdbms", name, sqlite(Map.of("hostname", "db2")))
            .contains("can't be the name of a metadata object"));
  }

  @Test
  void anInheritedObjectIsNeitherShownNorChanged() throws Exception {
    save(parentProvider, connection("shared"));
    for (String message :
        List.of(
            notGiven("rdbms", "shared"),
            refused("rdbms", "shared", sqlite(Map.of("hostname", "db2"))))) {
      assertTrue(message.contains("is not defined in this project but outside it"), message);
      assertTrue(message.contains("propose_metadata_object proposes one"), message);
    }
  }

  @Test
  void aFileHopCantReadSaysWhyWithoutItsText() throws Exception {
    write("metadata/rdbms/broken.json", "{\"name\": \"broken\", \"password\": \"s3cr3t\" oops");
    String message = notGiven("rdbms", "broken");
    assertTrue(message.startsWith("Hop can't read 'metadata/rdbms/broken.json': "), message);
    assertFalse(message.contains("s3cr3t"), message);

    write("metadata/rdbms/copy.json", "{\"name\": \"original\"}");
    message = notGiven("rdbms", "copy");
    assertTrue(message.contains("holds an object with another name, 'original'"), message);
  }

  // ---------------------------------------------------------------------------------------------
  // propose_metadata_change
  // ---------------------------------------------------------------------------------------------

  @Test
  void aChangeKeepsEverythingItDoesntName() throws Exception {
    Path file = save(projectProvider, connection("warehouse"));
    String before = Files.readString(file);

    Map<String, Object> proposal = change("rdbms", "warehouse", sqlite(Map.of("port", "6432")));
    assertEquals("metadata", proposal.get("type"));
    assertEquals("rdbms", proposal.get("metadataType"));
    assertEquals("metadata/rdbms/warehouse.json", proposal.get("path"));
    assertEquals(false, proposal.get("create"));
    assertFalse(proposal.containsKey("warnings"), proposal.toString());
    String diff = (String) proposal.get("diff");
    assertTrue(
        diff.startsWith("--- a/metadata/rdbms/warehouse.json\n+++ b/metadata/rdbms/warehouse.json"),
        diff);
    assertEquals(
        List.of("-      \"port\": \"5432\",", "+      \"port\": \"6432\","),
        diff.lines().skip(2).filter(l -> l.startsWith("-") || l.startsWith("+")).toList());
    // Nothing is written until it is applied, and no secret shows
    assertEquals(before, Files.readString(file));
    String shown = proposeTools.getProposal(Map.of("id", proposal.get("id"))).toString();
    assertFalse((shown + proposal).contains(SECRET), shown);
    assertFalse((shown + proposal).contains(Encr.PASSWORD_ENCRYPTED_PREFIX), shown);

    Map<String, Object> applied = apply(proposal);
    assertEquals(true, applied.get("applied"));
    assertEquals(false, applied.get("create"));
    assertEquals(
        before.replace("\"port\": \"5432\"", "\"port\": \"6432\""), Files.readString(file));
    DatabaseMeta changed = load("warehouse");
    assertEquals("6432", changed.getPort());
    assertEquals(SECRET, changed.getPassword());
    assertEquals("shared", changed.getAttributes().get("EXTRA_OPTION_SQLITE.cache"));
    // As Hop GUI saves it
    assertEquals(
        ((JsonMetadataSerializer<DatabaseMeta>) projectProvider.getSerializer(DatabaseMeta.class))
            .toJson(changed),
        Files.readString(file));
    assertNull(proposals.get((String) proposal.get("id")));
  }

  @Test
  void theChangesMayComeAsJsonText() throws Exception {
    save(projectProvider, connection("warehouse"));
    apply(change("rdbms", "warehouse", "{\"rdbms\": {\"SQLITE\": {\"port\": \"6432\"}}}"));
    assertEquals("6432", load("warehouse").getPort());
    assertTrue(refused("rdbms", "warehouse", "{oops").contains("'changes' is not valid JSON"));
    assertTrue(refused("rdbms", "warehouse", "[]").contains("must be a JSON object"));
  }

  @Test
  void nullPutsAPropertyBackToWhatANewObjectHas() throws Exception {
    DatabaseMeta connection = connection("warehouse");
    connection.getIDatabase().setSshTunnelEnabled(true);
    connection.getAttributes().put("EXTRA_OPTION_SQLITE.mode", "ro");
    save(projectProvider, connection);

    apply(
        change(
            "rdbms",
            "warehouse",
            "{\"rdbms\": {\"SQLITE\": {\"password\": null, \"sshTunnelEnabled\": null,"
                + " \"attributes\": {\"EXTRA_OPTION_SQLITE.mode\": null}}}}"));
    DatabaseMeta changed = load("warehouse");
    assertNull(changed.getPassword());
    assertFalse(changed.getIDatabase().isSshTunnelEnabled());
    assertFalse(changed.getAttributes().containsKey("EXTRA_OPTION_SQLITE.mode"));
    assertEquals("shared", changed.getAttributes().get("EXTRA_OPTION_SQLITE.cache"));
    assertEquals("loader", changed.getUsername());
  }

  @Test
  void aSecretIsReplacedByAVariableOnly() throws Exception {
    save(projectProvider, connection("warehouse"));
    Map<String, Object> proposal =
        change("rdbms", "warehouse", sqlite(Map.of("password", "${DB_PASSWORD}")));
    String diff = (String) proposal.get("diff");
    assertTrue(diff.contains("-      \"password\": \"[redacted]\""), diff);
    assertTrue(diff.contains("+      \"password\": \"${DB_PASSWORD}\""), diff);
    apply(proposal);
    assertEquals("${DB_PASSWORD}", load("warehouse").getPassword());

    for (String literal :
        List.of("new-value", "x${DB_PASSWORD}", Encr.encryptPasswordIfNotUsingVariables("new"))) {
      String message = refused("rdbms", "warehouse", sqlite(Map.of("password", literal)));
      assertTrue(message.contains("/rdbms/SQLITE/password: a password only takes"), message);
      assertFalse(message.contains(literal), message);
    }
    String message =
        refused("mcp-test-metadata", testObject("api").getName(), Map.of("apiKey", "new-value"));
    assertTrue(message.contains("/apiKey: a password only takes"), message);
  }

  private McpTestMetadata testObject(String name) throws HopException {
    McpTestMetadata object = new McpTestMetadata();
    object.setName(name);
    object.setApiKey(SECRET);
    projectProvider.getSerializer(McpTestMetadata.class).save(object);
    return object;
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      textBlock =
          """
          {"rdbms": {"SQLITE": {"password": "[Redacted]"}}}          | 'changes' holds [redacted]
          {"rdbms": {"SQLITE": {"manualUrl": "x?pwd=[redacted]"}}}   | A list or a URL is replaced as a whole
          {"rdbms": {"SQLITE": {"hostnme": "db2"}}}                  | /rdbms/SQLITE: there is no property 'hostnme'
          {"rdbms": {"SQLITE": {"hostnme": null}}}                   | /rdbms/SQLITE: there is no property 'hostnme'
          {"colour": "blue"}                                         | /: there is no property 'colour'
          {"rdbms": {"SQLITE": {"sshTunnelEnabled": "maybe"}}}       | /rdbms/SQLITE/sshTunnelEnabled
          {"rdbms": {"SQLITE": {"attributes": "none"}}}              | /rdbms/SQLITE/attributes
          {"rdbms": "SQLITE"}                                        | /rdbms
          {"rdbms": {"NOPE": {}}}                                    | /rdbms: there is no plugin 'NOPE' for it
          {"rdbms": {"NOPE": null}}                                  | /rdbms: there is no plugin 'NOPE' for it
          {"name": "other"}                                          | the object keeps its name
          {"name": null}                                             | the object keeps its name
          {"rdbms": {"SQLITE": {"port": "5432"}}}                    | leave the object as it is
          {}                                                         | leave the object as it is
          """)
  void aChangeThatDoesntFitIsRefused(String changes, String reason) throws Exception {
    Path file = save(projectProvider, connection("warehouse"));
    String before = Files.readString(file);
    String message = refused("rdbms", "warehouse", JSON.readValue(changes, Map.class));
    assertTrue(message.startsWith("No proposal was made: "), message);
    assertTrue(message.contains(reason), message);
    assertEquals(before, Files.readString(file));
  }

  @Test
  void anotherPluginTakesTheOneThereIsOut() throws Exception {
    Path file =
        write(
            "metadata/execution-info-location/audit.json",
            """
            {"name": "audit", "dataLoggingDelay": "2000",
             "executionInfoLocation": {"local-folder": {"rootFolder": "/audit"}}}
            """);
    Object remote = Map.of("server", "audit-server", "location", "central");
    String message =
        refused(
            "execution-info-location",
            "audit",
            Map.of("executionInfoLocation", Map.of("remote-location", remote)));
    assertTrue(
        message.contains(
            "/executionInfoLocation: it has 'local-folder' and takes one plugin: to give it"
                + " another one, also set 'local-folder' to null"),
        message);

    Map<String, Object> plugins = new HashMap<>();
    plugins.put("local-folder", null);
    plugins.put("remote-location", remote);
    apply(change("execution-info-location", "audit", Map.of("executionInfoLocation", plugins)));
    JsonNode saved = JSON.readTree(Files.readString(file));
    assertEquals(1, saved.path("executionInfoLocation").size(), saved.toString());
    assertEquals(
        "audit-server", saved.at("/executionInfoLocation/remote-location/server").asText());
    assertEquals("2000", saved.path("dataLoggingDelay").asText());
  }

  @Test
  void aChangeHopCouldntReadBackIsRefused() throws Exception {
    // The id of the plugin is also what Hop saves the settings under
    Path file =
        write(
            "metadata/execution-info-location/audit.json",
            """
            {"name": "audit",
             "executionInfoLocation": {"local-folder": {"pluginId": "local-folder", "rootFolder": "/a"}}}
            """);
    String before = Files.readString(file);
    String message =
        refused(
            "execution-info-location",
            "audit",
            Map.of("executionInfoLocation", Map.of("local-folder", Map.of("pluginId", "nope"))));
    assertTrue(
        message.startsWith(
            "No proposal was made: Hop couldn't read the changed object once it is saved: "),
        message);
    assertEquals(before, Files.readString(file));
  }

  @Test
  void aListIsReplacedAsAWhole() throws Exception {
    McpTestMetadata object = testObject("api");
    object.setEndpoints(List.of("https://a", "https://b"));
    projectProvider.getSerializer(McpTestMetadata.class).save(object);

    apply(
        change(
            "mcp-test-metadata",
            "api",
            Map.of(
                "endpoints",
                List.of("https://c"),
                "headers",
                List.of(Map.of("name", "X-Key", "value", "${KEY}")))));
    McpTestMetadata changed = projectProvider.getSerializer(McpTestMetadata.class).load("api");
    assertEquals(List.of("https://c"), changed.getEndpoints());
    assertEquals("${KEY}", changed.getHeaders().get(0).getValue());
    assertEquals(SECRET, changed.getApiKey());

    String message =
        refused(
            "mcp-test-metadata",
            "api",
            Map.of("headers", List.of(Map.of("name", "X-Key", "value", "literal"))));
    assertTrue(message.contains("/headers/0/value: a password only takes"), message);
  }

  @Test
  void theConfigurationOfTheServerIsNotChangedThroughIt() throws Exception {
    McpConfiguration configuration = new McpConfiguration();
    configuration.setName("serve");
    projectProvider.getSerializer(McpConfiguration.class).save(configuration);

    assertTrue(get("mcp-configuration", "serve").at("/object/readScope").asBoolean());
    String message = refused("mcp-configuration", "serve", Map.of("applyScope", true));
    assertTrue(message.contains("is not changed through this server"), message);

    // Nor by a new one that takes the place of the one a parent project has
    configuration.setName("inherited");
    parentProvider.getSerializer(McpConfiguration.class).save(configuration);
    for (String name : List.of("inherited", "other")) {
      Map<String, Object> arguments =
          Map.of("type", "mcp-configuration", "object", Map.of("name", name, "applyScope", true));
      IAgentToolContext context =
          proposeTools.agentContext(McpMetadataTools.PROPOSE_METADATA_OBJECT);
      if (name.equals("other")) {
        assertNotNull(new McpProposeMetadataObjectTool().call(arguments, context));
      } else {
        IllegalArgumentException e =
            assertThrows(
                IllegalArgumentException.class,
                () -> new McpProposeMetadataObjectTool().call(arguments, context));
        assertTrue(e.getMessage().contains("is not changed through this server"), e.getMessage());
      }
    }
  }

  @Test
  void aSecretThatWouldGoToAnotherAddressIsAWarning() throws Exception {
    save(projectProvider, connection("warehouse"));
    String warnings =
        change("rdbms", "warehouse", sqlite(Map.of("hostname", "db2"))).get("warnings").toString();
    assertTrue(
        warnings.contains(
            "The object keeps its secret (password) and gets another address (hostname)"),
        warnings);

    // Without a secret, or with the address it had, there is nothing to warn about
    for (Map<String, Object> settings :
        List.<Map<String, Object>>of(
            Map.of("hostname", "db2", "password", ""), Map.of("hostname", "", "port", "1"))) {
      Map<String, Object> proposal = change("rdbms", "warehouse", sqlite(settings));
      assertFalse(proposal.containsKey("warnings"), proposal.toString());
    }
  }

  @Test
  void anAddressInAListOrOfAClusterIsOneToo() throws Exception {
    McpTestMetadata object = testObject("api");
    object.setEndpoints(List.of("https://a", "https://b"));
    object.setClusterNodes("a:6379,b:6379");
    projectProvider.getSerializer(McpTestMetadata.class).save(object);

    for (Map.Entry<String, Object> address :
        Map.<String, Object>of(
                "endpoints", List.of("https://a", "https://c"), "clusterNodes", "a:6379,c:6379")
            .entrySet()) {
      String warnings =
          change("mcp-test-metadata", "api", Map.of(address.getKey(), address.getValue()))
              .get("warnings")
              .toString();
      assertTrue(
          warnings.contains(
              "The object keeps its secret (apiKey) and gets another address ("
                  + address.getKey()
                  + ")"),
          warnings);
    }

    // One it had is no other address, wherever it is in the list
    Map<String, Object> proposal =
        change("mcp-test-metadata", "api", Map.of("endpoints", List.of("https://b")));
    assertFalse(proposal.containsKey("warnings"), proposal.toString());
  }

  @Test
  void findingsOfTheChangeAreNewAndThoseThereWereAreNot() throws Exception {
    McpTestMetadata object = testObject("api");
    object.setConnectionName("gone");
    projectProvider.getSerializer(McpTestMetadata.class).save(object);

    List<?> findings =
        (List<?>) change("mcp-test-metadata", "api", Map.of("url", "x")).get("findings");
    assertEquals(1, findings.size(), findings.toString());
    assertEquals(false, ((Map<?, ?>) findings.get(0)).get("isNew"));

    findings =
        (List<?>)
            change("mcp-test-metadata", "api", Map.of("connectionName", "missing")).get("findings");
    assertEquals(1, findings.size(), findings.toString());
    assertEquals(true, ((Map<?, ?>) findings.get(0)).get("isNew"));

    String message = refused("mcp-test-metadata", "api", Map.of("database", "missing"));
    assertTrue(message.contains("/database: there is no rdbms object named 'missing'"), message);
  }

  @Test
  void whatHopDoesntSaveAgainIsAWarningAndDoesntStopAChange() throws Exception {
    Path file =
        write(
            "metadata/mcp-test-metadata/old.json",
            """
            {"name": "old", "url": "x", "colour": "blue", "database": "missing", "empty": ""}
            """);
    String expected = "the name of an object that doesn't exist: /colour, /database";
    assertTrue(get("mcp-test-metadata", "old").path("warnings").toString().contains(expected));

    Map<String, Object> proposal = change("mcp-test-metadata", "old", Map.of("url", "y"));
    assertTrue(proposal.get("warnings").toString().contains(expected), proposal.toString());
    apply(proposal);
    JsonNode saved = JSON.readTree(Files.readString(file));
    assertEquals("y", saved.path("url").asText());
    assertFalse(saved.has("colour"));
  }

  @Test
  void aPasswordEncodedAnewOnEachSaveOnlyShowsWhenItChanges() throws Exception {
    Encr.init(McpTestSaltedPasswordEncoder.ID);
    try {
      open(null);
      DatabaseMeta connection = connection("warehouse");
      connection
          .getIDatabase()
          .setManualUrl("jdbc:sqlite:x?password=" + Encr.encryptPasswordIfNotUsingVariables("x"));
      Path file = save(projectProvider, connection);
      assertTrue(Files.readString(file).contains(McpTestSaltedPasswordEncoder.PREFIX));
      assertEquals(
          "[redacted]", get("rdbms", "warehouse").at("/object/rdbms/SQLITE/password").asText());

      assertTrue(
          refused("rdbms", "warehouse", sqlite(Map.of("port", "5432")))
              .contains("leave the object as it is"));
      Map<String, Object> proposal = change("rdbms", "warehouse", sqlite(Map.of("port", "6432")));
      assertEquals(
          2,
          ((String) proposal.get("diff"))
              .lines()
              .skip(2)
              .filter(l -> l.startsWith("-") || l.startsWith("+"))
              .count(),
          proposal.toString());
      apply(proposal);
      assertEquals(SECRET, load("warehouse").getPassword());
      assertEquals("6432", load("warehouse").getPort());
    } finally {
      Encr.init("Hop");
    }
  }

  // ---------------------------------------------------------------------------------------------
  // apply_proposal
  // ---------------------------------------------------------------------------------------------

  @Test
  void aChangeIsNotAppliedToAFileThatChangedSince() throws Exception {
    Path file = save(projectProvider, connection("warehouse"));
    Map<String, Object> proposal = change("rdbms", "warehouse", sqlite(Map.of("port", "6432")));
    DatabaseMeta other = connection("warehouse");
    other.setUsername("someone else");
    save(projectProvider, other);
    String before = Files.readString(file);

    String message = notApplied(proposal);
    assertTrue(message.contains("changed since the proposal was made"), message);
    assertEquals(before, Files.readString(file));

    Files.delete(file);
    assertTrue(notApplied(proposal).contains("doesn't exist by now"));
    assertFalse(Files.exists(file));
  }

  @Test
  void aChangeIsNotAppliedWhenHopWouldSaveSomethingElse() throws Exception {
    Path connection = save(projectProvider, connection("warehouse"));
    testObject("api");
    Path file = home.resolve("metadata/mcp-test-metadata/api.json");
    String before = Files.readString(file);
    Map<String, Object> proposal =
        change("mcp-test-metadata", "api", Map.of("database", "warehouse"));

    // Hop would drop the name of a connection that is gone
    Files.delete(connection);
    String message = notApplied(proposal);
    assertTrue(message.contains("would save something else than the proposal shows"), message);
    assertEquals(before, Files.readString(file));
  }

  @Test
  void anObjectInTheFolderOfAFormerKeyMovesAsHopGuiMovesIt() throws Exception {
    Path former = write("metadata/McpTestMetadata/old.json", "{\"name\": \"old\", \"url\": \"x\"}");
    Path current = home.resolve("metadata/mcp-test-metadata/old.json");
    assertEquals(
        "metadata/McpTestMetadata/old.json", get("mcp-test-metadata", "old").path("path").asText());

    Map<String, Object> proposal = change("mcp-test-metadata", "old", Map.of("url", "y"));
    assertEquals("metadata/McpTestMetadata/old.json", proposal.get("path"));
    assertTrue(
        proposal
            .get("warnings")
            .toString()
            .contains(
                "saves it to 'metadata/mcp-test-metadata/old.json' and removes"
                    + " 'metadata/McpTestMetadata/old.json'"),
        proposal.toString());
    assertTrue(Files.exists(former));

    apply(proposal);
    assertFalse(Files.exists(former));
    assertEquals("y", JSON.readTree(Files.readString(current)).path("url").asText());

    // Each of the two files can be excluded
    write("metadata/McpTestMetadata/old2.json", "{\"name\": \"old2\"}");
    for (String excluded :
        List.of("metadata/McpTestMetadata/.*", "metadata/mcp-test-metadata/.*")) {
      open(Pattern.compile(excluded));
      assertTrue(notGiven("mcp-test-metadata", "old2").contains("is excluded"));
      assertTrue(refused("mcp-test-metadata", "old2", Map.of("url", "y")).contains("is excluded"));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The merge patch, and as hop mcp serve serves the tools
  // ---------------------------------------------------------------------------------------------

  /** The examples of RFC 7396, appendix A, whose target is an object. */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      textBlock =
          """
          {"a":"b"}         | {"a":"c"}                     | {"a":"c"}
          {"a":"b"}         | {"b":"c"}                     | {"a":"b","b":"c"}
          {"a":"b"}         | {"a":null}                    | {}
          {"a":"b","b":"c"} | {"a":null}                    | {"b":"c"}
          {"a":["b"]}       | {"a":"c"}                     | {"a":"c"}
          {"a":"c"}         | {"a":["b"]}                   | {"a":["b"]}
          {"a":{"b":"c"}}   | {"a":{"b":"d","c":null}}      | {"a":{"b":"d"}}
          {"a":[{"b":"c"}]} | {"a":[1]}                     | {"a":[1]}
          {"e":null}        | {"a":1}                       | {"e":null,"a":1}
          {}                | {"a":{"bb":{"ccc":null}}}     | {"a":{"bb":{}}}
          """)
  void theChangesAreAJsonMergePatch(String target, String changes, String merged) throws Exception {
    JsonNode before = JSON.readTree(target);
    assertEquals(JSON.readTree(merged), McpMetadataChanges.merge(before, JSON.readTree(changes)));
    assertEquals(JSON.readTree(target), before);
  }

  @Test
  void theToolsAreServedInTheProposeScope() throws Exception {
    save(projectProvider, connection("warehouse"));
    List<SyncToolSpecification> tools =
        McpToolSet.builder()
            .scopes(EnumSet.of(McpScope.PROPOSE, McpScope.APPLY))
            .projectName("sales")
            .projectHome(home.toString())
            .variables(variables)
            .metadataProvider(metadataProvider)
            .redactor(new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS))
            .proposals(proposals)
            .log(LogChannel.GENERAL)
            .build()
            .tools(new McpStdioServer().getJsonMapper());

    SyncToolSpecification get = tool(tools, McpFileTools.GET_METADATA_OBJECT);
    assertEquals(McpTools.READ_ONLY, get.tool().annotations());
    JsonNode shown =
        result(get, Map.of("type", "rdbms", "name", "warehouse")).path("object").path("rdbms");
    assertEquals("db1", shown.at("/SQLITE/hostname").asText());
    assertEquals("[redacted]", shown.at("/SQLITE/password").asText());

    SyncToolSpecification change = tool(tools, McpMetadataChanges.PROPOSE_METADATA_CHANGE);
    assertEquals(McpTools.KEEPS_STATE, change.tool().annotations());
    JsonNode proposal =
        result(
            change,
            Map.of("type", "rdbms", "name", "warehouse", "changes", sqlite(Map.of("port", "1"))));
    // The whole object can be read back into a change: what it doesn't change is no change
    CallToolResult unchanged =
        change
            .callHandler()
            .apply(
                null,
                new CallToolRequest(
                    change.tool().name(),
                    Map.of("type", "rdbms", "name", "warehouse", "changes", Map.of())));
    assertTrue(Boolean.TRUE.equals(unchanged.isError()));
    assertTrue(text(unchanged).contains("leave the object as it is"), text(unchanged));

    result(tool(tools, McpApplyTools.APPLY_PROPOSAL), Map.of("id", proposal.path("id").asText()));
    assertEquals("1", load("warehouse").getPort());
    assertEquals(SECRET, load("warehouse").getPassword());

    String instructions = McpStdioServer.instructions("sales", tools);
    assertTrue(instructions.contains("propose_metadata_change does it for one"), instructions);
    assertFalse(instructions.contains("connection settings"), instructions);
  }

  private static SyncToolSpecification tool(List<SyncToolSpecification> tools, String name) {
    return tools.stream().filter(t -> t.tool().name().equals(name)).findFirst().orElseThrow();
  }

  private static JsonNode result(SyncToolSpecification tool, Map<String, Object> arguments)
      throws Exception {
    CallToolResult result =
        tool.callHandler().apply(null, new CallToolRequest(tool.tool().name(), arguments));
    assertFalse(Boolean.TRUE.equals(result.isError()), () -> text(result));
    JsonNode structured = JSON.valueToTree(result.structuredContent());
    assertEquals(structured, JSON.readTree(McpProjectData.unwrap(text(result))));
    return structured;
  }

  private static String text(CallToolResult result) {
    return ((TextContent) result.content().get(0)).text();
  }
}
