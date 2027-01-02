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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.failure.ExecutionFailure;
import org.apache.hop.core.failure.FailureCategory;
import org.apache.hop.core.failure.FailureCause;
import org.apache.hop.core.failure.FailureComponent;
import org.apache.hop.core.failure.FailurePhase;
import org.apache.hop.core.failure.FailureRun;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionStateComponentMetrics;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.ListedExecution;
import org.apache.hop.execution.caching.CachingFileExecutionInfoLocation;
import org.apache.hop.execution.local.FileExecutionInfoLocation;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPluginType;
import org.apache.hop.execution.remote.RemoteExecutionInfoLocation;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class McpExecutionToolsTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String SECRET = "ItSup3rS3cretPassword";
  private static final String ACCOUNT = "DE89370400440532013000";

  /** What went wrong, with what no client may see: a password, and a login in a URL. */
  private static final String MESSAGE =
      "Login of SELECT * FROM orders failed on jdbc:postgresql://loader:"
          + SECRET
          + "@db.internal/sales";

  private static final Date START = Date.from(Instant.parse("2026-12-26T10:15:30Z"));

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private IHopMetadataProvider metadataProvider;

  /** The locations that Hop itself has and that keep what they record in files. */
  enum Location {
    FILES {
      @Override
      IExecutionInfoLocation in(Path folder) {
        return new FileExecutionInfoLocation(folder.toString());
      }
    },
    CACHING {
      @Override
      IExecutionInfoLocation in(Path folder) {
        CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
        location.setRootFolder(folder.toString());
        return location;
      }
    };

    abstract IExecutionInfoLocation in(Path folder);
  }

  /** Lists executions without their file, as the database location does. */
  @ExecutionInfoLocationPlugin(id = "mcp-test-location", name = "Test location", description = "")
  public static class WithoutFilesLocation extends FileExecutionInfoLocation {
    public WithoutFilesLocation() {}

    WithoutFilesLocation(Path folder) {
      super(folder.toString());
      setPluginId("mcp-test-location");
    }

    private WithoutFilesLocation(WithoutFilesLocation location) {
      super(location);
    }

    @Override
    public WithoutFilesLocation clone() {
      return new WithoutFilesLocation(this);
    }

    @Override
    public ExecutionListing listNewestExecutions(IExecutionSelector selector) throws HopException {
      List<ListedExecution> listed = new ArrayList<>();
      for (String id : getExecutionIds(false, selector.limit())) {
        Execution execution = getExecution(id);
        execution.setFilename(null);
        if (selector.isSelected(execution)) {
          listed.add(new ListedExecution(execution, getExecutionState(id, false)));
        }
      }
      return new ExecutionListing(listed, false);
    }
  }

  /** A location on a server that lists {@link #CHILD}, or nothing when that is null. */
  @ExecutionInfoLocationPlugin(
      id = "mcp-test-remote",
      name = "Remote test location",
      description = "")
  public static class ServerLocation extends RemoteExecutionInfoLocation {
    static final AtomicReference<Execution> CHILD = new AtomicReference<>();

    public ServerLocation() {
      setPluginId("mcp-test-remote");
    }

    @Override
    public ServerLocation clone() {
      return new ServerLocation();
    }

    @Override
    public void initialize(IVariables variables, IHopMetadataProvider metadataProvider) {
      // There is no server to look up
    }

    @Override
    public List<String> getExecutionIds(boolean includeChildren, int limit) {
      return CHILD.get() == null ? List.of() : List.of(CHILD.get().getId());
    }

    @Override
    public Execution getExecution(String executionId) {
      return CHILD.get();
    }

    @Override
    public ExecutionState getExecutionState(String executionId) {
      return finished(CHILD.get());
    }
  }

  /** Answers a list without a text only when {@link #ANSWER} says so. */
  @ExecutionInfoLocationPlugin(id = "mcp-test-slow", name = "Slow test location", description = "")
  public static class SlowLocation extends FileExecutionInfoLocation {
    static final CountDownLatch ASKED = new CountDownLatch(1);
    static final CountDownLatch ANSWER = new CountDownLatch(1);

    public SlowLocation() {}

    SlowLocation(Path folder) {
      super(folder.toString());
      setPluginId("mcp-test-slow");
    }

    private SlowLocation(SlowLocation location) {
      super(location);
    }

    @Override
    public SlowLocation clone() {
      return new SlowLocation(this);
    }

    @Override
    public ExecutionListing listNewestExecutions(IExecutionSelector selector) throws HopException {
      if (selector.filterText() == null) {
        ASKED.countDown();
        try {
          ANSWER.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return super.listNewestExecutions(selector);
    }
  }

  @Transform(id = "McpTestFailingTransform", name = "MCP test failing transform")
  public static class FailingMeta extends BaseTransformMeta<Failing, FailingData> {}

  public static class FailingData extends BaseTransformData {}

  /** Fails as a login on a database does. */
  public static class Failing extends BaseTransform<FailingMeta, FailingData> {
    public Failing(
        TransformMeta transformMeta,
        FailingMeta meta,
        FailingData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      throw new HopDatabaseException(MESSAGE, new SQLException(MESSAGE, "28P01", 7));
    }
  }

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
    TransformPluginType.getInstance().registerClassPathPlugin(FailingMeta.class);
    ExecutionInfoLocationPluginType.getInstance()
        .registerClassPathPlugin(WithoutFilesLocation.class);
    ExecutionInfoLocationPluginType.getInstance().registerClassPathPlugin(SlowLocation.class);
    ExecutionInfoLocationPluginType.getInstance().registerClassPathPlugin(ServerLocation.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    home = Files.createDirectories(tempDir.resolve("project"));
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
  }

  private McpExecutionTools tools() {
    return tools(null);
  }

  private McpExecutionTools tools(String excludedFiles) {
    return new McpExecutionTools(
        home.toString(),
        excludedFiles == null ? null : Pattern.compile(excludedFiles),
        variables,
        metadataProvider,
        new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS + ",*IBAN*"));
  }

  private void location(String name, IExecutionInfoLocation location) throws HopException {
    metadataProvider
        .getSerializer(ExecutionInfoLocation.class)
        .save(new ExecutionInfoLocation(name, null, "2000", "5000", null, null, location));
  }

  /** An execution that isn't recorded yet, started so many seconds after {@link #START}. */
  private static Execution execution(ExecutionType type, String name, String file, int seconds) {
    Execution execution = new Execution();
    execution.setId(UUID.randomUUID().toString());
    execution.setExecutionType(type);
    execution.setName(name);
    execution.setFilename(file);
    execution.setRunConfigurationName("local");
    execution.setLogLevel(LogLevel.BASIC);
    execution.setExecutionStartDate(Date.from(START.toInstant().plusSeconds(seconds)));
    execution.setRegistrationDate(execution.getExecutionStartDate());
    return execution;
  }

  private Execution pipeline(String name, int seconds) {
    return execution(
        ExecutionType.Pipeline, name, home.resolve("load/" + name + ".hpl").toString(), seconds);
  }

  /** The state of an execution that ended well after a minute and a half. */
  private static ExecutionState finished(Execution execution) {
    ExecutionState state = new ExecutionState();
    state.setExecutionType(execution.getExecutionType());
    state.setId(execution.getId());
    state.setParentId(execution.getParentId());
    state.setName(execution.getName());
    state.setStatusDescription(Pipeline.STRING_FINISHED);
    state.setExecutionEndDate(
        Date.from(execution.getExecutionStartDate().toInstant().plusSeconds(90)));
    state.setLoggingText("");
    return state;
  }

  private static ExecutionState failed(Execution execution, ExecutionFailure failure) {
    ExecutionState state = finished(execution);
    state.setStatusDescription(Pipeline.STRING_FINISHED_WITH_ERRORS);
    state.setFailed(true);
    state.setFailure(failure);
    return state;
  }

  /** The failure of a transform of an execution. */
  private static ExecutionFailure transformFailure(Execution pipeline) {
    FailureCause cause = new FailureCause();
    cause.setExceptionClass(HopDatabaseException.class.getName());
    cause.setMessage(MESSAGE);
    cause.setRootCauseClass(SQLException.class.getName());
    cause.setRootCauseMessage(MESSAGE);
    cause.setSqlState("28P01");
    ExecutionFailure failure = new ExecutionFailure();
    failure.setRun(run(pipeline));
    failure.setPhase(FailurePhase.RUN);
    failure.setCategory(FailureCategory.AUTHENTICATION);
    failure.setComponent(
        new FailureComponent(
            FailureComponent.KIND_TRANSFORM, "Read orders", "TableInput", 0, "transform-id"));
    failure.setCause(cause);
    return failure;
  }

  private static FailureRun run(Execution execution) {
    return new FailureRun(
        execution.getId(), null, execution.getName(), execution.getFilename(), null);
  }

  private static void record(
      IExecutionInfoLocation location, Execution execution, ExecutionState state)
      throws HopException {
    location.registerExecution(execution);
    if (state != null) {
      location.updateExecutionState(state);
    }
  }

  /** What to record in a location that is open. */
  private interface Recording {
    void in(IExecutionInfoLocation location) throws HopException;
  }

  /** Add a location to the project, and record in it. */
  private void record(String name, IExecutionInfoLocation location, Recording recording)
      throws HopException {
    location(name, location);
    location.initialize(variables, metadataProvider);
    try {
      recording.in(location);
    } finally {
      location.close();
    }
  }

  /** A result as a client reads it. */
  private static JsonNode json(Map<String, Object> result) throws HopException {
    try {
      return JSON.readTree(JSON.writeValueAsString(result));
    } catch (JsonProcessingException e) {
      throw new HopException(e);
    }
  }

  private static List<String> texts(JsonNode list, String key) {
    List<String> texts = new ArrayList<>();
    list.forEach(element -> texts.add(element.path(key).asText()));
    return texts;
  }

  private List<String> listed(McpExecutionTools tools, Object... arguments) throws HopException {
    return texts(json(tools.listExecutions(arguments(arguments))).path("executions"), "name");
  }

  private static Map<String, Object> arguments(Object... keysAndValues) {
    Map<String, Object> arguments = new HashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      arguments.put(keysAndValues[i].toString(), keysAndValues[i + 1]);
    }
    return arguments;
  }

  private static String refused(Executable call) {
    return assertThrows(Exception.class, call).getMessage().trim();
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theNewestExecutionsAreListedFirst(Location kind) throws Exception {
    Execution orders = pipeline("orders", 0);
    Execution nightly =
        execution(ExecutionType.Workflow, "nightly", "${PROJECT_HOME}/nightly.hwf", 60);
    Execution customers = pipeline("customers", 61);
    customers.setParentId(nightly.getId());
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> {
          record(location, orders, finished(orders));
          record(location, nightly, failed(nightly, null));
          record(location, customers, finished(customers));
        });

    JsonNode result = json(tools().listExecutions(Map.of()));
    assertEquals("local", result.path("location").asText());
    assertFalse(result.path("more").asBoolean(true), result.toString());
    // What the workflow started isn't listed
    JsonNode executions = result.path("executions");
    assertEquals(
        List.of("nightly", "orders"), texts(executions, "name").stream().sorted().toList());

    JsonNode listed = executions.get(texts(executions, "name").indexOf("orders"));
    assertEquals(orders.getId(), listed.path("id").asText());
    assertEquals("pipeline", listed.path("type").asText());
    assertEquals("load/orders.hpl", listed.path("path").asText());
    assertEquals("Finished", listed.path("status").asText());
    assertFalse(listed.path("failed").asBoolean(true));
    assertEquals("2026-12-26T10:15:30Z", listed.path("startedAt").asText());
    assertEquals("2026-12-26T10:17:00Z", listed.path("endedAt").asText());
    assertEquals(90_000, listed.path("durationMs").asLong());
    assertFalse(listed.has("secondsSinceUpdate"), listed.toString());

    listed = executions.get(texts(executions, "name").indexOf("nightly"));
    assertEquals("workflow", listed.path("type").asText());
    assertEquals("nightly.hwf", listed.path("path").asText());
    assertTrue(listed.path("failed").asBoolean());
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theListIsFiltered(Location kind) throws Exception {
    Execution orders = pipeline("Load orders", 0);
    Execution customers = pipeline("Load customers", 10);
    Execution nightly = execution(ExecutionType.Workflow, "nightly", null, 20);
    ExecutionState running = finished(customers);
    running.setStatusDescription(Pipeline.STRING_RUNNING);
    running.setExecutionEndDate(null);
    running.setUpdateTime(new Date(System.currentTimeMillis() - 7_200_000));
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> {
          record(location, orders, failed(orders, null));
          record(location, customers, running);
          record(location, nightly, finished(nightly));
        });

    McpExecutionTools tools = tools();
    assertEquals(List.of("Load orders"), listed(tools, "status", "failed"));
    assertEquals(List.of("Load customers"), listed(tools, "status", "running"));
    assertEquals(
        List.of("Load orders", "nightly"),
        listed(tools, "status", "finished").stream().sorted().toList());
    assertEquals(List.of("nightly"), listed(tools, "type", "workflow"));
    assertEquals(List.of("Load orders"), listed(tools, "text", "ORDERS"));
    assertEquals(List.of("Load orders"), listed(tools, "text", orders.getId()));
    assertEquals(List.of(), listed(tools, "type", "workflow", "status", "failed"));
    assertEquals(3, listed(tools, "text", " ").size());

    // One that hasn't ended says how long ago Hop wrote its state
    JsonNode execution =
        json(tools.listExecutions(Map.of("status", "running"))).path("executions").get(0);
    assertTrue(execution.path("secondsSinceUpdate").asLong() >= 7_200, execution.toString());
    assertFalse(execution.has("endedAt"), execution.toString());

    assertEquals(
        "'type' has to be one of: pipeline, workflow",
        refused(() -> tools.listExecutions(Map.of("type", "action"))));
    assertEquals(
        "'status' has to be one of: failed, running, finished",
        refused(() -> tools.listExecutions(Map.of("status", "Failed"))));
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theListSaysThereAreMore(Location kind) throws Exception {
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> {
          for (int i = 0; i < 3; i++) {
            Execution execution = pipeline("orders" + i, i);
            record(location, execution, finished(execution));
          }
        });
    JsonNode result = json(tools().listExecutions(Map.of("limit", 2)));
    assertEquals(2, result.path("executions").size());
    assertTrue(result.path("more").asBoolean());
    assertFalse(json(tools().listExecutions(Map.of("limit", 3))).path("more").asBoolean(true));
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void anExecutionHasItsMetricsAndItsFailureWithoutTheMessage(Location kind) throws Exception {
    Execution orders = pipeline("orders", 0);
    ExecutionState state = failed(orders, transformFailure(orders));
    state.setLoggingText(MESSAGE);
    state.setMetrics(
        List.of(
            new ExecutionStateComponentMetrics(
                "Read orders", "0", Map.of("Read", 0L, "Input", 12L, "Errors", 1L))));
    state.setDetails(Map.of(ExecutionState.DETAIL_REJECTED_ROWS, "3"));
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> record(location, orders, state));

    JsonNode result = json(tools().getExecution(Map.of("id", orders.getId())));
    assertEquals("local", result.path("location").asText());
    assertEquals("orders", result.path("name").asText());
    assertEquals("Finished (with errors)", result.path("status").asText());
    assertEquals("local", result.path("runConfiguration").asText());
    assertEquals("Basic", result.path("logLevel").asText());
    assertEquals(3, result.path("rejectedRows").asInt());
    assertEquals(
        JSON.readTree(
            """
            [{"name": "Read orders", "copy": "0", "metrics": {"Errors": 1, "Input": 12}}]
            """),
        result.path("transforms"));
    assertEquals(
        JSON.readTree(
            """
            {"category": "AUTHENTICATION", "phase": "RUN",
             "component": {"kind": "transform", "pluginId": "TableInput", "name": "Read orders"},
             "exception": "java.sql.SQLException", "sqlState": "28P01", "executionId": "%s"}
            """
                .formatted(orders.getId())),
        result.path("failure"));
    assertFalse(result.has("actions"), result.toString());
    assertFalse(result.has("started"), result.toString());
    // The settings and data in the message are for the propose scope
    assertFalse(result.toString().contains("SELECT"), result.toString());
    assertFalse(result.toString().contains(SECRET), result.toString());
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theChildrenOfAWorkflowAreItsActionsAndWhatTheyStarted(Location kind) throws Exception {
    Execution nightly =
        execution(ExecutionType.Workflow, "nightly", home.resolve("nightly.hwf").toString(), 0);
    Execution start = action(nightly, "Start", 1);
    Execution load = action(nightly, "Load", 2);
    Execution orders = pipeline("orders", 3);
    orders.setParentId(nightly.getId());
    orders.setLaunchedById(load.getId());
    ExecutionFailure cause = transformFailure(orders);
    ExecutionFailure failure = new ExecutionFailure();
    failure.setRun(run(nightly));
    failure.setCategory(cause.getCategory());
    failure.setCausedBy(cause);
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> {
          location.registerExecution(nightly);
          location.registerExecution(start);
          location.registerExecution(load);
          location.registerExecution(orders);
          location.updateExecutionState(failed(orders, cause));
          location.updateExecutionState(failed(nightly, failure));
        });

    JsonNode result = json(tools().getExecution(Map.of("id", nightly.getId(), "children", true)));
    assertEquals(List.of("Start", "Load"), texts(result.path("actions"), "name"));
    assertEquals("2026-12-26T10:15:32Z", result.path("actions").get(1).path("startedAt").asText());
    assertEquals(1, result.path("started").size(), result.toString());
    JsonNode started = result.path("started").get(0);
    assertEquals(orders.getId(), started.path("id").asText());
    assertEquals("load/orders.hpl", started.path("path").asText());
    assertEquals("Load", started.path("startedBy").asText());
    assertTrue(started.path("failed").asBoolean());
    assertFalse(result.has("transforms"), result.toString());

    // The failure of the workflow is that of the transform, in the pipeline it started
    assertEquals("Read orders", result.path("failure").path("component").path("name").asText());
    assertEquals(orders.getId(), result.path("failure").path("executionId").asText());
    JsonNode child = json(tools().getExecution(Map.of("id", orders.getId())));
    assertEquals(nightly.getId(), child.path("parentId").asText());

    assertFalse(json(tools().getExecution(Map.of("id", nightly.getId()))).has("actions"));
    // An action isn't an execution of its own
    assertTrue(
        refused(() -> tools().getExecution(Map.of("id", load.getId())))
            .startsWith("There is no execution of a pipeline or workflow with id '"));
  }

  /**
   * Nothing leads to a pipeline when the workflow that started it wasn't recorded, as its run
   * configuration names no location, or when the file of that workflow is excluded.
   */
  @Test
  void whatAnotherExecutionStartedIsListedOnRequest() throws Exception {
    Execution nightly =
        execution(ExecutionType.Workflow, "nightly", home.resolve("nightly.hwf").toString(), 0);
    Execution orders = startedBy(nightly.getId(), pipeline("orders", 1));
    String notRecorded = UUID.randomUUID().toString();
    Execution customers = startedBy(notRecorded, pipeline("customers", 2));
    record(
        "local",
        Location.CACHING.in(tempDir.resolve("executions")),
        location -> {
          record(location, nightly, finished(nightly));
          record(location, orders, finished(orders));
          record(location, customers, failed(customers, transformFailure(customers)));
        });

    // An empty list says that it isn't all there is
    JsonNode result = json(tools().listExecutions(Map.of("status", "failed")));
    assertEquals(0, result.path("executions").size(), result.toString());
    assertTrue(result.path("note").asText().contains("'children'"), result.toString());

    result = json(tools().listExecutions(Map.of("status", "failed", "children", true)));
    assertEquals(List.of("customers"), texts(result.path("executions"), "name"));
    assertEquals(notRecorded, result.path("executions").get(0).path("parentId").asText());
    assertFalse(result.path("more").asBoolean(true), result.toString());
    assertFalse(result.has("note"), result.toString());

    result = json(tools().listExecutions(Map.of("children", true)));
    JsonNode executions = result.path("executions");
    assertEquals(
        List.of("customers", "nightly", "orders"),
        texts(executions, "name").stream().sorted().toList());
    JsonNode listed = executions.get(texts(executions, "name").indexOf("orders"));
    assertEquals(nightly.getId(), listed.path("parentId").asText());
    listed = executions.get(texts(executions, "name").indexOf("nightly"));
    assertFalse(listed.has("parentId"), listed.toString());

    McpExecutionTools excluding = tools("nightly\\.hwf");
    assertEquals(List.of(), listed(excluding));
    assertEquals(
        List.of("customers", "orders"),
        listed(excluding, "children", true).stream().sorted().toList());
    assertEquals(List.of("nightly"), listed(tools()));
  }

  @Test
  void aFileLocationSaysThatItListsNoChildren() throws Exception {
    Execution orders = startedBy(UUID.randomUUID().toString(), pipeline("orders", 0));
    Execution customers = pipeline("customers", 1);
    record(
        "files",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> {
          record(location, orders, failed(orders, transformFailure(orders)));
          record(location, customers, finished(customers));
        });
    // The location on the server can be a File location: only a child in the list tells it isn't
    location("remote", new ServerLocation());
    ServerLocation.CHILD.set(null);

    for (String name : List.of("files", "remote")) {
      JsonNode result = json(tools().listExecutions(Map.of("location", name, "children", true)));
      assertTrue(
          result.path("note").asText().startsWith("A File location, here or behind a Remote"),
          result.toString());
    }
    ServerLocation.CHILD.set(orders);
    JsonNode remote = json(tools().listExecutions(Map.of("location", "remote", "children", true)));
    assertEquals(List.of("orders"), texts(remote.path("executions"), "name"));
    assertFalse(remote.has("note"), remote.toString());

    assertEquals(List.of("customers"), listed(tools(), "location", "files", "children", true));
    assertEquals(
        "orders",
        json(tools().getExecution(Map.of("location", "files", "id", orders.getId())))
            .path("name")
            .asText());
    // Nobody asked for the children
    assertFalse(json(tools().listExecutions(Map.of("location", "files"))).has("note"));
  }

  private static Execution startedBy(String parentId, Execution execution) {
    execution.setParentId(parentId);
    return execution;
  }

  private static Execution action(Execution workflow, String name, int seconds) {
    Execution action = execution(ExecutionType.Action, name, null, seconds);
    action.setParentId(workflow.getId());
    return action;
  }

  @Test
  void onlyTheNewestOfManyChildrenAreReturned() throws Exception {
    Execution loop = pipeline("loop", 0);
    Execution nightly = execution(ExecutionType.Workflow, "nightly", null, 0);
    int started = McpExecutionTools.MAX_STARTED + 2;
    record(
        "local",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> {
          record(location, loop, finished(loop));
          for (int i = 0; i < started; i++) {
            Execution child = pipeline("child" + i, i + 1);
            child.setParentId(loop.getId());
            record(location, child, finished(child));
          }
          record(location, nightly, finished(nightly));
        });
    JsonNode result = json(tools().getExecution(Map.of("id", loop.getId(), "children", true)));
    assertEquals(started, result.path("startedTotal").asInt());
    assertEquals(McpExecutionTools.MAX_STARTED, result.path("started").size());
    assertEquals("child2", result.path("started").get(0).path("name").asText());

    result = json(tools().getExecution(Map.of("id", nightly.getId(), "children", true)));
    assertEquals(0, result.path("started").size());
    assertFalse(result.has("startedTotal"), result.toString());
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theLastLinesOfTheLogAreReturned(Location kind) throws Exception {
    Execution orders = pipeline("orders", 0);
    ExecutionState state = failed(orders, transformFailure(orders));
    state.setLoggingText(
        IntStream.range(0, 1000).mapToObj(i -> "line " + i).reduce("", (a, b) -> a + b + "\n"));
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> record(location, orders, state));

    McpExecutionTools tools = tools();
    JsonNode result = json(tools.getExecutionLog(Map.of("id", orders.getId())));
    assertEquals("orders", result.path("name").asText());
    assertEquals(1000, result.path("total").asInt());
    assertEquals(800, result.path("offset").asInt());
    assertEquals(200, result.path("lines").asInt());
    assertTrue(result.path("log").asText().startsWith("line 800\nline 801\n"));
    assertTrue(result.path("log").asText().endsWith("\nline 999"));
    assertFalse(result.has("note"), result.toString());

    result = json(tools.getExecutionLog(arguments("id", orders.getId(), "offset", 5, "limit", 2)));
    assertEquals(5, result.path("offset").asInt());
    assertEquals(2, result.path("lines").asInt());
    assertEquals("line 5\nline 6", result.path("log").asText());

    result = json(tools.getExecutionLog(arguments("id", orders.getId(), "offset", 5000)));
    assertEquals(1000, result.path("offset").asInt());
    assertEquals(0, result.path("lines").asInt());
    assertEquals("", result.path("log").asText());
  }

  @Test
  void aLogIsCutToWhatFits() throws Exception {
    Execution orders = pipeline("orders", 0);
    ExecutionState state = finished(orders);
    String line = StringUtils.repeat('x', McpExecutionTools.MAX_LINE_CHARACTERS + 1);
    state.setLoggingText(StringUtils.repeat(line + "\n", 60) + "the end");
    Execution silent = pipeline("silent", 0);
    record(
        "local",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> {
          record(location, orders, state);
          record(location, silent, null);
        });

    JsonNode result = json(tools().getExecutionLog(Map.of("id", orders.getId())));
    String log = result.path("log").asText();
    assertTrue(log.endsWith("x [cut off]\nthe end"), log);
    assertTrue(log.length() <= McpExecutionTools.MAX_LOG_CHARACTERS, () -> "" + log.length());
    int lines = result.path("lines").asInt();
    assertEquals(lines, log.lines().count());
    assertTrue(lines > 20 && lines < 61, () -> "" + lines);
    assertEquals(61 - lines, result.path("offset").asInt());

    // From an offset, the lines that follow on it are returned
    result = json(tools().getExecutionLog(arguments("id", orders.getId(), "offset", 0)));
    assertEquals(0, result.path("offset").asInt());
    assertTrue(result.path("lines").asInt() > 20, result.path("lines").toString());
    assertFalse(result.path("log").asText().contains("the end"));

    result = json(tools().getExecutionLog(Map.of("id", silent.getId())));
    assertEquals(0, result.path("total").asInt());
    assertEquals("", result.path("log").asText());
  }

  @Test
  void aLogShowsNoSecrets() throws Exception {
    variables.setVariable("DB_PASSWORD", SECRET);
    variables.setVariable("CUSTOMER_IBAN", ACCOUNT);
    variables.setVariable("CHECK_IBAN", "true");
    String encoded = Encr.encryptPasswordIfNotUsingVariables("another");
    Execution orders = pipeline("orders", 0);
    ExecutionState state = failed(orders, transformFailure(orders));
    state.setLoggingText(
        String.join(
            "\n",
            "Connecting to jdbc:postgresql://loader:hunter2hunter2@db.internal/sales",
            "Logged in with " + SECRET + " as " + encoded,
            "Transferring to " + ACCOUNT + " is true",
            "<password>plain</password> and api_key=0123456789"));
    record(
        "local",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> record(location, orders, state));

    JsonNode result = json(tools().getExecutionLog(Map.of("id", orders.getId())));
    // The message comes with the propose scope: its settings, without the login
    assertEquals("AUTHENTICATION", result.path("failure").path("category").asText());
    assertEquals(
        "Login of SELECT * FROM orders failed on jdbc:postgresql://********@db.internal/sales",
        result.path("failure").path("message").asText());
    assertEquals(
        String.join(
            "\n",
            "Connecting to jdbc:postgresql://********@db.internal/sales",
            "Logged in with ******** as ********",
            "Transferring to ******** is true",
            "<password>[redacted]</password> and api_key=********"),
        result.path("log").asText());
  }

  /** Executions of a file of the project, and as a container or server names it. */
  static Stream<String> namesOfAnExcludedFile() {
    return Stream.of(
        "${PROJECT_HOME}/archive/old.hpl",
        "/files/archive/old.hpl",
        "C:\\projects\\sales\\Archive\\old.hpl",
        "s3://bucket/sales/my%20archive/old.hpl",
        // A Hop server gets a package, which doesn't tell the folder
        "zip:file:///tmp/export_1234.zip!old.hpl",
        "");
  }

  @ParameterizedTest
  @MethodSource("namesOfAnExcludedFile")
  void theExecutionsOfAnExcludedFileAreNotServed(String filename) throws Exception {
    Execution old = execution(ExecutionType.Pipeline, "old", filename, 0);
    Execution served = pipeline("archive", 1);
    // In the project the whole path counts, not how it ends
    Execution nested =
        execution(
            ExecutionType.Pipeline, "nested", home.resolve("load/archive/new.hpl").toString(), 2);
    Execution elsewhere =
        execution(ExecutionType.Pipeline, "elsewhere", "/files/load/orders 100%.hpl", 3);
    Execution nightly =
        execution(ExecutionType.Workflow, "nightly", home.resolve("nightly.hwf").toString(), 4);
    Execution child = execution(ExecutionType.Pipeline, "child", filename, 5);
    child.setParentId(nightly.getId());
    ExecutionFailure action = new ExecutionFailure();
    action.setRun(run(nightly));
    action.setCategory(FailureCategory.AUTHENTICATION);
    action.setComponent(
        new FailureComponent(FailureComponent.KIND_ACTION, "Load", "PIPELINE", 0, "action-id"));
    action.setCausedBy(transformFailure(child));
    ExecutionFailure failure = new ExecutionFailure();
    failure.setRun(run(nightly));
    failure.setCausedBy(action);
    for (IExecutionInfoLocation in :
        List.of(
            new FileExecutionInfoLocation(tempDir.resolve("files").toString()),
            new WithoutFilesLocation(tempDir.resolve("without")))) {
      record(
          "local",
          in,
          location -> {
            for (Execution execution : List.of(old, served, nested, elsewhere)) {
              record(location, execution, finished(execution));
            }
            record(location, nightly, failed(nightly, failure));
            record(location, child, failed(child, transformFailure(child)));
          });

      McpExecutionTools tools = tools("(my )?archive/.*");
      assertEquals(
          List.of("archive", "elsewhere", "nested", "nightly"),
          listed(tools).stream().sorted().toList());
      assertEquals(5, listed(tools()).size());
      for (Execution refused : List.of(old, child)) {
        for (String message :
            List.of(
                refused(() -> tools.getExecution(Map.of("id", refused.getId()))),
                refused(() -> tools.getExecutionLog(Map.of("id", refused.getId()))))) {
          assertTrue(message.contains("the MCP configuration excludes"), message);
        }
      }
      // Its parent doesn't tell what is in the file either
      JsonNode result = json(tools.getExecution(Map.of("id", nightly.getId(), "children", true)));
      assertEquals(0, result.path("started").size(), result.toString());
      assertEquals("Load", result.path("failure").path("component").path("name").asText());
      assertEquals(nightly.getId(), result.path("failure").path("executionId").asText());
    }
  }

  @Test
  void thePathIsOnlyThatOfAFileOfTheProject() throws Exception {
    List<String> names =
        List.of(
            home.resolve("load/orders.hpl").toString(),
            home.resolve("load/orders.hpl").toUri().toString(),
            "${PROJECT_HOME}/load/../load/orders.hpl",
            "${PROJECT_HOME}/../orders.hpl",
            home + "-2/orders.hpl",
            "/files/load/orders.hpl",
            "sftp://localhost:1/project/orders.hpl",
            "nosuchscheme://orders.hpl",
            "orders 100%.hpl");
    record(
        "local",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> {
          for (int i = 0; i < names.size(); i++) {
            Execution execution = execution(ExecutionType.Pipeline, "" + i, names.get(i), i);
            record(location, execution, finished(execution));
          }
        });
    JsonNode executions = json(tools().listExecutions(Map.of())).path("executions");
    assertEquals(names.size(), executions.size());
    for (JsonNode execution : executions) {
      int i = execution.path("name").asInt();
      assertEquals(
          i < 3 ? "load/orders.hpl" : null, execution.path("path").asText(null), names.get(i));
    }
    // The other names aren't served: they are folders of a machine
    assertFalse(executions.toString().contains("/files/"), executions.toString());
  }

  @ParameterizedTest
  @EnumSource(Location.class)
  void theExecutionsOfAnotherProjectAreNotThere(Location kind) throws Exception {
    Execution ours = pipeline("ours", 0);
    ours.setProjectId("sales");
    Execution theirs = pipeline("theirs", 1);
    theirs.setProjectId("hr");
    Execution unknown = pipeline("unknown", 2);
    Execution child = pipeline("child", 3);
    child.setProjectId("hr");
    child.setParentId(ours.getId());
    record(
        "local",
        kind.in(tempDir.resolve("executions")),
        location -> {
          for (Execution execution : List.of(ours, theirs, unknown, child)) {
            record(location, execution, finished(execution));
          }
        });

    // Without a project id, Hop doesn't tell the projects of a location apart
    assertEquals(3, listed(tools()).size());

    variables.setVariable(Execution.VARIABLE_HOP_PROJECT_ID, "sales");
    assertEquals(List.of("ours", "unknown"), listed(tools()).stream().sorted().toList());
    assertTrue(
        refused(() -> tools().getExecution(Map.of("id", theirs.getId())))
            .startsWith("There is no execution of a pipeline or workflow with id '"));
    assertTrue(
        refused(() -> tools().getExecutionLog(Map.of("id", theirs.getId())))
            .startsWith("There is no execution of a pipeline or workflow with id '"));
    JsonNode result = json(tools().getExecution(Map.of("id", ours.getId(), "children", true)));
    assertEquals(0, result.path("started").size(), result.toString());
  }

  @Test
  void theLocationIsOneOfTheProject() throws Exception {
    assertTrue(
        refused(() -> tools().listExecutions(Map.of()))
            .startsWith("The project has no execution information location"));

    Execution orders = pipeline("orders", 0);
    record(
        "local",
        Location.FILES.in(tempDir.resolve("local")),
        location -> record(location, orders, finished(orders)));
    assertEquals(List.of("orders"), listed(tools()));
    assertEquals(
        "There is no execution information location '../local'; the project has: local",
        refused(() -> tools().listExecutions(Map.of("location", "../local"))));

    location("archive", Location.CACHING.in(tempDir.resolve("archive")));
    assertEquals(
        "'location' is required, as the project has more than one: archive, local",
        refused(() -> tools().listExecutions(Map.of())));
    assertEquals(List.of("orders"), listed(tools(), "location", "local"));
    assertEquals(List.of(), listed(tools(), "location", "archive"));
    assertTrue(
        refused(() -> tools().getExecution(Map.of("id", orders.getId(), "location", "archive")))
            .endsWith("in execution information location 'archive'"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"../local", "..", "a/b", "a\\b", "*", "a b", "%2e%2e", "' OR '1'='1"})
  void anIdIsNoPathOrQuery(String id) throws Exception {
    location("local", Location.FILES.in(tempDir.resolve("executions")));
    assertEquals(
        "'" + id + "' is not the id of an execution",
        refused(() -> tools().getExecution(Map.of("id", id))));
    assertEquals(
        "'" + id + "' is not the id of an execution",
        refused(() -> tools().getExecutionLog(Map.of("id", id))));
  }

  @Test
  void anErrorOfTheLocationShowsNoneOfItsSettings() throws Exception {
    // No such server: Hop says so with the settings of the location
    RemoteExecutionInfoLocation remote = new RemoteExecutionInfoLocation();
    remote.setPluginId("remote-location");
    remote.setServerName("internal-server");
    remote.setLocationName("internal-location");
    location("remote", remote);
    String message = refused(() -> tools().listExecutions(Map.of()));
    assertEquals(
        "Unable to read execution information location 'remote' [UNKNOWN]: the log of this server"
            + " says why",
        message);

    // A folder that can't be read
    CachingFileExecutionInfoLocation unresolved = new CachingFileExecutionInfoLocation();
    unresolved.setRootFolder("${INTERNAL_FOLDER}/executions");
    location("unresolved", unresolved);
    message =
        refused(
            () ->
                tools()
                    .getExecution(
                        Map.of("location", "unresolved", "id", UUID.randomUUID().toString())));
    assertFalse(message.contains("INTERNAL_FOLDER"), message);
  }

  /** Hop empties the file of a state before it writes the next one. */
  @Test
  void aLocationIsReadAgainWhileHopWritesToIt() throws Exception {
    Execution orders = pipeline("orders", 0);
    record(
        "local",
        Location.FILES.in(tempDir.resolve("executions")),
        location -> record(location, orders, finished(orders)));
    Path state;
    try (Stream<Path> files = Files.walk(tempDir.resolve("executions"))) {
      state = files.filter(file -> file.endsWith("state.json")).findFirst().orElseThrow();
    }
    String written = Files.readString(state);
    Files.writeString(state, "");
    CompletableFuture<Void> hop = soon(() -> Files.writeString(state, written));
    assertEquals(List.of("orders"), listed(tools()));
    hop.get();

    // One that stays that way is an error
    Files.writeString(state, "{");
    assertTrue(
        refused(() -> tools().listExecutions(Map.of()))
            .startsWith("Unable to read execution information location 'local'"));
  }

  /** Hop deletes the file of an execution before it puts the next one there. */
  @Test
  void anExecutionIsLookedUpAgainWhileHopSavesIt() throws Exception {
    Execution orders = pipeline("orders", 0);
    Path folder = tempDir.resolve("executions");
    record(
        "local",
        Location.CACHING.in(folder),
        location -> record(location, orders, finished(orders)));
    Path file = folder.resolve(orders.getId() + ".json");
    Path next = folder.resolve("next");
    Files.move(file, next);
    CompletableFuture<Void> hop = soon(() -> Files.move(next, file));
    JsonNode result = json(tools().getExecution(Map.of("id", orders.getId())));
    assertEquals("Finished", result.path("status").asText(), result.toString());
    hop.get();
  }

  private static CompletableFuture<Void> soon(Executable action) {
    return CompletableFuture.runAsync(
        () -> assertDoesNotThrow(action),
        CompletableFuture.delayedExecutor(150, TimeUnit.MILLISECONDS));
  }

  /** As a location on a server that hangs: it answers the call that asked first once others did. */
  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void aLocationThatDoesntAnswerHoldsUpNoOtherCall() throws Exception {
    metadataProvider = new MemoryMetadataProvider();
    Execution orders = pipeline("orders", 0);
    record(
        "local",
        Location.CACHING.in(tempDir.resolve("local")),
        location -> record(location, orders, finished(orders)));
    location("slow", new SlowLocation(tempDir.resolve("slow")));

    SyncToolSpecification tool =
        tools().readSpecifications(new McpStdioServer().getJsonMapper()).get(0);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<CallToolResult> slow =
          executor.submit(
              () ->
                  tool.callHandler()
                      .apply(null, new CallToolRequest("any", Map.of("location", "slow"))));
      assertTrue(SlowLocation.ASKED.await(30, TimeUnit.SECONDS));
      // Neither for another location, nor for the same one
      CallToolResult other =
          tool.callHandler().apply(null, new CallToolRequest("any", Map.of("location", "local")));
      assertFalse(Boolean.TRUE.equals(other.isError()), other.toString());
      assertEquals(List.of(), listed(tools(), "location", "slow", "text", "x"));
      assertFalse(slow.isDone());
      SlowLocation.ANSWER.countDown();
      assertFalse(Boolean.TRUE.equals(slow.get(30, TimeUnit.SECONDS).isError()));
    } finally {
      SlowLocation.ANSWER.countDown();
      executor.shutdownNow();
    }
  }

  /** What Hop records of a pipeline that it runs, read as a client gets it. */
  @Test
  void aPipelineThatRanIsServed() throws Exception {
    MemoryMetadataProvider memory = new MemoryMetadataProvider();
    metadataProvider = memory;
    location("local", Location.CACHING.in(tempDir.resolve("executions")));
    variables.setVariable("DB_PASSWORD", SECRET);

    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("orders");
    pipelineMeta.setFilename(home.resolve("load/orders.hpl").toString());
    pipelineMeta.addTransform(new TransformMeta("Read orders", new FailingMeta()));
    LocalPipelineEngine pipeline = new LocalPipelineEngine(pipelineMeta);
    pipeline.copyFrom(variables);
    pipeline.setMetadataProvider(memory);
    pipeline.getPipelineRunConfiguration().setExecutionInfoLocationName("local");
    pipeline.prepareExecution();
    pipeline.startThreads();
    pipeline.waitUntilFinished();

    JsonNode listed = json(tools().listExecutions(Map.of("status", "failed"))).path("executions");
    assertEquals(1, listed.size(), listed.toString());
    assertEquals(pipeline.getLogChannelId(), listed.get(0).path("id").asText());
    assertEquals("load/orders.hpl", listed.get(0).path("path").asText());

    JsonNode execution = json(tools().getExecution(Map.of("id", pipeline.getLogChannelId())));
    JsonNode failure = execution.path("failure");
    assertEquals("AUTHENTICATION", failure.path("category").asText(), execution.toString());
    assertEquals("Read orders", failure.path("component").path("name").asText());
    assertEquals("McpTestFailingTransform", failure.path("component").path("pluginId").asText());
    assertEquals("28P01", failure.path("sqlState").asText());
    assertEquals(pipeline.getLogChannelId(), failure.path("executionId").asText());
    assertEquals("Read orders", execution.path("transforms").get(0).path("name").asText());
    assertEquals(1, execution.path("transforms").get(0).path("metrics").path("Errors").asInt());
    assertFalse(execution.toString().contains("SELECT"), execution.toString());

    JsonNode log = json(tools().getExecutionLog(Map.of("id", pipeline.getLogChannelId())));
    assertEquals(failure.path("component"), log.path("failure").path("component"));
    assertTrue(
        log.path("failure").path("message").asText().startsWith("Login of SELECT * FROM orders"),
        log.toString());
    assertTrue(log.path("log").asText().contains("SELECT * FROM orders"), log.toString());
    assertFalse(log.toString().contains(SECRET), log.toString());
    assertNull(log.get("note"));
  }

  @Test
  void theToolsAreOnlyOfferedInAProject() throws Exception {
    McpRedactor redactor = new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS);
    McpStdioServer server = new McpStdioServer();
    McpValidateTools validateTools =
        new McpValidateTools(home.toString(), null, variables, metadataProvider, redactor);
    for (McpReadTools without :
        Arrays.asList(
            new McpReadTools(null, null, redactor, metadataProvider, null),
            new McpReadTools(null, "sales", redactor, null, validateTools))) {
      assertFalse(
          names(without.specifications(server.getJsonMapper()))
              .contains(McpExecutionTools.LIST_EXECUTIONS));
    }
    var read =
        new McpReadTools(null, "sales", redactor, metadataProvider, validateTools)
            .specifications(server.getJsonMapper());
    assertTrue(
        names(read)
            .containsAll(
                List.of(McpExecutionTools.LIST_EXECUTIONS, McpExecutionTools.GET_EXECUTION)));
    // The log is only for the propose scope
    assertFalse(names(read).contains(McpExecutionTools.GET_EXECUTION_LOG));
    assertFalse(
        McpStdioServer.instructions("sales", read)
            .contains(" get_execution_log gives the message"));
    assertTrue(McpStdioServer.instructions("sales", read).contains(" list_executions lists"));
  }

  private static List<String> names(List<SyncToolSpecification> tools) {
    return tools.stream().map(tool -> tool.tool().name()).toList();
  }
}
