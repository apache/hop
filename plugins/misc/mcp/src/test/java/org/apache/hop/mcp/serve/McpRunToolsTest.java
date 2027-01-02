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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.IExecutionInfoLocation;
import org.apache.hop.execution.caching.CacheEntry;
import org.apache.hop.execution.caching.CachingFileExecutionInfoLocation;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPlugin;
import org.apache.hop.execution.plugin.ExecutionInfoLocationPluginType;
import org.apache.hop.execution.remote.RemoteExecutionInfoLocation;
import org.apache.hop.mcp.McpTestEnvironment;
import org.apache.hop.mcp.config.McpConfiguration;
import org.apache.hop.mcp.harvest.McpHarvester;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.json.JsonMetadataProvider;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.config.PipelineRunConfiguration;
import org.apache.hop.pipeline.engines.local.LocalPipelineRunConfiguration;
import org.apache.hop.pipeline.engines.remote.RemotePipelineRunConfiguration;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.workflow.WorkflowHopMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.actions.start.ActionStart;
import org.apache.hop.workflow.config.WorkflowRunConfiguration;
import org.apache.hop.workflow.engines.local.LocalWorkflowRunConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

/** Runs pipelines and workflows of a project with the engines of Hop itself. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class McpRunToolsTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @TempDir Path tempDir;

  private Path home;
  private IVariables variables;
  private IHopMetadataProvider metadataProvider;
  private McpRunTools tools;

  /** Logs the parameter DAY and the variable REGION, and ends. */
  @Transform(id = "McpTestSays", name = "MCP test says")
  public static class SaysMeta extends BaseTransformMeta<Says, SaysData> {}

  public static class SaysData extends BaseTransformData {}

  public static class Says extends BaseTransform<SaysMeta, SaysData> {
    static final List<String> SAID = new CopyOnWriteArrayList<>();

    public Says(
        TransformMeta transformMeta,
        SaysMeta meta,
        SaysData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() throws HopException {
      SAID.add(resolve("${DAY} ${REGION}"));
      if ("broken".equals(getVariable("DAY"))) {
        throw new HopException("No such day");
      }
      setOutputDone();
      return false;
    }
  }

  /** Goes on until it is stopped. */
  @Transform(id = "McpTestEndless", name = "MCP test endless")
  public static class EndlessMeta extends BaseTransformMeta<Endless, EndlessData> {}

  public static class EndlessData extends BaseTransformData {}

  public static class Endless extends BaseTransform<EndlessMeta, EndlessData> {
    public Endless(
        TransformMeta transformMeta,
        EndlessMeta meta,
        EndlessData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean processRow() {
      pause();
      return !isStopped();
    }
  }

  /** Gets ready only when {@link #READY} says so, as one that waits for a database. */
  @Transform(id = "McpTestSlow", name = "MCP test slow")
  public static class SlowMeta extends BaseTransformMeta<Slow, SlowData> {}

  public static class SlowData extends BaseTransformData {}

  public static class Slow extends BaseTransform<SlowMeta, SlowData> {
    private static volatile CountDownLatch ready = new CountDownLatch(0);

    public Slow(
        TransformMeta transformMeta,
        SlowMeta meta,
        SlowData data,
        int copyNr,
        PipelineMeta pipelineMeta,
        Pipeline pipeline) {
      super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
    }

    @Override
    public boolean init() {
      try {
        return ready.await(30, TimeUnit.SECONDS) && super.init();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }

    @Override
    public boolean processRow() {
      pause();
      return !isStopped();
    }
  }

  @Action(id = "McpTestEndlessAction", name = "MCP test endless action")
  public static class EndlessAction extends ActionBase implements IAction {
    public EndlessAction() {
      super("", "", "McpTestEndlessAction");
    }

    @Override
    public Result execute(Result previousResult, int nr) {
      while (!getParentWorkflow().isStopped()) {
        pause();
      }
      previousResult.setResult(true);
      return previousResult;
    }
  }

  /**
   * A location on a full disk, one that shows late what it saves, as a search engine does, or one
   * on a server that doesn't answer.
   */
  @ExecutionInfoLocationPlugin(id = "McpTestLocation", name = "MCP test", description = "")
  public static class TestLocation extends CachingFileExecutionInfoLocation {
    private static boolean isFull;
    private static volatile long showsFrom;
    private static CountDownLatch answers = new CountDownLatch(0);

    public TestLocation() {}

    private TestLocation(TestLocation location) {
      super(location);
    }

    @Override
    public String getPluginId() {
      return "McpTestLocation";
    }

    @Override
    public TestLocation clone() {
      return new TestLocation(this);
    }

    @Override
    protected void persistCacheEntry(CacheEntry cacheEntry) throws HopException {
      if (isFull) {
        throw new HopException("No space left on device");
      }
      super.persistCacheEntry(cacheEntry);
    }

    @Override
    public synchronized Execution getExecution(String executionId) throws HopException {
      try {
        answers.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return System.nanoTime() - showsFrom < 0 ? null : super.getExecution(executionId);
    }
  }

  private static void pause() {
    try {
      Thread.sleep(10);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @BeforeAll
  static void beforeAll() throws HopException {
    McpTestEnvironment.init();
    TransformPluginType.getInstance().registerClassPathPlugin(SaysMeta.class);
    TransformPluginType.getInstance().registerClassPathPlugin(EndlessMeta.class);
    TransformPluginType.getInstance().registerClassPathPlugin(SlowMeta.class);
    ActionPluginType.getInstance().registerClassPathPlugin(EndlessAction.class);
    ExecutionInfoLocationPluginType.getInstance().registerClassPathPlugin(TestLocation.class);
  }

  @BeforeEach
  void setUp() throws Exception {
    home = Files.createDirectories(tempDir.resolve("project"));
    variables = new Variables();
    variables.setVariable(McpHarvester.VARIABLE_PROJECT_HOME, home.toString());
    variables.setVariable("REGION", "north");
    metadataProvider =
        new JsonMetadataProvider(Encr.getEncoder(), home.resolve("metadata").toString(), variables);
    location(new CachingFileExecutionInfoLocation(), "executions");
    pipelineRunConfiguration("local", null, false);
    pipelineRunConfiguration("recorded", "audit", true);
    pipelineRunConfiguration("lost", "gone", false);
    metadataProvider
        .getSerializer(PipelineRunConfiguration.class)
        .save(
            new PipelineRunConfiguration(
                "remote",
                null,
                "audit",
                new ArrayList<>(),
                new RemotePipelineRunConfiguration(),
                null,
                false));
    metadataProvider
        .getSerializer(WorkflowRunConfiguration.class)
        .save(
            new WorkflowRunConfiguration(
                "recorded", null, "audit", new LocalWorkflowRunConfiguration(), true));

    pipeline("says.hpl", "McpTestSays", new SaysMeta());
    pipeline("endless.hpl", "McpTestEndless", new EndlessMeta());
    pipeline("slow.hpl", "McpTestSlow", new SlowMeta());
    pipeline("archive/old.hpl", "McpTestSays", new SaysMeta());
    workflow("endless.hwf");
    Says.SAID.clear();
    Slow.ready = new CountDownLatch(0);
    tools = tools(McpRunTools.START_WAIT);
  }

  @AfterEach
  void tearDown() {
    Slow.ready.countDown();
    tools.close();
  }

  private McpRunTools tools(Duration startWait) {
    return new McpRunTools(
        home.toString(),
        Pattern.compile("archive/.*"),
        variables,
        metadataProvider,
        new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS),
        LogChannel.GENERAL,
        startWait);
  }

  /** The location of the run configurations that can be used. */
  private void location(CachingFileExecutionInfoLocation location, String folder)
      throws HopException {
    location.setRootFolder(tempDir.resolve(folder).toString());
    location(location);
  }

  private void location(IExecutionInfoLocation location) throws HopException {
    metadataProvider
        .getSerializer(ExecutionInfoLocation.class)
        .save(new ExecutionInfoLocation("audit", null, "100", "200", null, null, location));
  }

  private void pipelineRunConfiguration(String name, String location, boolean isDefault)
      throws HopException {
    metadataProvider
        .getSerializer(PipelineRunConfiguration.class)
        .save(
            new PipelineRunConfiguration(
                name,
                null,
                location,
                new ArrayList<>(),
                new LocalPipelineRunConfiguration(),
                null,
                isDefault));
  }

  private void pipeline(String path, String pluginId, ITransformMeta transform) throws Exception {
    PipelineMeta meta = new PipelineMeta();
    meta.setName(path.replaceFirst(".*/", "").replace(".hpl", ""));
    meta.addParameterDefinition("DAY", "monday", "The day to load");
    meta.addTransform(new TransformMeta(pluginId, "Do it", transform));
    write(path, meta.getXml(variables));
  }

  private void workflow(String path) throws Exception {
    WorkflowMeta meta = new WorkflowMeta();
    meta.setName("endless");
    ActionMeta start = new ActionMeta(new ActionStart("Start"));
    EndlessAction action = new EndlessAction();
    action.setName("Go on");
    ActionMeta endless = new ActionMeta(action);
    meta.addAction(start);
    meta.addAction(endless);
    meta.addWorkflowHop(new WorkflowHopMeta(start, endless));
    write(path, meta.getXml(variables));
  }

  private void write(String path, String xml) throws Exception {
    Path file = home.resolve(path);
    Files.createDirectories(file.getParent());
    Files.writeString(file, xml, StandardCharsets.UTF_8);
  }

  private JsonNode start(Object... arguments) throws Exception {
    return start(tools, arguments);
  }

  private static JsonNode start(McpRunTools tools, Object... arguments) throws Exception {
    return JSON.valueToTree(tools.startExecution(arguments(arguments)));
  }

  private static Map<String, Object> arguments(Object... keysAndValues) {
    Map<String, Object> arguments = new HashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      arguments.put(keysAndValues[i].toString(), keysAndValues[i + 1]);
    }
    return arguments;
  }

  /** What get_execution tells once the execution has ended. */
  private JsonNode ended(JsonNode started) throws Exception {
    McpExecutionTools executions =
        new McpExecutionTools(
            home.toString(),
            null,
            variables,
            metadataProvider,
            new McpRedactor(McpConfiguration.DEFAULT_REDACT_PATTERNS));
    Map<String, Object> id = Map.of("id", started.path("id").asText());
    JsonNode execution;
    do {
      pause();
      execution = JSON.valueToTree(executions.getExecution(id));
    } while (!execution.has("endedAt"));
    return execution;
  }

  private static String refused(Executable call) {
    return assertThrows(Exception.class, call).getMessage().trim();
  }

  @Test
  void aPipelineRunsAndTellsHowItWent() throws Exception {
    JsonNode started = start("path", "says.hpl");
    assertEquals("audit", started.path("location").asText());
    assertEquals("pipeline", started.path("type").asText());
    assertEquals("says.hpl", started.path("path").asText());
    // The default one
    assertEquals("recorded", started.path("runConfiguration").asText());

    JsonNode execution = ended(started);
    assertEquals("Finished", execution.path("status").asText(), execution.toString());
    assertEquals("says.hpl", execution.path("path").asText());
    assertEquals("recorded", execution.path("runConfiguration").asText());
    assertEquals(List.of("monday north"), Says.SAID);
  }

  @Test
  void aParameterGetsTheValueAskedFor() throws Exception {
    ended(start("path", "says.hpl", "parameters", Map.of("DAY", "sunday")));
    assertEquals(List.of("sunday north"), Says.SAID);
    // The next one has its default again
    ended(start("path", "says.hpl"));
    assertEquals(List.of("sunday north", "monday north"), Says.SAID);

    assertEquals(
        "Nothing was started: the file declares no parameter 'REGION', only: DAY",
        refused(() -> start("path", "says.hpl", "parameters", Map.of("REGION", "south"))));
    assertTrue(
        refused(() -> start("path", "says.hpl", "parameters", Map.of("DAY", "[redacted]")))
            .startsWith("Nothing was started: a parameter holds [redacted]"));
    assertTrue(
        refused(() -> start("path", "says.hpl", "parameters", "DAY=sunday"))
            .startsWith("Nothing was started: 'parameters' has to be an object"));
    assertEquals(2, Says.SAID.size());
  }

  @Test
  void aPipelineThatFailsTellsWhy() throws Exception {
    JsonNode execution = ended(start("path", "says.hpl", "parameters", Map.of("DAY", "broken")));
    assertTrue(execution.path("failed").asBoolean(), execution.toString());
    assertEquals("Do it", execution.path("failure").path("component").path("name").asText());
  }

  @Test
  void aWorkflowRunsUntilItIsStopped() throws Exception {
    JsonNode started = start("path", "endless.hwf", "runConfiguration", "recorded");
    assertEquals("workflow", started.path("type").asText());
    assertTrue(started.path("running").asBoolean(), started.toString());

    String id = started.path("id").asText();
    assertEquals(Map.of("id", id, "running", false), tools.stopExecution(Map.of("id", id)));
    JsonNode execution = ended(started);
    assertEquals("Stopped", execution.path("status").asText(), execution.toString());
    // Nothing started it, so list_executions finds it
    assertFalse(execution.has("parentId"), execution.toString());
    assertTrue(
        refused(() -> tools.stopExecution(Map.of("id", id)))
            .startsWith("You have no execution running with id '" + id + "'"));
  }

  @Test
  void aPipelineRunsUntilItIsStopped() throws Exception {
    JsonNode started = start("path", "endless.hpl");
    assertTrue(started.path("running").asBoolean(), started.toString());
    String id = started.path("id").asText();
    assertEquals(Map.of("id", id, "running", false), tools.stopExecution(Map.of("id", id)));
    // What Hop calls a pipeline that was stopped
    assertEquals("Finished", ended(started).path("status").asText());
  }

  @Test
  void aStopWhileThePipelineGetsReadyHolds() throws Exception {
    Slow.ready = new CountDownLatch(1);
    McpRunTools impatient = tools(Duration.ofMillis(300));
    JsonNode started = start(impatient, "path", "slow.hpl");
    assertTrue(started.path("running").asBoolean(), started.toString());
    assertTrue(started.path("note").asText().startsWith("It is still getting ready"));

    Thread releases =
        new Thread(
            () -> {
              pause();
              Slow.ready.countDown();
            });
    releases.start();
    String id = started.path("id").asText();
    assertEquals(Map.of("id", id, "running", false), impatient.stopExecution(Map.of("id", id)));
    assertEquals("Finished", ended(started).path("status").asText());
  }

  @Test
  void theRunConfigurationHasToTellHowItWent() {
    String usable = ". These can be used: recorded";
    assertEquals(
        "Nothing was started: pipeline run configuration 'local' names no execution information"
            + " location, so nothing would tell how it went"
            + usable,
        refused(() -> start("path", "says.hpl", "runConfiguration", "local")));
    assertEquals(
        "Nothing was started: pipeline run configuration 'lost' names an execution information"
            + " location that doesn't exist, 'gone'"
            + usable,
        refused(() -> start("path", "says.hpl", "runConfiguration", "lost")));
    assertEquals(
        "Nothing was started: pipeline run configuration 'remote' doesn't use the local engine of"
            + " Hop"
            + usable,
        refused(() -> start("path", "says.hpl", "runConfiguration", "remote")));
    assertEquals(
        "Nothing was started: the project has no pipeline run configuration 'other'" + usable,
        refused(() -> start("path", "says.hpl", "runConfiguration", "other")));
    assertEquals(List.of(), Says.SAID);
  }

  /** As one for Beam or Spark, in a Hop without that plugin. */
  @Test
  void aRunConfigurationThatCantBeLoadedSaysSo() throws Exception {
    write(
        "metadata/pipeline-run-configuration/beam.json",
        "{\"name\": \"beam\", \"engineRunConfiguration\": {\"NoSuchEngine\": {}}}");
    String refused = refused(() -> start("path", "says.hpl", "runConfiguration", "beam"));
    assertTrue(refused.contains("NoSuchEngine"), refused);
    assertEquals("Finished", ended(start("path", "says.hpl")).path("status").asText());
  }

  @Test
  void nothingIsStartedWhenItsLocationCantBeRead() throws Exception {
    Files.writeString(tempDir.resolve("file"), "");
    location(new CachingFileExecutionInfoLocation(), "file/executions");
    assertNothingIsStarted("UNKNOWN");

    // This one can be opened: it only connects to its server when it is used
    metadataProvider
        .getSerializer(HopServerMeta.class)
        .save(new HopServerMeta("gone", "127.0.0.1", "1", "cluster", "cluster"));
    RemoteExecutionInfoLocation remote = new RemoteExecutionInfoLocation();
    remote.setServerName("gone");
    remote.setLocationName("audit");
    location(remote);
    assertNothingIsStarted("CONNECTIVITY");
  }

  private void assertNothingIsStarted(String category) {
    for (String path : List.of("says.hpl", "endless.hwf")) {
      assertEquals(
          "Nothing was started: Unable to read execution information location 'audit' ["
              + category
              + "]: the log of this server says why",
          refused(() -> start("path", path)));
    }
    assertEquals(List.of(), Says.SAID);
  }

  @Test
  void aLocationThatDoesntAnswerIsntWaitedForLong() throws Exception {
    location(new TestLocation(), "executions");
    TestLocation.answers = new CountDownLatch(1);
    try (McpRunTools impatient = tools(Duration.ofMillis(300))) {
      assertEquals(
          "Nothing was started: Execution information location 'audit' didn't answer within 0"
              + " seconds",
          refused(() -> start(impatient, "path", "endless.hwf")));
    } finally {
      TestLocation.answers.countDown();
    }
  }

  /** Hop ends a pipeline that it can't record, and goes on with a workflow. */
  @Test
  void whatItsLocationDoesntShowSaysSo() throws Exception {
    TestLocation.isFull = true;
    location(new TestLocation(), "executions");
    for (String path : List.of("endless.hpl", "endless.hwf")) {
      JsonNode started = start("path", path);
      assertEquals("endless.hwf".equals(path), started.path("running").asBoolean(), path);
      String note = started.path("note").asText();
      assertTrue(note.startsWith("Execution information location 'audit' doesn't show it."), note);
      if (started.path("running").asBoolean()) {
        Map<String, Object> stopped =
            tools.stopExecution(Map.of("id", started.path("id").asText()));
        assertEquals(false, stopped.get("running"), stopped.toString());
      }
    }
  }

  @Test
  void itsLocationCanTakeASecondToShowIt() throws Exception {
    TestLocation.isFull = false;
    TestLocation.showsFrom = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
    location(new TestLocation(), "executions");
    JsonNode started = start("path", "says.hpl");
    assertTrue(started.path("note").isMissingNode(), started.toString());
    assertTrue(System.nanoTime() - TestLocation.showsFrom >= 0);
  }

  @Test
  void withoutADefaultTheRunConfigurationIsRequired() throws Exception {
    pipelineRunConfiguration("recorded", "audit", false);
    assertEquals(
        "Nothing was started: 'runConfiguration' is required, as the project has no default one."
            + " These can be used: recorded",
        refused(() -> start("path", "says.hpl")));
    pipelineRunConfiguration("recorded", null, false);
    assertTrue(
        refused(() -> start("path", "says.hpl"))
            .endsWith(
                "The project has no pipeline run configuration that can be used: one that uses the"
                    + " local engine and names an execution information location"));
  }

  @Test
  void onlyAFileOfTheProjectIsStarted() {
    assertEquals(
        "Nothing was started: the project has no file 'none.hpl'",
        refused(() -> start("path", "none.hpl")));
    assertEquals(
        "Nothing was started: 'notes.txt' is no pipeline (.hpl) or workflow (.hwf)",
        refused(() -> start("path", "notes.txt")));
    for (String path :
        List.of(
            "archive/old.hpl", "ARCHIVE/old.hpl", "../says.hpl", "/says.hpl", ".hidden/a.hpl")) {
      assertNotEquals("", refused(() -> start("path", path)), path);
    }
    assertEquals(List.of(), Says.SAID);
  }

  @Test
  void aCallerHasAFewAtTheSameTime() throws Exception {
    List<String> ids = new ArrayList<>();
    for (int i = 0; i < McpRuns.MAX_RUNNING; i++) {
      ids.add(start("path", "endless.hpl").path("id").asText());
    }
    String message = refused(() -> start("path", "says.hpl"));
    assertTrue(message.startsWith("Nothing was started: you have 4 executions running"), message);
    ids.forEach(id -> assertTrue(message.contains(id), message));
    // Another caller isn't held up by them
    ended(start(tools.forOwner("alice"), "path", "says.hpl"));

    tools.stopExecution(Map.of("id", ids.get(0)));
    ended(start("path", "says.hpl"));
  }

  @Test
  void aCallerStopsOnlyWhatItStarted() throws Exception {
    McpRunTools alice = tools.forOwner("alice");
    String id = start(alice, "path", "endless.hpl").path("id").asText();
    for (McpRunTools other : List.of(tools, tools.forOwner("bob"))) {
      assertTrue(
          refused(() -> other.stopExecution(Map.of("id", id)))
              .startsWith("You have no execution running with id"));
    }
    assertEquals(false, alice.stopExecution(Map.of("id", id)).get("running"));
  }

  @Test
  void theEndOfTheServerStopsEverything() throws Exception {
    JsonNode pipeline = start("path", "endless.hpl");
    JsonNode workflow = start(tools.forOwner("alice"), "path", "endless.hwf");
    tools.close();
    assertEquals("Finished", ended(pipeline).path("status").asText());
    assertEquals("Stopped", ended(workflow).path("status").asText());
    assertEquals(
        "Nothing was started: this server is ending", refused(() -> start("path", "says.hpl")));
    // Closed twice, such as by a signal while it ends
    tools.close();
  }

  /** The engines of Hop, but for what they do. */
  private static final class Hanging implements McpRuns.Engine {
    private final CountDownLatch end = new CountDownLatch(1);

    @Override
    public String id() {
      return null;
    }

    @Override
    public void run() throws HopException {
      try {
        end.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public boolean isRecorded() {
      return false;
    }

    @Override
    public void stop() {
      throw new IllegalStateException("It doesn't listen");
    }
  }

  @Test
  void whatDoesntStopHoldsUpTheEndOnlyForAMoment() throws Exception {
    McpRuns runs = new McpRuns(LogChannel.GENERAL, Duration.ofMillis(200));
    Hanging hanging = new Hanging();
    McpRuns.Run run = runs.start(null, "pipeline 'hangs.hpl'", hanging);
    assertFalse(run.awaitRecorded(Duration.ofMillis(50)));
    assertNull(run.id());
    long before = System.nanoTime();
    runs.close();
    assertTrue(Duration.ofNanos(System.nanoTime() - before).toSeconds() < 5);
    assertFalse(run.hasEnded());
    hanging.end.countDown();
    assertTrue(run.awaitEnd(Duration.ofSeconds(10)));
  }

  @Test
  void theServerHasAMostOfAllCallers() throws Exception {
    McpRuns runs = new McpRuns(LogChannel.GENERAL, Duration.ofMillis(10));
    List<Hanging> all = new ArrayList<>();
    for (int i = 0; i < McpRuns.MAX_TOTAL; i++) {
      Hanging hanging = new Hanging();
      all.add(hanging);
      runs.start("caller " + i, "pipeline 'hangs.hpl'", hanging);
    }
    assertEquals(
        "Nothing was started: this server runs 16 executions, the most it can. Try again later",
        refused(() -> runs.start("one more", "pipeline 'hangs.hpl'", new Hanging())));
    all.forEach(hanging -> hanging.end.countDown());
  }
}
