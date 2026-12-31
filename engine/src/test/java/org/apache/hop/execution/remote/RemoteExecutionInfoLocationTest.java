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

package org.apache.hop.execution.remote;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionInfoLocation;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.LastPeriod;
import org.apache.hop.execution.caching.CachingFileExecutionInfoLocation;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.www.HopServerConfig;
import org.apache.hop.www.PipelineMap;
import org.apache.hop.www.RemoteHopServer;
import org.apache.hop.www.WebServer;
import org.apache.hop.www.WorkflowMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** Lists the executions a Hop server recorded in a folder, by asking that server. */
@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class RemoteExecutionInfoLocationTest {
  private static final String HOST_NAME = "localhost";

  @TempDir static Path folder;

  private static WebServer webServer;
  private static int port;

  private Asked server;
  private RemoteExecutionInfoLocation location;

  /** Tells what the server was asked. */
  private static class Asked extends RemoteHopServer {
    private final List<String> requests = new ArrayList<>();

    /** As one from before 2.21. */
    private boolean withoutLists;

    Asked() {
      super(new HopServerMeta("server", HOST_NAME, Integer.toString(port), "cluster", "secret"));
    }

    @Override
    public String execService(IVariables variables, String service) throws Exception {
      requests.add(service.replaceAll(".*[?&]type=([A-Z]+).*", "$1"));
      if (withoutLists && service.contains("type=LIST")) {
        throw new HopException("HTTP Status 500 - " + service + " - Server Error");
      }
      return super.execService(variables, service);
    }
  }

  /** Six executions, the higher the number, the newer, and an older one that the last started. */
  @BeforeAll
  static void startServer() throws Exception {
    HopEnvironment.init();
    CachingFileExecutionInfoLocation recorded = new CachingFileExecutionInfoLocation();
    recorded.setRootFolder(folder.toString());
    recorded.initialize(new Variables(), null);
    record(recorded, "started", null, ExecutionType.Pipeline, false, "run-5");
    for (int i = 0; i < 6; i++) {
      record(
          recorded,
          "run-" + i,
          i % 2 == 0 ? "even" : "odd",
          i == 3 ? ExecutionType.Workflow : ExecutionType.Pipeline,
          i == 1,
          null);
    }
    recorded.close();
    long start = System.currentTimeMillis() - 10_000;
    assertTrue(folder.resolve("started.json").toFile().setLastModified(start - 1000L));
    for (int i = 0; i < 6; i++) {
      assertTrue(folder.resolve("run-" + i + ".json").toFile().setLastModified(start + 1000L * i));
    }

    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    metadata
        .getSerializer(ExecutionInfoLocation.class)
        .save(new ExecutionInfoLocation("audit", null, "0", "0", null, null, recorded));
    HopServerConfig config =
        new HopServerConfig(new HopServerMeta("server", HOST_NAME, "0", "cluster", "secret"));
    config.getMetadataProvider().getProviders().add(metadata);
    PipelineMap pipelineMap = new PipelineMap();
    pipelineMap.setHopServerConfig(config);
    WorkflowMap workflowMap = new WorkflowMap();
    workflowMap.setHopServerConfig(config);
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    webServer = new WebServer(new LogChannel("server"), pipelineMap, workflowMap, HOST_NAME, port);
    webServer.start();
  }

  private static void record(
      CachingFileExecutionInfoLocation location,
      String id,
      String name,
      ExecutionType type,
      boolean failed,
      String parentId)
      throws HopException {
    Execution execution = new Execution();
    execution.setId(id);
    execution.setName(name);
    execution.setParentId(parentId);
    execution.setExecutionType(type);
    execution.setExecutionStartDate(new Date());
    execution.setRegistrationDate(new Date());
    execution.setExecutorXml("<pipeline/>");
    execution.setMetadataJson("{}");
    location.registerExecution(execution);
    ExecutionState state = new ExecutionState();
    state.setId(id);
    state.setParentId(parentId);
    state.setExecutionType(type);
    state.setStatusDescription("Finished");
    state.setFailed(failed);
    state.setLoggingText("A long text");
    location.updateExecutionState(state);
  }

  @AfterAll
  static void stopServer() {
    webServer.stop();
  }

  @BeforeEach
  void setUp() throws Exception {
    server = new Asked();
    location = new RemoteExecutionInfoLocation();
    location.setServerName("server");
    location.setLocationName("audit");
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    metadata
        .getSerializer(HopServerMeta.class)
        .save(new HopServerMeta("server", HOST_NAME, Integer.toString(port), "", ""));
    location.initialize(new Variables(), metadata);
    location.setServer(server);
  }

  private static List<String> ids(ExecutionListing listing) {
    return listing.executions().stream().map(listed -> listed.execution().getId()).toList();
  }

  private static DefaultExecutionSelector selector(
      boolean failed, boolean workflows, String text, int limit) {
    return new DefaultExecutionSelector(
        true, failed, false, false, workflows, false, text, LastPeriod.ONE_DAY, limit);
  }

  @Test
  void aListIsOneRequest() throws Exception {
    ExecutionListing listing = location.listNewestExecutions(selector(false, false, null, 4));
    assertEquals(List.of("run-5", "run-4", "run-3", "run-2"), ids(listing));
    assertTrue(listing.more());
    assertEquals(List.of("LIST"), server.requests);
    // Only what a list shows is sent
    assertEquals("odd", listing.executions().get(0).execution().getName());
    assertEquals("Finished", listing.executions().get(0).state().getStatusDescription());
    assertNull(listing.executions().get(0).execution().getExecutorXml());
    assertNull(listing.executions().get(0).execution().getMetadataJson());
    assertNull(listing.executions().get(0).state().getLoggingText());
    // Its details are still there when it is opened
    assertEquals("<pipeline/>", location.getExecution("run-5").getExecutorXml());
    assertEquals("A long text", location.getExecutionState("run-5").getLoggingText());
  }

  @Test
  void theServerFilters() throws Exception {
    ExecutionListing failed = location.listNewestExecutions(selector(true, false, "", 1));
    assertEquals(List.of("run-1"), ids(failed));
    assertFalse(failed.more());
    assertEquals(
        List.of("run-3"), ids(location.listNewestExecutions(selector(false, true, null, 1))));
    assertEquals(
        List.of("run-4", "run-2"),
        ids(location.listNewestExecutions(selector(false, false, "EVEN", 2))));
    assertEquals(List.of("LIST", "LIST", "LIST"), server.requests);
  }

  @Test
  void whatAnotherExecutionStartedIsListedWhenItIsAskedFor() throws Exception {
    DefaultExecutionSelector all =
        new DefaultExecutionSelector(
            false, false, false, false, false, false, null, LastPeriod.NONE, 10);
    assertEquals(
        List.of("run-5", "run-4", "run-3", "run-2", "run-1", "run-0", "started"),
        ids(location.listNewestExecutions(all)));
    assertEquals(6, ids(location.listNewestExecutions(selector(false, false, null, 10))).size());
  }

  /** The server would compare it with the start dates in its own time zone. */
  @Test
  void aDateIsFilteredHere() throws Exception {
    String today =
        DefaultExecutionSelector.formatStartDate(
                location.getExecution("run-5").getExecutionStartDate())
            .substring(0, 10);
    server.requests.clear();
    assertEquals(
        List.of("run-5", "run-4"),
        ids(location.listNewestExecutions(selector(false, false, today, 2))));
    assertEquals(List.of("LIST"), server.requests);
    assertEquals(
        List.of(), ids(location.listNewestExecutions(selector(false, false, "1999/12/31", 2))));
    // It looked further back once, as nothing of the first two was selected
    assertEquals(List.of("LIST", "LIST", "LIST"), server.requests);
  }

  @Test
  void anOlderServerGivesThemOneByOne() throws Exception {
    server.withoutLists = true;
    ExecutionListing listing = location.listNewestExecutions(selector(false, false, null, 2));
    assertEquals(List.of("run-5", "run-4"), ids(listing));
    assertTrue(listing.more());
    assertEquals(
        List.of("LIST", "IDS", "EXECUTION", "STATE", "EXECUTION", "STATE", "EXECUTION", "STATE"),
        server.requests);
  }

  @Test
  void aServerThatDoesntAnswerIsAskedOnce() throws Exception {
    location.setServer(
        new Asked() {
          @Override
          public String execService(IVariables variables, String service) throws Exception {
            server.requests.add(service);
            throw new IOException("No route to host");
          }
        });
    DefaultExecutionSelector selector = selector(false, false, null, 2);
    HopException e =
        assertThrows(HopException.class, () -> location.listNewestExecutions(selector));
    assertTrue(e.getMessage().contains("No route to host"), e.getMessage());
    assertEquals(1, server.requests.size());
  }
}
