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
 *
 */

package org.apache.hop.execution.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FileExecutionInfoLocationTest {

  private Path tempDir;

  @BeforeEach
  void setUp() throws Exception {
    tempDir = Files.createTempDirectory("hop-exec-info-test");
  }

  @AfterEach
  void tearDown() throws Exception {
    if (tempDir != null) {
      FileUtils.deleteDirectory(tempDir.toFile());
    }
  }

  @Test
  void testInitializeCreateFolderTrue() throws Exception {
    Path targetDir = tempDir.resolve(UUID.randomUUID().toString());
    assertFalse(Files.exists(targetDir));

    FileExecutionInfoLocation location =
        new FileExecutionInfoLocation(targetDir.toAbsolutePath().toString());
    assertTrue(location.isCreateParentFolder());

    location.initialize(new Variables(), null);
    assertTrue(Files.exists(targetDir));
  }

  @Test
  void testInitializeCreateFolderFalse() throws Exception {
    Path targetDir = tempDir.resolve(UUID.randomUUID().toString());
    assertFalse(Files.exists(targetDir));

    FileExecutionInfoLocation location =
        new FileExecutionInfoLocation(targetDir.toAbsolutePath().toString());
    location.setCreateParentFolder(false);
    assertFalse(location.isCreateParentFolder());

    location.initialize(new Variables(), null);
    assertFalse(Files.exists(targetDir));
  }

  @Test
  void deleteExecutionsRemovesParentAndChild() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    location.registerExecution(execution("parent", null, new Date(1_000L)));
    location.registerExecution(execution("child", "parent", new Date(1_000L)));
    location.registerExecution(execution("other", null, new Date(2_000L)));

    int deleted = location.deleteExecutions(null);

    assertEquals(2, deleted);
    assertNull(location.getExecution("parent"));
    assertNull(location.getExecution("child"));
    assertNull(location.getExecution("other"));
    assertTrue(location.getExecutionIds(true, 0).isEmpty());
  }

  @Test
  void deleteExecutionsKeepsANewerExecution() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    location.registerExecution(execution("old", null, new Date(1_000L)));
    location.registerExecution(execution("old-child", "old", new Date(1_000L)));
    Date recentStart = new Date(System.currentTimeMillis() + 86_400_000L);
    location.registerExecution(execution("recent", null, recentStart));

    int deleted = location.deleteExecutions(new Date());

    assertEquals(1, deleted);
    assertNull(location.getExecution("old"));
    assertNull(location.getExecution("old-child"));
    assertEquals("recent", location.getExecution("recent").getId());
  }

  @Test
  void deleteExecutionRemovesDescendantsWithoutReadingThePipelineXml() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    Execution parent = execution("parent", null, new Date(1_000L));
    parent.setExecutorXml("x".repeat(20_000));
    parent.setMetadataJson("y".repeat(20_000));
    location.registerExecution(parent);
    location.registerExecution(execution("child", "parent", new Date(1_000L)));
    location.registerExecution(execution("grandchild", "child", new Date(1_000L)));

    assertTrue(location.deleteExecution("parent"));

    assertNull(location.getExecution("parent"));
    assertNull(location.getExecution("child"));
    assertNull(location.getExecution("grandchild"));
  }

  @Test
  void findExecutionsMatchesTheLauncherAsWellAsTheOwner() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    Execution pipe = execution("pipe", "workflow", new Date(1_000L));
    pipe.setLaunchedById("action");
    location.registerExecution(pipe);

    List<Execution> byOwner = location.findExecutions("workflow");
    List<Execution> byLauncher = location.findExecutions("action");

    assertEquals(1, byOwner.size());
    assertEquals("pipe", byOwner.get(0).getId());
    assertEquals(1, byLauncher.size());
    assertEquals("pipe", byLauncher.get(0).getId());
    assertEquals("workflow", location.findParentId("pipe"));
  }

  @Test
  void previousSuccessfulExecutionSkipsRunningAndFailedExecutions() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    registerRun(location, "ok", new Date(1_000L), new Date(2_000L), false);
    registerRun(location, "failed", new Date(3_000L), new Date(4_000L), true);
    // Never wrote its end: a killed JVM, or the execution that is asking
    registerRun(location, "running", new Date(5_000L), null, false);
    // Stopped by the user: it ended without errors, and its status reads "Finished"
    registerRun(location, "stopped", new Date(7_000L), new Date(8_000L), false);
    ExecutionState stopped = location.getExecutionState("stopped");
    stopped.setStatusDescription("Finished");
    stopped.setDetails(new HashMap<>(Map.of(ExecutionState.DETAIL_STOPPED, "true")));
    stopped.setLastLogLineNr(null);
    location.updateExecutionState(stopped);

    Execution previous = location.findPreviousSuccessfulExecution(ExecutionType.Pipeline, "run");

    assertEquals("ok", previous.getId());
  }

  @Test
  void previousSuccessfulExecutionIsNullWhenNothingEndedWell() throws Exception {
    FileExecutionInfoLocation location = openLocation();
    registerRun(location, "failed", new Date(1_000L), new Date(2_000L), true);
    registerRun(location, "running", new Date(3_000L), null, false);

    assertNull(location.findPreviousSuccessfulExecution(ExecutionType.Pipeline, "run"));
  }

  private static void registerRun(
      FileExecutionInfoLocation location, String id, Date start, Date end, boolean failed)
      throws Exception {
    Execution execution = execution(id, null, start);
    execution.setName("run");
    location.registerExecution(execution);

    ExecutionState state = new ExecutionState();
    state.setId(id);
    state.setName("run");
    state.setExecutionType(ExecutionType.Pipeline);
    state.setFailed(failed);
    state.setExecutionEndDate(end);
    state.setUpdateTime(end == null ? start : end);
    location.updateExecutionState(state);
  }

  private FileExecutionInfoLocation openLocation() throws Exception {
    FileExecutionInfoLocation location =
        new FileExecutionInfoLocation(tempDir.resolve("root").toString());
    location.initialize(new Variables(), null);
    return location;
  }

  private static Execution execution(String id, String parentId, Date start) {
    Execution execution = new Execution();
    execution.setId(id);
    execution.setName(id);
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setParentId(parentId);
    execution.setExecutionStartDate(start);
    return execution;
  }
}
