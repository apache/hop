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

package org.apache.hop.execution.caching;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.StreamReadConstraints;
import java.io.ByteArrayInputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.commons.io.FileUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.row.RowBuffer;
import org.apache.hop.core.row.RowMetaBuilder;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.DefaultExecutionSelector;
import org.apache.hop.execution.Execution;
import org.apache.hop.execution.ExecutionData;
import org.apache.hop.execution.ExecutionDataBuilder;
import org.apache.hop.execution.ExecutionDataSetMeta;
import org.apache.hop.execution.ExecutionListing;
import org.apache.hop.execution.ExecutionState;
import org.apache.hop.execution.ExecutionType;
import org.apache.hop.execution.IExecutionSelector;
import org.apache.hop.execution.LastPeriod;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CachingFileExecutionInfoLocationTest {

  private Path tempDir;

  @BeforeAll
  static void initLogging() {
    if (!HopLogStore.isInitialized()) {
      HopLogStore.init();
    }
  }

  @BeforeEach
  void setUp() throws Exception {
    tempDir = Files.createTempDirectory("hop-caching-exec-info-test");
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

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(targetDir.toAbsolutePath().toString());
    assertTrue(location.isCreateParentFolder());

    location.initialize(new Variables(), null);
    try {
      assertTrue(Files.exists(targetDir));
    } finally {
      location.close();
    }
  }

  /**
   * Spark cluster-env style: {@code HOP_DATA=file:///…} so {@code ${HOP_DATA}/executions} is a VFS
   * URI. Writes must use Hop VFS, not {@code FileOutputStream} on the URI string.
   */
  @Test
  void registerExecutionWithFileSchemeUriRoot() throws Exception {
    Path targetDir = tempDir.resolve("vfs-uri-root");
    String parentId = "parent-" + UUID.randomUUID();
    String rootUri = targetDir.toAbsolutePath().toUri().toString(); // file:///…

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(rootUri);
    location.initialize(new Variables(), null);
    try {
      Execution parent = new Execution();
      parent.setId(parentId);
      parent.setName("spark-file-uri");
      parent.setExecutionType(ExecutionType.Pipeline);
      parent.setExecutionStartDate(new Date());
      parent.setRegistrationDate(new Date());
      location.registerExecution(parent);

      assertTrue(
          Files.exists(targetDir.resolve(parentId + ".json")),
          "cache entry should be written under file:// root via VFS");
    } finally {
      location.close();
    }
  }

  /** As when a list or a tool reads an execution that runs, which is saved every few seconds. */
  @Test
  void anExecutionIsThereWhileItIsSaved() throws Exception {
    CachingFileExecutionInfoLocation location = open(tempDir.resolve("saved").toString());
    try {
      location.registerExecution(execution("run", null));
      CacheEntry entry = location.loadCacheEntry("run");
      CompletableFuture<Void> saved =
          CompletableFuture.runAsync(
              () -> {
                try {
                  for (int i = 0; i < 300; i++) {
                    entry.writeToDisk(location.getRootFolder());
                  }
                } catch (HopException e) {
                  throw new CompletionException(e);
                }
              });
      while (!saved.isDone()) {
        assertNotNull(location.loadCacheEntry("run"));
      }
      saved.get();
    } finally {
      location.close();
    }
  }

  @Test
  void getExecutionIdsFiltersByProjectIdAndKeepsLegacyRows() throws Exception {
    Path root = tempDir.resolve("project-id");
    Variables variables = new Variables();
    variables.setVariable(Execution.VARIABLE_HOP_PROJECT_ID, "sales");

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(variables, null);
    try {
      location.registerExecution(execution("sales-run", "sales"));
      location.registerExecution(execution("finance-run", "finance"));
      location.registerExecution(execution("legacy-run", null));
      location.clearCaches();

      List<String> filtered = location.getExecutionIds(false, 20);
      assertTrue(filtered.contains("sales-run"));
      assertTrue(filtered.contains("legacy-run"));
      assertFalse(filtered.contains("finance-run"));
    } finally {
      location.close();
    }

    CachingFileExecutionInfoLocation unfiltered = new CachingFileExecutionInfoLocation();
    unfiltered.setRootFolder(root.toAbsolutePath().toString());
    unfiltered.initialize(new Variables(), null);
    try {
      List<String> all = unfiltered.getExecutionIds(false, 20);
      assertTrue(all.contains("sales-run"));
      assertTrue(all.contains("legacy-run"));
      assertTrue(all.contains("finance-run"));
    } finally {
      unfiltered.close();
    }
  }

  private static Execution execution(String id, String projectId) {
    Execution execution = new Execution();
    execution.setId(id);
    execution.setName(id);
    execution.setExecutionType(ExecutionType.Pipeline);
    execution.setExecutionStartDate(new Date());
    execution.setRegistrationDate(new Date());
    execution.setProjectId(projectId);
    return execution;
  }

  @Test
  void testInitializeCreateFolderFalse() throws Exception {
    Path targetDir = tempDir.resolve(UUID.randomUUID().toString());
    assertFalse(Files.exists(targetDir));

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(targetDir.toAbsolutePath().toString());
    location.setCreateParentFolder(false);
    assertFalse(location.isCreateParentFolder());

    location.initialize(new Variables(), null);
    try {
      assertFalse(Files.exists(targetDir));
    } finally {
      location.close();
    }
  }

  /**
   * GUI path: getExecutionData(parentId, null) must aggregate per-transform sample data (Beam/Spark
   * style) so PipelineExecutionViewer can show rows without a separate "all-transforms" owner.
   */
  @Test
  void getExecutionDataNullIdAggregatesChildSamples() throws Exception {
    Path root = tempDir.resolve("gui-agg");
    String parentId = "parent-" + UUID.randomUUID();

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);

    Execution parent = new Execution();
    parent.setId(parentId);
    parent.setName("spark-transforms");
    parent.setExecutionType(ExecutionType.Pipeline);
    parent.setExecutionStartDate(new Date());
    parent.setRegistrationDate(new Date());
    location.registerExecution(parent);

    String ownerId = parentId + "|checksum|0";
    ExecutionData data =
        ExecutionDataBuilder.of()
            .withParentId(parentId)
            .withOwnerId(ownerId)
            .withExecutionType(ExecutionType.Transform)
            .withCollectionDate(new Date())
            .withFinished(true)
            .build();
    // Minimal non-empty payload so aggregate sees content
    data.setSetMetaData(
        Map.of(
            "FirstOutput/checksum.0",
            new ExecutionDataSetMeta(
                "FirstOutput/checksum.0", ownerId, "checksum", "0", "First output rows")));
    List<Object[]> rows = new ArrayList<>();
    rows.add(new Object[] {"v1"});
    data.setDataSets(
        Map.of(
            "FirstOutput/checksum.0",
            new RowBuffer(new RowMetaBuilder().addString("c").build(), rows)));
    location.registerData(data);
    try {
      // Same CacheEntry the GUI uses after load: aggregate without a second process
      ExecutionData loaded = location.getExecutionData(parentId, null);
      assertNotNull(loaded, "GUI expects aggregated data for parentId + null child");
      assertNotNull(loaded.getSetMetaData());
      assertTrue(loaded.getSetMetaData().containsKey("FirstOutput/checksum.0"));
      assertTrue(location.findChildIds(ExecutionType.Pipeline, parentId).contains(ownerId));
    } finally {
      location.close();
    }
  }

  /**
   * Simulates Spark driver + executor: separate location instances (separate in-memory caches)
   * sharing the same root folder. Executor registerData must load the parent from disk and survive
   * a later driver close() without wiping childExecutionData.
   */
  @Test
  void registerDataFromSeparateProcessSurvivesDriverClose() throws Exception {
    Path root = tempDir.resolve("shared");
    String parentId = "parent-" + UUID.randomUUID();

    CachingFileExecutionInfoLocation driver = new CachingFileExecutionInfoLocation();
    driver.setRootFolder(root.toAbsolutePath().toString());
    driver.initialize(new Variables(), null);

    Execution parent = new Execution();
    parent.setId(parentId);
    parent.setName("spark-transforms");
    parent.setExecutionType(ExecutionType.Pipeline);
    parent.setExecutionStartDate(new Date());
    parent.setRegistrationDate(new Date());
    driver.registerExecution(parent);

    // Parent must be on disk immediately for executors
    assertTrue(Files.exists(root.resolve(parentId + ".json")));

    // Executor-side location (fresh cache)
    CachingFileExecutionInfoLocation executor = new CachingFileExecutionInfoLocation();
    executor.setRootFolder(root.toAbsolutePath().toString());
    executor.initialize(new Variables(), null);

    ExecutionData data =
        ExecutionDataBuilder.of()
            .withParentId(parentId)
            .withOwnerId(parentId + "|CheckSum|0")
            .withExecutionType(ExecutionType.Transform)
            .withCollectionDate(new Date())
            .withFinished(true)
            .build();
    executor.registerData(data);
    executor.close();

    // Driver final flush must not drop samples written by the executor
    driver.close();

    CachingFileExecutionInfoLocation reader = new CachingFileExecutionInfoLocation();
    reader.setRootFolder(root.toAbsolutePath().toString());
    reader.initialize(new Variables(), null);
    try {
      ExecutionData loaded = reader.getExecutionData(parentId, parentId + "|CheckSum|0");
      assertNotNull(loaded, "expected sample data after multi-writer merge");
      assertTrue(loaded.isFinished());
    } finally {
      reader.close();
    }
  }

  /**
   * Short nested workflows register execution then update state at end. State must be persisted
   * (dirty after setExecutionState) or the GUI filters them out as null-state entries.
   */
  @Test
  void updateExecutionStateIsPersistedOnClose() throws Exception {
    Path root = tempDir.resolve("state-dirty");
    String id = "wf-" + UUID.randomUUID();

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      Execution parent = new Execution();
      parent.setId(id);
      parent.setName("create-country-folder");
      parent.setExecutionType(ExecutionType.Workflow);
      parent.setExecutionStartDate(new Date());
      parent.setRegistrationDate(new Date());
      location.registerExecution(parent);

      // registerExecution already flushed; end-of-run state must still write on close
      org.apache.hop.execution.ExecutionState state = new org.apache.hop.execution.ExecutionState();
      state.setId(id);
      state.setName("create-country-folder");
      state.setExecutionType(ExecutionType.Workflow);
      state.setStatusDescription("Finished");
      state.setFailed(false);
      location.updateExecutionState(state);
    } finally {
      location.close();
    }

    CachingFileExecutionInfoLocation reader = new CachingFileExecutionInfoLocation();
    reader.setRootFolder(root.toAbsolutePath().toString());
    reader.initialize(new Variables(), null);
    try {
      org.apache.hop.execution.ExecutionState loaded = reader.getExecutionState(id);
      assertNotNull(loaded, "executionState must be on disk after close()");
      assertEquals("Finished", loaded.getStatusDescription());
    } finally {
      reader.close();
    }
  }

  /**
   * Local engine (Mapping with "local" run config) stores sample rows under owner {@code
   * all-transforms} without a corresponding child {@link Execution}. Refreshing the execution
   * perspective must not NPE when expanding child IDs that only have data.
   */
  @Test
  void findExecutionIdsWithDataOnlyChildDoesNotNpe() throws Exception {
    Path root = tempDir.resolve("all-transforms-child");
    String parentId = "parent-" + UUID.randomUUID();

    CachingFileExecutionInfoLocation writer = new CachingFileExecutionInfoLocation();
    writer.setRootFolder(root.toAbsolutePath().toString());
    writer.initialize(new Variables(), null);
    try {
      Execution parent = new Execution();
      parent.setId(parentId);
      parent.setName("upper-name");
      parent.setExecutionType(ExecutionType.Pipeline);
      parent.setExecutionStartDate(new Date());
      parent.setRegistrationDate(new Date());
      writer.registerExecution(parent);

      ExecutionData data =
          ExecutionDataBuilder.of()
              .withParentId(parentId)
              .withOwnerId(ExecutionDataBuilder.ALL_TRANSFORMS)
              .withExecutionType(ExecutionType.Transform)
              .withCollectionDate(new Date())
              .withFinished(true)
              .build();
      writer.registerData(data);
    } finally {
      writer.close();
    }

    CachingFileExecutionInfoLocation reader = new CachingFileExecutionInfoLocation();
    reader.setRootFolder(root.toAbsolutePath().toString());
    reader.initialize(new Variables(), null);
    try {
      // Execution perspective refresh path
      List<String> viaSelector =
          assertDoesNotThrow(() -> reader.findExecutionIDs(IExecutionSelector.ALL));
      assertTrue(viaSelector.contains(parentId));
      assertFalse(
          viaSelector.contains(ExecutionDataBuilder.ALL_TRANSFORMS),
          "data-only owner must not appear as a selectable execution id");

      // includeChildren=true also walks addChildIds over getChildIds()
      List<String> withChildren = assertDoesNotThrow(() -> reader.getExecutionIds(true, 0));
      assertTrue(withChildren.contains(parentId));
      assertFalse(withChildren.contains(ExecutionDataBuilder.ALL_TRANSFORMS));
    } finally {
      reader.close();
    }
  }

  @Test
  void loadCacheEntryReadsAStringLongerThanTheJacksonDefault() throws Exception {
    Path root = tempDir.resolve("large-string");
    String id = "large-exec";
    int length = StreamReadConstraints.DEFAULT_MAX_STRING_LEN + 1;
    String name = "n".repeat(length);

    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      CacheEntry marker = new CacheEntry();
      marker.setId(id);
      String filename = marker.calculateFilename(location.actualRootFolder);
      String json = "{\"id\":\"" + id + "\",\"name\":\"" + name + "\"}";
      try (OutputStream out = HopVfs.getOutputStream(filename, false, new Variables())) {
        out.write(json.getBytes(StandardCharsets.UTF_8));
      }

      CacheEntry loaded = location.loadCacheEntry(id);
      assertNotNull(loaded);
      assertEquals(id, loaded.getId());
      assertEquals(length, loaded.getName().length());
    } finally {
      location.close();
    }
  }

  @Test
  void readDeleteMetaStopsBeforeThePipelineXmlWhenTheProjectDoesNotMatch() throws Exception {
    String json =
        "{\"projectId\":\"finance\",\"execution\":{\"executorXml\":\""
            + "x".repeat(50_000)
            + "\",\"executionStartDate\":5}}";
    CachingFileExecutionInfoLocation.DeleteMeta meta =
        CachingFileExecutionInfoLocation.readDeleteMeta(
            new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), true, "sales");

    assertEquals("finance", meta.projectId);
    assertNull(meta.start);
  }

  @Test
  void readDeleteMetaReadsTheStartDateAndNotTheSamples() throws Exception {
    String json =
        "{"
            + "\"id\":\"parent\","
            + "\"projectId\":\"sales\","
            + "\"execution\":{\"id\":\"parent\",\"executionStartDate\":1700000000000},"
            + "\"childExecutionData\":{\"row\":\""
            + "x".repeat(50_000)
            + "\"}"
            + "}";
    CachingFileExecutionInfoLocation.DeleteMeta meta =
        CachingFileExecutionInfoLocation.readDeleteMeta(
            new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), true, "sales");

    assertEquals("sales", meta.projectId);
    assertEquals(new Date(1_700_000_000_000L), meta.start);
  }

  @Test
  void deleteExecutionsRemovesUncachedFilesAndKeepsANewerOne() throws Exception {
    Path root = tempDir.resolve("bulk-delete");
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      location.registerExecution(executionAt("old", new Date(1_000L)));
      location.registerExecution(executionAt("recent", new Date(50_000L)));
      location.clearCaches();

      int deleted = location.deleteExecutions(new Date(10_000L));

      assertEquals(1, deleted);
      assertFalse(Files.exists(root.resolve("old.json")));
      assertTrue(Files.exists(root.resolve("recent.json")));
    } finally {
      location.close();
    }
  }

  @Test
  void deleteExecutionsLeavesAnotherProjectsFile() throws Exception {
    Path root = tempDir.resolve("project-delete");
    Variables variables = new Variables();
    variables.setVariable(Execution.VARIABLE_HOP_PROJECT_ID, "sales");
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(variables, null);
    try {
      location.registerExecution(execution("sales-run", "sales"));
      location.registerExecution(execution("finance-run", "finance"));
      location.clearCaches();

      int deleted = location.deleteExecutions(null);

      assertEquals(1, deleted);
      assertFalse(Files.exists(root.resolve("sales-run.json")));
      assertTrue(Files.exists(root.resolve("finance-run.json")));
    } finally {
      location.close();
    }
  }

  @Test
  void deleteExecutionRemovesAFileThatIsNotInTheCache() throws Exception {
    Path root = tempDir.resolve("uncached-delete");
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      location.registerExecution(execution("gone", null));
      location.clearCaches();

      assertTrue(location.deleteExecution("gone"));
      assertFalse(Files.exists(root.resolve("gone.json")));
    } finally {
      location.close();
    }
  }

  @Test
  void testUncachedParentChildLinkResolution() throws Exception {
    Path root = tempDir.resolve("uncached-parent-child");
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(root.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      String workflowId = "wf-1";
      String actionId = "act-1";
      String pipelineId = "pipe-1";

      Execution wf = new Execution();
      wf.setId(workflowId);
      wf.setName("Workflow");
      wf.setExecutionType(ExecutionType.Workflow);
      wf.setRegistrationDate(new Date());

      Execution action = new Execution();
      action.setId(actionId);
      action.setName("ActionPipeline");
      action.setParentId(workflowId);
      action.setExecutionType(ExecutionType.Action);
      action.setRegistrationDate(new Date());

      Execution pipe = new Execution();
      pipe.setId(pipelineId);
      pipe.setName("Pipeline");
      pipe.setParentId(workflowId);
      pipe.setLaunchedById(actionId);
      pipe.setExecutionType(ExecutionType.Pipeline);
      pipe.setRegistrationDate(new Date());

      location.registerExecution(wf);
      location.registerExecution(action);
      location.registerExecution(pipe);

      // A later write of the workflow must keep the child id recorded on the action.
      Execution cachedAction = location.getExecution(actionId);
      assertEquals(List.of(pipelineId), cachedAction.getChildExecutionIds());
      cachedAction.getChildExecutionIds().clear();
      location.persistCacheEntry(location.getCache().get(workflowId));

      // Persist to disk and clear cache so nothing is in memory
      for (CacheEntry entry : location.getCache().values()) {
        location.persistCacheEntry(entry);
      }
      location.clearCaches();

      assertEquals(workflowId, location.findParentId(pipelineId));
      // The action lives in the workflow file. It is not a file of its own, and loading the
      // pipeline does not load it.
      assertNull(location.findParentId(actionId));
      assertNull(location.getExecution(actionId));

      assertNull(location.findParentId(workflowId));
      Execution reloadedWorkflow = location.getExecution(workflowId);
      assertNotNull(reloadedWorkflow);
      Execution retrievedAction = location.getExecution(actionId);
      assertNotNull(retrievedAction);
      assertEquals(actionId, retrievedAction.getId());
      assertEquals(ExecutionType.Action, retrievedAction.getExecutionType());
      assertEquals(List.of(pipelineId), retrievedAction.getChildExecutionIds());

      assertNull(location.getExecution("non-existent-id"));

      List<Execution> actionChildren = location.findExecutions(actionId);
      assertEquals(1, actionChildren.size());
      assertEquals(pipelineId, actionChildren.get(0).getId());

      List<Execution> wfChildren = location.findExecutions(workflowId);
      assertTrue(wfChildren.stream().anyMatch(e -> e.getId().equals(actionId)));
    } finally {
      location.close();
    }
  }

  @Test
  void aSecondLocationRecordsTheChildWhenTheLauncherIsNotOnDiskYet() throws Exception {
    Path root = tempDir.resolve("two-locations");
    String rootFolder = root.toAbsolutePath().toString();
    CachingFileExecutionInfoLocation parentLocation = open(rootFolder);
    CachingFileExecutionInfoLocation childLocation = open(rootFolder);
    try {
      Execution pipeline = new Execution();
      pipeline.setId("pipe");
      pipeline.setName("Pipe");
      pipeline.setExecutionType(ExecutionType.Pipeline);
      pipeline.setRegistrationDate(new Date());
      parentLocation.registerExecution(pipeline);

      ExecutionState parentState = new ExecutionState();
      parentState.setId("pipe");
      parentState.setName("Pipe");
      parentState.setExecutionType(ExecutionType.Pipeline);
      parentState.setStatusDescription("parent-status");
      parentState.setUpdateTime(new Date());
      parentLocation.updateExecutionState(parentState);
      parentLocation.persistCacheEntry(parentLocation.getCache().get("pipe"));

      // The transform is in this process only. The 5s timer has not written it yet.
      Execution transform = new Execution();
      transform.setId("transform");
      transform.setName("Executor");
      transform.setParentId("pipe");
      transform.setExecutionType(ExecutionType.Transform);
      transform.setRegistrationDate(new Date());
      parentLocation.registerExecution(transform);

      Execution child = new Execution();
      child.setId("child");
      child.setName("Child");
      child.setExecutionType(ExecutionType.Pipeline);
      child.setParentId("pipe");
      child.setLaunchedById("transform");
      child.setRegistrationDate(new Date());
      childLocation.registerExecution(child);

      assertNull(childLocation.getCache().get("pipe"));

      // The child's own file is gone, so a state update can only fall back to a cached parent.
      childLocation.getCache().remove("child");
      Files.deleteIfExists(root.resolve("child.json"));
      ExecutionState childState = new ExecutionState();
      childState.setId("child");
      childState.setName("Child");
      childState.setExecutionType(ExecutionType.Pipeline);
      childState.setParentId("pipe");
      childState.setStatusDescription("child-status");
      childState.setUpdateTime(new Date());
      childLocation.updateExecutionState(childState);
      childLocation.close();

      CachingFileExecutionInfoLocation reader = open(rootFolder);
      try {
        assertEquals("parent-status", reader.getExecutionState("pipe").getStatusDescription());
      } finally {
        reader.close();
      }

      parentLocation.persistCacheEntry(parentLocation.getCache().get("pipe"));
      parentLocation.clearCaches();

      assertNotNull(parentLocation.getExecution("pipe"));
      Execution launcher = parentLocation.getExecution("transform");
      assertNotNull(launcher);
      assertEquals("Executor", launcher.getName());
      assertEquals(List.of("child"), launcher.getChildExecutionIds());
    } finally {
      childLocation.close();
      parentLocation.close();
    }
  }

  private static CachingFileExecutionInfoLocation open(String rootFolder) throws Exception {
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(rootFolder);
    location.initialize(new Variables(), null);
    return location;
  }

  private static Execution executionAt(String id, Date start) {
    Execution execution = execution(id, null);
    execution.setExecutionStartDate(start);
    return execution;
  }

  @Test
  void listNewestExecutionsHonorsTheLimit() throws Exception {
    CachingFileExecutionInfoLocation location = new CachingFileExecutionInfoLocation();
    location.setRootFolder(tempDir.resolve("limit").toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    try {
      for (int i = 0; i < 3; i++) {
        String id = "run-" + i;
        location.registerExecution(execution(id, null));
        ExecutionState state = new ExecutionState();
        state.setId(id);
        state.setExecutionType(ExecutionType.Pipeline);
        state.setStatusDescription("Finished");
        location.updateExecutionState(state);
      }

      ExecutionListing page = location.listNewestExecutions(limited(2));
      assertEquals(2, page.executions().size());
      assertTrue(page.more());
      assertEquals(2, location.findExecutionIDs(limited(2)).size());

      ExecutionListing all = location.listNewestExecutions(limited(3));
      assertEquals(3, all.executions().size());
      assertFalse(all.more());
    } finally {
      location.close();
    }
  }

  /** Tells which files are read. */
  private static final class Reads extends CachingFileExecutionInfoLocation {
    private final List<String> read = new ArrayList<>();

    @Override
    protected CacheEntry loadCacheEntry(String executionId) throws HopException {
      read.add(executionId);
      return super.loadCacheEntry(executionId);
    }
  }

  private static Reads reads(Path folder) throws HopException {
    Reads location = new Reads();
    location.setRootFolder(folder.toAbsolutePath().toString());
    location.initialize(new Variables(), null);
    return location;
  }

  @Test
  void onlyTheNewestFilesAreRead() throws Exception {
    Path folder = Files.createDirectories(tempDir.resolve("newest"));
    Reads writer = reads(folder);
    for (int i = 0; i < 6; i++) {
      String id = "run-" + i;
      writer.registerExecution(executionAt(id, new Date()));
      ExecutionState state = new ExecutionState();
      state.setId(id);
      state.setExecutionType(ExecutionType.Pipeline);
      state.setStatusDescription(i == 4 ? "Running" : "Finished");
      writer.updateExecutionState(state);
    }
    writer.close();
    for (int i = 0; i < 6; i++) {
      assertTrue(folder.resolve("run-" + i + ".json").toFile().setLastModified(1000L * (i + 1)));
    }

    for (boolean includeChildren : new boolean[] {false, true}) {
      Reads location = reads(folder);
      assertEquals(List.of("run-5", "run-4"), location.getExecutionIds(includeChildren, 2));
      assertEquals(List.of("run-5", "run-4"), location.read);
      location.close();
    }

    Reads finished = reads(folder);
    DefaultExecutionSelector selector =
        new DefaultExecutionSelector(
            true, false, false, true, false, false, "", LastPeriod.NONE, 2);
    assertEquals(List.of("run-5", "run-3"), finished.findExecutionIDs(selector));
    assertEquals(List.of("run-5", "run-4", "run-3"), finished.read);
    finished.close();

    Reads all = reads(folder);
    assertEquals(6, all.getExecutionIds(true, 0).size());
    assertEquals(6, all.read.size());
    all.close();
  }

  /** Not every file system tells it: only the content says how new such a file is. */
  @Test
  void aFileWithoutADateIsReadWhateverTheLimit() throws Exception {
    Path folder = Files.createDirectories(tempDir.resolve("undated"));
    Reads writer = reads(folder);
    for (String id : List.of("undated", "older", "newer")) {
      writer.registerExecution(executionAt(id, new Date()));
    }
    writer.close();
    assertTrue(folder.resolve("undated.json").toFile().setLastModified(0));
    assertTrue(folder.resolve("older.json").toFile().setLastModified(1000));
    assertTrue(folder.resolve("newer.json").toFile().setLastModified(2000));

    Reads location = reads(folder);
    assertEquals(List.of("undated"), location.getExecutionIds(false, 1));
    assertEquals(List.of("undated", "newer"), location.read);
    location.close();
  }

  private static DefaultExecutionSelector limited(int limit) {
    return new DefaultExecutionSelector(
        true, false, false, false, false, false, "", LastPeriod.NONE, limit);
  }
}
