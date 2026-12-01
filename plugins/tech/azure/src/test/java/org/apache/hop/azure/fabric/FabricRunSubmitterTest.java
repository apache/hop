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

package org.apache.hop.azure.fabric;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.azure.core.credential.TokenCredential;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.cluster.SparkClusterTarget;
import org.apache.hop.core.cluster.SparkDriverStatus;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.fatjar.IStagingStore.StagedFile;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Livy batches on a Fabric lakehouse and staging in its files, against a fake Fabric. */
class FabricRunSubmitterTest {

  private static final String WS = "11111111-2222-3333-4444-555555555555";
  private static final String LH = "66666666-7777-8888-9999-000000000000";
  private static final String JAR =
      "abfss://" + WS + "@onelake.dfs.fabric.microsoft.com/" + LH + "/Files/hop/hop-native-a.jar";

  @BeforeAll
  static void init() throws Exception {
    HopClientEnvironment.init();
  }

  static final class FakeApi implements FabricApi {
    final List<Map<String, Object>> submitted = new ArrayList<>();
    final List<String> deleted = new ArrayList<>();
    String state = "running";
    boolean closed;

    @Override
    public String submitBatch(Map<String, Object> body) {
      submitted.add(body);
      return "batch-1";
    }

    @Override
    public Batch getBatch(String id) {
      return new Batch(id, state, "application_1", List.of("starting", "last line"));
    }

    @Override
    public void deleteBatch(String id) {
      deleted.add(id);
    }

    @Override
    public List<String> workspaces() {
      return List.of("Sales");
    }

    @Override
    public void close() {
      closed = true;
    }
  }

  static final class FakeFiles implements OneLakeFiles {
    final Map<String, String> texts = new LinkedHashMap<>();
    final List<String> uploaded = new ArrayList<>();

    @Override
    public long size(String path) {
      return texts.containsKey(path) ? texts.get(path).length() : -1L;
    }

    @Override
    public void upload(Path localFile, String path) {
      uploaded.add(path);
    }

    @Override
    public List<StagedFile> list(String folder) {
      List<StagedFile> files = new ArrayList<>();
      texts.forEach(
          (path, text) -> {
            if (path.startsWith(folder + "/")) {
              files.add(new StagedFile(path.substring(folder.length() + 1), text.length(), 0L));
            }
          });
      return files;
    }

    @Override
    public void delete(String path) {
      texts.remove(path);
    }

    @Override
    public void writeText(String path, String text) {
      texts.put(path, text);
    }

    @Override
    public String readText(String path) {
      return texts.get(path);
    }
  }

  @Test
  void theBatchRunsTheMainClassOfTheFatJarWithTheRunsConf() throws Exception {
    FakeApi api = new FakeApi();
    Map<String, String> properties = new LinkedHashMap<>();
    properties.put("spark.master", "");
    properties.put("spark.submit.deployMode", "cluster");
    properties.put("spark.app.name", "Apache Hop - orders");
    properties.put("spark.jars", JAR);
    properties.put("spark.executor.memory", "8g");
    String id =
        new FabricRunSubmitter(api, "Fabric test")
            .submit(
                JAR,
                "org.apache.hop.spark.run.MainSpark",
                List.of("--HopPipelinePath=orders.hpl"),
                properties,
                Map.of("HOP_OPTIONS", "-Xmx1g"));

    assertEquals("batch-1", id);
    Map<String, Object> body = api.submitted.get(0);
    assertEquals("Apache Hop - orders", body.get("name"));
    assertEquals(JAR, body.get("file"));
    assertEquals("org.apache.hop.spark.run.MainSpark", body.get("className"));
    assertEquals(List.of("--HopPipelinePath=orders.hpl"), body.get("args"));
    @SuppressWarnings("unchecked")
    Map<String, String> conf = (Map<String, String>) body.get("conf");
    assertFalse(conf.containsKey("spark.master"), "Fabric sets the master");
    assertFalse(conf.containsKey("spark.submit.deployMode"));
    assertFalse(conf.containsKey("spark.jars"), "the batch file is the fat jar");
    assertEquals("8g", conf.get("spark.executor.memory"));
    assertEquals("-Xmx1g", conf.get("spark.executorEnv.HOP_OPTIONS"));
    assertEquals("-Xmx1g", conf.get("spark.yarn.appMasterEnv.HOP_OPTIONS"));
    assertEquals(
        "true",
        conf.get("spark.executor.userClassPathFirst"),
        "the fat jar wins over Fabric's own httpclient5");
    assertTrue(
        new ObjectMapper().writeValueAsString(body).contains("\"className\""),
        "the body is plain JSON");
  }

  @Test
  void aSparkSettingOfTheRunDecidesTheClassPathOrder() {
    Map<String, String> conf =
        FabricRunSubmitter.conf(
            JAR, Map.of("spark.executor.userClassPathFirst", "false"), Map.of());
    assertEquals("false", conf.get("spark.executor.userClassPathFirst"));
  }

  @Test
  void theBatchStateFollowsTheRun() throws Exception {
    FakeApi api = new FakeApi();
    FabricRunSubmitter submitter = new FabricRunSubmitter(api, "Fabric test");
    for (String state : List.of("not_started", "starting", "running", "busy", "idle")) {
      api.state = state;
      assertFalse(submitter.status("batch-1").isFinal(), state);
    }
    api.state = "SUCCESS";
    SparkDriverStatus success = submitter.status("batch-1");
    assertTrue(success.isFinal() && success.isSuccess(), "the state in any case");
    assertEquals("application_1", success.location());
    assertEquals("last line", success.message());
    for (String state : List.of("dead", "killed", "error")) {
      api.state = state;
      SparkDriverStatus status = submitter.status("batch-1");
      assertTrue(status.isFinal(), state);
      assertFalse(status.isSuccess(), state);
    }
    assertTrue(submitter.kill("batch-1").contains("batch-1"));
    assertEquals(List.of("batch-1"), api.deleted);
    submitter.close();
    assertTrue(api.closed);
  }

  @Test
  void aBatchAnswerBecomesABatch() throws Exception {
    FabricApi.Batch batch =
        HttpFabricApi.batch(
            new ObjectMapper()
                .readTree(
                    "{\"id\":\"b-1\",\"state\":\"running\",\"appId\":null,\"log\":[\"a\",\"b\"]}"));
    assertEquals("b-1", batch.id());
    assertEquals("running", batch.state());
    assertNull(batch.appId());
    assertEquals(List.of("a", "b"), batch.log());
    assertEquals(
        "https://api.fabric.microsoft.com/v1/workspaces/"
            + WS
            + "/lakehouses/"
            + LH
            + "/livyapi/versions/2023-12-01/batches",
        new HttpFabricApi(null, WS, LH).batchesUrl());
  }

  @Test
  void theStagingFolderIsAFolderOfTheLakehouseFiles() throws Exception {
    String expected = LH + "/Files/hop/staging";
    assertEquals(expected, OneLakeStagingStore.workspaceFolder("hop/staging", WS, LH));
    assertEquals(expected, OneLakeStagingStore.workspaceFolder("/Files/hop/staging/", WS, LH));
    assertEquals(
        expected,
        OneLakeStagingStore.workspaceFolder(
            "abfss://" + WS + "@onelake.dfs.fabric.microsoft.com/" + LH + "/Files/hop/staging/",
            WS,
            LH));
    assertThrows(
        HopException.class,
        () ->
            OneLakeStagingStore.workspaceFolder(
                "abfss://other@onelake.dfs.fabric.microsoft.com/" + LH + "/Files/hop", WS, LH));
    assertThrows(
        HopException.class,
        () ->
            OneLakeStagingStore.workspaceFolder(
                "abfss://" + WS + "@onelake.dfs.fabric.microsoft.com/other/Files/hop", WS, LH));
    assertThrows(HopException.class, () -> OneLakeStagingStore.workspaceFolder("Files", WS, LH));
  }

  @Test
  void theStagingStoreWritesTheLakehouseFilesAndSparkReadsTheirUrl() throws Exception {
    FakeFiles files = new FakeFiles();
    OneLakeStagingStore store = new OneLakeStagingStore(files, WS, LH + "/Files/hop");
    assertEquals(-1L, store.size("hop-native-a.jar"));
    store.upload(Path.of("hop-native-a.jar"), "hop-native-a.jar");
    assertEquals(List.of(LH + "/Files/hop/hop-native-a.jar"), files.uploaded);
    assertEquals(JAR, store.clusterUrl("hop-native-a.jar"));
    store.writeText("hop-native-a.jar.lastused", "2026-11-28");
    assertEquals("2026-11-28", store.readText("hop-native-a.jar.lastused"));
    assertTrue(store.supportsCleanup());
    assertEquals(1, store.list().size());
    store.delete("hop-native-a.jar.lastused");
    assertTrue(store.list().isEmpty());
  }

  @Test
  void theTargetNeedsItsSettingsAndTheConnection() {
    FabricSparkClusterTargetExtensionPoint extensionPoint =
        new FabricSparkClusterTargetExtensionPoint(new FakeClients(new FakeApi(), new FakeFiles()));
    HopException e =
        assertThrows(
            HopException.class,
            () ->
                extensionPoint.callExtensionPoint(
                    LogChannel.GENERAL, new Variables(), target("", "", "", "", null)));
    for (String part :
        List.of("Fabric connection", "workspace id", "lakehouse id", "the staging folder")) {
      assertTrue(e.getMessage().contains(part), e.getMessage());
    }
    e =
        assertThrows(
            HopException.class,
            () ->
                extensionPoint.callExtensionPoint(
                    LogChannel.GENERAL,
                    new Variables(),
                    target("fabric", WS, LH, "hop", new MemoryMetadataProvider())));
    assertTrue(e.getMessage().contains("does not exist"), e.getMessage());
  }

  @Test
  void theTargetSubmitsToTheLakehouseAndStagesInItsFiles() throws Exception {
    MemoryMetadataProvider metadata = new MemoryMetadataProvider();
    FabricConnection connection = new FabricConnection();
    connection.setName("fabric");
    metadata.getSerializer(FabricConnection.class).save(connection);
    FakeApi api = new FakeApi();
    FakeClients clients = new FakeClients(api, new FakeFiles());
    SparkClusterTarget target = target("fabric", WS, LH, "hop/staging", metadata);
    new FabricSparkClusterTargetExtensionPoint(clients)
        .callExtensionPoint(LogChannel.GENERAL, new Variables(), target);

    assertEquals(List.of(WS + "/" + LH), clients.apis);
    assertEquals(
        "abfss://"
            + WS
            + "@onelake.dfs.fabric.microsoft.com/"
            + LH
            + "/Files/hop/staging/hop-native-a.jar",
        target.getStagingStore().clusterUrl("hop-native-a.jar"));
    assertEquals(
        "Fabric lakehouse " + LH + " in workspace " + WS, target.getSubmitter().describe());
  }

  @Test
  void aClientSecretConnectionNeedsItsThreeParts() {
    FabricConnection connection = new FabricConnection();
    connection.setName("fabric");
    connection.setTenantId("tenant");
    HopException e =
        assertThrows(
            HopException.class, () -> FabricCredentials.credential(connection, new Variables()));
    assertTrue(e.getMessage().contains("the client id"), e.getMessage());
    assertTrue(e.getMessage().contains("the client secret"), e.getMessage());
    assertFalse(e.getMessage().contains("the tenant id"), e.getMessage());
    assertEquals("CLIENT_SECRET", connection.getAuthentication().getCode());
    assertFalse(connection.getAuthentication().getDescription().startsWith("!"));
  }

  private static SparkClusterTarget target(
      String connection,
      String workspace,
      String lakehouse,
      String folder,
      MemoryMetadataProvider metadata) {
    Map<String, String> settings = new LinkedHashMap<>();
    settings.put(SparkClusterTarget.SETTING_CONNECTION, connection);
    settings.put(SparkClusterTarget.SETTING_WORKSPACE, workspace);
    settings.put(SparkClusterTarget.SETTING_LAKEHOUSE, lakehouse);
    settings.put(SparkClusterTarget.SETTING_STAGING_FOLDER, folder);
    return new SparkClusterTarget(
        LogChannel.GENERAL, new Variables(), metadata, "FABRIC", settings);
  }

  private static final class FakeClients implements FabricSparkClusterTargetExtensionPoint.Clients {
    private final FakeApi api;
    private final FakeFiles files;
    final List<String> apis = new ArrayList<>();

    FakeClients(FakeApi api, FakeFiles files) {
      this.api = api;
      this.files = files;
    }

    @Override
    public FabricApi api(TokenCredential credential, String workspace, String lakehouse) {
      apis.add(workspace + "/" + lakehouse);
      return api;
    }

    @Override
    public OneLakeFiles files(TokenCredential credential, String workspace) {
      return files;
    }

    @Override
    public TokenCredential credential(FabricConnection connection, IVariables variables) {
      // The fake clients sign in to nothing
      return null;
    }
  }
}
