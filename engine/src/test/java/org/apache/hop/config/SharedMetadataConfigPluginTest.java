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

package org.apache.hop.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.config.ConfigFileSerializer;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.config.IHopConfigSerializer;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.metadata.SerializableMetadataProvider;
import org.apache.hop.core.util.TestUtil;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.util.HopMetadataInstance;
import org.apache.hop.metadata.util.SharedMetadata;
import org.apache.hop.server.HopServerMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

@ExtendWith(RestoreHopEngineEnvironmentExtension.class)
class SharedMetadataConfigPluginTest {

  @TempDir Path tempDir;

  private String originalConfigFilename;
  private IHopConfigSerializer originalSerializer;
  private IVariables variables;

  @BeforeEach
  void redirectConfigFile() throws Exception {
    TestUtil.registerTestPluginTypes();
    Path configFile = tempDir.resolve("hop-config.json");
    Files.writeString(configFile, "{}");
    HopConfig hopConfig = HopConfig.getInstance();
    originalConfigFilename = hopConfig.getConfigFilename();
    originalSerializer = hopConfig.getSerializer();
    hopConfig.setConfigFilename(configFile.toString());
    hopConfig.setSerializer(new ConfigFileSerializer());
    hopConfig.getConfigMap().remove(SharedMetadata.CONFIG_KEY);

    variables = new Variables();
    variables.setVariable("HOP_CONFIG_FOLDER", tempDir.toString());
  }

  @AfterEach
  void restoreConfigFile() {
    HopConfig hopConfig = HopConfig.getInstance();
    hopConfig.getConfigMap().remove(SharedMetadata.CONFIG_KEY);
    hopConfig.setConfigFilename(originalConfigFilename);
    hopConfig.setSerializer(originalSerializer);
  }

  @Test
  void setAndClearTheFolder() throws Exception {
    assertTrue(handle("--shared-metadata-folder=${HOP_CONFIG_FOLDER}/metadata"));
    assertEquals(
        "${HOP_CONFIG_FOLDER}/metadata", HopConfig.readOptionString(SharedMetadata.CONFIG_KEY, ""));

    assertTrue(handle("--shared-metadata-folder="));
    Object cleared = HopConfig.getInstance().getConfigMap().get(SharedMetadata.CONFIG_KEY);
    assertTrue(cleared == null || cleared.toString().isEmpty());
  }

  @Test
  void importWritesObjectsAndASecondImportReplacesTheSameName() throws Exception {
    Path export = tempDir.resolve("export.json");
    Files.writeString(export, exportJson("host-a"));

    assertTrue(handle("--shared-metadata-import-file=" + export));
    Path object = tempDir.resolve("metadata").resolve("server").resolve("server1.json");
    assertTrue(Files.exists(object));
    assertTrue(Files.readString(object).contains("host-a"));
    assertEquals(
        "${HOP_CONFIG_FOLDER}/metadata", HopConfig.readOptionString(SharedMetadata.CONFIG_KEY, ""));

    Path keep = tempDir.resolve("metadata").resolve("server").resolve("keep.json");
    Files.writeString(keep, "{ \"name\" : \"keep\" }");

    Files.writeString(export, exportJson("host-b"));
    assertTrue(handle("--shared-metadata-import-file=" + export));
    String replaced = Files.readString(object);
    assertTrue(replaced.contains("host-b"));
    assertFalse(replaced.contains("host-a"));
    assertTrue(Files.exists(keep));
  }

  @Test
  void importJsonWritesTheDocumentWithoutAFile() throws Exception {
    assertTrue(handle("--shared-metadata-import-json=" + exportJson("host-a")));
    String stored =
        Files.readString(tempDir.resolve("metadata").resolve("server").resolve("server1.json"));
    assertTrue(stored.contains("host-a"));
  }

  @Test
  void exportWritesTheSharedFolderAndImportsBack() throws Exception {
    assertTrue(handle("--shared-metadata-import-json=" + exportJson("host-a")));

    Path exported = tempDir.resolve("out").resolve("shared-metadata.json");
    assertTrue(handle("--export-shared-metadata=" + exported));
    String json = Files.readString(exported);
    assertTrue(json.contains("server1"));
    assertTrue(json.contains("host-a"));
    assertFalse(json.contains("host-b"));

    Path withShortOption = tempDir.resolve("shared-short.json");
    assertTrue(handle("-xsm=" + withShortOption));
    assertEquals(json, Files.readString(withShortOption));

    Files.delete(tempDir.resolve("metadata").resolve("server").resolve("server1.json"));
    assertTrue(handle("--shared-metadata-import-file=" + exported));
    String restored =
        Files.readString(tempDir.resolve("metadata").resolve("server").resolve("server1.json"));
    assertTrue(restored.contains("host-a"));
  }

  @Test
  void nonLocalFolderIsRejectedAndNotSaved() {
    HopException exception =
        assertThrows(
            HopException.class, () -> handle("--shared-metadata-folder=git-project:///shared"));
    assertTrue(exception.getMessage().contains("not a local folder"));
    assertEquals("", HopConfig.readOptionString(SharedMetadata.CONFIG_KEY, ""));
  }

  @Test
  void fileFolderIsSaved() throws Exception {
    assertTrue(handle("--shared-metadata-folder=file:///tmp/hop-shared"));
    assertEquals(
        "file:///tmp/hop-shared", HopConfig.readOptionString(SharedMetadata.CONFIG_KEY, ""));
  }

  @Test
  void anAlreadySavedNonLocalFolderCanStillBeCleared() throws Exception {
    HopConfig.getInstance().getConfigMap().put(SharedMetadata.CONFIG_KEY, "git-project:///shared");
    try {
      SharedMetadata.install(variables);
      assertNull(HopMetadataInstance.getSharedMetadataProvider());
      assertTrue(handle("--shared-metadata-folder="));
      assertEquals("", HopConfig.readOptionString(SharedMetadata.CONFIG_KEY, ""));
    } finally {
      HopMetadataInstance.setSharedMetadataProvider(null);
    }
  }

  @Test
  void exportWithoutAConfiguredFolderIsRejected() {
    HopException exception =
        assertThrows(
            HopException.class,
            () -> handle("--export-shared-metadata=" + tempDir.resolve("out.json")));
    assertTrue(exception.getMessage().contains("No shared metadata folder is configured"));
  }

  @Test
  void jsonAndFileTogetherAreRejected() throws Exception {
    Path export = tempDir.resolve("export.json");
    Files.writeString(export, exportJson("host-a"));
    String json = exportJson("host-b");
    assertThrows(
        HopException.class,
        () ->
            handle(
                "--shared-metadata-import-json=" + json,
                "--shared-metadata-import-file=" + export));
  }

  private boolean handle(String... args) throws HopException {
    SharedMetadataConfigPlugin plugin = new SharedMetadataConfigPlugin();
    new CommandLine(plugin).parseArgs(args);
    return plugin.handleOption(LogChannel.GENERAL, null, variables);
  }

  private static String exportJson(String hostname) throws HopException {
    MemoryMetadataProvider source = new MemoryMetadataProvider();
    source
        .getSerializer(HopServerMeta.class)
        .save(
            new HopServerMeta(
                "server1", hostname, "8080", "user", "password", null, null, null, false));
    return new SerializableMetadataProvider(source).toJson();
  }
}
