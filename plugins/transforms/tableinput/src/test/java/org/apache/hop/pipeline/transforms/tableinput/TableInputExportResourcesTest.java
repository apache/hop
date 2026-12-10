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

package org.apache.hop.pipeline.transforms.tableinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.resource.ResourceDefinition;
import org.apache.hop.resource.SequenceResourceNaming;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A Table Input transform that reads its SQL from a file packs that file into the export. */
class TableInputExportResourcesTest {

  @TempDir Path tempDir;

  @BeforeAll
  static void setUpClass() throws Exception {
    HopClientEnvironment.init();
    PluginRegistry.getInstance()
        .registerPluginClass(
            TableInputMeta.class.getName(), TransformPluginType.class, Transform.class);
  }

  @Test
  void bundlesTheSqlFileIntoTheExport() throws Exception {
    Path sqlFile =
        Files.write(tempDir.resolve("query.sql"), "SELECT 1".getBytes(StandardCharsets.UTF_8));

    TableInputMeta meta = new TableInputMeta();
    meta.setSqlFromFile(sqlFile.toString());

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        meta.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertEquals(1, definitions.size());

    // The reference now points at the bundled copy, next to the exported pipeline.
    //
    String expectedPrefix = "${" + Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER + "}/";
    assertTrue(meta.getSqlFromFile().startsWith(expectedPrefix));
    String bundledName = meta.getSqlFromFile().substring(expectedPrefix.length());

    ResourceDefinition definition = definitions.get(bundledName);
    assertEquals("SELECT 1", definition.getContent());
    assertEquals(sqlFile.toString(), definition.getOrigin());
  }

  @Test
  void bundlesTwoFilesWithTheSameNameUnderDifferentNames() throws Exception {
    Path folderA = Files.createDirectories(tempDir.resolve("a"));
    Path folderB = Files.createDirectories(tempDir.resolve("b"));
    Files.write(folderA.resolve("query.sql"), "SELECT 'a'".getBytes(StandardCharsets.UTF_8));
    Files.write(folderB.resolve("query.sql"), "SELECT 'b'".getBytes(StandardCharsets.UTF_8));

    TableInputMeta first = new TableInputMeta();
    first.setSqlFromFile(folderA.resolve("query.sql").toString());
    TableInputMeta second = new TableInputMeta();
    second.setSqlFromFile(folderB.resolve("query.sql").toString());

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    SequenceResourceNaming naming = new SequenceResourceNaming();
    first.exportResources(new Variables(), definitions, naming, null);
    second.exportResources(new Variables(), definitions, naming, null);

    assertEquals(2, definitions.size());
    // The second file with the same base name gets a sequence number, so both stay in the export.
    //
    assertTrue(first.getSqlFromFile().endsWith("query.sql"));
    assertTrue(second.getSqlFromFile().endsWith("query_2.sql"));
  }

  @Test
  void leavesAMissingFileUntouched() throws Exception {
    TableInputMeta meta = new TableInputMeta();
    String missing = tempDir.resolve("missing.sql").toString();
    meta.setSqlFromFile(missing);

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        meta.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertTrue(definitions.isEmpty());
    assertEquals(missing, meta.getSqlFromFile());
  }

  @Test
  void hasNothingToExportWithoutASqlFile() throws Exception {
    TableInputMeta meta = new TableInputMeta();
    meta.setSqlFromFile(null);

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        meta.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertTrue(definitions.isEmpty());
  }

  @Test
  void bundlesTheSqlFileInTheFolderOfAChildPipeline() throws Exception {
    // A workflow in tempDir runs sub/child.hpl. Both folders have a q.sql: the child's query is
    // the one to bundle, as the child reads it from its own folder when it runs.
    //
    Path childFolder = Files.createDirectories(tempDir.resolve("sub"));
    Files.write(tempDir.resolve("q.sql"), "SELECT 'parent'".getBytes(StandardCharsets.UTF_8));
    Files.write(childFolder.resolve("q.sql"), "SELECT 'child'".getBytes(StandardCharsets.UTF_8));

    TableInputMeta tableInput = new TableInputMeta();
    tableInput.setSqlFromFile("${" + Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER + "}/q.sql");
    PipelineMeta child = new PipelineMeta();
    child.setName("child");
    child.setFilename(childFolder.resolve("child.hpl").toString());
    child.addTransform(new TransformMeta("Read query", tableInput));

    // The Pipeline action passes on the variables of the parent workflow.
    //
    IVariables parentVariables = new Variables();
    parentVariables.setVariable(
        Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER,
        HopVfs.getFileObject(tempDir.toString()).getName().getURI());

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    child.exportResources(
        parentVariables, definitions, new SequenceResourceNaming(), new MemoryMetadataProvider());

    assertTrue(
        definitions.values().stream().anyMatch(d -> "SELECT 'child'".equals(d.getContent())),
        "the child's q.sql is bundled");
    assertFalse(
        definitions.values().stream().anyMatch(d -> "SELECT 'parent'".equals(d.getContent())),
        "the parent's q.sql is not bundled");
  }
}
