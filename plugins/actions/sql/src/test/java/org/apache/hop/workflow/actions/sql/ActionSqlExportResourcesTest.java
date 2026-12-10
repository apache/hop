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

package org.apache.hop.workflow.actions.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.resource.ResourceDefinition;
import org.apache.hop.resource.SequenceResourceNaming;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A SQL action that reads its statements from a file packs that file into the export. */
class ActionSqlExportResourcesTest {

  @TempDir Path tempDir;

  @Test
  void bundlesTheSqlFileIntoTheExport() throws Exception {
    Path sqlFile =
        Files.write(
            tempDir.resolve("ddl.sql"), "TRUNCATE TABLE orders".getBytes(StandardCharsets.UTF_8));

    ActionSql action = new ActionSql("run-ddl");
    action.setSqlFromFile(true);
    action.setSqlFilename(sqlFile.toString());

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        action.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertEquals(1, definitions.size());

    // The reference now points at the bundled copy, next to the exported workflow.
    //
    String expectedPrefix = "${" + Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER + "}/";
    assertTrue(action.getSqlFilename().startsWith(expectedPrefix));
    String bundledName = action.getSqlFilename().substring(expectedPrefix.length());

    ResourceDefinition definition = definitions.get(bundledName);
    assertEquals("TRUNCATE TABLE orders", definition.getContent());
    assertEquals(sqlFile.toString(), definition.getOrigin());
  }

  @Test
  void leavesAMissingFileUntouched() throws Exception {
    ActionSql action = new ActionSql("run-ddl");
    action.setSqlFromFile(true);
    String missing = tempDir.resolve("missing.sql").toString();
    action.setSqlFilename(missing);

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        action.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertTrue(definitions.isEmpty());
    assertEquals(missing, action.getSqlFilename());
  }

  @Test
  void hasNothingToExportWithInlineSqlOnly() throws Exception {
    ActionSql action = new ActionSql("run-ddl");
    action.setSqlFromFile(false);
    action.setSql("DELETE FROM audit");

    Map<String, ResourceDefinition> definitions = new HashMap<>();
    String result =
        action.exportResources(new Variables(), definitions, new SequenceResourceNaming(), null);

    assertNull(result);
    assertTrue(definitions.isEmpty());
  }
}
