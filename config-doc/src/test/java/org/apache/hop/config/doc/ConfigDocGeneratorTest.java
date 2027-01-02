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
package org.apache.hop.config.doc;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.jboss.jandex.Index;
import org.jboss.jandex.IndexWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfigDocGeneratorTest {
  @TempDir Path root;

  @Test
  void ignoresIndexesInTemporaryBuildOutput() throws IOException {
    writeIndex(root.resolve("plugins/example/target/surefire/fixture/target/classes"));

    assertDoesNotThrow(() -> ConfigDocGenerator.reportPluginsOutsideTheClasspath(root, List.of()));
  }

  @Test
  void stillReportsMissingPluginsFromModuleIndexes() throws IOException {
    final var module = Path.of("plugins", "example");
    writeIndex(root.resolve(module).resolve("target/classes"));

    final var error =
        assertThrows(
            IllegalStateException.class,
            () -> ConfigDocGenerator.reportPluginsOutsideTheClasspath(root, List.of()));
    assertTrue(error.getMessage().contains("ExampleConfig  in  " + module));
  }

  private static void writeIndex(final Path classes) throws IOException {
    final var index = classes.resolve(ConfigDocGenerator.JANDEX_INDEX);
    Files.createDirectories(index.getParent());
    try (final var out = Files.newOutputStream(index)) {
      new IndexWriter(out).write(Index.of(ExampleConfig.class));
    }
  }

  @ConfigPlugin(id = "ExampleConfig")
  static class ExampleConfig {
    @GuiWidgetElement(type = GuiElementType.TEXT, parentId = ConfigDocGenerator.PARENT_ID)
    String option;
  }
}
