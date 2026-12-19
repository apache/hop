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
package org.apache.hop.templates.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.templates.TemplateFixtures;
import org.apache.hop.templates.engine.TemplatePackage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class TemplateCommandTest {

  @TempDir Path temp;

  @Test
  void showAndApplyHaveHelpAndATemplateVersion() {
    for (Object command :
        new Object[] {new TemplateCommand.ShowCommand(), new TemplateCommand.ApplyCommand()}) {
      CommandLine commandLine = new CommandLine(command);
      commandLine.parseArgs("--help");
      assertTrue(commandLine.isUsageHelpRequested());

      commandLine = new CommandLine(command);
      commandLine.parseArgs("-h");
      assertTrue(commandLine.isUsageHelpRequested());

      commandLine = new CommandLine(command);
      commandLine.parseArgs("load-files", "--version", "1.0.0");
      assertEquals("1.0.0", ((TemplateCommand.TemplateChoice) command).version);
    }
  }

  @Test
  void authorCommandsTakeATemplateFolderOrASampleDescriptor() throws Exception {
    Path folder = temp.resolve("load-files");
    TemplateFixtures.writeItemsTemplate(folder, "load-files", "1.0.0");
    TemplateFixtures.write(
        folder,
        Map.of(
            "template.yaml",
            TemplateFixtures.itemsDescriptor("load-files", "1.0.0") + "exclude:\n  - metadata/\n"));
    TemplatePackage fromFolder = TemplateCommand.authorTemplate(folder.toString());
    assertEquals("load-files", fromFolder.getDescriptor().getId());
    assertEquals(Set.of("load.hpl"), Set.copyOf(fromFolder.getFiles()));

    Path samples = temp.resolve("samples");
    TemplateFixtures.write(
        samples,
        Map.of(
            ".templates/sample.template.yaml",
            TemplateFixtures.itemsDescriptor("sample", "1.0.0") + "files: [.]\n",
            "pipelines/load.hpl",
            TemplateFixtures.PIPELINE));
    TemplatePackage fromDescriptor =
        TemplateCommand.authorTemplate(
            samples.resolve(".templates/sample.template.yaml").toString());
    assertEquals("sample", fromDescriptor.getDescriptor().getId());
    assertEquals(Set.of("pipelines/load.hpl"), Set.copyOf(fromDescriptor.getFiles()));
  }

  @Test
  void aDescriptorOutsideATemplatesFolderIsRefused() throws Exception {
    Path loose = temp.resolve("anywhere");
    TemplateFixtures.write(
        loose,
        Map.of(
            "x.template.yaml",
            TemplateFixtures.itemsDescriptor("x", "1.0.0") + "files: [.]\n",
            "load.hpl",
            TemplateFixtures.PIPELINE));
    String path = loose.resolve("x.template.yaml").toString();

    HopException e = assertThrows(HopException.class, () -> TemplateCommand.authorTemplate(path));

    assertTrue(e.getMessage().contains("is not in a .templates folder"), e.getMessage());
  }
}
