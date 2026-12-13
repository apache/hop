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

package org.apache.hop.git;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.git.model.UIGit;
import org.apache.hop.ui.hopgui.perspective.explorer.ExplorerFile;
import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The explorer tree lets the user select several files and folders. The git actions of the explorer
 * used to act on the first one only, silently: selecting three files and choosing Git Add staged
 * one.
 */
class GitGuiPluginSelectionTest {

  @TempDir Path repositoryFolder;

  private UIGit uiGit;
  private GitGuiPlugin plugin;

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void setUp() throws Exception {
    write("pipelines/load.hpl", "<pipeline/>");
    write("pipelines/clean.hpl", "<pipeline/>");
    write("main.hwf", "<workflow/>");
    try (Git git = Git.init().setDirectory(repositoryFolder.toFile()).call()) {
      git.add().addFilepattern(".").call();
      git.commit()
          .setMessage("initial commit")
          .setAuthor("Hop", "hop@example.com")
          .setCommitter("Hop", "hop@example.com")
          .setSign(false)
          .call();
    }

    // Two changed files, one new file nobody added yet
    //
    write("pipelines/load.hpl", "<pipeline><info/></pipeline>");
    write("main.hwf", "<workflow><info/></workflow>");
    write("pipelines/new.hpl", "<pipeline/>");

    uiGit = new UIGit();
    uiGit.openRepo(repositoryFolder.toString());

    // The branch label, the explorer toolbar and the perspectives to refresh live in Hop GUI,
    // which a unit test doesn't have
    plugin = spy(new GitGuiPlugin());
    doNothing().when(plugin).setBranchLabel(any());
    doNothing().when(plugin).enableButtons();
    doNothing().when(plugin).refreshGitPerspective(anyBoolean());
    plugin.setGit(uiGit);
    plugin.refreshChangedFiles();
  }

  @AfterEach
  void tearDown() {
    uiGit.closeRepo();
  }

  private void write(String path, String content) throws Exception {
    Path file = repositoryFolder.resolve(path);
    Files.createDirectories(file.getParent());
    Files.writeString(file, content, StandardCharsets.UTF_8);
  }

  private void select(String... paths) {
    List<ExplorerFile> files =
        Arrays.stream(paths)
            .map(
                path -> {
                  ExplorerFile file = new ExplorerFile();
                  file.setName(path);
                  file.setFilename(repositoryFolder.resolve(path).toString());
                  return file;
                })
            .toList();
    doReturn(files).when(plugin).getSelectedFiles();
  }

  @Test
  void everySelectedFileIsAPath() {
    select("main.hwf", "pipelines/load.hpl");

    assertEquals(List.of("main.hwf", "pipelines/load.hpl"), plugin.getSelectedPaths());
  }

  @Test
  void gitAddStagesEverySelectedFile() throws Exception {
    select("main.hwf", "pipelines/load.hpl");

    plugin.gitAdd();

    try (Git git = Git.open(repositoryFolder.toFile())) {
      assertEquals(Set.of("main.hwf", "pipelines/load.hpl"), git.status().call().getChanged());
    }
  }

  /** A folder and a file in it, both selected, offer each changed file once. */
  @Test
  void aFileBelowASelectedFolderIsOfferedOnce() throws Exception {
    select("pipelines", "pipelines/load.hpl", "main.hwf");

    List<String> files =
        GitGuiPlugin.filesBelow(plugin.getSelectedPaths(), uiGit::getRevertPathFiles);

    assertEquals(3, files.size(), files.toString());
    assertTrue(files.containsAll(List.of("pipelines/load.hpl", "pipelines/new.hpl", "main.hwf")));
  }

  /** The toolbar buttons are enabled for what any of the selected files allows. */
  @Test
  void theWholeSelectionDecidesWhatIsEnabled() {
    select("main.hwf");
    assertFalse(plugin.selectionContains(file -> !file.isStaged() && isNew(file.getName())));

    select("main.hwf", "pipelines");
    assertTrue(plugin.selectionContains(file -> !file.isStaged() && isNew(file.getName())));
  }

  @Test
  void nothingSelectedIsNothingToActOn() throws Exception {
    select();

    assertTrue(plugin.getSelectedPaths().isEmpty());
    assertFalse(plugin.selectionContains(file -> true));

    plugin.gitAdd();
    try (Git git = Git.open(repositoryFolder.toFile())) {
      assertTrue(git.status().call().getChanged().isEmpty());
    }
  }

  private static boolean isNew(String name) {
    return name.endsWith("new.hpl");
  }
}
