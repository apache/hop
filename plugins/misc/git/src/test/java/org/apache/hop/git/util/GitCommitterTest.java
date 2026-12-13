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

package org.apache.hop.git.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.File;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.extension.ExtensionPointPluginType;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.git.model.UIFile;
import org.apache.hop.git.model.UIGit;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.MergeResult;
import org.eclipse.jgit.api.Status;
import org.eclipse.jgit.junit.RepositoryTestCase;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.RepositoryState;
import org.eclipse.jgit.merge.MergeStrategy;
import org.eclipse.jgit.revwalk.RevCommit;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The commit of the git commit perspective and the one of the file explorer go through {@link
 * GitCommitter}. The explorer used to commit the whole index, staging first and asking the
 * pre-commit listeners afterwards: these tests pin down that a commit takes the selection and
 * nothing else, and that nothing is staged when it doesn't go ahead.
 */
public class GitCommitterTest extends RepositoryTestCase {

  private static final String AUTHOR = "John Doe <john@example.com>";
  private static final String LISTENER_ID = "GitCommitterTestListener";

  private Git git;
  private UIGit uiGit;
  private final ILogChannel log = mock(ILogChannel.class);
  private final IVariables variables = mock(IVariables.class);

  @BeforeClass
  public static void setUpHopEnvironment() throws Exception {
    HopLogStore.init();
    if (!HopClientEnvironment.isInitialized()) {
      HopClientEnvironment.init();
    }
  }

  @Override
  @Before
  public void setUp() throws Exception {
    super.setUp();
    git = new Git(db);
    uiGit = new UIGit();
    uiGit.openRepo(db.getWorkTree().getAbsolutePath());
  }

  @Override
  @After
  public void tearDown() throws Exception {
    uiGit.closeRepo();
    PluginRegistry registry = PluginRegistry.getInstance();
    if (registry.getPlugin(ExtensionPointPluginType.class, LISTENER_ID) != null) {
      registry.removePlugin(
          ExtensionPointPluginType.class,
          registry.getPlugin(ExtensionPointPluginType.class, LISTENER_ID));
    }
    super.tearDown();
  }

  /**
   * Files staged earlier, outside the selection, are not committed. The explorer used to commit the
   * whole index. They are unstaged, as in the git commit perspective, and keep their changes.
   */
  @Test
  public void testCommitsTheSelectionAndLeavesOtherStagedFilesStaged() throws Exception {
    initialCommit();
    writeTrashFile("Selected.txt", "selected");
    writeTrashFile("StagedEarlier.txt", "staged for another commit");
    git.add().addFilepattern("StagedEarlier.txt").call();

    GitCommitter.Result result = commit(List.of("Selected.txt"));

    assertTrue(result.isCommitted());
    assertEquals(List.of("Selected.txt"), committedPaths());
    assertTrue(git.status().call().getUntracked().contains("StagedEarlier.txt"));
    assertTrue(new File(db.getWorkTree(), "StagedEarlier.txt").exists());
  }

  /** A deleted file in the selection is committed as deleted. */
  @Test
  public void testCommitsADeletedFile() throws Exception {
    initialCommit();
    assertTrue(new File(db.getWorkTree(), "Test.txt").delete());

    GitCommitter.Result result = commit(List.of("Test.txt"));

    assertTrue(result.isCommitted());
    assertEquals(List.of("Test.txt"), committedPaths());
    assertTrue(git.status().call().isClean());
  }

  /**
   * A refusal by a pre-commit listener leaves the index as it was. The explorer used to stage the
   * selection first and leave it staged after the refusal.
   */
  @Test
  public void testARefusedCommitStagesNothing() throws Exception {
    RevCommit first = initialCommit();
    writeTrashFile("Test.txt", "changed");
    writeTrashFile("New.txt", "new");
    ExtensionPointPluginType.getInstance()
        .registerCustom(
            PreCommitCheckTest.RefusingListener.class,
            "custom",
            LISTENER_ID,
            HopExtensionPoint.HopGuiFileBeforeCommit.id,
            "refuses every commit",
            null);

    GitCommitter.Result result = commit(List.of("Test.txt", "New.txt"));

    assertEquals(GitCommitter.Outcome.REFUSED, result.outcome());
    assertEquals("2 hardcoded passwords", result.detail());
    Status status = git.status().call();
    assertTrue(status.getAdded().isEmpty());
    assertTrue(status.getChanged().isEmpty());
    assertTrue(status.getModified().contains("Test.txt"));
    assertTrue(status.getUntracked().contains("New.txt"));
    assertEquals(first, headCommit());
  }

  /**
   * During a merge the whole index has to go into the commit. A selection which leaves a staged
   * file out is refused: committing would take that file along all the same.
   */
  @Test
  public void testAPartialCommitDuringAMergeIsRefused() throws Exception {
    RevCommit master = conflictingMerge();
    resolveConflict();
    writeTrashFile("AlsoStaged.txt", "staged during the merge");
    git.add().addFilepattern("AlsoStaged.txt").call();

    GitCommitter.Result result = commit(List.of("Test.txt"));

    assertEquals(GitCommitter.Outcome.PARTIAL_COMMIT_DURING_OPERATION, result.outcome());
    assertEquals(GitCommitter.getOperationLabel(RepositoryState.MERGING), result.detail());
    assertEquals(master, headCommit());
    assertEquals(RepositoryState.MERGING_RESOLVED, uiGit.getRepositoryState());
    assertTrue(git.status().call().getAdded().contains("AlsoStaged.txt"));
  }

  /** With everything staged selected, the merge is committed as a merge. */
  @Test
  public void testTheWholeMergeIsCommitted() throws Exception {
    RevCommit master = conflictingMerge();
    resolveConflict();

    GitCommitter.Result result = commit(List.of("Test.txt"));

    assertTrue(result.isCommitted());
    assertNull(result.detail());
    RevCommit merge = headCommit();
    assertEquals(2, merge.getParentCount());
    assertEquals(master, merge.getParent(0));
    assertEquals(RepositoryState.SAFE, uiGit.getRepositoryState());
  }

  @Test
  public void testNoOperationLabelOutsideAnOperation() {
    assertNull(GitCommitter.getOperationLabel(RepositoryState.SAFE));
    assertFalse(GitCommitter.getOperationLabel(RepositoryState.REVERTING).isEmpty());
  }

  private GitCommitter.Result commit(List<String> paths) throws Exception {
    return GitCommitter.commit(uiGit, log, variables, paths, AUTHOR, "a commit", false);
  }

  private List<String> committedPaths() {
    String head = uiGit.getCommitId(Constants.HEAD);
    return uiGit.getStagedFiles(uiGit.getParentCommitId(head), head).stream()
        .map(UIFile::getName)
        .sorted()
        .toList();
  }

  private RevCommit headCommit() throws Exception {
    return git.getRepository().parseCommit(git.getRepository().resolve(Constants.HEAD));
  }

  private RevCommit initialCommit() throws Exception {
    writeTrashFile("Test.txt", "Hello world");
    git.add().addFilepattern("Test.txt").call();
    return git.commit().setMessage("initial commit").call();
  }

  private void resolveConflict() throws Exception {
    writeTrashFile("Test.txt", "Hello from both");
    git.add().addFilepattern("Test.txt").call();
  }

  /** Merge a branch which changed Test.txt differently, so the merge stops on the conflict. */
  private RevCommit conflictingMerge() throws Exception {
    initialCommit();
    git.branchCreate().setName("develop").call();
    git.checkout().setName("develop").call();
    writeTrashFile("Test.txt", "Hello from develop");
    git.add().addFilepattern("Test.txt").call();
    git.commit().setMessage("develop commit").call();

    git.checkout().setName(Constants.MASTER).call();
    writeTrashFile("Test.txt", "Hello from master");
    git.add().addFilepattern("Test.txt").call();
    RevCommit master = git.commit().setMessage("master commit").call();

    MergeResult merge =
        git.merge()
            .include(git.getRepository().resolve("develop"))
            .setStrategy(MergeStrategy.RECURSIVE)
            .call();
    assertEquals(MergeResult.MergeStatus.CONFLICTING, merge.getMergeStatus());
    assertEquals(RepositoryState.MERGING, uiGit.getRepositoryState());
    return master;
  }
}
